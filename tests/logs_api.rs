//! Logs centralizados no hub: store SQLite, redaction, auth/escopo, ingestão/consulta,
//! export, SSE e `/health` com `uptime_s`.
//!
//! Cada teste usa um SQLite temporário próprio. As transições são medidas em ANTES (sem
//! linha/tabela), DURANTE (request) e DEPOIS (linha/resposta), com asserção positiva e
//! negativa (segredo ausente, escopo alheio negado, lote inválido não gravado).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::Router;
use chrono::Utc;
use futures_util::StreamExt;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::fila::FilaAviso;
use nervature::logstore::{LogStore, LogsAuth, REDACTED};
use nervature::mesh::MeshConfig;
use nervature::stream::StreamHub;

const ADMIN: &str = "admin-mesh-token-logs";
const ANIDECK: &str = "anideck-log-token-logs";
const PLAYER: &str = "player-log-token-logs";

fn logs_auth() -> LogsAuth {
    LogsAuth::from_json(&format!(r#"{{"anideck":"{ANIDECK}","player":"{PLAYER}"}}"#))
        .expect("json de tokens")
}

fn app_state(pool: SqlitePool, admin: Option<&str>, logs: LogsAuth) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: Utc::now(),
        stream: StreamHub::new(),
        executor: None,
        mesh: MeshConfig {
            token: admin.map(str::to_string),
            ..Default::default()
        },
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
        logs,
    }
}

async fn temp_pool(name: &str) -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join(name);
    let pool = db::init(path.to_str().expect("path utf8"))
        .await
        .expect("sqlite temporario");
    (pool, dir)
}

async fn request(
    app: &Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<String>,
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let request = builder
        .body(body.map(Body::from).unwrap_or_else(Body::empty))
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let response_headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024)
        .await
        .expect("body");
    (status, response_headers, bytes.to_vec())
}

async fn request_json(
    app: &Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<String>,
) -> (StatusCode, Value) {
    let (status, _, bytes) = request(app, method, uri, headers, body).await;
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

fn post_headers<'a>(token_header: &'static str, token: &'a str) -> Vec<(&'static str, &'a str)> {
    vec![("content-type", "application/json"), (token_header, token)]
}

async fn log_table_exists(pool: &SqlitePool) -> bool {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'logs'",
    )
    .fetch_one(pool)
    .await
    .expect("sqlite_master");
    count > 0
}

async fn log_count(pool: &SqlitePool) -> i64 {
    let exists = log_table_exists(pool).await;
    if !exists {
        return 0;
    }
    sqlx::query_scalar("SELECT COUNT(*) FROM logs")
        .fetch_one(pool)
        .await
        .expect("count logs")
}

#[tokio::test]
async fn health_reports_uptime_s_without_removing_fields() {
    let (pool, _dir) = temp_pool("health.db").await;
    let mut state = app_state(pool, Some(ADMIN), logs_auth());
    state.started = Utc::now() - chrono::Duration::seconds(30);
    let app = router(state);
    let (status, body) = request_json(&app, "GET", "/health", &[], None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["ok"], Value::Bool(true));
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    let uptime = body["uptime_s"].as_i64().expect("uptime_s inteiro");
    assert!(uptime >= 30, "uptime_s medido: {uptime}");

    let (pool2, _dir2) = temp_pool("health_future.db").await;
    let mut future_state = app_state(pool2, Some(ADMIN), logs_auth());
    future_state.started = Utc::now() + chrono::Duration::seconds(60);
    let future_app = router(future_state);
    let (status, body) = request_json(&future_app, "GET", "/health", &[], None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["uptime_s"].as_i64(),
        Some(0),
        "uptime_s nunca negativo: {body}"
    );
}

#[tokio::test]
async fn auth_is_fail_closed_and_service_token_scopes_reads_and_writes() {
    // Fail-closed: sem admin configurado e sem log token configurado tudo responde 401.
    let (pool, _dir) = temp_pool("auth_closed.db").await;
    let closed_app = router(app_state(pool.clone(), None, LogsAuth::default()));
    for (method, uri, body) in [
        (
            "POST",
            "/logs",
            Some(
                json!({"service":"anideck","module":"m","level":"info","message":"x"}).to_string(),
            ),
        ),
        ("GET", "/logs", None),
        ("GET", "/logs/export", None),
        ("GET", "/logs/stream", None),
    ] {
        let headers = if method == "POST" {
            vec![("content-type", "application/json")]
        } else {
            vec![]
        };
        let (status, value) = request_json(&closed_app, method, uri, &headers, body).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}: {value}");
        assert_eq!(value["error"], "unauthorized");
    }
    assert!(
        !log_table_exists(&pool).await,
        "401 nao pode criar tabela/linha"
    );

    // Admin configurado + tokens de servico.
    let (pool, _dir) = temp_pool("auth_scope.db").await;
    let app = router(app_state(pool.clone(), Some(ADMIN), logs_auth()));

    // Token invalido/ausente continua 401.
    let (status, _) = request_json(&app, "GET", "/logs", &[("x-mesh-token", "wrong")], None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = request_json(&app, "GET", "/logs", &[("x-log-token", "wrong")], None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Service token: service ausente e' forcado para anideck; divergente => 403 sem gravar.
    let (status, value) = request_json(
        &app,
        "POST",
        "/logs",
        &post_headers("x-log-token", ANIDECK),
        Some(json!({"module":"system","level":"info","message":"forced service"}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{value}");
    assert_eq!(value["accepted"], 1);

    let (status, value) = request_json(
        &app,
        "POST",
        "/logs",
        &post_headers("x-log-token", ANIDECK),
        Some(
            json!({"service":"player","module":"system","level":"info","message":"escape"})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{value}");
    assert_eq!(value["error"], "forbidden_service");

    // Admin sem service => 400 missing_service; com service grava em qualquer servico.
    let (status, value) = request_json(
        &app,
        "POST",
        "/logs",
        &post_headers("x-mesh-token", ADMIN),
        Some(json!({"module":"system","level":"info","message":"no service"}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
    assert_eq!(value["error"], "missing_service");
    assert_eq!(
        log_count(&pool).await,
        1,
        "lote negado nao pode gravar linha"
    );

    let (status, _) = request_json(
        &app,
        "POST",
        "/logs",
        &post_headers("x-mesh-token", ADMIN),
        Some(
            json!({"service":"player","module":"player","level":"warn","message":"other service"})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(log_count(&pool).await, 2);

    // Leitura: admin ve os dois servicos e filtra por service.
    let (status, body) = request_json(&app, "GET", "/logs", &[("x-mesh-token", ADMIN)], None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["total"], 2);

    // Service token anideck: sem service so ve anideck; service=outro => 403.
    let (status, body) =
        request_json(&app, "GET", "/logs", &[("x-log-token", ANIDECK)], None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["total"], 1);
    assert_eq!(body["logs"][0]["service"], "anideck");
    assert_eq!(body["modules"], json!(["system"]));
    let body_text = body.to_string();
    assert!(!body_text.contains("other service"));

    let (status, body) = request_json(
        &app,
        "GET",
        "/logs?service=anideck",
        &[("x-log-token", ANIDECK)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["total"], 1);

    for uri in ["/logs?service=player", "/logs/export?service=player"] {
        let (status, body) =
            request_json(&app, "GET", uri, &[("x-log-token", ANIDECK)], None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
        assert_eq!(body["error"], "forbidden_service");
        assert!(!body.to_string().contains("other service"));
    }
    let (status, body) = request_json(
        &app,
        "GET",
        "/logs/stream?service=player",
        &[("x-log-token", ANIDECK)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"], "forbidden_service");

    // Admin tambem pode ler o servico outro via filtro explicito.
    let (status, body) = request_json(
        &app,
        "GET",
        "/logs?service=player",
        &[("x-mesh-token", ADMIN)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["total"], 1);
    assert_eq!(body["logs"][0]["message"], "other service");
}

#[tokio::test]
async fn ingest_validates_canonicalizes_batches_and_is_atomic() {
    let (pool, _dir) = temp_pool("ingest.db").await;
    let app = router(app_state(pool.clone(), Some(ADMIN), logs_auth()));
    let admin = post_headers("x-mesh-token", ADMIN);

    // Objeto unico: ts offset normalizado UTC, SUCCESS vira info, received_at preenchido.
    let (status, value) = request_json(
        &app,
        "POST",
        "/logs",
        &admin,
        Some(
            json!({
                "service":"anideck",
                "module":"system",
                "level":"SUCCESS",
                "message":"started",
                "ts":"2026-12-18T20:13:01.123-03:00",
                "trace_id":"trace-1",
                "container":"api",
                "attrs":{"k":"v"}
            })
            .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{value}");
    assert_eq!(value["accepted"], 1);

    let (status, body) = request_json(&app, "GET", "/logs", &[("x-mesh-token", ADMIN)], None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let log = &body["logs"][0];
    assert_eq!(log["level"], "info");
    assert_eq!(log["ts"], "2026-12-18T23:13:01.123000Z");
    assert_eq!(log["service"], "anideck");
    assert_eq!(log["module"], "system");
    assert_eq!(log["message"], "started");
    assert_eq!(log["trace_id"], "trace-1");
    assert_eq!(log["container"], "api");
    assert_eq!(log["attrs"], json!({"k":"v"}));
    assert!(
        log["received_at"]
            .as_str()
            .is_some_and(|value| value.ends_with('Z')),
        "received_at do hub: {log}"
    );

    // Array com aliases maiusculos e NDJSON fallback.
    let (status, value) = request_json(
        &app,
        "POST",
        "/logs",
        &admin,
        Some(
            json!([
                {"service":"anideck","module":"a","level":"INFO","message":"one"},
                {"service":"anideck","module":"b","level":"WARN","message":"two"}
            ])
            .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{value}");
    assert_eq!(value["accepted"], 2);

    let ndjson = [
        json!({"service":"anideck","module":"c","level":"ERROR","message":"three"}).to_string(),
        json!({"service":"anideck","module":"d","level":"success","message":"four"}).to_string(),
    ]
    .join("\n");
    let (status, value) = request_json(&app, "POST", "/logs", &admin, Some(ndjson)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{value}");
    assert_eq!(value["accepted"], 2);
    assert_eq!(log_count(&pool).await, 5);

    // Lote invalido: segundo item invalido nao grava nem o primeiro.
    let before = log_count(&pool).await;
    let (status, value) = request_json(
        &app,
        "POST",
        "/logs",
        &admin,
        Some(
            json!([
                {"service":"anideck","module":"ok","level":"info","message":"would write"},
                {"service":"anideck","module":"bad","level":"nope","message":"bad level"}
            ])
            .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
    assert_eq!(value["error"], "invalid_log");
    assert_eq!(value["index"], 1);
    assert!(value["reason"].as_str().is_some_and(|r| !r.is_empty()));
    assert_eq!(
        log_count(&pool).await,
        before,
        "lote invalido nao grava nada"
    );

    // Limites e campos obrigatorios.
    let invalid_cases = vec![
        json!({"service":"anideck","module":"m","level":"info"}),
        json!({"service":"anideck","level":"info","message":"no module"}),
        json!({"service":"anideck","module":"m","message":"no level"}),
        json!({"service":"anideck","module":"m","level":"info","ts":"not-rfc3339","message":"bad ts"}),
        json!({"service":"anideck","module":"m","level":"info","message":"x","attrs":["not","object"]}),
        json!({
            "service":"anideck","module":"m","level":"info","message":"x",
            "attrs": (0..33).map(|i| (format!("k{i}"), json!(i))).collect::<serde_json::Map<String, Value>>()
        }),
        json!({
            "service":"anideck","module":"m","level":"info","message":"x",
            "attrs": {"big": "z".repeat(9 * 1024)}
        }),
        json!({"service":"anideck","module":"m","level":"info","message":"x","trace_id":"t".repeat(65)}),
        json!({"service":"anideck","module":"m","level":"info","message":"x","container":"c".repeat(129)}),
        json!({"service":"anideck","module":"m".repeat(65),"level":"info","message":"x"}),
        json!({"service":"anideck","module":"m","level":"info","message":"m".repeat(16 * 1024 + 1)}),
    ];
    for record in invalid_cases {
        let (status, value) =
            request_json(&app, "POST", "/logs", &admin, Some(record.to_string())).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "record: {record} -> {value}"
        );
        assert_eq!(value["error"], "invalid_log");
        assert!(value["index"].is_i64());
        assert!(value["reason"].as_str().is_some_and(|r| !r.is_empty()));
        assert_eq!(log_count(&pool).await, before);
    }

    // Lote > 500 => batch_too_large sem gravar.
    let too_many: Vec<Value> = (0..501)
        .map(|i| json!({"service":"anideck","module":"m","level":"info","message":format!("n{i}")}))
        .collect();
    let (status, value) = request_json(
        &app,
        "POST",
        "/logs",
        &admin,
        Some(Value::Array(too_many).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
    assert_eq!(value["error"], "batch_too_large");
    assert_eq!(log_count(&pool).await, before);

    // Corpo > 1 MiB => 413 do DefaultBodyLimit.
    let huge = format!(
        r#"{{"service":"anideck","module":"m","level":"info","message":"{}"}}"#,
        "a".repeat(1024 * 1024 + 64)
    );
    let (status, _, _) = request(&app, "POST", "/logs", &admin, Some(huge)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(log_count(&pool).await, before);
}

#[tokio::test]
async fn redaction_is_single_point_on_write_and_read() {
    let (pool, _dir) = temp_pool("redaction.db").await;
    let app = router(app_state(pool.clone(), Some(ADMIN), logs_auth()));
    let admin = post_headers("x-mesh-token", ADMIN);

    let secrets = [
        "bearer-secret-111",
        "token-secret-222",
        "secret-value-333",
        "url-password-444",
        "auth-basic-555",
        "attr-token-666",
        "attr-pass-777",
        "attr-player-888",
        "nested-secret-999",
        "list-secret-000",
    ];
    let message = format!(
        "Bearer {0} token={1} Secret: {2} postgres://user:{3}@db/app Authorization: Basic {4}",
        secrets[0], secrets[1], secrets[2], secrets[3], secrets[4]
    );
    let record = json!({
        "service":"anideck",
        "module":"system",
        "level":"info",
        "message": message,
        "attrs": {
            "token": secrets[5],
            "password": secrets[6],
            "player_token": secrets[7],
            "nested": {"hub_subscriber_secret": secrets[8], "note": "Bearer hidden"},
            "list": [{"secret": secrets[9]}, "safe"]
        }
    });
    let (status, value) =
        request_json(&app, "POST", "/logs", &admin, Some(record.to_string())).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{value}");

    // DB: segredo nunca aparece, redaction presente.
    let rows: Vec<(String, String)> = sqlx::query_as("SELECT message, attrs_json FROM logs")
        .fetch_all(&pool)
        .await
        .expect("select logs");
    assert_eq!(rows.len(), 1);
    let stored = format!("{}{}", rows[0].0, rows[0].1);
    for secret in secrets {
        assert!(
            !stored.contains(secret),
            "segredo {secret} vazou no DB: {stored}"
        );
    }
    assert!(stored.contains(REDACTED));

    // Respostas HTTP nao contem segredo (body cru, nao so campo a campo).
    let (_, _, raw_get) = request(&app, "GET", "/logs", &[("x-mesh-token", ADMIN)], None).await;
    let get_text = String::from_utf8(raw_get).expect("utf8");
    for secret in secrets {
        assert!(
            !get_text.contains(secret),
            "segredo {secret} vazou no GET: {get_text}"
        );
    }
    assert!(get_text.contains(REDACTED));

    let (status, _, raw_export) = request(
        &app,
        "GET",
        "/logs/export",
        &[("x-mesh-token", ADMIN)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let export_text = String::from_utf8(raw_export).expect("utf8");
    for secret in secrets {
        assert!(
            !export_text.contains(secret),
            "segredo {secret} vazou no export: {export_text}"
        );
    }
    assert!(export_text.contains(REDACTED));

    // Defesa em profundidade na leitura: linha gravada por fora, sem passar pelo insert_batch.
    let raw_secret = "raw-read-secret-abc";
    sqlx::query(
        "INSERT INTO logs (ts, received_at, service, module, level, message, trace_id, container, attrs_json) \
         VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?)",
    )
    .bind("2026-12-18T12:00:00.000000Z")
    .bind("2026-12-18T12:00:00.000000Z")
    .bind("anideck")
    .bind("system")
    .bind("info")
    .bind(format!("read path Bearer {raw_secret}"))
    .bind("direct-read")
    .bind(format!(r#"{{"token":"{raw_secret}","safe":"ok"}}"#))
    .execute(&pool)
    .await
    .expect("insert direto");
    let (status, body) = request_json(
        &app,
        "GET",
        "/logs?trace_id=direct-read",
        &[("x-mesh-token", ADMIN)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["total"], 1);
    let direct_text = body.to_string();
    assert!(
        !direct_text.contains(raw_secret),
        "leitura vazou segredo: {direct_text}"
    );
    assert_eq!(body["logs"][0]["attrs"]["safe"], "ok");
    assert_eq!(body["logs"][0]["attrs"]["token"], REDACTED);
    assert!(body["logs"][0]["message"]
        .as_str()
        .is_some_and(|m| m.contains(REDACTED) && !m.contains(raw_secret)));
}

#[tokio::test]
async fn list_filters_cursor_order_total_modules() {
    let (pool, _dir) = temp_pool("list.db").await;
    let app = router(app_state(pool.clone(), Some(ADMIN), logs_auth()));
    let admin = post_headers("x-mesh-token", ADMIN);
    let seed = json!([
        {"service":"anideck","module":"system","level":"info","message":"alpha start",
         "trace_id":"t1","container":"c1","ts":"2026-12-01T00:00:00Z"},
        {"service":"anideck","module":"downloader","level":"warn","message":"beta 50% off",
         "trace_id":"t2","container":"c1","ts":"2026-12-02T00:00:00Z"},
        {"service":"anideck","module":"system","level":"error","message":"gamma fail",
         "trace_id":"t1","container":"c2","ts":"2026-12-03T00:00:00Z"},
        {"service":"anideck","module":"system","level":"debug","message":"delta debug",
         "trace_id":"t3","container":null,"ts":"2026-12-04T00:00:00Z"},
        {"service":"anideck","module":"downloader","level":"info","message":"epsilon ok",
         "trace_id":"t2","container":"c2","ts":"2026-12-05T00:00:00Z"},
        {"service":"anideck","module":"system","level":"info","message":"zeta done",
         "trace_id":"t1","container":"c1","ts":"2026-12-06T00:00:00Z"},
        {"service":"player","module":"player","level":"info","message":"eta player",
         "trace_id":"t4","container":"c3","ts":"2026-12-07T00:00:00Z"}
    ]);
    let (status, value) = request_json(&app, "POST", "/logs", &admin, Some(seed.to_string())).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{value}");
    assert_eq!(value["accepted"], 7);

    let get = |uri: &'static str| {
        let app = app.clone();
        async move { request_json(&app, "GET", uri, &[("x-mesh-token", ADMIN)], None).await }
    };

    // Pagina 1 desc (default): ids 7,6,5; total sem paginacao; modules distintos.
    let (status, page1) = get("/logs?limit=3").await;
    assert_eq!(status, StatusCode::OK, "{page1}");
    let ids1: Vec<i64> = page1["logs"]
        .as_array()
        .expect("logs")
        .iter()
        .map(|item| item["id"].as_i64().expect("id"))
        .collect();
    assert_eq!(ids1, vec![7, 6, 5]);
    assert_eq!(page1["next_cursor"], "5");
    assert_eq!(page1["total"], 7);
    assert_eq!(page1["order"], "desc");
    assert_eq!(page1["modules"], json!(["downloader", "player", "system"]));

    // Pagina 2 e 3: sem sobreposicao e sem perda; ultima pagina sem next_cursor.
    let (_, page2) = get("/logs?limit=3&cursor=5").await;
    let ids2: Vec<i64> = page2["logs"]
        .as_array()
        .expect("logs")
        .iter()
        .map(|item| item["id"].as_i64().expect("id"))
        .collect();
    assert_eq!(ids2, vec![4, 3, 2]);
    assert_eq!(page2["next_cursor"], "2");
    assert_eq!(page2["total"], 7);
    let (_, page3) = get("/logs?limit=3&cursor=2").await;
    let ids3: Vec<i64> = page3["logs"]
        .as_array()
        .expect("logs")
        .iter()
        .map(|item| item["id"].as_i64().expect("id"))
        .collect();
    assert_eq!(ids3, vec![1]);
    assert_eq!(page3["next_cursor"], Value::Null);
    assert_eq!(page3["total"], 7);
    let mut all = ids1.clone();
    all.extend(ids2.clone());
    all.extend(ids3.clone());
    all.sort();
    assert_eq!(all, vec![1, 2, 3, 4, 5, 6, 7]);

    // Ordem asc + cursor id >.
    let (_, asc1) = get("/logs?limit=3&order=asc").await;
    let asc_ids: Vec<i64> = asc1["logs"]
        .as_array()
        .expect("logs")
        .iter()
        .map(|item| item["id"].as_i64().expect("id"))
        .collect();
    assert_eq!(asc_ids, vec![1, 2, 3]);
    assert_eq!(asc1["next_cursor"], "3");
    assert_eq!(asc1["order"], "asc");
    let (_, asc2) = get("/logs?limit=3&order=asc&cursor=3").await;
    let asc2_ids: Vec<i64> = asc2["logs"]
        .as_array()
        .expect("logs")
        .iter()
        .map(|item| item["id"].as_i64().expect("id"))
        .collect();
    assert_eq!(asc2_ids, vec![4, 5, 6]);
    assert_eq!(asc2["next_cursor"], "6");

    // limit 0 clamp para 1.
    let (_, clamped) = get("/logs?limit=0").await;
    assert_eq!(clamped["logs"].as_array().expect("logs").len(), 1);
    assert_eq!(clamped["next_cursor"], "7");

    // Filtros combinaveis.
    let (_, by_service) = get("/logs?service=anideck").await;
    assert_eq!(by_service["total"], 6);
    assert_eq!(by_service["modules"], json!(["downloader", "system"]));
    assert!(by_service["logs"]
        .as_array()
        .expect("logs")
        .iter()
        .all(|item| item["service"] == "anideck"));

    let (_, by_module) = get("/logs?module=downloader").await;
    assert_eq!(by_module["total"], 2);
    let (_, by_level) = get("/logs?level=warn").await;
    assert_eq!(by_level["total"], 1);
    assert_eq!(by_level["logs"][0]["id"], 2);

    let (_, since) = get("/logs?since=2026-12-03T00:00:00Z").await;
    assert_eq!(since["total"], 5);
    let (_, until) = get("/logs?until=2026-12-03T00:00:00Z").await;
    assert_eq!(until["total"], 3);
    let (_, window) =
        get("/logs?since=2026-12-03T02:00:00%2B02:00&until=2026-12-05T00:00:00Z").await;
    assert_eq!(window["total"], 3);
    let (_, q_alpha) = get("/logs?q=ALPHA").await;
    assert_eq!(q_alpha["total"], 1);
    assert_eq!(q_alpha["logs"][0]["id"], 1);
    let (_, q_percent) = get("/logs?q=50%25").await;
    assert_eq!(q_percent["total"], 1, "q e substring literal, sem wildcard");
    assert_eq!(q_percent["logs"][0]["id"], 2);
    let (_, by_trace) = get("/logs?trace_id=t1").await;
    assert_eq!(by_trace["total"], 3);
    let (_, by_container) = get("/logs?container=c2").await;
    assert_eq!(by_container["total"], 2);
    let (_, combined) =
        get("/logs?service=anideck&module=system&level=error&trace_id=t1&container=c2").await;
    assert_eq!(combined["total"], 1);
    assert_eq!(combined["logs"][0]["id"], 3);

    // Validacao de query: 400 JSON com codigo nomeado.
    for (uri, error) in [
        ("/logs?level=INFO", "invalid_level"),
        ("/logs?level=success", "invalid_level"),
        ("/logs?level=verbose", "invalid_level"),
        ("/logs?since=not-a-date", "invalid_time"),
        ("/logs?until=2026-12-01", "invalid_time"),
        ("/logs?order=sideways", "invalid_order"),
        ("/logs?cursor=abc", "invalid_cursor"),
        ("/logs?limit=abc", "invalid_limit"),
    ] {
        let (status, value) = get(uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {value}");
        assert_eq!(value["error"], error, "{uri}: {value}");
    }
}

#[tokio::test]
async fn export_formats_lines_and_has_no_side_effects() {
    let (pool, _dir) = temp_pool("export.db").await;
    let app = router(app_state(pool.clone(), Some(ADMIN), logs_auth()));
    let admin = post_headers("x-mesh-token", ADMIN);
    let seed = json!([
        {"service":"anideck","module":"system","level":"warn","message":"first line",
         "ts":"2026-12-01T00:00:00Z"},
        {"service":"anideck","module":"downloader","level":"error","message":"second line",
         "ts":"2026-12-02T00:00:00Z"}
    ]);
    let (status, _) = request_json(&app, "POST", "/logs", &admin, Some(seed.to_string())).await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let (status, headers, bytes) = request(
        &app,
        "GET",
        "/logs/export?limit=1",
        &[("x-mesh-token", ADMIN)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(
        headers
            .get("content-disposition")
            .and_then(|value| value.to_str().ok()),
        Some("attachment; filename=\"logs.log\"")
    );
    let body = String::from_utf8(bytes).expect("utf8");
    assert_eq!(
        body,
        "[2026-12-02T00:00:00.000000Z] [DOWNLOADER] ERROR second line\n"
    );
    assert_eq!(log_count(&pool).await, 2, "export nao apaga linhas");
    let (_, after) = request_json(&app, "GET", "/logs", &[("x-mesh-token", ADMIN)], None).await;
    assert_eq!(after["total"], 2);

    // Filtros do export; export repetido e' identico e nao muda linhas.
    let (_, headers1, body1) = request(
        &app,
        "GET",
        "/logs/export?level=warn",
        &[("x-mesh-token", ADMIN)],
        None,
    )
    .await;
    assert_eq!(
        body1,
        b"[2026-12-01T00:00:00.000000Z] [SYSTEM] WARN first line\n"
    );
    let (_, headers2, body2) = request(
        &app,
        "GET",
        "/logs/export?level=warn",
        &[("x-mesh-token", ADMIN)],
        None,
    )
    .await;
    assert_eq!(body1, body2);
    assert_eq!(headers1.get("content-type"), headers2.get("content-type"));
    assert_eq!(log_count(&pool).await, 2);

    // limit 0 clampa para 1.
    let (_, _, body0) = request(
        &app,
        "GET",
        "/logs/export?limit=0",
        &[("x-mesh-token", ADMIN)],
        None,
    )
    .await;
    assert_eq!(String::from_utf8(body0).expect("utf8").lines().count(), 1);

    // Validacao/auth antes do texto: erros seguem JSON.
    let (status, value) = request_json(
        &app,
        "GET",
        "/logs/export?level=INFO",
        &[("x-mesh-token", ADMIN)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
    assert_eq!(value["error"], "invalid_level");
    let (status, value) = request_json(&app, "GET", "/logs/export", &[], None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{value}");
    assert_eq!(value["error"], "unauthorized");
}

#[derive(Debug)]
struct SseEvent {
    event: String,
    id: Option<String>,
    data: String,
}

struct SseReader {
    stream: axum::body::BodyDataStream,
    buffer: String,
}

impl SseReader {
    fn new(body: Body) -> Self {
        Self {
            stream: body.into_data_stream(),
            buffer: String::new(),
        }
    }

    fn take_event(&mut self) -> Option<SseEvent> {
        loop {
            let boundary = self.buffer.find("\n\n")?;
            let block = self.buffer[..boundary].to_string();
            self.buffer.drain(..boundary + 2);
            let mut event = None;
            let mut id = None;
            let mut data_lines = Vec::new();
            for line in block.lines() {
                if line.starts_with(':') || line.is_empty() {
                    continue;
                }
                if let Some(value) = line.strip_prefix("event:") {
                    event = Some(value.trim().to_string());
                } else if let Some(value) = line.strip_prefix("id:") {
                    id = Some(value.trim().to_string());
                } else if let Some(value) = line.strip_prefix("data:") {
                    data_lines.push(value.trim_start().to_string());
                }
            }
            if let Some(event) = event {
                return Some(SseEvent {
                    event,
                    id,
                    data: data_lines.join("\n"),
                });
            }
        }
    }

    async fn next(&mut self, timeout: Duration) -> Option<SseEvent> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(event) = self.take_event() {
                return Some(event);
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match tokio::time::timeout(remaining, self.stream.next()).await {
                Ok(Some(Ok(chunk))) => {
                    self.buffer.push_str(&String::from_utf8_lossy(&chunk));
                }
                Ok(Some(Err(_))) | Ok(None) => return None,
                Err(_) => return None,
            }
        }
    }
}

async fn open_stream(
    app: &Router,
    uri: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Body) {
    let mut builder = Request::builder().method("GET").uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let request = builder.body(Body::empty()).expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let response_headers = response.headers().clone();
    (status, response_headers, response.into_body())
}

fn parse_json(data: &str) -> Value {
    serde_json::from_str(data).unwrap_or(Value::Null)
}

#[tokio::test]
async fn stream_tails_ready_and_new_logs_and_supports_after_replay() {
    let (pool, _dir) = temp_pool("stream.db").await;
    let app = router(app_state(pool.clone(), Some(ADMIN), logs_auth()));
    let admin = post_headers("x-mesh-token", ADMIN);

    // Seed antigo (id 1) antes de abrir o tail.
    let (status, _) = request_json(
        &app,
        "POST",
        "/logs",
        &admin,
        Some(
            json!({"service":"anideck","module":"system","level":"info","message":"old"})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    // Sem after: comeca do MAX(id) e nao faz replay do antigo.
    let (status, headers, body) = open_stream(
        &app,
        "/logs/stream",
        &[("x-mesh-token", ADMIN), ("accept", "text/event-stream")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-cache")
    );
    assert_eq!(
        headers
            .get("x-accel-buffering")
            .and_then(|value| value.to_str().ok()),
        Some("no")
    );
    let mut reader = SseReader::new(body);
    let ready = reader.next(Duration::from_secs(2)).await.expect("ready");
    assert_eq!(ready.event, "ready");
    assert_eq!(parse_json(&ready.data)["cursor"], 1);

    // Nenhum evento antigo e' replayed dentro da janela de espera.
    assert!(
        reader.next(Duration::from_millis(450)).await.is_none(),
        "stream sem after nao pode reproduzir logs antigos"
    );

    // Novo registro chega como event: log com id SSE e JSON redigido.
    let (status, _) = request_json(
        &app,
        "POST",
        "/logs",
        &admin,
        Some(
            json!({"service":"anideck","module":"system","level":"warn","message":"new live"})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let live = reader.next(Duration::from_secs(2)).await.expect("log live");
    assert_eq!(live.event, "log");
    assert_eq!(live.id.as_deref(), Some("2"));
    let record = parse_json(&live.data);
    assert_eq!(record["id"], 2);
    assert_eq!(record["service"], "anideck");
    assert_eq!(record["module"], "system");
    assert_eq!(record["level"], "warn");
    assert_eq!(record["message"], "new live");
    drop(reader);

    // after via query: replay dos registros com id > after, em ordem crescente.
    let (status, _, body) =
        open_stream(&app, "/logs/stream?after=0", &[("x-mesh-token", ADMIN)]).await;
    assert_eq!(status, StatusCode::OK);
    let mut replay = SseReader::new(body);
    let ready = replay
        .next(Duration::from_secs(2))
        .await
        .expect("ready replay");
    assert_eq!(ready.event, "ready");
    assert_eq!(parse_json(&ready.data)["cursor"], 0);
    let first = replay.next(Duration::from_secs(2)).await.expect("log 1");
    assert_eq!(first.event, "log");
    assert_eq!(parse_json(&first.data)["id"], 1);
    let second = replay.next(Duration::from_secs(2)).await.expect("log 2");
    assert_eq!(second.event, "log");
    assert_eq!(parse_json(&second.data)["id"], 2);
    drop(replay);

    // Last-Event-ID header: comeca de id > 1 (entrega so o id 2).
    let (status, _, body) = open_stream(
        &app,
        "/logs/stream",
        &[("x-mesh-token", ADMIN), ("last-event-id", "1")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut resumed = SseReader::new(body);
    let ready = resumed
        .next(Duration::from_secs(2))
        .await
        .expect("ready resume");
    assert_eq!(parse_json(&ready.data)["cursor"], 1);
    let event = resumed
        .next(Duration::from_secs(2))
        .await
        .expect("log resume");
    assert_eq!(event.event, "log");
    assert_eq!(parse_json(&event.data)["id"], 2);
    assert!(
        resumed.next(Duration::from_millis(450)).await.is_none(),
        "Last-Event-ID nao pode repetir id <= cursor"
    );
    drop(resumed);

    // Filtro de servico no stream: token anideck nao recebe log de player.
    let (status, _, body) = open_stream(&app, "/logs/stream", &[("x-log-token", ANIDECK)]).await;
    assert_eq!(status, StatusCode::OK);
    let mut scoped = SseReader::new(body);
    let ready = scoped
        .next(Duration::from_secs(2))
        .await
        .expect("ready scoped");
    assert_eq!(parse_json(&ready.data)["cursor"], 2);
    let (status, _) = request_json(
        &app,
        "POST",
        "/logs",
        &admin,
        Some(
            json!({"service":"player","module":"player","level":"info","message":"foreign"})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _) = request_json(
        &app,
        "POST",
        "/logs",
        &post_headers("x-log-token", ANIDECK),
        Some(json!({"module":"system","level":"info","message":"mine"}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let event = scoped
        .next(Duration::from_secs(2))
        .await
        .expect("log escopado");
    assert_eq!(event.event, "log");
    let record = parse_json(&event.data);
    assert_eq!(record["id"], 4, "id 3 (player) nao pode vazar");
    assert_eq!(record["service"], "anideck");
    assert_eq!(record["message"], "mine");
}

#[tokio::test]
async fn stream_rejects_before_opening_and_emits_error_on_db_failure() {
    let (pool, _dir) = temp_pool("stream_errors.db").await;
    let app = router(app_state(pool.clone(), Some(ADMIN), logs_auth()));

    // Auth/validacao antes do stream: JSON, nunca 200 text/event-stream.
    let (status, headers, body) = open_stream(&app, "/logs/stream", &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("application/json")));
    let bytes = axum::body::to_bytes(body, 64 * 1024).await.expect("body");
    let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    assert_eq!(value["error"], "unauthorized");

    for (uri, error) in [
        ("/logs/stream?level=INFO", "invalid_level"),
        ("/logs/stream?since=nope", "invalid_time"),
        ("/logs/stream?after=abc", "invalid_cursor"),
    ] {
        let (status, headers, body) = open_stream(&app, uri, &[("x-mesh-token", ADMIN)]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert!(headers
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.contains("application/json")));
        let bytes = axum::body::to_bytes(body, 64 * 1024).await.expect("body");
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        assert_eq!(value["error"], error, "{uri}: {value}");
    }

    // Erro de DB vira event: error e nao derruba o processo (/health segue 200).
    let (status, _, body) = open_stream(&app, "/logs/stream", &[("x-mesh-token", ADMIN)]).await;
    assert_eq!(status, StatusCode::OK);
    let mut reader = SseReader::new(body);
    let ready = reader.next(Duration::from_secs(2)).await.expect("ready");
    assert_eq!(ready.event, "ready");
    pool.close().await;
    let error_event = reader
        .next(Duration::from_secs(3))
        .await
        .expect("event error");
    assert_eq!(error_event.event, "error");
    assert_eq!(parse_json(&error_event.data)["error"], "internal_error");
    drop(reader);
    let (status, body) = request_json(&app, "GET", "/health", &[], None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ok"], Value::Bool(true));
}

#[tokio::test]
async fn db_failure_returns_500_json_and_health_stays_up() {
    let (pool, _dir) = temp_pool("db_failure.db").await;
    let app = router(app_state(pool.clone(), Some(ADMIN), logs_auth()));
    pool.close().await;

    let (status, value) = request_json(
        &app,
        "POST",
        "/logs",
        &post_headers("x-mesh-token", ADMIN),
        Some(
            json!({"service":"anideck","module":"system","level":"info","message":"boom"})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{value}");
    assert_eq!(value["error"], "internal_error");

    for uri in ["/logs", "/logs/export"] {
        let (status, value) =
            request_json(&app, "GET", uri, &[("x-mesh-token", ADMIN)], None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{uri}: {value}");
        assert_eq!(value["error"], "internal_error", "{uri}: {value}");
    }

    let (status, value) = request_json(&app, "GET", "/health", &[], None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["ok"], Value::Bool(true));
}

#[tokio::test]
async fn retention_delete_before_removes_only_old_rows() {
    let (pool, _dir) = temp_pool("retention.db").await;
    let app = router(app_state(pool.clone(), Some(ADMIN), logs_auth()));
    let admin = post_headers("x-mesh-token", ADMIN);
    let seed = json!([
        {"service":"anideck","module":"system","level":"info","message":"old-1",
         "ts":"2026-11-01T00:00:00Z"},
        {"service":"anideck","module":"system","level":"info","message":"cutoff",
         "ts":"2026-12-01T00:00:00Z"},
        {"service":"anideck","module":"system","level":"info","message":"new-1",
         "ts":"2026-12-10T00:00:00Z"}
    ]);
    let (status, _) = request_json(&app, "POST", "/logs", &admin, Some(seed.to_string())).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(log_count(&pool).await, 3);

    // ANTES: 3 linhas (incluindo a antiga).
    let (_, before) = request_json(&app, "GET", "/logs", &[("x-mesh-token", ADMIN)], None).await;
    assert_eq!(before["total"], 3);

    // DURANTE: remove estritamente ts < cutoff.
    let store = LogStore::new(pool.clone());
    let removed = store
        .delete_before("2026-12-01T00:00:00.000000Z")
        .await
        .expect("delete_before");
    assert_eq!(removed, 1);

    // DEPOIS: antiga sumiu, cutoff e recente continuam; nada no request apagou nada.
    assert_eq!(log_count(&pool).await, 2);
    let (_, after) = request_json(&app, "GET", "/logs", &[("x-mesh-token", ADMIN)], None).await;
    assert_eq!(after["total"], 2);
    let messages: Vec<String> = after["logs"]
        .as_array()
        .expect("logs")
        .iter()
        .map(|item| item["message"].as_str().expect("message").to_string())
        .collect();
    assert_eq!(messages, vec!["new-1", "cutoff"]);
    assert!(!messages.iter().any(|message| message == "old-1"));
}
