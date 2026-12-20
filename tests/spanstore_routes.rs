//! Task 2 — rotas de leitura `GET /trace/<trace_id>/spans` e `/wide`.
//!
//! Único teste com transição ANTES (desligado) → DURANTE (configure true) →
//! DEPOIS (ligado), porque o estado do OTel é global por processo.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh;
use nervature::otel::{configure, enabled};
use nervature::spanstore::{SpanRow, SpanStore};
use serde_json::Value;
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

const TOKEN: &str = "token-rota-spanstore";
const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const SPAN_A: &str = "00f067aa0ba902b7";
const SPAN_B: &str = "b7ad6b7169203331";
const SPAN_C: &str = "aabbccddeeff0011";

fn state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: mesh::MeshConfig {
            token: Some(TOKEN.to_string()),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

fn row(span_id: &str, start_ns: i64, name: &str, status: &str, attributes: &str) -> SpanRow {
    SpanRow {
        trace_id: TRACE.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        name: name.to_string(),
        start_ns,
        duration_ns: 10_000_000,
        status: status.to_string(),
        attributes_json: attributes.to_string(),
        service: "nervature".to_string(),
        created_at: "2026-12-09T00:00:00Z".to_string(),
    }
}

async fn get(app: &axum::Router, uri: &str, token: bool) -> (StatusCode, String) {
    let mut builder = Request::builder().uri(uri);
    if token {
        builder = builder.header("x-mesh-token", TOKEN);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::empty()).expect("request"))
        .await
        .expect("oneshot");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (status, String::from_utf8(bytes.to_vec()).expect("utf-8"))
}

fn json(body: &str) -> Value {
    serde_json::from_str(body).unwrap_or_else(|err| panic!("JSON inválido: {body} ({err})"))
}

async fn table_count(pool: &SqlitePool, name: &str) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?")
        .bind(name)
        .fetch_one(pool)
        .await
        .expect("sqlite_master")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn span_and_wide_read_routes_cover_disabled_auth_validation_and_data() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db_path = dir.path().join("routes.db");
    let pool = db::init(db_path.to_str().expect("path"))
        .await
        .expect("pool de teste");
    let app = api::router(state(pool.clone()));
    let spans_uri = format!("/trace/{TRACE}/spans");
    let wide_uri = format!("/trace/{TRACE}/wide");

    // ANTES: desligado é inerte — 200 estado "desligado", nenhuma tabela criada.
    assert!(configure(false, None, 1.0)
        .expect("configure false")
        .is_none());
    assert!(!enabled());
    let (status, body) = get(&app, &spans_uri, true).await;
    assert_eq!(status, StatusCode::OK);
    let payload = json(&body);
    assert_eq!(payload["otel_enabled"], false);
    assert_eq!(payload["trace_id"], TRACE);
    assert_eq!(payload["label"], "Spans da request");
    assert_eq!(payload["spans"].as_array().expect("spans").len(), 0);
    assert_eq!(payload["truncated"], false);
    assert!(!body.contains(TOKEN), "token vazou no body desligado");
    assert_eq!(
        table_count(&pool, "spans").await,
        0,
        "desligado tocou no DB"
    );

    let (status, body) = get(&app, &wide_uri, true).await;
    assert_eq!(status, StatusCode::OK);
    let payload = json(&body);
    assert_eq!(payload["trace_id"], TRACE);
    assert_eq!(payload["span_count"], 0);
    assert_eq!(payload["phases_ms"], serde_json::json!({}));
    assert_eq!(payload["attributes"], serde_json::json!({}));
    assert_eq!(payload["status"], "ok");
    assert!(payload["error"].is_null());
    assert_eq!(payload["spans"], format!("/trace/{TRACE}/spans"));
    assert!(!body.contains(TOKEN), "token vazou no wide desligado");

    // Review final: id inválido é 400 mesmo com otel desligado (não é ecoado).
    let invalid = TRACE.to_uppercase();
    for uri in [
        format!("/trace/{invalid}/spans"),
        format!("/trace/{invalid}/wide"),
    ] {
        let (status, body) = get(&app, &uri, true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "desligado com id inválido");
        assert_eq!(json(&body)["error"], "invalid_trace_id");
        assert!(!body.contains(&invalid));
    }

    // Sem token: 401 nas duas rotas, inclusive com token na query (não aceito).
    for uri in [&spans_uri, &wide_uri] {
        let (status, body) = get(&app, uri, false).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "rota {uri} sem token");
        assert_eq!(json(&body)["error"], "unauthorized");
        assert!(!body.contains(TOKEN));
    }
    let (status, body) = get(&app, &format!("{spans_uri}?token={TOKEN}"), false).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "query não autentica");
    assert!(!body.contains(TOKEN), "token da query vazou no body");
    assert_eq!(table_count(&pool, "spans").await, 0);

    // Query malformada não pode ser validada antes da autenticação.
    let bad_limit = format!("{spans_uri}?limit=abc");
    let (status, body) = get(&app, &bad_limit, false).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "limit inválido sem token");
    assert!(!body.contains(TOKEN));
    assert_eq!(table_count(&pool, "spans").await, 0);

    // DURANTE: ligar o módulo e gravar spans diretamente no pool da rota.
    let previous = std::env::var_os("NERVATURE_SPAN_DB");
    std::env::set_var("NERVATURE_SPAN_DB", &db_path);
    let guard = configure(true, None, 1.0)
        .expect("configure true")
        .expect("guard");
    for _ in 0..50 {
        if nervature::otel::spans_writer_active() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(enabled());

    let store = SpanStore::new(pool.clone());
    let mut root = row(
        SPAN_A,
        1_000,
        "nervature.get_trace",
        "ok",
        r#"{"topic":"pai"}"#,
    );
    root.duration_ns = 500_000_000;
    let mut proxy = row(
        SPAN_B,
        2_000,
        "nervature.proxy.client",
        "error",
        r#"{"topic":"filho","error.message":"boom"}"#,
    );
    proxy.parent_span_id = Some(SPAN_A.to_string());
    proxy.duration_ns = 200_000_000;
    let mut executor = row(SPAN_C, 3_000, "nervature.executor.task", "ok", "{}");
    executor.parent_span_id = Some(SPAN_A.to_string());
    executor.duration_ns = 100_000_000;
    store
        .insert_batch(vec![root, proxy, executor])
        .await
        .expect("insert de fixture");
    assert_eq!(store.by_trace_id(TRACE).await.expect("leitura").len(), 3);

    // DEPOIS: spans ordenados por start_ns, attributes como objeto e limit clampado.
    let (status, body) = get(&app, &spans_uri, true).await;
    assert_eq!(status, StatusCode::OK);
    let payload = json(&body);
    assert_eq!(payload["trace_id"], TRACE);
    assert_eq!(payload["label"], "Spans da request");
    assert_eq!(payload["otel_enabled"], true);
    assert_eq!(payload["truncated"], false);
    let spans = payload["spans"].as_array().expect("spans");
    assert_eq!(spans.len(), 3);
    assert_eq!(
        spans
            .iter()
            .map(|s| s["span_id"].as_str().expect("span_id"))
            .collect::<Vec<_>>(),
        vec![SPAN_A, SPAN_B, SPAN_C]
    );
    assert_eq!(spans[0]["parent_span_id"], Value::Null);
    assert!(spans[1]["parent_span_id"].is_string());
    assert_eq!(spans[0]["attributes"]["topic"], "pai");
    assert_eq!(spans[1]["attributes"]["topic"], "filho");
    assert!(!body.contains(TOKEN));

    let (status, body) = get(&app, &format!("{spans_uri}?limit=2"), true).await;
    assert_eq!(status, StatusCode::OK);
    let payload = json(&body);
    assert_eq!(payload["spans"].as_array().expect("spans").len(), 2);
    assert_eq!(payload["truncated"], true);
    let (status, body) = get(&app, &format!("{spans_uri}?limit=0"), true).await;
    assert_eq!(status, StatusCode::OK);
    let payload = json(&body);
    assert_eq!(payload["spans"].as_array().expect("spans").len(), 1);
    assert_eq!(payload["truncated"], true);
    let (status, body) = get(&app, &format!("{spans_uri}?limit=3"), true).await;
    assert_eq!(status, StatusCode::OK);
    let payload = json(&body);
    assert_eq!(payload["spans"].as_array().expect("spans").len(), 3);
    assert_eq!(
        payload["truncated"], true,
        "retorno igual a limit é truncado"
    );

    let bad_limit = format!("{spans_uri}?limit=abc");
    let (status, body) = get(&app, &bad_limit, true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "limit inválido com token");
    assert_eq!(json(&body)["error"], "invalid_limit");
    assert!(!body.contains(TOKEN));

    // Review final: decodificação percentual em `limit`.
    let (status, body) = get(&app, &format!("{spans_uri}?limit=%32"), true).await;
    assert_eq!(status, StatusCode::OK, "limit percentual: {body}");
    assert_eq!(json(&body)["spans"].as_array().expect("spans").len(), 2);

    // Review final: teto de atributos na leitura (32 chaves/4 KiB por valor).
    let capped_trace = "11111111111111111111111111111111";
    let mut many_attributes = serde_json::Map::new();
    for index in 0..40 {
        many_attributes.insert(format!("k{index:02}"), serde_json::json!(index));
    }
    many_attributes.insert("big".to_string(), serde_json::json!("x".repeat(5000)));
    let capped = SpanRow {
        trace_id: capped_trace.to_string(),
        span_id: "1111111111111111".to_string(),
        parent_span_id: None,
        name: "nervature.get_trace".to_string(),
        start_ns: 1_000,
        duration_ns: 1_000_000,
        status: "ok".to_string(),
        attributes_json: serde_json::Value::Object(many_attributes).to_string(),
        service: "nervature".to_string(),
        created_at: "2026-12-09T00:00:00Z".to_string(),
    };
    SpanStore::new(pool.clone())
        .insert_batch(vec![capped])
        .await
        .expect("insert com muitos atributos");
    let (status, body) = get(&app, &format!("/trace/{capped_trace}/spans"), true).await;
    assert_eq!(status, StatusCode::OK);
    let attributes = json(&body)["spans"][0]["attributes"]
        .as_object()
        .expect("objeto de atributos")
        .clone();
    assert!(
        attributes.len() <= 32,
        "vazaram {} chaves",
        attributes.len()
    );
    assert!(
        attributes
            .values()
            .all(|value| value.to_string().len() <= 4096),
        "valor acima de 4 KiB vazou na leitura"
    );

    // trace_id inválido: 400 sem ecoar o valor; sem token continua 401.
    for invalid in [TRACE.to_uppercase(), "curto".to_string()] {
        let uri = format!("/trace/{invalid}/spans");
        let (status, body) = get(&app, &uri, true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json(&body)["error"], "invalid_trace_id");
        assert!(!body.contains(&invalid), "valor inválido foi ecoado");
        let (status, _) = get(&app, &uri, false).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    let (status, body) = get(&app, &format!("/trace/{}/wide", TRACE.to_uppercase()), true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json(&body)["error"], "invalid_trace_id");

    // Wide: exatamente um objeto, mesmo trace_id, fases como soma de durações.
    let (status, body) = get(&app, &wide_uri, true).await;
    assert_eq!(status, StatusCode::OK);
    let wide = json(&body);
    assert!(wide.is_object());
    assert_eq!(wide["trace_id"], TRACE);
    assert_eq!(wide["span_count"], 3);
    assert_eq!(wide["status"], "error");
    assert_eq!(wide["error"], "boom");
    assert_eq!(wide["duration_ms"], 500.0);
    assert_eq!(wide["phases_ms"]["hub"], 500.0);
    assert_eq!(wide["phases_ms"]["proxy"], 200.0);
    assert_eq!(wide["phases_ms"]["executor"], 100.0);
    assert_eq!(wide["attributes"]["topic"], "filho");
    assert_eq!(wide["spans"], format!("/trace/{TRACE}/spans"));
    assert!(!body.contains(TOKEN));
    assert_eq!(table_count(&pool, "wide_events").await, 0);

    drop(guard);
    match previous {
        Some(value) => std::env::set_var("NERVATURE_SPAN_DB", value),
        None => std::env::remove_var("NERVATURE_SPAN_DB"),
    }
}
