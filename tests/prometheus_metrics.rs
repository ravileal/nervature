use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::Router;
use sqlx::SqlitePool;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::models::NewSubscriberRequest;

const BASELINE_JSON: &str = concat!(
    r#"{"attempts_total":0,"deliveries":{"pending":1},"events_total":1,"#,
    r#""proxied":{"http://example.invalid:8080":1},"proxied_total":1,"#,
    r#""subscribers":1,"topics":1}"#
);

const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

fn app_state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: std::sync::Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: std::sync::Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        mdns: std::sync::Arc::new(std::sync::RwLock::new(None)),
        mdns_config: std::sync::Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: std::sync::Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: std::sync::Arc::new(tokio::sync::Mutex::new(())),
    }
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

async fn seed(pool: &SqlitePool) {
    let topic = db::create_topic(pool, "orders", None)
        .await
        .expect("criando topic");
    let sub = NewSubscriberRequest {
        name: "consumidor".to_string(),
        url: Some("http://127.0.0.1:9/".to_string()),
        secret: None,
        max_attempts: None,
        backoff_ms: None,
        kind: "webhook".to_string(),
        command: None,
        timeout_ms: None,
        output_kind: None,
        output_topic: None,
        outputs: None,
        docker: None,
        env: Vec::new(),
        data_dir: None,
    };
    db::create_subscriber(pool, topic.id, &sub)
        .await
        .expect("criando subscriber");
    let event = db::inserir_event(pool, topic.id, "{}", None, None)
        .await
        .expect("inserindo event");
    db::create_deliveries_para_event(pool, event.id, topic.id)
        .await
        .expect("criando deliveries");
    sqlx::query(
        "INSERT INTO proxied_requests (source, destination, method, path, created_at) \
         VALUES ('svc', 'http://example.invalid:8080', 'GET', '/x', '2026-01-01T00:00:00Z')",
    )
    .execute(pool)
    .await
    .expect("inserindo proxied");
}

async fn get(app: &Router, uri: &str) -> (StatusCode, HeaderMap, String) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        headers,
        String::from_utf8(bytes.to_vec()).expect("utf8"),
    )
}

#[tokio::test]
async fn metrics_json_permanece_byte_identico_ao_baseline() {
    let (pool, _dir) = pool_temporario().await;
    seed(&pool).await;
    let app = router(app_state(pool));
    let (status, _, body) = get(&app, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, BASELINE_JSON, "/metrics JSON mudou");
}

#[tokio::test]
async fn prometheus_returns_200_text_content_type_and_matching_values() {
    let (pool, _dir) = pool_temporario().await;
    seed(&pool).await;
    let app = router(app_state(pool));

    let (json_status, _, json_body) = get(&app, "/metrics").await;
    assert_eq!(json_status, StatusCode::OK);
    let json: serde_json::Value = serde_json::from_str(&json_body).expect("json valido");

    let (status, headers, body) = get(&app, "/metrics/prometheus").await;
    assert_eq!(status, StatusCode::OK, "corpo: {body:?}");
    assert_eq!(
        headers.get(axum::http::header::CONTENT_TYPE).unwrap(),
        CONTENT_TYPE
    );

    for key in [
        "events_total",
        "attempts_total",
        "topics",
        "subscribers",
        "proxied_total",
    ] {
        let line = format!("nervature_{key} {}", json[key].as_i64().expect("inteiro"));
        assert!(
            body.lines().any(|l| l == line),
            "faltou {line:?} em {body:?}"
        );
    }
    assert!(
        body.lines()
            .any(|l| l == "nervature_deliveries_total{status=\"pending\"} 1"),
        "delivery por status ausente em {body:?}"
    );
    assert!(
        !body.contains("destino="),
        "label de alta cardinalidade: {body:?}"
    );
    assert!(
        !body.contains("example.invalid"),
        "destino arbitrário vazou: {body:?}"
    );
    assert!(body.contains("# TYPE nervature_events_total counter"));
}

#[tokio::test]
async fn prometheus_db_falho_devolve_500_sem_panic() {
    // Pool sem schema: qualquer query de coletar_metrics falha. Um panic no handler
    // derrubaria o oneshot e o teste, então chegar aqui com 500 é a prova negativa.
    let pool = SqlitePool::connect("sqlite::memory:")
        .await
        .expect("pool sqlite vazio");
    let app = router(app_state(pool));
    let (status, _, body) = get(&app, "/metrics/prometheus").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "corpo: {body:?}");
    assert!(body.contains("error"), "erro estruturado ausente: {body:?}");
}

#[tokio::test]
async fn prometheus_eh_deterministico_entre_requisicoes() {
    let (pool, _dir) = pool_temporario().await;
    seed(&pool).await;
    let app = router(app_state(pool));
    let (_, _, first) = get(&app, "/metrics/prometheus").await;
    assert!(
        first.contains("nervature_events_total"),
        "teste vacuo: {first:?}"
    );
    let (_, _, second) = get(&app, "/metrics/prometheus").await;
    assert_eq!(first, second);
}
