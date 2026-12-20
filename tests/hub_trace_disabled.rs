//! OTel desligado é inerte também para o `hub.ingest` de `POST /ingest`.
//!
//! Novo binário de teste = estado global default desligado; nenhuma chamada a
//! `configure(true)` aqui. Um `traceparent` válido não pode criar a tabela `spans`
//! nem gravar linha, e a resposta do ingest continua igual.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::routes::EventsConfig;

const ROTAS: &str = r#"{
  "producers": {
    "sonarr": {
      "selector": "/eventType",
      "routes": {"Download": ["media.imported"]},
      "fields": {"event": "/eventType", "title": "/series/title"}
    }
  },
  "default_topic": "not.classified"
}"#;
const PAYLOAD: &str = r#"{"eventType":"Download","series":{"id":42,"title":"Test Hub"}}"#;
const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(Some(Arc::new(
            serde_json::from_str::<EventsConfig>(ROTAS).expect("routes"),
        )))),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig::default(),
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

async fn spans_table_exists(pool: &SqlitePool) -> bool {
    let count: i64 = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='spans'",
    )
    .fetch_one(pool)
    .await
    .expect("sqlite_master");
    count > 0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_hub_ingest_with_traceparent_is_inert() {
    assert!(
        !nervature::otel::enabled(),
        "binário de teste nasce desligado"
    );
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = db::init(dir.path().join("disabled.db").to_str().unwrap())
        .await
        .expect("pool");
    db::create_topic(&pool, "media.imported", None)
        .await
        .expect("topic");
    db::create_topic(&pool, "not.classified", None)
        .await
        .expect("topic default");
    let app = router(state(pool.clone()));

    // ANTES: sem tabela spans.
    assert!(
        !spans_table_exists(&pool).await,
        "ANTES já tinha tabela spans"
    );

    // DURANTE: POST /ingest com traceparent W3C válido e desligado.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/ingest")
                .header("content-type", "application/json")
                .header("traceparent", TRACEPARENT)
                .body(Body::from(PAYLOAD))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::ACCEPTED);

    // DEPOIS: nada de tabela/linha; leitura segue estado desligado.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert!(
        !spans_table_exists(&pool).await,
        "desligado criou a tabela spans"
    );
}
