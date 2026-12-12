//! T2 — span proprio do hub na leg `POST /ingest` (opcao ii do complete-tracing).
//!
//! Com `traceparent` W3C valido o hub grava um `hub.ingest` (service
//! `nervature-hub`, original_dst `172.23.0.2:8095`); sem header ou header invalido
//! nada e' gravado e a resposta do ingest nao muda (202).

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::routes::EventsConfig;
use nervature::spanstore::SpanStore;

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

const PAYLOAD: &str = r#"{
  "eventType": "Download",
  "series": {"id": 42, "title": "Test Hub"}
}"#;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT: &str = "00f067aa0ba902b7";
const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Some(Arc::new(
            serde_json::from_str::<EventsConfig>(ROTAS).expect("routes"),
        )),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        mdns: None,
        mdns_config: Default::default(),
        pipeline_worker: None,
        nginx: None,
    }
}

async fn post_ingest(app: &axum::Router, traceparent: Option<&str>) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/ingest")
        .header("content-type", "application/json");
    if let Some(value) = traceparent {
        builder = builder.header("traceparent", value);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(PAYLOAD)).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

async fn count_spans(pool: &SqlitePool) -> i64 {
    let existe: i64 = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='spans'",
    )
    .fetch_one(pool)
    .await
    .expect("sqlite_master");
    if existe == 0 {
        return 0;
    }
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM spans")
        .fetch_one(pool)
        .await
        .expect("count spans")
}

async fn wait_hub_span(store: &SpanStore) -> Vec<nervature::spanstore::SpanRow> {
    for _ in 0..100 {
        let rows = store.by_trace_id(TRACE).await.expect("by trace");
        if !rows.is_empty() {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Vec::new()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingest_com_traceparent_grava_span_do_hub_e_resposta_nao_muda() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = db::init(dir.path().join("hub_ingest.db").to_str().unwrap())
        .await
        .expect("pool");
    db::create_topic(&pool, "media.imported", None)
        .await
        .expect("topic");
    db::create_topic(&pool, "not.classified", None)
        .await
        .expect("topic default");
    let app = router(state(pool.clone()));

    // ANTES: um ingest sem traceparent responde 202 e nao grava span.
    let before = count_spans(&pool).await;
    let (status, body) = post_ingest(&app, None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(body.is_object(), "resposta do ingest inesperada: {body}");
    assert_eq!(count_spans(&pool).await, before, "sem header gravou span");

    // Header invalido: mesma resposta e nenhum span.
    let (status, _) = post_ingest(&app, Some("not-a-traceparent")).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(
        count_spans(&pool).await,
        before,
        "header invalido gravou span"
    );

    // DURANTE/DEPOIS: header valido grava o span do hub com a leg .2:8095.
    let (status, body) = post_ingest(&app, Some(TRACEPARENT)).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(body.is_object(), "resposta do ingest mudou: {body}");
    let rows = wait_hub_span(&SpanStore::new(pool.clone())).await;
    assert_eq!(rows.len(), 1, "esperado 1 span do hub, veio {}", rows.len());
    let row = &rows[0];
    assert_eq!(row.service, "nervature-hub");
    assert_eq!(row.name, "hub.ingest");
    assert_eq!(row.parent_span_id.as_deref(), Some(PARENT));
    assert_eq!(row.trace_id, TRACE);
    let attrs: Value = serde_json::from_str(&row.attributes_json).expect("attrs");
    assert_eq!(attrs["original_dst"], "172.23.0.2:8095");
    assert_eq!(attrs["http.method"], "POST");
    assert_eq!(attrs["http.route"], "/ingest");
    assert_eq!(attrs["http.status_code"], 202);
    assert_eq!(
        count_spans(&pool).await,
        before + 1,
        "quantidade final de spans"
    );
    assert!(!row.attributes_json.contains("token"), "atributo vazou token");
    assert_eq!(json!({"count": rows.len()})["count"], 1);
}
