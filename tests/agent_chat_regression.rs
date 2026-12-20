//! Task 3 — regressão: /stream, /topics, pipelines intactos e nenhuma rota HTTP/SSE de agent-chat.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use futures_util::StreamExt;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::fila::FilaAviso;
use nervature::mesh;
use nervature::stream::StreamHub;

fn app(pool: SqlitePool) -> Router {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    api::router(AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: StreamHub::new(),
        executor: None,
        mesh: mesh::MeshConfig::default(),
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
    })
}

async fn pool() -> (tempfile::TempDir, SqlitePool) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("regression.db");
    (dir, db::init(path.to_str().unwrap()).await.expect("db"))
}

async fn body_bytes(response: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    }
}

async fn collect_chunks<S>(stream: &mut S, n: usize) -> String
where
    S: futures_util::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Unpin,
{
    let mut out = Vec::new();
    for _ in 0..n {
        match tokio::time::timeout(Duration::from_secs(3), stream.next()).await {
            Ok(Some(Ok(chunk))) => out.extend_from_slice(&chunk),
            _ => break,
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

#[tokio::test]
async fn stream_keeps_the_flat_envelope_contract() {
    let (_dir, pool) = pool().await;
    let app = app(pool);
    let listener = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/stream?topic=regress")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("sse response");
    assert_eq!(listener.status(), StatusCode::OK);
    let mut events = listener.into_body().into_data_stream();
    let _ready = collect_chunks(&mut events, 2).await;

    let published = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/stream/regress")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({"msg":"ola"})).unwrap(),
                ))
                .expect("request"),
        )
        .await
        .expect("publish response");
    assert!(matches!(
        published.status(),
        StatusCode::OK | StatusCode::ACCEPTED
    ));
    let body = body_bytes(published).await;
    assert_eq!(body["published"], 1);

    let received = collect_chunks(&mut events, 6).await;
    assert!(
        received.contains("\"payload\""),
        "envelope ausente: {received}"
    );
    assert!(received.contains("ola"), "evento ausente: {received}");
}

#[tokio::test]
async fn topics_and_pipelines_are_unchanged() {
    let (_dir, pool) = pool().await;
    let app = app(pool);

    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/topics")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"name":"regress-topic","description":"regressão"}"#,
                ))
                .expect("request"),
        )
        .await
        .expect("response");
    assert!(matches!(
        created.status(),
        StatusCode::OK | StatusCode::CREATED | StatusCode::CONFLICT
    ));

    let listed = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/topics")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(listed.status(), StatusCode::OK);
    let topics = body_bytes(listed).await;
    let topics = topics.as_array().expect("array de topics");
    assert!(topics.iter().any(|topic| topic["name"] == "regress-topic"));

    let pipelines = app
        .oneshot(
            Request::builder()
                .uri("/pipelines")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(pipelines.status(), StatusCode::OK);
    assert!(body_bytes(pipelines).await.is_array());
}

#[tokio::test]
async fn agent_chat_http_and_sse_routes_do_not_exist() {
    let (_dir, pool) = pool().await;
    let app = app(pool);
    for (method, uri) in [
        (Method::POST, "/agent-chat/geral/msg"),
        (Method::GET, "/agent-chat/geral/history"),
        (Method::GET, "/agent-chat/geral/stream"),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method.clone())
                    .uri(uri)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert!(
            matches!(
                response.status(),
                StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
            ),
            "{method} {uri} existe: {}",
            response.status()
        );
    }
}
