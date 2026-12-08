//! Task 4 — SSE fallback e WS opcional (RED antes do GREEN).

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
use nervature::mesh;

const TOKEN: &str = "secret";

fn base_state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: None,
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        mesh: mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some(TOKEN.into()),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
    }
}

async fn setup() -> (Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("transports.sqlite");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (api::router(base_state(pool)), dir)
}

async fn collect_chunks<S>(stream: &mut S, n: usize) -> String
where
    S: futures_util::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Unpin,
{
    let mut out = Vec::new();
    for _ in 0..n {
        match tokio::time::timeout(Duration::from_secs(3), stream.next()).await {
            Ok(Some(Ok(chunk))) => out.extend_from_slice(&chunk),
            Ok(Some(Err(_))) | Ok(None) | Err(_) => break,
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

#[tokio::test]
async fn sse_emits_named_events_with_the_same_contract() {
    let (app, _dir) = setup().await;
    let request = Request::builder()
        .method(Method::GET)
        .uri("/agent-chat/geral/stream?name=agent")
        .header("x-mesh-token", TOKEN)
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.expect("sse response");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(!response.headers()["content-type"]
        .to_str()
        .unwrap()
        .contains("json"));
    let mut stream = response.into_body().into_data_stream();
    let initial = collect_chunks(&mut stream, 4).await;
    assert!(initial.contains("event: ready"), "handshake: {initial}");
    assert!(initial.contains("event: hello"), "hello: {initial}");
    assert!(initial.contains("event: history"), "history: {initial}");
    assert!(!initial.contains(TOKEN), "token vazou no SSE: {initial}");

    let post = Request::builder()
        .method(Method::POST)
        .uri("/agent-chat/geral/msg")
        .header("x-mesh-token", TOKEN)
        .header("x-agent-chat-name", "agent")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&json!({"text":"ola"})).unwrap()))
        .unwrap();
    let published = app.oneshot(post).await.expect("post response");
    assert_eq!(published.status(), StatusCode::OK);
    let rest = collect_chunks(&mut stream, 6).await;
    assert!(rest.contains("event: msg"), "msg: {rest}");
    let value: Value = serde_json::from_str(
        rest.split("event: msg").nth(1).unwrap_or("{}")
            .lines().find(|line| line.starts_with("data: "))
            .unwrap_or("data: {}").trim_start_matches("data: "),
    )
    .unwrap_or(json!({}));
    assert_eq!(value["type"], "msg");
    assert_eq!(value["from"], "agent");
    assert!(value["id"].as_i64().is_some_and(|id| id > 0));
    assert!(!rest.contains(TOKEN), "token vazou no msg: {rest}");
}

#[tokio::test]
async fn ws_rejects_token_in_query() {
    let (app, _dir) = setup().await;
    let request = Request::builder()
        .method(Method::GET)
        .uri("/agent-chat/geral/ws?name=agent&token=secret")
        .header("x-mesh-token", TOKEN)
        .header("connection", "upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(request).await.expect("ws response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn ws_accepts_header_token_on_upgrade() {
    let (app, _dir) = setup().await;
    let request = Request::builder()
        .method(Method::GET)
        .uri("/agent-chat/geral/ws?name=agent&limit=50")
        .header("x-mesh-token", TOKEN)
        .header("connection", "upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(request).await.expect("ws response");
    // `oneshot` não injeta o extension de upgrade do hyper: 426 prova que o
    // extrator de auth aceitou o header e a requisição chegou ao upgrade.
    assert_eq!(response.status(), StatusCode::UPGRADE_REQUIRED);
}
