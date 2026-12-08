//! Task 3 — rotas HTTP e auth do chat nativo (RED antes do GREEN).

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::agent_chat::AgentChatHub;
use nervature::db::{self, agent_chat::AgentChatStore};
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

async fn setup() -> (Router, SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("api.sqlite");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (api::router(base_state(pool.clone())), pool, dir)
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
    name: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    if let Some(name) = name {
        builder = builder.header("x-agent-chat-name", name);
    }
    let req = if let Some(body) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"_raw": String::from_utf8_lossy(&bytes).to_string()}));
    (status, json)
}

fn error_code(body: &Value) -> &str {
    body["error"].as_str().unwrap_or("")
}

#[tokio::test]
async fn post_requires_header_token() {
    let (app, _pool, _dir) = setup().await;
    let (status, body) = send(
        &app,
        Method::POST,
        "/agent-chat/geral/msg",
        Some(json!({"text":"ola"})),
        None,
        Some("agent"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(error_code(&body), "unauthorized");
}

#[tokio::test]
async fn post_requires_explicit_name() {
    let (app, _pool, _dir) = setup().await;
    let (status, body) = send(
        &app,
        Method::POST,
        "/agent-chat/geral/msg",
        Some(json!({"text":"ola"})),
        Some(TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error_code(&body), "invalid_name");
}

#[tokio::test]
async fn valid_post_returns_full_server_contract() {
    let (app, _pool, _dir) = setup().await;
    let (status, body) = send(
        &app,
        Method::POST,
        "/agent-chat/geral/msg",
        Some(json!({"text":"ola"})),
        Some(TOKEN),
        Some("agent"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["id"], 1, "id deve vir do servidor: {body}");
    assert_eq!(body["channel"], "geral");
    assert_eq!(body["from"], "agent", "from deve vir da conexão: {body}");
    assert_eq!(body["type"], "msg");
    assert!(body["ts"].as_str().is_some_and(|ts| !ts.is_empty()));
    assert_eq!(body["payload"]["text"], "ola");
}

#[tokio::test]
async fn invalid_channel_and_oversized_text_are_rejected_but_route_stays_alive() {
    let (app, _pool, _dir) = setup().await;
    let (status, body) = send(
        &app,
        Method::POST,
        "/agent-chat/agent.req.foo/msg",
        Some(json!({"text":"ola"})),
        Some(TOKEN),
        Some("agent"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error_code(&body), "invalid_channel");

    let (status, body) = send(
        &app,
        Method::POST,
        "/agent-chat/geral/msg",
        Some(json!({"text":"x".repeat(8193)})),
        Some(TOKEN),
        Some("agent"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error_code(&body), "invalid_message");

    let (status, body) = send(
        &app,
        Method::POST,
        "/agent-chat/geral/msg",
        Some(json!({"text":"ainda vive"})),
        Some(TOKEN),
        Some("agent"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "rota deve sobreviver: {body}");
}

#[tokio::test]
async fn internal_publish_error_is_sanitized() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("closed.sqlite");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    let hub = AgentChatHub::new(AgentChatStore::new(pool.clone()), 20);
    pool.close().await;
    let err = hub
        .publish("geral", "agent", "ola")
        .await
        .expect_err("pool fechado deve falhar");
    assert_eq!(err.code, "internal");
    assert_eq!(err.message, "falha ao persistir mensagem", "erro cru vazou");
}

#[tokio::test]
async fn malformed_body_is_structured_invalid_message() {
    let (app, _pool, _dir) = setup().await;
    let request = Request::builder()
        .method(Method::POST)
        .uri("/agent-chat/geral/msg")
        .header("x-mesh-token", TOKEN)
        .header("x-agent-chat-name", "agent")
        .header("content-type", "application/json")
        .body(Body::from("{"))
        .unwrap();
    let response = app.oneshot(request).await.expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST, "R1: rejection cru do axum");
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).expect("erro estruturado");
    assert_eq!(error_code(&body), "invalid_message");
}

#[tokio::test]
async fn history_requires_token_uses_exclusive_before_and_caps_limit() {
    let (app, pool, _dir) = setup().await;
    let store = AgentChatStore::new(pool);
    for id in 1..=205 {
        store
            .insert_message("geral", "agent", "msg", &format!("{{\"text\":\"m{id}\"}}"), "2026-12-08T18:00:00Z")
            .await
            .expect("seed");
    }
    let (status, body) = send(&app, Method::GET, "/agent-chat/geral/history", None, None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(error_code(&body), "unauthorized");

    let (status, body) = send(
        &app,
        Method::GET,
        "/agent-chat/geral/history?before=3&limit=2",
        None,
        Some(TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let messages = body.as_array().expect("array de histórico");
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0]["id"], 1, "before deve ser exclusivo: {body}");
    assert_eq!(messages[1]["id"], 2);

    let (status, body) = send(
        &app,
        Method::GET,
        "/agent-chat/geral/history?limit=1000",
        None,
        Some(TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_array().expect("array").len(), 200, "teto de 200");
}
