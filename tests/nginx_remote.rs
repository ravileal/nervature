//! Modo `remote-nerv` (Task 4): `/nginx/plan|apply` com `{peer}` e `GET /nginx/status?peer=`
//! repassam ao nerv dono do host.
//!
//! Regras: o peer é resolvido por nome lógico em `mesh_peers` (mesma fonte do `GET /mesh/peers`)
//! ou por `base_url` explícito; antes de repassar, o peer precisa responder
//! `/nginx/status` com `mode=host-docker` **e** `host_mode=true`; o token viaja só no header
//! `x-mesh-token`; rede fora -> `502`; nenhum caso inválido escreve no peer.

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh;

#[derive(Debug, Clone)]
struct Recorded {
    method: String,
    path: String,
    token: Option<String>,
    body: Value,
}

#[derive(Clone)]
struct PeerState {
    calls: Arc<tokio::sync::Mutex<Vec<Recorded>>>,
    status_code: StatusCode,
    status_body: Value,
    plan_status: StatusCode,
    plan_body: Value,
    apply_status: StatusCode,
    apply_body: Value,
}

impl PeerState {
    fn new(status_code: StatusCode, status_body: Value) -> Self {
        Self {
            calls: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            status_code,
            status_body,
            plan_status: StatusCode::OK,
            plan_body: json!({"changed": true, "diff": "[anime2]\n- old\n+ new"}),
            apply_status: StatusCode::OK,
            apply_body: json!({"applied": true, "hash": "abc123", "health": "unverified"}),
        }
    }

    async fn calls(&self) -> Vec<Recorded> {
        self.calls.lock().await.clone()
    }
}

fn record_body(body: Option<Json<Value>>) -> Value {
    body.map(|Json(value)| value).unwrap_or(Value::Null)
}

fn header_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-mesh-token")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

async fn peer_status(
    State(state): State<PeerState>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    state.calls.lock().await.push(Recorded {
        method: "GET".into(),
        path: "/nginx/status".into(),
        token: header_token(&headers),
        body: Value::Null,
    });
    (state.status_code, Json(state.status_body.clone()))
}

async fn peer_plan(
    State(state): State<PeerState>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> (StatusCode, Json<Value>) {
    state.calls.lock().await.push(Recorded {
        method: "POST".into(),
        path: "/nginx/plan".into(),
        token: header_token(&headers),
        body: record_body(body),
    });
    (state.plan_status, Json(state.plan_body.clone()))
}

async fn peer_apply(
    State(state): State<PeerState>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> (StatusCode, Json<Value>) {
    state.calls.lock().await.push(Recorded {
        method: "POST".into(),
        path: "/nginx/apply".into(),
        token: header_token(&headers),
        body: record_body(body),
    });
    (state.apply_status, Json(state.apply_body.clone()))
}

/// Sobe um nerv falso e devolve `(base_url, estado)`.
async fn fake_peer(peer: PeerState) -> (String, PeerState) {
    let app = Router::new()
        .route("/nginx/status", get(peer_status))
        .route("/nginx/plan", post(peer_plan))
        .route("/nginx/apply", post(peer_apply))
        .with_state(peer.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake peer");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve fake peer");
    });
    (format!("http://{addr}"), peer)
}

fn host_docker_status() -> Value {
    json!({
        "mode": "host-docker",
        "host_mode": true,
        "instances": [{"name": "anime2", "hash": "h", "health": null}],
        "last_apply": null,
    })
}

fn state_with_peer(pool: SqlitePool, peer_name: &str, base_url: &str) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        mesh: mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        // Sem plugin local: o proxy remoto não depende do runtime local.
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

async fn pool_com_peer(peer_name: &str, base_url: &str) -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("remote.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    db::mesh::upsert_peer(
        &pool,
        &db::mesh::UpsertPeerInput {
            node_id: "node-anime2".into(),
            name: peer_name.into(),
            namespace: "anime2".into(),
            base_url: base_url.into(),
            public_key: String::new(),
            app_version: String::new(),
            schema_version: 1,
        },
    )
    .await
    .expect("peer row");
    (pool, dir)
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn unknown_peer_name_is_rejected_without_calling_the_peer() {
    let (pool, _dir) = pool_com_peer("anime2", "http://127.0.0.1:1").await;
    let app = api::router(state_with_peer(pool, "anime2", "http://127.0.0.1:1"));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/plan",
        Some(json!({"peer": "ghost"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert!(body["error"].as_str().is_some());
}

#[tokio::test]
async fn invalid_peer_is_rejected() {
    let (pool, _dir) = pool_com_peer("anime2", "http://127.0.0.1:1").await;
    let app = api::router(state_with_peer(pool, "anime2", "http://127.0.0.1:1"));

    for peer in ["http://", "bad name", "UPPER", ""] {
        let (status, body) = send(
            &app,
            Method::POST,
            "/nginx/apply",
            Some(json!({"peer": peer})),
            Some("secret"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "peer {peer:?}: {body}");
    }
}

#[tokio::test]
async fn peer_without_the_plugin_is_rejected_before_writing() {
    let (base, peer) = fake_peer(PeerState::new(
        StatusCode::NOT_FOUND,
        json!({"error": "not found"}),
    ))
    .await;
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({"peer": "anime2"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    let calls = peer.calls().await;
    assert_eq!(calls.len(), 1, "only the capability probe: {calls:?}");
    assert_eq!(calls[0].path, "/nginx/status");
}

#[tokio::test]
async fn peer_in_container_mode_is_rejected_before_writing() {
    let status_body = json!({"mode": "container", "host_mode": false, "instances": []});
    let (base, peer) = fake_peer(PeerState::new(StatusCode::OK, status_body)).await;
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/plan",
        Some(json!({"peer": "anime2"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert!(
        peer.calls().await.iter().all(|c| c.path == "/nginx/status"),
        "no plan must be forwarded"
    );
}

#[tokio::test]
async fn peer_with_host_mode_off_is_rejected_before_writing() {
    let status_body = json!({"mode": "host-docker", "host_mode": false, "instances": []});
    let (base, peer) = fake_peer(PeerState::new(StatusCode::OK, status_body)).await;
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({"peer": "anime2"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(peer.calls().await.len(), 1, "capability probe only");
}

#[tokio::test]
async fn valid_peer_forwards_plan_with_header_and_clean_body() {
    let (base, peer) = fake_peer(PeerState::new(StatusCode::OK, host_docker_status())).await;
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/plan",
        Some(json!({"peer": "anime2"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["changed"], true);
    assert!(body["diff"].as_str().is_some());

    let calls = peer.calls().await;
    assert_eq!(calls.len(), 2, "probe + forward: {calls:?}");
    assert_eq!(calls[0].method, "GET");
    assert_eq!(calls[0].path, "/nginx/status");
    assert_eq!(calls[0].token.as_deref(), Some("secret"));
    assert_eq!(calls[1].method, "POST");
    assert_eq!(calls[1].path, "/nginx/plan");
    assert_eq!(calls[1].token.as_deref(), Some("secret"));
    assert_eq!(
        calls[1].body,
        json!({}),
        "the peer field must not be forwarded (would recurse)"
    );
}

#[tokio::test]
async fn valid_peer_forwards_apply_and_returns_its_contract() {
    let (base, peer) = fake_peer(PeerState::new(StatusCode::OK, host_docker_status())).await;
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({"peer": "anime2"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["applied"], true);
    assert_eq!(body["hash"], "abc123");
    let calls = peer.calls().await;
    assert_eq!(calls[1].path, "/nginx/apply");
    assert_eq!(calls[1].token.as_deref(), Some("secret"));
}

#[tokio::test]
async fn registered_base_url_is_accepted_as_explicit_peer() {
    // URL explícita só vale quando é o `base_url` de um peer registrado (o secret único não
    // vai para endereço arbitrário). O mesmo endereço, registrado, é aceito.
    let (base, peer) = fake_peer(PeerState::new(StatusCode::OK, host_docker_status())).await;
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/plan",
        Some(json!({"peer": base})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(peer.calls().await.len(), 2);
}

#[tokio::test]
async fn explicit_base_url_outside_the_mesh_is_rejected_without_sending_the_token() {
    let (base, peer) = fake_peer(PeerState::new(StatusCode::OK, host_docker_status())).await;
    // O peer registrado aponta para outro endereço: a URL avulsa não está na mesh.
    let (pool, _dir) = pool_com_peer("anime2", "http://127.0.0.1:1").await;
    let app = api::router(state_with_peer(pool, "anime2", "http://127.0.0.1:1"));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/plan",
        Some(json!({"peer": base})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert!(
        peer.calls().await.is_empty(),
        "token must not be sent to an unregistered URL"
    );
}

#[tokio::test]
async fn status_peer_proxies_the_remote_status() {
    let (base, peer) = fake_peer(PeerState::new(StatusCode::OK, host_docker_status())).await;
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    let (status, body) = send(
        &app,
        Method::GET,
        &format!("/nginx/status?peer={base}"),
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["mode"], "host-docker");
    assert_eq!(body["host_mode"], true);
    let calls = peer.calls().await;
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].token.as_deref(), Some("secret"));
}

#[tokio::test]
async fn unreachable_peer_is_bad_gateway() {
    // Reserva uma porta e solta: conexão recusada de forma determinística.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{addr}");
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({"peer": "anime2"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "body: {body}");
    assert!(body["error"].as_str().is_some());
}

#[tokio::test]
async fn peer_routes_still_require_the_local_token() {
    let (base, peer) = fake_peer(PeerState::new(StatusCode::OK, host_docker_status())).await;
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    // Token só na query não autentica, nem com peer válido.
    let (status, _) = send(
        &app,
        Method::GET,
        &format!("/nginx/status?peer={base}&token=secret"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(peer.calls().await.is_empty());
}

#[tokio::test]
async fn peer_error_status_is_passed_through() {
    // O peer respondeu 422 (nginx -t falhou): o contrato de erro do peer é preservado.
    let mut peer_state = PeerState::new(StatusCode::OK, host_docker_status());
    peer_state.apply_status = StatusCode::UNPROCESSABLE_ENTITY;
    peer_state.apply_body = json!({"error": "config test failed: nginx -t"});
    let (base, peer) = fake_peer(peer_state).await;
    let (pool, _dir) = pool_com_peer("anime2", &base).await;
    let app = api::router(state_with_peer(pool, "anime2", &base));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({"peer": "anime2"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
    assert_eq!(body["error"], "config test failed: nginx -t");
    assert_eq!(
        peer.calls().await.last().map(|c| c.path.as_str()),
        Some("/nginx/apply")
    );
}

#[tokio::test]
async fn unknown_path_is_not_proxied() {
    // Sanity do router: não existe proxy genérico para /nginx/* (só as 3 rotas).
    let (pool, _dir) = pool_com_peer("anime2", "http://127.0.0.1:1").await;
    let app = api::router(state_with_peer(pool, "anime2", "http://127.0.0.1:1"));
    let (status, _) = send(&app, Method::GET, "/nginx/other", None, Some("secret")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
