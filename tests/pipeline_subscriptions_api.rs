//! Task 6 — pipeline event subscriptions API + chat/http delivery.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::{routing::post, Json, Router as AxumRouter};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::pipeline_delivery::PipelineDeliveryWorker;
use nervature::pipeline_events::PipelineEventHub;
use nervature::pipelines::{PipelineWorker, QueueOptions};
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_tungstenite::connect_async;
use tower::ServiceExt;

const TOKEN: &str = "test-token";

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-subs-api-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

fn ctx() -> Arc<DeliveryContext> {
    Arc::new(DeliveryContext {
        http: reqwest::Client::new(),
        executor: Executor::Local,
        config: ExecutorConfig {
            socket: String::new(),
            image: String::new(),
            network: String::new(),
            timeout_ms: 10_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 10_000,
            limits: Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: StreamHub::new(),
        group: None,
    })
}

fn state(
    pool: SqlitePool,
    worker: Option<Arc<PipelineWorker>>,
    events: Arc<PipelineEventHub>,
) -> AppState {
    let (recarga, _rx) = watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: Utc::now(),
        stream: StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some(TOKEN.to_string()),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: worker,
        pipeline_events: events,
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

fn app(state: AppState) -> axum::Router {
    nervature::api::router(state)
}

async fn send(app: &axum::Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-mesh-token", TOKEN);
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app.clone().oneshot(builder.body(body).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(json!({"_raw": String::from_utf8_lossy(&bytes).to_string()}));
    (status, json)
}

async fn send_no_auth(app: &axum::Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app.clone().oneshot(builder.body(body).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(json!({"_raw": String::from_utf8_lossy(&bytes).to_string()}));
    (status, json)
}

async fn seed(pool: &SqlitePool, config: Value) {
    let cfg: EventsConfig = serde_json::from_value(config).expect("config parses");
    provision::aplicar(pool, &cfg, false, false).await.expect("seed");
}

async fn wait_for_terminal(pool: &SqlitePool, run_id: i64) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status: String = sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
            .bind(run_id)
            .fetch_one(pool)
            .await
            .unwrap();
        if ["succeeded", "failed", "interrupted", "cancelled"].contains(&status.as_str()) {
            return status;
        }
        assert!(Instant::now() < deadline, "timeout waiting terminal for {run_id}, got {status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn subscription_crud_filters_idempotency_and_secret_omitted() {
    let pool = pool_test("crud").await;
    let events = Arc::new(PipelineEventHub::new(64));
    let st = state(pool.clone(), None, events);
    let app = app(st);

    // missing token on write (token configured in state.mesh.token) -> 401
    let (s, _) = send_no_auth(&app, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "channel_kind":"chat","channel":"ops-room","filters":{"pipeline":"p1"}
    }))).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);

    // create chat subscription
    let (s, body) = send(&app, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "name":"s1",
        "channel_kind":"chat",
        "channel":"ops-room",
        "filters":{"pipeline":"p1","types":["pipeline.finished"],"status":"succeeded"},
        "idempotency_key":"k1"
    }))).await;
    assert_eq!(s, StatusCode::CREATED, "{body}");
    let id = body["id"].as_i64().unwrap();
    assert_eq!(body["channel_kind"], "chat");
    assert_eq!(body["channel"], "ops-room");
    assert_eq!(body["filters"]["pipeline"], "p1");
    assert_eq!(body["enabled"], true);
    assert!(body.get("secret").is_none(), "secret must be omitted: {body}");
    assert!(body["created_at"].as_str().is_some());

    // idempotent repeat returns same subscription (200) without duplicate
    let (s2, body2) = send(&app, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "name":"changed",
        "channel_kind":"chat",
        "channel":"ops-room",
        "filters":{"pipeline":"p1"},
        "idempotency_key":"k1"
    }))).await;
    assert_eq!(s2, StatusCode::OK, "{body2}");
    assert_eq!(body2["id"], id);
    assert_eq!(body2["created_at"], body["created_at"]);

    // POST without key creates new
    let (s3, body3) = send(&app, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "channel_kind":"http",
        "channel":"https://example.test/hook",
        "filters":{}
    }))).await;
    assert_eq!(s3, StatusCode::CREATED, "{body3}");
    assert_ne!(body3["id"], id);

    // list (no secret)
    let (s4, list) = send(&app, Method::GET, "/pipeline-events/subscriptions", None).await;
    assert_eq!(s4, StatusCode::OK, "{list}");
    let arr = list["subscriptions"].as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert!(arr.iter().all(|s| s.get("secret").is_none()), "no secret in list: {list}");

    // delete 204 then 404
    let (sd, _) = send(&app, Method::DELETE, &format!("/pipeline-events/subscriptions/{id}"), None).await;
    assert_eq!(sd, StatusCode::NO_CONTENT);
    let (sd2, bodyd2) = send(&app, Method::DELETE, &format!("/pipeline-events/subscriptions/{id}"), None).await;
    assert_eq!(sd2, StatusCode::NOT_FOUND, "{bodyd2}");

    // delete requires token
    let other_id = body3["id"].as_i64().unwrap();
    let (sd3, _) = send_no_auth(&app, Method::DELETE, &format!("/pipeline-events/subscriptions/{other_id}"), None).await;
    assert_eq!(sd3, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn subscription_validation_rejects_bad_inputs() {
    let pool = pool_test("validate").await;
    let events = Arc::new(PipelineEventHub::new(64));
    let st = state(pool.clone(), None, events);
    let app = app(st);

    // bad channel kind
    let (s, _) = send(&app, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "channel_kind":"sms","channel":"x","filters":{}
    }))).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // bad chat channel
    let (s, _) = send(&app, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "channel_kind":"chat","channel":"Bad Space","filters":{}
    }))).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // bad http url
    let (s, _) = send(&app, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "channel_kind":"http","channel":"ftp://nope","filters":{}
    }))).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // unknown type
    let (s, _) = send(&app, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "channel_kind":"chat","channel":"ok-chan","filters":{"types":["not.a.real.type"]}
    }))).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
}

async fn serve(app: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (format!("http://{addr}"), handle)
}

async fn next_json(ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) -> Value {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("ws timeout")
            .expect("ws stream ended")
            .expect("ws msg");
        match msg {
            tokio_tungstenite::tungstenite::Message::Text(t) => {
                return serde_json::from_str(&t).expect("json");
            }
            tokio_tungstenite::tungstenite::Message::Ping(_) => continue,
            tokio_tungstenite::tungstenite::Message::Pong(_) => continue,
            other => panic!("unexpected ws msg: {other:?}"),
        }
    }
}

#[tokio::test]
async fn chat_subscription_receives_run_events_in_order_and_history_replay() {
    let pool = pool_test("chat-delivery").await;
    let dir = tempfile::tempdir().expect("tmp");
    let ok_cmd = script(dir.path(), "ok.sh", "echo ok");
    seed(
        &pool,
        json!({
            "version": 2,
            "pipelines": [
                {"slug":"p","name":"p","stages":[{"name":"build","command": ok_cmd}]},
                {"slug":"other","name":"other","stages":[{"name":"build","command": ok_cmd}]}
            ]
        }),
    )
    .await;

    let events = Arc::new(PipelineEventHub::new(64));
    let fila = FilaAviso::nova();
    let worker = Arc::new(PipelineWorker::spawn_with_options_and_hub(
        pool.clone(),
        ctx(),
        fila.clone(),
        1,
        QueueOptions::new(20, 30_000),
        events.clone(),
    ));
    let st = state(pool.clone(), Some(worker.clone()), events.clone());
    let app_router = app(st);
    let (base, server) = serve(app_router.clone()).await;

    // create chat subscription for pipeline p
    let (s, sub) = send(&app_router, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "name":"chat-sub",
        "channel_kind":"chat",
        "channel":"ops-room",
        "filters":{"pipeline":"p"}
    }))).await;
    assert_eq!(s, StatusCode::CREATED, "{sub}");

    // negative filter: subscription for other pipeline should not get p's events
    let (s, _sub_other) = send(&app_router, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "channel_kind":"chat",
        "channel":"other-room",
        "filters":{"pipeline":"other"}
    }))).await;
    assert_eq!(s, StatusCode::CREATED);

    // connect WS to ops-room (proto1 simple) to receive live messages
    let ws_url = format!("ws://{}/agent-chat/ops-room/ws?name=watcher", base.trim_start_matches("http://"));
    let mut req = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(ws_url).expect("req");
    req.headers_mut().insert("x-mesh-token", TOKEN.parse().unwrap());
    let (mut ws, _) = connect_async(req).await.expect("ws connect");

    // drain initial hello/history frames (proto1 sends hello + history snapshot)
    let mut initial = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_millis(200), next_json(&mut ws)).await {
            Ok(v) => initial.push(v),
            Err(_) => break,
        }
    }

    // trigger run
    let (s, b) = send(&app_router, Method::POST, "/pipelines/p/run", Some(json!({"input":{}}))).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{b}");
    let run_id = b["run_id"].as_i64().unwrap();
    assert_eq!(wait_for_terminal(&pool, run_id).await, "succeeded");

    // wait for deliveries to be drained (deterministic: no contending background worker)
    let chat_hub = nervature::api_agent_chat::hub_for_state_pool(&pool);
    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        nervature::pipeline_delivery::drain_pending(&pool, &chat_hub, &http).await.unwrap();
        let pending: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pipeline_event_deliveries d JOIN pipeline_event_subscriptions s ON s.id=d.subscription_id WHERE s.channel='ops-room' AND d.status='pending'"
        ).fetch_one(&pool).await.unwrap();
        let delivered_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pipeline_event_deliveries d JOIN pipeline_event_subscriptions s ON s.id=d.subscription_id WHERE s.channel='ops-room' AND d.status='delivered'"
        ).fetch_one(&pool).await.unwrap();
        if pending == 0 && delivered_count > 0 { break; }
        assert!(Instant::now() < deadline, "deliveries not drained, pending={pending} delivered={delivered_count}");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // collect WS messages that are chat msgs
    let mut received: Vec<Value> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(300), next_json(&mut ws)).await {
            Ok(v) => received.push(v),
            Err(_) => {
                // if we've seen finished, we can stop
                let has_finished = received.iter().any(|m| {
                    m["from"] == "nervature-events" && m["payload"]["text"].as_str().map(|t| t.contains("\"pipeline.finished\"")).unwrap_or(false)
                });
                if has_finished { break; }
            }
        }
    }

    let event_msgs: Vec<&Value> = received
        .iter()
        .filter(|m| m["from"] == "nervature-events" && m["type"] == "msg")
        .collect();
    assert!(!event_msgs.is_empty(), "no event messages received: {received:?}");

    // cursor/id monotonic
    let ids: Vec<i64> = event_msgs.iter().map(|m| m["id"].as_i64().unwrap()).collect();
    for w in ids.windows(2) {
        assert!(w[0] < w[1], "ids not monotonic: {ids:?}");
    }

    // payload JSON parseable containing events
    let mut parsed_events: Vec<Value> = Vec::new();
    for m in &event_msgs {
        let text = m["payload"]["text"].as_str().expect("text payload");
        let ev: Value = serde_json::from_str(text).expect("payload.text must be JSON event");
        assert!(ev["id"].is_i64(), "event must have id: {ev}");
        assert!(ev["type"].as_str().is_some(), "event must have type: {ev}");
        parsed_events.push(ev);
    }
    let types: Vec<&str> = parsed_events.iter().map(|e| e["type"].as_str().unwrap()).collect();
    assert!(types.contains(&"pipeline.queued"), "missing queued: {types:?}");
    assert!(types.contains(&"pipeline.started"), "missing started: {types:?}");
    assert!(types.contains(&"pipeline.finished"), "missing finished: {types:?}");
    // order: queued before started before finished
    let pos = |name: &str| types.iter().position(|t| *t == name).unwrap();
    assert!(pos("pipeline.queued") < pos("pipeline.started"));
    assert!(pos("pipeline.started") < pos("pipeline.finished"));

    // history/replay contains the sequence
    let store = nervature::db::agent_chat::AgentChatStore::new(pool.clone());
    let history = store.history("ops-room", None, 200).await.unwrap();
    let hist_events: Vec<Value> = history
        .iter()
        .filter(|m| m.from_name == "nervature-events")
        .map(|m| serde_json::from_str::<Value>(&m.payload).unwrap()["text"].clone())
        .map(|t| serde_json::from_str::<Value>(t.as_str().unwrap()).unwrap())
        .collect();
    let hist_types: Vec<&str> = hist_events.iter().map(|e| e["type"].as_str().unwrap()).collect();
    assert!(hist_types.contains(&"pipeline.queued"));
    assert!(hist_types.contains(&"pipeline.started"));
    assert!(hist_types.contains(&"pipeline.finished"));

    // negative: other-room (filtered to pipeline "other") got no deliveries for pipeline p
    let other_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pipeline_event_deliveries d JOIN pipeline_event_subscriptions s ON s.id=d.subscription_id WHERE s.channel='other-room' AND d.status='delivered'"
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(other_count, 0, "filter must exclude other pipeline");

    worker.shutdown().await;
    server.abort();
}

#[derive(Clone, Default)]
struct WebhookInbox {
    inner: Arc<Mutex<Vec<(String, String, Vec<u8>)>>>, // (event_id_header, signature_header, body)
    status: Arc<Mutex<StatusCode>>,
}

impl WebhookInbox {
    fn new(status: StatusCode) -> Self {
        Self { inner: Arc::new(Mutex::new(Vec::new())), status: Arc::new(Mutex::new(status)) }
    }
    fn set_status(&self, s: StatusCode) {
        *self.status.lock().unwrap() = s;
    }
    fn requests(&self) -> Vec<(String, String, Vec<u8>)> {
        self.inner.lock().unwrap().clone()
    }
}

async fn webhook_server(inbox: WebhookInbox) -> (String, tokio::task::JoinHandle<()>) {
    let app = AxumRouter::new().route(
        "/hook",
        post(move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
            let inbox = inbox.clone();
            async move {
                let event_id = headers
                    .get("x-nervature-event-id")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let sig = headers
                    .get("x-event-hub-signature")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                inbox.inner.lock().unwrap().push((event_id, sig, body.to_vec()));
                let status = *inbox.status.lock().unwrap();
                (status, "ok")
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (format!("http://{addr}/hook"), handle)
}

fn hmac_sha256_hex(secret: &str, body: &[u8]) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

#[tokio::test]
async fn http_subscription_delivers_signed_payload_retries_then_stops() {
    let pool = pool_test("http-retry").await;
    let events = Arc::new(PipelineEventHub::new(64));
    let delivery = PipelineDeliveryWorker::spawn_with_options(
        pool.clone(),
        events.clone(),
        nervature::api_agent_chat::hub_for_state_pool(&pool),
        reqwest::Client::new(),
        None,
        Duration::from_millis(20),
    );
    let st = state(pool.clone(), None, events.clone());
    let app_router = app(st);

    let inbox = WebhookInbox::new(StatusCode::INTERNAL_SERVER_ERROR);
    let (hook_url, server) = webhook_server(inbox.clone()).await;

    let (s, sub) = send(&app_router, Method::POST, "/pipeline-events/subscriptions", Some(json!({
        "name":"hook",
        "channel_kind":"http",
        "channel": hook_url,
        "filters":{"pipeline":"p1"},
        "secret":"topsecret"
    }))).await;
    assert_eq!(s, StatusCode::CREATED, "{sub}");
    let sub_id = sub["id"].as_i64().unwrap();
    assert!(sub.get("secret").is_none());

    // record a matching event
    let ev = db::pipeline_events::record_event(&pool, &db::now(), &nervature::pipeline_events::NewPipelineEvent {
        r#type: "pipeline.finished",
        run_id: Some(7),
        pipeline: Some("p1"),
        service: Some("svc"),
        stack: Some("stk"),
        environment: Some("prod"),
        commit: Some("abc"),
        stage: None,
        status: Some("succeeded"),
        error: None,
        code: None,
        blocked_on: None,
        payload: &json!({"type":"pipeline.finished","run_id":7,"pipeline":"p1","status":"succeeded"}).to_string(),
    }).await.unwrap();
    events.publish(ev.clone());
    delivery.notify();

    // wait for 3 attempts (500 responses)
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let count = inbox.requests().len();
        let status: String = sqlx::query_scalar(
            "SELECT status FROM pipeline_event_deliveries WHERE subscription_id=? AND event_id=?"
        ).bind(sub_id).bind(ev.id).fetch_one(&pool).await.unwrap();
        if status == "failed" && count >= 3 { break; }
        assert!(Instant::now() < deadline, "not failed yet count={count} status={status}");
        delivery.notify();
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let reqs = inbox.requests();
    assert_eq!(reqs.len(), 3, "must retry exactly 3 attempts total: {}", reqs.len());

    // check each request body and headers
    let expected_body = serde_json::to_vec(&ev).unwrap();
    for (event_id_h, sig_h, body) in &reqs {
        assert_eq!(event_id_h, &ev.id.to_string());
        let expected_sig = format!("sha256={}", hmac_sha256_hex("topsecret", body));
        assert_eq!(sig_h, &expected_sig, "signature must match body HMAC");
        // body is the event JSON
        let got: Value = serde_json::from_slice(body).unwrap();
        let expected: Value = serde_json::from_slice(&expected_body).unwrap();
        assert_eq!(got, expected);
    }
    // signature does NOT match a different secret
    let (_, sig_h, body) = &reqs[0];
    let wrong = format!("sha256={}", hmac_sha256_hex("wrongsecret", body));
    assert_ne!(sig_h, &wrong);

    // no more sends after failed (drain/restart simulation)
    delivery.drain_once().await.unwrap();
    delivery.drain_once().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(inbox.requests().len(), 3, "must not resend after failed");

    delivery.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn http_subscription_delivers_once_on_2xx_even_with_repeated_drains() {
    let pool = pool_test("http-once").await;
    let events = Arc::new(PipelineEventHub::new(64));
    let delivery = PipelineDeliveryWorker::spawn_with_options(
        pool.clone(),
        events.clone(),
        nervature::api_agent_chat::hub_for_state_pool(&pool),
        reqwest::Client::new(),
        None,
        Duration::from_millis(20),
    );
    let st = state(pool.clone(), None, events.clone());
    let _app_router = app(st);

    let inbox = WebhookInbox::new(StatusCode::OK);
    let (hook_url, server) = webhook_server(inbox.clone()).await;

    let (sub, _) = db::pipeline_events::create_subscription(
        &pool,
        &db::now(),
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "http".to_string(),
            channel: hook_url,
            filters: json!({"pipeline":"p1"}),
            secret: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();

    let ev = db::pipeline_events::record_event(&pool, &db::now(), &nervature::pipeline_events::NewPipelineEvent {
        r#type: "pipeline.finished",
        run_id: Some(9),
        pipeline: Some("p1"),
        service: None,
        stack: None,
        environment: None,
        commit: None,
        stage: None,
        status: Some("succeeded"),
        error: None,
        code: None,
        blocked_on: None,
        payload: &json!({"type":"pipeline.finished","run_id":9}).to_string(),
    }).await.unwrap();
    events.publish(ev.clone());
    delivery.notify();

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status: Option<String> = sqlx::query_scalar(
            "SELECT status FROM pipeline_event_deliveries WHERE subscription_id=? AND event_id=?"
        ).bind(sub.id).bind(ev.id).fetch_optional(&pool).await.unwrap();
        if status.as_deref() == Some("delivered") { break; }
        assert!(Instant::now() < deadline, "not delivered yet: {status:?}");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // repeated drains / restart simulation: no second POST
    delivery.drain_once().await.unwrap();
    delivery.drain_once().await.unwrap();
    // simulate "restart": new worker over same DB
    let delivery2 = PipelineDeliveryWorker::spawn_with_options(
        pool.clone(),
        events.clone(),
        nervature::api_agent_chat::hub_for_state_pool(&pool),
        reqwest::Client::new(),
        None,
        Duration::from_millis(20),
    );
    delivery2.drain_once().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(inbox.requests().len(), 1, "must deliver exactly once");
    let (event_id_h, sig_h, body) = &inbox.requests()[0];
    assert_eq!(event_id_h, &ev.id.to_string());
    assert!(sig_h.is_empty(), "no secret => no signature header: {sig_h}");
    let got: Value = serde_json::from_slice(body).unwrap();
    assert_eq!(got["id"], ev.id);

    delivery.shutdown().await;
    delivery2.shutdown().await;
    server.abort();
}
