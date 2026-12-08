//! Task 4 — SSE fallback e WS opcional (RED antes do GREEN).

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use futures_util::StreamExt;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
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

#[tokio::test]
async fn ws_rejects_percent_encoded_token_in_query() {
    let (app, _dir) = setup().await;
    let request = Request::builder()
        .method(Method::GET)
        .uri("/agent-chat/geral/ws?name=agent&%74oken=secret")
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

async fn read_upgrade_response(stream: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut byte = [0u8; 1];
    while !bytes.ends_with(b"\r\n\r\n") {
        let read = tokio::time::timeout(Duration::from_secs(3), stream.read(&mut byte))
            .await
            .expect("handshake não travar")
            .expect("handshake lido");
        if read == 0 {
            break;
        }
        bytes.push(byte[0]);
    }
    String::from_utf8_lossy(&bytes).to_string()
}

async fn read_ws_frame(stream: &mut TcpStream) -> (u8, String) {
    let mut header = [0u8; 2];
    tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut header))
        .await
        .expect("frame não travar")
        .expect("frame lido");
    let mut length = (header[1] & 0x7f) as u64;
    let mut offset = 2;
    if length == 126 {
        let mut ext = [0u8; 2];
        stream.read_exact(&mut ext).await.expect("len estendido");
        length = u16::from_be_bytes(ext) as u64;
        offset = 4;
    } else if length == 127 {
        let mut ext = [0u8; 8];
        stream.read_exact(&mut ext).await.expect("len estendido");
        length = u64::from_be_bytes(ext);
        offset = 10;
    }
    let mut rest = vec![0u8; length as usize + offset - 2];
    stream.read_exact(&mut rest).await.expect("payload lido");
    (header[0] & 0x0f, String::from_utf8_lossy(&rest[offset - 2..]).to_string())
}

async fn send_ws_text(stream: &mut TcpStream, text: &str) {
    let payload = text.as_bytes();
    let mask = [1u8, 2u8, 3u8, 4u8];
    let mut frame = vec![0x81u8, 0x80 | payload.len() as u8];
    frame.extend_from_slice(&mask);
    frame.extend(payload.iter().enumerate().map(|(i, byte)| byte ^ mask[i % 4]));
    stream.write_all(&frame).await.expect("texto enviado");
}

#[tokio::test]
async fn real_ws_upgrade_delivers_contract_broadcast_and_pong() {
    let (app, _dir) = setup().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server_app = app.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, server_app).await.expect("serve");
    });

    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let request = format!(
        "GET /agent-chat/geral/ws?name=agent&limit=50 HTTP/1.1\r\n\
         Host: {addr}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         x-mesh-token: {TOKEN}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.expect("upgrade enviado");
    let handshake = read_upgrade_response(&mut stream).await;
    assert!(handshake.starts_with("HTTP/1.1 101"), "handshake: {handshake}");

    let (opcode, hello_text) = read_ws_frame(&mut stream).await;
    assert_eq!(opcode, 1);
    let hello: Value = serde_json::from_str(&hello_text).expect("hello JSON");
    for key in ["id", "channel", "from", "ts", "type", "payload"] {
        assert!(hello.get(key).is_some(), "hello fora do contrato ({key}): {hello}");
    }
    assert_eq!(hello["type"], "hello");
    let (_, history_text) = read_ws_frame(&mut stream).await;
    assert!(serde_json::from_str::<Value>(&history_text)
        .expect("history JSON")
        .is_array());

    send_ws_text(&mut stream, r#"{"type": "ping"}"#).await;
    let (_, pong_text) = read_ws_frame(&mut stream).await;
    let pong: Value = serde_json::from_str(&pong_text).expect("pong JSON");
    assert_eq!(pong["type"], "pong", "ping com espaço gerou pong: {pong_text}");

    let post = Request::builder()
        .method(Method::POST)
        .uri("/agent-chat/geral/msg")
        .header("x-mesh-token", TOKEN)
        .header("x-agent-chat-name", "agent")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&json!({"text":"ola"})).unwrap()))
        .unwrap();
    let published = app.oneshot(post).await.expect("post");
    assert_eq!(published.status(), StatusCode::OK);
    let (_, broadcast_text) = read_ws_frame(&mut stream).await;
    let broadcast: Value = serde_json::from_str(&broadcast_text).expect("broadcast JSON");
    assert_eq!(broadcast["type"], "msg", "broadcast: {broadcast_text}");
    assert_eq!(broadcast["from"], "agent");
    assert!(broadcast["id"].as_i64().is_some_and(|id| id > 0));
    server.abort();
}

#[tokio::test]
async fn sse_emits_error_event_when_subscriber_lags() {
    let (app, _dir) = setup().await;
    let request = Request::builder()
        .method(Method::GET)
        .uri("/agent-chat/geral/stream?name=agent")
        .header("x-mesh-token", TOKEN)
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.expect("sse response");
    let mut stream = response.into_body().into_data_stream();
    let _initial = collect_chunks(&mut stream, 4).await;
    for id in 0..300 {
        let post = Request::builder()
            .method(Method::POST)
            .uri("/agent-chat/geral/msg")
            .header("x-mesh-token", TOKEN)
            .header("x-agent-chat-name", "agent")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&json!({"text": format!("m{id}")})).unwrap(),
            ))
            .unwrap();
        let response = app.clone().oneshot(post).await.expect("post");
        assert_eq!(response.status(), StatusCode::OK);
    }
    let rest = collect_chunks(&mut stream, 40).await;
    assert!(rest.contains("event: error"), "Lagged não emitiu error: {rest}");
}
