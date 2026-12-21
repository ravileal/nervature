//! WS-only (spec v4): rotas HTTP/SSE removidas e contrato de seis chaves no WS.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::Value;
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::api_agent_chat::set_lag_delay_for_tests;
use nervature::cache::SubscriberCache;
use nervature::db::{self, agent_chat::AgentChatStore};
use nervature::mesh;

const TOKEN: &str = "secret";
const KEYS: [&str; 6] = ["id", "channel", "from", "ts", "type", "payload"];

fn base_state(pool: SqlitePool) -> AppState {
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
            token: Some(TOKEN.into()),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

async fn setup_with_pool() -> (Router, tempfile::TempDir, SqlitePool) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("ws-only.sqlite");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (api::router(base_state(pool.clone())), dir, pool)
}

async fn setup() -> (Router, tempfile::TempDir) {
    let (app, dir, _pool) = setup_with_pool().await;
    (app, dir)
}

fn assert_contract(value: &Value, label: &str) {
    for key in KEYS {
        assert!(value.get(key).is_some(), "{label} fora do contrato ({key}): {value}");
    }
}

fn assert_exact_contract(value: &Value, label: &str) {
    let object = value.as_object().expect("objeto de contrato");
    assert_eq!(object.len(), KEYS.len(), "{label} com chaves extras: {value}");
    assert_contract(value, label);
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
    if length == 126 {
        let mut ext = [0u8; 2];
        stream.read_exact(&mut ext).await.expect("len estendido");
        length = u16::from_be_bytes(ext) as u64;
    } else if length == 127 {
        let mut ext = [0u8; 8];
        stream.read_exact(&mut ext).await.expect("len estendido");
        length = u64::from_be_bytes(ext);
    }
    let mut payload = vec![0u8; length as usize];
    stream.read_exact(&mut payload).await.expect("payload lido");
    (header[0] & 0x0f, String::from_utf8_lossy(&payload).to_string())
}

async fn send_ws_text(stream: &mut TcpStream, text: &str) {
    let payload = text.as_bytes();
    let mask = [1u8, 2u8, 3u8, 4u8];
    let mut frame = vec![0x81u8];
    if payload.len() < 126 {
        frame.push(0x80 | payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(0x80 | 127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    frame.extend_from_slice(&mask);
    frame.extend(payload.iter().enumerate().map(|(i, byte)| byte ^ mask[i % 4]));
    stream.write_all(&frame).await.expect("texto enviado");
}

async fn connect_ws_on(app: &Router, channel: &str) -> TcpStream {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server_app = app.clone();
    tokio::spawn(async move {
        axum::serve(listener, server_app).await.expect("serve");
    });
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let request = format!(
        "GET /agent-chat/{channel}/ws?name=agent&limit=50 HTTP/1.1\r\n\
         Host: {addr}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         x-mesh-token: {TOKEN}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.expect("upgrade");
    let handshake = read_upgrade_response(&mut stream).await;
    assert!(handshake.starts_with("HTTP/1.1 101"), "handshake: {handshake}");
    stream
}

async fn connect_ws(app: &Router) -> TcpStream {
    connect_ws_on(app, "geral").await
}

#[tokio::test]
async fn http_and_sse_routes_are_gone() {
    let (app, _dir) = setup().await;
    for (method, uri, with_body) in [
        (Method::GET, "/agent-chat/geral/stream?name=agent", false),
        (Method::GET, "/agent-chat/geral/history", false),
        (Method::POST, "/agent-chat/geral/msg", true),
    ] {
        let mut builder = Request::builder()
            .method(method.clone())
            .uri(uri)
            .header("x-mesh-token", TOKEN)
            .header("x-agent-chat-name", "agent");
        if with_body {
            builder = builder.header("content-type", "application/json");
        }
        let body = if with_body {
            Body::from(r#"{"text":"ola"}"#)
        } else {
            Body::empty()
        };
        let response = app.clone().oneshot(builder.body(body).unwrap()).await.expect("response");
        assert!(
            matches!(response.status(), StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED),
            "{method} {uri} ainda existe: {}",
            response.status()
        );
    }
}

#[tokio::test]
async fn ws_rejects_token_in_query_including_encoded_form() {
    let (app, _dir) = setup().await;
    for query in ["name=agent&token=secret", "name=agent&%74oken=secret"] {
        let request = Request::builder()
            .method(Method::GET)
            .uri(format!("/agent-chat/geral/ws?{query}"))
            .header("x-mesh-token", TOKEN)
            .header("connection", "upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.expect("ws response");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "query: {query}");
    }
}

#[tokio::test]
async fn ws_upgrade_delivers_contract_broadcast_and_pong() {
    let (app, _dir, pool) = setup_with_pool().await;
    let store = AgentChatStore::new(pool);
    store
        .insert_message("geral", "seed", "msg", r#"{"text":"seed"}"#, "2026-12-08T18:00:00Z")
        .await
        .expect("seed history");
    let mut stream = connect_ws(&app).await;

    let (_, hello_text) = read_ws_frame(&mut stream).await;
    let hello: Value = serde_json::from_str(&hello_text).expect("hello JSON");
    assert_contract(&hello, "hello");
    assert_eq!(hello["type"], "hello");
    assert!(hello["payload"].get("last_id").is_some(), "last_id dentro de payload");

    let (_, history_text) = read_ws_frame(&mut stream).await;
    let history: Value = serde_json::from_str(&history_text).expect("history JSON");
    let rows = history.as_array().expect("array");
    assert_eq!(rows.len(), 1, "history precisa ter a mensagem semeada: {history}");
    for row in rows {
        assert_exact_contract(row, "history");
    }

    // C2: segundo socket no MESMO canal; o broadcast precisa chegar aos dois.
    let mut peer = connect_ws(&app).await;
    let (_, peer_hello) = read_ws_frame(&mut peer).await;
    assert_contract(&serde_json::from_str::<Value>(&peer_hello).expect("peer hello"), "peer hello");
    let (_, peer_history) = read_ws_frame(&mut peer).await;
    assert!(serde_json::from_str::<Value>(&peer_history)
        .expect("peer history")
        .is_array());

    send_ws_text(&mut stream, r#"{"type": "ping"}"#).await;
    let (_, pong_text) = read_ws_frame(&mut stream).await;
    let pong: Value = serde_json::from_str(&pong_text).expect("pong JSON");
    assert_contract(&pong, "pong");
    assert_eq!(pong["type"], "pong", "ping com espaço gerou pong: {pong_text}");

    send_ws_text(&mut stream, r#"{"type": "msg", "text": "ola"}"#).await;
    let mut ids = Vec::new();
    for (label, receiver) in [("remetente", &mut stream), ("par", &mut peer)] {
        let (_, broadcast_text) = read_ws_frame(receiver).await;
        let broadcast: Value = serde_json::from_str(&broadcast_text).expect("broadcast JSON");
        assert_contract(&broadcast, label);
        assert_eq!(broadcast["type"], "msg", "{label}: {broadcast_text}");
        assert_eq!(broadcast["from"], "agent");
        assert!(broadcast["id"].as_i64().is_some_and(|id| id > 0));
        ids.push(broadcast["id"].as_i64().expect("id"));
    }
    assert_eq!(ids[0], ids[1], "remetente e par devem ver o mesmo id");
}

#[tokio::test]
async fn ws_db_failure_is_structured_error_message() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("failure.sqlite");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    let app = api::router(base_state(pool.clone()));
    let mut stream = connect_ws(&app).await;
    let (_, hello_text) = read_ws_frame(&mut stream).await;
    assert_contract(&serde_json::from_str::<Value>(&hello_text).expect("hello"), "hello");
    let (_, _history_text) = read_ws_frame(&mut stream).await;

    // DB sem a tabela -> publish falha e o WS deve devolver `error` estruturado.
    sqlx::query("DROP TABLE agent_chat_messages")
        .execute(&pool)
        .await
        .expect("drop table");
    send_ws_text(&mut stream, r#"{"type":"msg","text":"ola"}"#).await;
    let (_, text) = read_ws_frame(&mut stream).await;
    let value: Value = serde_json::from_str(&text).expect("error JSON");
    assert_contract(&value, "error");
    assert_eq!(value["type"], "error");
    assert!(!text.to_ascii_lowercase().contains("sqlite"), "detalhe cru: {text}");
}

#[tokio::test]
async fn lagged_subscriber_gets_structured_error_message() {
    let (app, _dir) = setup().await;
    // Atraso injetado só no canal `lagtest`: o loop consome o broadcast devagar
    // e o receiver do broadcast fica Lagged.
    set_lag_delay_for_tests(50);
    let mut stream = connect_ws_on(&app, "lagtest").await;
    let (_, hello_text) = read_ws_frame(&mut stream).await;
    assert_contract(&serde_json::from_str::<Value>(&hello_text).expect("hello"), "hello");
    let (_, _history_text) = read_ws_frame(&mut stream).await;

    for id in 0..300 {
        send_ws_text(&mut stream, &format!(r#"{{"type":"msg","text":"m{id}"}}"#)).await;
    }
    let mut found = false;
    for _ in 0..1000 {
        let result = tokio::time::timeout(Duration::from_secs(2), read_ws_frame(&mut stream)).await;
        let Ok((_, text)) = result else { break };
        let value: Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(_) => continue,
        };
        if value["type"].as_str() == Some("error") {
            assert_exact_contract(&value, "Lagged error");
            assert_eq!(
                value["payload"]["error"], "limit_exceeded",
                "erro de publish não pode satisfazer o teste"
            );
            found = true;
            break;
        }
    }
    set_lag_delay_for_tests(0);
    assert!(found, "Lagged não gerou type:error estruturado");
}
