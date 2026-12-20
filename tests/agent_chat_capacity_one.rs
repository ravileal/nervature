//! Finding 5: com `max_connections_per_channel=1`, a reconexão proto2 da
//! MESMA identidade precisa ser admitida antes do limite, enquanto um nome
//! distinto continua rejeitado com o canal cheio. Binário de teste próprio: a
//! config efetiva é um `OnceLock` por processo, lida do ambiente uma vez.

use axum::http::StatusCode;
use axum::Router;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh;

const TOKEN: &str = "secret";

fn base_state(pool: sqlx::SqlitePool) -> AppState {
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

async fn connect(app: &Router, query: &str) -> (TcpStream, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server_app = app.clone();
    tokio::spawn(async move {
        axum::serve(listener, server_app).await.expect("serve");
    });
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let request = format!(
        "GET /agent-chat/capacity/ws?{query} HTTP/1.1\r\n\
         Host: {addr}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         x-mesh-token: {TOKEN}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.expect("upgrade");
    let mut bytes = Vec::new();
    let mut byte = [0u8; 1];
    while !bytes.ends_with(b"\r\n\r\n") {
        let read = tokio::time::timeout(Duration::from_secs(3), stream.read(&mut byte))
            .await
            .expect("resposta não travar")
            .expect("resposta lida");
        if read == 0 {
            break;
        }
        bytes.push(byte[0]);
    }
    (stream, String::from_utf8_lossy(&bytes).to_string())
}

async fn read_json(stream: &mut TcpStream, label: &str) -> Value {
    let mut header = [0u8; 2];
    tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut header))
        .await
        .expect("frame não travar")
        .expect("frame lido");
    assert_eq!(header[0] & 0x0f, 1, "{label}: esperava frame de texto");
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
    serde_json::from_str(&String::from_utf8_lossy(&payload))
        .unwrap_or_else(|err| panic!("{label}: JSON inválido ({err})"))
}

async fn read_handshake(stream: &mut TcpStream, label: &str) -> Value {
    let hello = read_json(stream, &format!("{label} hello")).await;
    assert_eq!(hello["type"], "hello", "{label}: {hello}");
    loop {
        let frame = read_json(stream, label).await;
        if frame["type"] == "synced" {
            return frame;
        }
        assert_eq!(frame["type"], "msg", "{label}: replay inesperado: {frame}");
    }
}

#[tokio::test]
async fn same_identity_reconnects_with_max_one_connection() {
    std::env::set_var("NERVATURE_AGENT_CHAT_MAX_CONNECTIONS_PER_CHANNEL", "1");
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = db::init(dir.path().join("capacity.sqlite").to_str().expect("path"))
        .await
        .expect("init db");
    let app: Router = api::router(base_state(pool));

    let (mut first, response) = connect(&app, "name=agent&proto=2&since=0").await;
    assert!(response.starts_with("HTTP/1.1 101"), "primeira: {response}");
    let synced = read_handshake(&mut first, "primeira").await;
    assert_eq!(synced["payload"]["last_id"], 0);

    // Mesma identidade: admitida apesar do limite 1; a anterior recebe o kick.
    let (mut second, response) = connect(&app, "name=agent&proto=2&since=0").await;
    assert!(
        response.starts_with("HTTP/1.1 101"),
        "reconexão da mesma identidade barrada: {response}"
    );
    let error = read_json(&mut first, "kick da anterior").await;
    assert_eq!(error["type"], "error");
    assert_eq!(error["payload"]["error"], "duplicate_connection");
    let _ = read_handshake(&mut second, "segunda").await;

    // Nome distinto com a conexão nova ainda viva: continua limit_exceeded.
    let (_third, response) = connect(&app, "name=outro&proto=2&since=0").await;
    assert_eq!(
        response.split_whitespace().nth(1),
        Some(StatusCode::TOO_MANY_REQUESTS.as_str()),
        "canal cheio com nome distinto: {response}"
    );
}
