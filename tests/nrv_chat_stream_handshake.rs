//! Finding 6: classificação de exit do `nrv chat stream` no handshake. Close ou
//! silêncio ANTES do `synced` é falta de rede/handshake (4), não close limpo
//! (0) nem protocolo inválido (1). Servidor WS controlado, sem hub real.

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::routing::get;
use axum::Router;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::process::{Command, Output};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_nrv");
const TOKEN: &str = "handshake-token";

#[derive(Clone, Copy, Debug)]
enum Scenario {
    CloseBeforeHello,
    SilentBeforeHello,
    HelloThenClose,
    InvalidFirstFrame,
    FullHandshakeThenClose,
}

fn frame(kind: &str, id: i64, payload: Value) -> String {
    json!({
        "id": id,
        "channel": "fake",
        "from": "server",
        "ts": "2026-12-10T12:00:00Z",
        "type": kind,
        "payload": payload,
    })
    .to_string()
}

fn hello() -> String {
    frame(
        "hello",
        1,
        json!({"proto": 2, "last_id": 1, "since": 0, "oldest_id": 1, "truncated": false}),
    )
}

fn synced() -> String {
    frame("synced", 1, json!({"last_id": 1, "truncated": false}))
}

async fn serve_scenario(scenario: Scenario, socket: WebSocket) {
    let (mut sink, mut source) = socket.split();
    match scenario {
        Scenario::CloseBeforeHello => {
            let _ = sink.send(Message::Close(None)).await;
        }
        Scenario::SilentBeforeHello => {
            // Sem nenhum frame: o cliente precisa expirar o handshake.
            let _ = tokio::time::timeout(Duration::from_secs(30), source.next()).await;
        }
        Scenario::HelloThenClose => {
            let _ = sink.send(Message::Text(hello().into())).await;
            let _ = sink.send(Message::Close(None)).await;
        }
        Scenario::InvalidFirstFrame => {
            let _ = sink.send(Message::Text(synced().into())).await;
            let _ = tokio::time::timeout(Duration::from_secs(30), source.next()).await;
        }
        Scenario::FullHandshakeThenClose => {
            let _ = sink.send(Message::Text(hello().into())).await;
            let _ = sink.send(Message::Text(synced().into())).await;
            let _ = sink.send(Message::Close(None)).await;
        }
    }
}

/// Hub falso em porta efêmera: só o handshake de `chat stream` importa aqui.
async fn fake_hub(scenario: Scenario) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new().route(
        "/agent-chat/{channel}/ws",
        get(move |upgrade: WebSocketUpgrade| async move {
            upgrade.on_upgrade(move |socket| serve_scenario(scenario, socket))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind do hub falso");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve do hub falso");
    });
    (format!("http://{addr}"), handle)
}

/// `Command::output()` bloqueia: roda em `spawn_blocking` para o servidor
/// falso continuar servindo o upgrade enquanto o cliente é executado.
async fn run_stream(url: &str) -> Output {
    let url = url.to_string();
    tokio::task::spawn_blocking(move || {
        Command::new(BIN)
            .env("NERVATURE_URL", &url)
            .env("NERVATURE_TOKEN", TOKEN)
            .args(["chat", "stream", "fake", "--name", "reader"])
            .output()
            .expect("executar nrv chat stream")
    })
    .await
    .expect("join do cliente")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn close_before_hello_is_network_error_four() {
    let (url, _handle) = fake_hub(Scenario::CloseBeforeHello).await;
    let output = run_stream(&url).await;
    assert_eq!(
        output.status.code(),
        Some(4),
        "close antes do hello não pode ser exit 0: {}",
        stderr(&output)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn silence_before_hello_is_network_error_four() {
    let (url, _handle) = fake_hub(Scenario::SilentBeforeHello).await;
    let output = run_stream(&url).await;
    assert_eq!(
        output.status.code(),
        Some(4),
        "silêncio no handshake é rede/timeout, não protocolo: {}",
        stderr(&output)
    );
    assert!(
        stderr(&output).contains("handshake") || stderr(&output).contains("timeout"),
        "erro precisa nomear o handshake: {}",
        stderr(&output)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn close_after_hello_before_synced_is_network_error_four() {
    let (url, _handle) = fake_hub(Scenario::HelloThenClose).await;
    let output = run_stream(&url).await;
    assert_eq!(
        output.status.code(),
        Some(4),
        "close depois do hello mas antes do synced não é close limpo: {}",
        stderr(&output)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_first_frame_is_protocol_error_one() {
    let (url, _handle) = fake_hub(Scenario::InvalidFirstFrame).await;
    let output = run_stream(&url).await;
    assert_eq!(
        output.status.code(),
        Some(1),
        "primeiro frame diferente de hello é protocolo: {}",
        stderr(&output)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn full_handshake_then_close_is_clean_exit_zero() {
    let (url, _handle) = fake_hub(Scenario::FullHandshakeThenClose).await;
    let output = run_stream(&url).await;
    assert_eq!(
        output.status.code(),
        Some(0),
        "close após hello+synced é limpo: {}",
        stderr(&output)
    );
    let frames: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("frame NDJSON"))
        .collect();
    assert_eq!(frames.len(), 2, "hello e synced impressos: {frames:?}");
    assert_eq!(frames[0]["type"], "hello");
    assert_eq!(frames[1]["type"], "synced");
}
