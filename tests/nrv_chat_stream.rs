//! Task 5 — `nrv chat stream` (proto2 NDJSON) e `send --to`, contra um hub
//! real sob demanda (router da lib + SQLite temporário no próprio teste).

use axum::Router;
use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::mesh;
use nervature::nrv_chat::{ack_frame, message_frame, message_input, parse_ack_line};
use serde_json::Value;
use sqlx::SqlitePool;
use std::io::Write;
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_nrv");
const TOKEN: &str = "stream-test-token";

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

/// Hub real (mesmo router da lib) em porta efêmera, um por processo de teste.
fn hub_url() -> &'static str {
    static URL: OnceLock<String> = OnceLock::new();
    URL.get_or_init(|| {
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().expect("runtime do hub");
            runtime.block_on(async move {
                let dir = tempfile::tempdir().expect("tmpdir do hub");
                let path = dir.path().join("stream-e2e.sqlite");
                let pool = nervature::db::init(path.to_str().expect("path"))
                    .await
                    .expect("init db");
                let router: Router = api::router(base_state(pool));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind do hub");
                let addr = listener.local_addr().expect("addr do hub");
                tx.send(format!("http://{addr}")).expect("publicar url");
                // O tempdir vive enquanto o hub servir; o processo de teste o derruba no fim.
                let _keep_dir = dir;
                axum::serve(listener, router).await.expect("serve do hub");
            });
        });
        rx.recv().expect("url do hub")
    })
}

fn channel(label: &str) -> String {
    format!("stream-{}-{label}", std::process::id())
}

fn command() -> Command {
    let mut command = Command::new(BIN);
    command
        .env("NERVATURE_URL", hub_url())
        .env("NERVATURE_TOKEN", TOKEN);
    command
}

fn run(args: &[&str]) -> Output {
    command().args(args).output().expect("executar nrv")
}

fn send(channel: &str, name: &str, text: &str) -> Output {
    run(&["chat", "send", channel, "--name", name, "--text", text])
}

fn id_from(output: &Output) -> i64 {
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .find(|line| line.starts_with("id "))
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse().ok())
        .expect("send deve imprimir id")
}

/// Cada linha não vazia do stdout é um frame NDJSON independente.
fn frames(output: &Output) -> Vec<Value> {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            serde_json::from_str::<Value>(line)
                .unwrap_or_else(|err| panic!("linha não é JSON ({err}): {line}"))
        })
        .collect()
}

fn first_index(frames: &[Value], kind: &str) -> Option<usize> {
    frames.iter().position(|frame| frame["type"] == kind)
}

fn index_of_msg_with_id(frames: &[Value], id: i64) -> Option<usize> {
    frames
        .iter()
        .position(|frame| frame["type"] == "msg" && frame["id"] == id)
}

fn spawn_stream(channel: &str, extra: &[&str]) -> Child {
    let mut args = vec!["chat", "stream", channel, "--name", "reader"];
    args.extend_from_slice(extra);
    command()
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn chat stream")
}

fn write_ack_line(child: &mut Child, id: i64) {
    let stdin = child.stdin.as_mut().expect("stdin do stream");
    writeln!(stdin, "{{\"type\":\"ack\",\"id\":{id}}}").expect("escrever ack");
    stdin.flush().expect("flush ack");
}

#[test]
fn stream_prints_hello_replay_and_synced_as_ndjson() {
    let channel = channel("frames");
    let sent = send(&channel, "seed", "historico do canal");
    assert!(
        sent.status.success(),
        "send falhou: {}",
        String::from_utf8_lossy(&sent.stderr)
    );
    let id = id_from(&sent);

    // stdin nulo = EOF imediato: handshake inteiro é impresso antes do close.
    let output = run(&[
        "chat", "stream", &channel, "--name", "reader", "--since", "0", "--json", "--ack",
    ]);
    assert!(
        output.status.success(),
        "stream falhou: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let frames = frames(&output);
    assert!(!frames.is_empty(), "stream não imprimiu frames");

    for frame in &frames {
        let object = frame.as_object().expect("frame é objeto");
        assert_eq!(object.len(), 6, "frame fora do envelope: {frame}");
        assert!(
            frame["ts"].as_str().is_some_and(|ts| !ts.is_empty()),
            "frame sem ts: {frame}"
        );
    }

    let hello = first_index(&frames, "hello").expect("falta hello");
    let msg = index_of_msg_with_id(&frames, id).expect("falta replay da msg");
    let synced = first_index(&frames, "synced").expect("falta synced");
    assert_eq!(hello, 0, "hello deve ser o primeiro frame: {frames:?}");
    assert!(hello < msg && msg < synced, "ordem inválida: {frames:?}");
    assert_eq!(frames[hello]["payload"]["proto"], 2);
    assert_eq!(frames[msg]["payload"]["text"], "historico do canal");
    assert_eq!(frames[msg]["channel"], channel.as_str());
}

#[test]
fn ack_persists_cursor_and_next_connection_resumes_without_since() {
    let channel = channel("ack");
    let sent = send(&channel, "seed", "antes do ack");
    assert!(sent.status.success());
    let acked_id = id_from(&sent);

    let mut child = spawn_stream(&channel, &["--since", "0", "--ack"]);
    write_ack_line(&mut child, acked_id);
    std::thread::sleep(Duration::from_millis(500));
    drop(child.stdin.take());
    let first = child.wait_with_output().expect("stream com ack");
    assert!(
        first.status.success(),
        "stream com ack falhou: {}",
        String::from_utf8_lossy(&first.stderr)
    );

    // Sem `--since`: o servidor retoma do ack gravado. Pequena folga para o
    // unregister da primeira conexão (mesmo nome) terminar.
    std::thread::sleep(Duration::from_millis(200));
    let resumed = run(&["chat", "stream", &channel, "--name", "reader", "--ack"]);
    assert!(
        resumed.status.success(),
        "resume falhou: {}",
        String::from_utf8_lossy(&resumed.stderr)
    );
    let frames = frames(&resumed);
    let hello = first_index(&frames, "hello").expect("falta hello");
    assert_eq!(
        frames[hello]["payload"]["since"], acked_id,
        "hello.since deve ser o ack gravado: {frames:?}"
    );
    assert!(
        index_of_msg_with_id(&frames, acked_id).is_none(),
        "mensagem já confirmada não pode voltar: {frames:?}"
    );
}

#[test]
fn send_to_persists_payload_annotation() {
    let channel = channel("to");
    let sent = run(&[
        "chat", "send", &channel, "--name", "sender", "--text", "para w1", "--to", "w1",
    ]);
    assert!(
        sent.status.success(),
        "send --to falhou: {}",
        String::from_utf8_lossy(&sent.stderr)
    );

    let output = run(&[
        "chat", "stream", &channel, "--name", "reader", "--since", "0", "--ack",
    ]);
    assert!(output.status.success());
    let frames = frames(&output);
    let msg = frames
        .iter()
        .find(|frame| frame["type"] == "msg")
        .unwrap_or_else(|| panic!("sem msg no replay: {frames:?}"));
    assert_eq!(msg["payload"]["text"], "para w1");
    assert_eq!(
        msg["payload"]["to"], "w1",
        "payload.to não persistiu: {msg}"
    );
}

#[test]
fn gap_from_server_exits_four() {
    let channel = channel("gap");
    let output = run(&[
        "chat", "stream", &channel, "--name", "reader", "--since", "999999", "--ack",
    ]);
    assert_eq!(
        output.status.code(),
        Some(4),
        "gap deve sair 4: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("gap"));
    let frames = frames(&output);
    assert!(
        frames
            .iter()
            .any(|frame| frame["type"] == "error" && frame["payload"]["error"] == "gap"),
        "frame error/gap não foi impresso: {frames:?}"
    );
}

#[test]
fn invalid_ack_from_server_exits_four() {
    let channel = channel("invalidack");
    let sent = send(&channel, "seed", "ola");
    assert!(sent.status.success());

    let mut child = spawn_stream(&channel, &["--since", "0", "--ack"]);
    write_ack_line(&mut child, 999_999);
    drop(child.stdin.take());
    let output = child.wait_with_output().expect("stream invalid ack");
    assert_eq!(
        output.status.code(),
        Some(4),
        "invalid_ack deve sair 4: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid_ack"));
}

#[test]
fn stdin_eof_is_a_clean_close() {
    let channel = channel("close");
    let output = run(&["chat", "stream", &channel, "--name", "reader", "--ack"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "EOF do stdin com --ack deve sair 0: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let frames = frames(&output);
    assert_eq!(first_index(&frames, "hello"), Some(0));
    assert!(first_index(&frames, "synced").is_some());
}

#[test]
fn invalid_channel_is_config_error_three() {
    let output = run(&[
        "chat",
        "stream",
        "Canal Errado",
        "--name",
        "reader",
        "--ack",
    ]);
    assert_eq!(
        output.status.code(),
        Some(3),
        "canal inválido deve sair 3: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("config inválida"));
}

#[test]
fn malformed_ack_line_is_protocol_error_one() {
    let channel = channel("badline");
    let mut child = spawn_stream(&channel, &["--ack"]);
    child
        .stdin
        .as_mut()
        .expect("stdin do stream")
        .write_all(b"isto nao e um ack\n")
        .expect("escrever linha inválida");
    let output = child.wait_with_output().expect("stream com linha inválida");
    assert_eq!(
        output.status.code(),
        Some(1),
        "linha de ack inválida deve sair 1: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("linha de ack inválida"));
}

#[test]
fn stream_without_ack_keeps_running_until_signal() {
    let channel = channel("persistent");
    let sent = send(&channel, "seed", "vivo");
    assert!(sent.status.success());

    // Sem `--ack` não há EOF que feche: o processo só termina por sinal.
    let output = Command::new("timeout")
        .arg("3")
        .arg(BIN)
        .env("NERVATURE_URL", hub_url())
        .env("NERVATURE_TOKEN", TOKEN)
        .args([
            "chat", "stream", &channel, "--name", "reader", "--since", "0", "--json",
        ])
        .output()
        .expect("stream persistente");
    assert_eq!(
        output.status.code(),
        Some(124),
        "stream não deveria auto-fechar: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let frames = frames(&output);
    assert_eq!(first_index(&frames, "hello"), Some(0));
    assert!(first_index(&frames, "synced").is_some());
    assert!(
        frames.iter().any(|frame| frame["type"] == "msg"),
        "replay ausente: {frames:?}"
    );
}

#[test]
fn frames_keep_contract_shape() {
    assert_eq!(message_input("oi"), message_frame("oi", None));
    assert_eq!(
        message_frame("oi", None),
        serde_json::json!({"type": "msg", "text": "oi"})
    );
    assert_eq!(
        message_frame("oi", Some("w1")),
        serde_json::json!({"type": "msg", "text": "oi", "to": "w1"})
    );
    assert_eq!(ack_frame(42), serde_json::json!({"type": "ack", "id": 42}));

    assert_eq!(parse_ack_line("{\"type\":\"ack\",\"id\":42}"), Ok(42));
    assert_eq!(parse_ack_line("  {\"type\":\"ack\",\"id\":7}  "), Ok(7));
    assert!(parse_ack_line("").is_err(), "linha vazia deve falhar");
    assert!(parse_ack_line("não é json").is_err());
    assert!(
        parse_ack_line("{\"type\":\"msg\",\"id\":1}").is_err(),
        "type diferente de ack deve falhar"
    );
    assert!(
        parse_ack_line("{\"type\":\"ack\",\"id\":\"1\"}").is_err(),
        "id não-inteiro deve falhar"
    );
    assert!(
        parse_ack_line("{\"type\":\"ack\"}").is_err(),
        "id ausente deve falhar"
    );
}
