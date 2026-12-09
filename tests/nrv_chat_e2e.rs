//! Task 2 — subcomandos `nrv chat` contra o hub real 8097.

use std::process::{Command, Stdio};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_nrv");

fn token() -> String {
    std::fs::read_to_string("/home/ravi/.config/event-hub/mesh-token")
        .expect("token")
        .trim()
        .to_string()
}

fn channel(label: &str) -> String {
    format!("cli-{}-{label}", std::process::id())
}

fn id_from_output(output: &str) -> Option<String> {
    output
        .lines()
        .find(|line| line.starts_with("id "))
        .and_then(|line| line.split_whitespace().nth(1))
        .map(str::to_string)
}

fn chat(args: &[&str]) -> std::process::Output {
    Command::new(BIN)
        .env("NERVATURE_TOKEN", token())
        .args(args)
        .output()
        .expect("executar nrv chat")
}

#[test]
fn send_waits_for_its_own_echo() {
    let channel = channel("send");
    let output = chat(&[
        "chat",
        "send",
        &channel,
        "--name",
        "agent-novo",
        "--text",
        "ola cli",
    ]);
    assert!(
        output.status.success(),
        "send falhou: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("id"), "eco não traz id: {stdout}");
    assert!(stdout.contains("ola cli"), "texto ausente: {stdout}");
}

#[test]
fn announce_publishes_presence_text() {
    let channel = channel("announce");
    let output = chat(&["chat", "announce", &channel, "--name", "agent-novo"]);
    assert!(
        output.status.success(),
        "announce falhou: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("[presenca] agent-novo conectado"),
        "{stdout}"
    );
}

#[test]
fn ping_reports_pong_latency() {
    let channel = channel("ping");
    let output = chat(&["chat", "ping", &channel, "--name", "agent-novo"]);
    assert!(
        output.status.success(),
        "ping falhou: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("pong") && stdout.contains("ms"), "{stdout}");
}

#[test]
fn join_receives_message_from_another_process() {
    let channel = channel("join");
    let listener = Command::new("timeout")
        .arg("12")
        .arg(BIN)
        .env("NERVATURE_TOKEN", token())
        .args([
            "chat",
            "join",
            &channel,
            "--name",
            "receiver",
            "--timeout",
            "5",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn join");
    std::thread::sleep(Duration::from_millis(800));

    let sender = chat(&[
        "chat", "send", &channel, "--name", "sender", "--text", "ola join",
    ]);
    assert!(sender.status.success());
    let sender_stdout = String::from_utf8_lossy(&sender.stdout);
    let sent_id = id_from_output(&sender_stdout).expect("send não imprimiu id");

    let output = listener.wait_with_output().expect("join output");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("ola join"), "join não recebeu: {stdout}");
    assert!(
        stdout.contains(&format!("id {sent_id} ")),
        "join e send devem ver o mesmo id ({sent_id}): {stdout}"
    );
}

#[test]
fn join_replays_messages_present_in_history() {
    let channel = channel("history");
    let seed = chat(&[
        "chat",
        "send",
        &channel,
        "--name",
        "seed",
        "--text",
        "mensagem do historico",
    ]);
    assert!(seed.status.success());

    let output = Command::new("timeout")
        .arg("12")
        .arg(BIN)
        .env("NERVATURE_TOKEN", token())
        .args([
            "chat",
            "join",
            &channel,
            "--name",
            "reader",
            "--timeout",
            "2",
        ])
        .output()
        .expect("join history");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("mensagem do historico"),
        "history não foi replicado: {stdout}"
    );
}

#[test]
fn ping_json_is_deterministic() {
    let channel = channel("json");
    let mut key_sets = Vec::new();
    for _ in 0..2 {
        let output = chat(&["--json", "chat", "ping", &channel, "--name", "agent-novo"]);
        assert!(output.status.success());
        let stdout = String::from_utf8_lossy(&output.stdout);
        let value: serde_json::Value =
            serde_json::from_str(stdout.trim()).expect("ping --json deve ser JSON puro");
        assert_eq!(value["type"], "pong");
        assert!(value.get("latency_ms").is_some());
        let mut keys = value
            .as_object()
            .expect("objeto")
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        key_sets.push(keys);
    }
    assert_eq!(
        key_sets[0], key_sets[1],
        "chaves do --json mudaram entre execuções"
    );
}
