//! Task 1 — `nrv chat wait` com cursor por id (RED antes do GREEN).

use nervature::nrv_chat::should_emit;
use std::collections::HashSet;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_nrv");

fn token() -> String {
    std::fs::read_to_string("/home/ravi/.config/event-hub/mesh-token")
        .expect("token")
        .trim()
        .to_string()
}

fn channel(label: &str) -> String {
    format!("wait-{}-{label}", std::process::id())
}

fn run(args: &[&str]) -> Output {
    Command::new(BIN)
        .env("NERVATURE_TOKEN", token())
        .args(args)
        .output()
        .expect("executar nrv")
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

#[test]
fn wait_filters_history_by_since() {
    let channel = channel("since");
    let first = send(&channel, "seed", "primeira");
    assert!(first.status.success());
    let since = id_from(&first);
    let second = send(&channel, "seed", "segunda");
    assert!(second.status.success());

    let output = run(&[
        "chat",
        "wait",
        &channel,
        "--name",
        "reader",
        "--since",
        &since.to_string(),
        "--timeout",
        "2",
    ]);
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("segunda"),
        "nova mensagem ausente: {stdout}"
    );
    assert!(
        !stdout.contains("primeira"),
        "mensagem antiga vazou: {stdout}"
    );
}

#[test]
fn wait_prints_messages_arriving_before_timeout() {
    let channel = channel("live");
    let mut listener = Command::new("timeout")
        .arg("12")
        .arg(BIN)
        .env("NERVATURE_TOKEN", token())
        .args([
            "chat",
            "wait",
            &channel,
            "--name",
            "reader",
            "--since",
            "0",
            "--timeout",
            "5",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn wait");
    std::thread::sleep(Duration::from_millis(800));
    let sent = send(&channel, "sender", "mensagem ao vivo");
    assert!(sent.status.success());

    let output = listener.wait_with_output().expect("wait output");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("mensagem ao vivo"),
        "wait não viu a msg: {stdout}"
    );
}

#[test]
fn json_output_has_stable_structure() {
    let channel = channel("json");
    let sent = send(&channel, "seed", "ola json");
    assert!(sent.status.success());
    let output = run(&[
        "chat",
        "wait",
        &channel,
        "--name",
        "reader",
        "--since",
        "0",
        "--json",
        "--timeout",
        "1",
    ]);
    assert!(output.status.success());
    let expected: Vec<&str> = vec!["channel", "from", "id", "payload", "ts", "type"];
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let value: serde_json::Value = serde_json::from_str(line).expect("linha JSON");
        let keys: Vec<String> = value.as_object().expect("objeto").keys().cloned().collect();
        assert_eq!(keys, expected, "chaves/ordem mudaram");
        assert_eq!(value["type"], "msg");
        assert_eq!(value["payload"]["text"], "ola json");
    }
}

#[test]
fn env_token_authenticates_without_leaking() {
    let channel = channel("token");
    let output = run(&[
        "chat",
        "wait",
        &channel,
        "--name",
        "reader",
        "--since",
        "0",
        "--allow-empty",
        "--timeout",
        "1",
    ]);
    assert!(output.status.success());
    let bytes = [output.stdout.as_slice(), output.stderr.as_slice()].concat();
    assert!(
        !String::from_utf8_lossy(&bytes).contains(&token()),
        "token vazou"
    );
}

#[test]
fn empty_timeout_exits_five_and_allow_empty_exits_zero() {
    let channel = channel("empty");
    let output = run(&[
        "chat",
        "wait",
        &channel,
        "--name",
        "reader",
        "--since",
        "0",
        "--timeout",
        "1",
    ]);
    assert_eq!(output.status.code(), Some(5));
    assert!(String::from_utf8_lossy(&output.stderr).contains("nenhuma mensagem"));

    let allowed = run(&[
        "chat",
        "wait",
        &channel,
        "--name",
        "reader",
        "--since",
        "0",
        "--allow-empty",
        "--timeout",
        "1",
    ]);
    assert!(allowed.status.success());
}

#[test]
fn cursor_ahead_of_hub_is_a_gap_error() {
    let channel = channel("gap");
    let sent = send(&channel, "seed", "ola");
    assert!(sent.status.success());
    let output = run(&[
        "chat",
        "wait",
        &channel,
        "--name",
        "reader",
        "--since",
        "999999",
        "--timeout",
        "1",
    ]);
    assert_eq!(output.status.code(), Some(4));
    assert!(String::from_utf8_lossy(&output.stderr).contains("gap"));
}

#[test]
fn since_and_seen_set_suppress_duplicates_and_old_ids() {
    let mut seen = HashSet::new();
    assert!(should_emit(2, 1, &mut seen));
    assert!(!should_emit(2, 1, &mut seen), "duplicata deve ser ignorada");
    assert!(
        !should_emit(1, 1, &mut seen),
        "id <= since deve ser ignorado"
    );
    assert!(should_emit(3, 1, &mut seen));
}
