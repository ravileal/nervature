//! Task 2 — flags mDNS e integração boot/shutdown no binário do hub.

use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_nervature");

fn run(args: &[&str]) -> std::process::Output {
    Command::new(BIN)
        .args(args)
        .output()
        .expect("executar nervature")
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.local_addr().expect("addr").port()
}

#[test]
fn help_documents_mdns_flags() {
    let output = Command::new(BIN)
        .arg("--help")
        .output()
        .expect("nervature --help");
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("--mdns-backend"), "--help sem --mdns-backend");
    assert!(help.contains("--mdns-name"), "--help sem --mdns-name");
}

#[test]
fn invalid_backend_is_config_error() {
    let output = run(&["--mdns-backend", "bogus"]);
    assert_eq!(output.status.code(), Some(3));
}

#[cfg(not(feature = "mdns-avahi"))]
#[test]
fn backend_without_feature_is_config_error() {
    let output = run(&["--mdns-backend", "avahi"]);
    assert_eq!(output.status.code(), Some(3));
}

#[test]
fn long_name_is_config_error() {
    let long = "a".repeat(64);
    let output = run(&["--mdns-name", &long]);
    assert_eq!(output.status.code(), Some(3));
}

#[test]
fn none_backend_boots_serves_health_and_shuts_down_cleanly() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db = dir.path().join("hub.db");
    let port = free_port();
    let mut child = Command::new(BIN)
        .args([
            "--db",
            db.to_str().expect("path"),
            "--port",
            &port.to_string(),
            "--mdns-backend",
            "none",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hub");
    std::thread::sleep(Duration::from_millis(800));
    let health = Command::new("curl")
        .args(["-fsS", &format!("http://127.0.0.1:{port}/health")])
        .output()
        .expect("curl health");
    assert!(health.status.success(), "/health não respondeu");

    let _ = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status();
    let output = child.wait_with_output().expect("shutdown output");
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !combined.contains("mdns runtime failure"),
        "warn inesperado: {combined}"
    );
    assert!(
        combined.contains("servidor http encerrado"),
        "shutdown limpo: {combined}"
    );
}

#[cfg(feature = "mdns-fake")]
#[test]
fn failed_announce_keeps_hub_serving_with_single_warning() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db = dir.path().join("hub-fake.db");
    let port = free_port();
    let mut child = Command::new(BIN)
        .args([
            "--db",
            db.to_str().expect("path"),
            "--port",
            &port.to_string(),
            "--mdns-backend",
            "fake",
        ])
        .env("NERVATURE_MDNS_FAKE_FAIL", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hub com fake falho");
    std::thread::sleep(Duration::from_millis(800));
    let health = Command::new("curl")
        .args(["-fsS", &format!("http://127.0.0.1:{port}/health")])
        .output()
        .expect("curl health");
    assert!(health.status.success(), "hub abortou após announce falho");

    let _ = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status();
    let output = child.wait_with_output().expect("shutdown output");
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        combined.matches("mdns runtime failure").count(),
        1,
        "warn deve ser emitido uma única vez: {combined}"
    );
    assert!(
        combined.contains("servidor http encerrado"),
        "shutdown limpo: {combined}"
    );
}

#[test]
fn boot_uses_real_port_and_withdraws_on_shutdown() {
    let source = include_str!("../src/main.rs");
    assert!(
        source.contains("local_addr()"),
        "announce deve usar a porta real do listener"
    );
    assert!(
        source.contains("mdns.withdraw()"),
        "shutdown deve chamar withdraw()"
    );
    let announce_pos = source.find("mdns.announce").expect("mdns.announce no boot");
    let serve_pos = source.find("axum::serve(listener, app)").expect("serve");
    assert!(
        announce_pos < serve_pos,
        "ordem deve ser bind → announce → serve"
    );
    let withdraw_pos = source.find("mdns.withdraw()").expect("withdraw");
    assert!(
        withdraw_pos > serve_pos,
        "withdraw deve vir depois do serve"
    );
}
