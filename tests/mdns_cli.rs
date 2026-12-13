//! Task 2 — flags mDNS e integração boot/shutdown no binário do hub.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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

/// Sonda `/health` falando HTTP/1.1 direto no socket.
///
/// Os gates da pipeline rodam `cargo test` em `rust:1-slim`, que não traz
/// cliente HTTP de linha de comando: qualquer `Command::new` de binário
/// externo vira `NotFound` (código 2) e derruba o teste por motivo alheio ao
/// hub. Aqui só existe a biblioteca padrão.
fn wait_health(port: u16) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let last = match probe_health(port) {
            Ok(()) => return Ok(()),
            Err(err) => err,
        };
        if Instant::now() >= deadline {
            return Err(last);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn probe_health(port: u16) -> Result<(), String> {
    let timeout = Duration::from_secs(5);
    let mut stream =
        TcpStream::connect(("127.0.0.1", port)).map_err(|err| format!("connect: {err}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|err| format!("read timeout: {err}"))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|err| format!("write timeout: {err}"))?;

    let request = format!("GET /health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .map_err(|err| format!("write: {err}"))?;

    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|err| format!("read: {err}"))?;
    let response = String::from_utf8_lossy(&raw);
    let status = response.lines().next().unwrap_or_default();
    if status.starts_with("HTTP/1.1 200") {
        Ok(())
    } else {
        Err(format!("status inesperado: {status:?}"))
    }
}

/// Encerra o hub com SIGTERM sem depender de binário externo.
///
/// `rust:1-slim` não traz `kill` no disco (só o builtin do `sh`), e descartar o
/// erro de `status()` deixa o teste pendurado no `wait_with_output` em vez de
/// falhar. Aqui o sinal sai pelo builtin do shell e erro vira panic imediato.
fn shutdown(child: Child) -> std::process::Output {
    let pid = child.id();
    let status = Command::new("sh")
        .arg("-c")
        .arg(format!("kill -TERM {pid}"))
        .status()
        .expect("enviar SIGTERM via sh");
    assert!(status.success(), "SIGTERM falhou para o pid {pid}");
    child.wait_with_output().expect("shutdown output")
}

#[test]
fn health_probe_rejects_non_200_status() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 512];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
    });
    let err = probe_health(port).expect_err("503 não pode passar como health ok");
    assert!(err.contains("503"), "erro deve citar o status: {err}");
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
    let child = Command::new(BIN)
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
    wait_health(port).expect("/health não respondeu");

    let output = shutdown(child);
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
    let child = Command::new(BIN)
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
    wait_health(port).expect("hub abortou após announce falho");

    let output = shutdown(child);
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
