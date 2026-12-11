//! Task 3 — contrato de flags do gateway TPROXY no binario do hub.
//!
//! Sem `--gateway-targets` o boot e' byte-identico ao hub atual: loga desligado
//! e nao sobe listener nenhum. JSON invalido falha rapido nomeando o erro.

use std::io::BufRead;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_nervature")
}

/// Sobe o hub, acumula stdout ate a linha esperada aparecer (ou estourar o
/// prazo) e encerra o processo. Sem `timeout` fixo: boot lento nao vira flake.
fn boot_until_stdout(args: &[&str], needle: &str, limite: Duration) -> (String, bool) {
    let mut child = Command::new(bin())
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn do hub");
    let stdout = child.stdout.take().expect("stdout do hub");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines() {
            if tx.send(line.unwrap_or_default()).is_err() {
                break;
            }
        }
    });

    let mut acumulado = String::new();
    let prazo = Instant::now() + limite;
    let mut achou = false;
    while Instant::now() < prazo {
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(line) => {
                acumulado.push_str(&line);
                acumulado.push('\n');
                if acumulado.contains(needle) {
                    achou = true;
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    (acumulado, achou)
}

#[test]
fn help_lista_flags_do_gateway() {
    let output = Command::new(bin())
        .arg("--help")
        .output()
        .expect("executar nervature --help");
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(
        help.contains("--gateway-targets"),
        "--help nao lista --gateway-targets; help: {help}"
    );
    assert!(
        help.contains("--gateway-listen-port"),
        "--help nao lista --gateway-listen-port; help: {help}"
    );
}

#[test]
fn boot_sem_flag_loga_gateway_desligado_e_nao_sobe_listener() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db = dir.path().join("hub.db");
    let (stdout, achou) = boot_until_stdout(
        &["--db", db.to_str().unwrap(), "--port", "0"],
        "gateway TPROXY desligado",
        Duration::from_secs(20),
    );
    assert!(
        achou,
        "boot sem flag deve logar desligado; stdout: {stdout}"
    );
    assert!(
        !stdout.contains("gateway TPROXY ouvindo"),
        "sem flag nao pode subir listener; stdout: {stdout}"
    );
}

#[test]
fn targets_invalido_falha_no_boot_com_erro_nomeado() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db = dir.path().join("hub.db");
    let output = Command::new("timeout")
        .args([
            "20",
            bin(),
            "--db",
            db.to_str().unwrap(),
            "--port",
            "0",
            "--gateway-targets",
            "not-json",
        ])
        .output()
        .expect("boot com JSON invalido");
    assert!(
        !output.status.success(),
        "JSON invalido deve encerrar o boot; stdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("GATEWAY_TARGETS invalido"),
        "stderr deve nomear o erro; stderr: {stderr}"
    );
    assert!(
        stderr.contains("JSON malformado"),
        "stderr deve manter a mensagem do parser; stderr: {stderr}"
    );
}

#[test]
fn help_lista_flag_de_captura_por_ip_real() {
    let output = Command::new(bin())
        .arg("--help")
        .output()
        .expect("executar nervature --help");
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(
        help.contains("--gateway-capture"),
        "--help nao lista --gateway-capture; help: {help}"
    );
}

#[test]
fn capture_invalido_falha_no_boot_com_erro_nomeado() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db = dir.path().join("hub.db");
    let output = Command::new("timeout")
        .args([
            "20",
            bin(),
            "--db",
            db.to_str().unwrap(),
            "--port",
            "0",
            "--gateway-targets",
            r#"[{"vip":"10.99.0.100","dport":80,"backend_host":"172.23.0.3","backend_port":80}]"#,
            "--gateway-capture",
            "not-json",
        ])
        .output()
        .expect("boot com capture invalido");
    assert!(
        !output.status.success(),
        "capture invalido deve encerrar o boot; stdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("GATEWAY_CAPTURE invalido"),
        "stderr deve nomear o erro; stderr: {stderr}"
    );
}

fn sem_ansi(texto: &str) -> String {
    let mut out = String::with_capacity(texto.len());
    let mut chars = texto.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for c2 in chars.by_ref() {
                if c2.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn boot_userns_until_stdout(args: &[&str], needle: &str, limite: Duration) -> (String, bool) {
    let mut child = Command::new("unshare")
        .args(["-Urn", bin()])
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn do hub em user+netns");
    let stdout = child.stdout.take().expect("stdout do hub");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines() {
            if tx.send(line.unwrap_or_default()).is_err() {
                break;
            }
        }
    });
    let mut acumulado = String::new();
    let prazo = Instant::now() + limite;
    let mut achou = false;
    while Instant::now() < prazo {
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(line) => {
                acumulado.push_str(&line);
                acumulado.push('\n');
                if acumulado.contains(needle) {
                    achou = true;
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    (acumulado, achou)
}

#[test]
fn boot_capture_sem_targets_sobe_e_loga_captures() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db = dir.path().join("hub.db");
    let (stdout, achou) = boot_userns_until_stdout(
        &[
            "--db",
            db.to_str().unwrap(),
            "--port",
            "0",
            "--gateway-capture",
            r#"[{"ip":"172.23.0.9","port":8481}]"#,
            "--gateway-listen-port",
            "0",
        ],
        "gateway TPROXY ouvindo",
        Duration::from_secs(10),
    );
    assert!(
        achou,
        "capture sozinho deve subir o listener; stdout: {stdout}"
    );
    let limpo = sem_ansi(&stdout);
    assert!(
        limpo.contains("captures=1"),
        "READY deve mostrar captures=1; stdout: {limpo}"
    );
    assert!(
        !stdout.contains("gateway TPROXY desligado"),
        "nao pode logar desligado com capture; stdout: {stdout}"
    );
}
