//! Task 6b — backup/restore do conf, sonda HTTP e decisão de rollback
//! (RED antes do GREEN).
//!
//! A sonda mede o contrato real: 2xx/3xx = sucesso, 4xx/5xx = erro tipado, e
//! timeout/conexão recusada também são erros tipados. O backup é byte-idêntico
//! e o nome carrega o hash curto do conteúdo.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use nervature::nginx_health::{
    backup_conf, decide_rollback, probe_health, restore_conf, HealthError,
};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

// ---------------------------------------------------------------------------
// Servidor HTTP falso: status configurável e atraso opcional.
// ---------------------------------------------------------------------------

struct FakeHttp {
    base_url: String,
}

impl FakeHttp {
    fn start(status: u16, body: &'static str, delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake http");
        let port = listener.local_addr().expect("addr").port();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut buffer = [0u8; 1024];
                let _ = stream.read(&mut buffer);
                std::thread::sleep(delay);
                let reason = match status {
                    200 => "OK",
                    301 => "Moved Permanently",
                    500 => "Internal Server Error",
                    _ => "Status",
                };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
            }
        });
        Self {
            base_url: format!("http://127.0.0.1:{port}/"),
        }
    }
}

fn closed_port_url() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    format!("http://127.0.0.1:{port}/")
}

// ---------------------------------------------------------------------------
// backup / restore
// ---------------------------------------------------------------------------

#[test]
fn backup_copies_bytes_verbatim_and_names_by_short_hash() {
    let dir = TempDir::new().expect("tempdir");
    let conf = dir.path().join("nginx.generated.conf");
    let content = b"http {\n    server { listen 80; }\n}\n";
    std::fs::write(&conf, content).expect("write conf");

    let backup = backup_conf(&conf).expect("backup");

    assert_eq!(backup.hash, sha256_hex(content), "hash sha256 do conteudo");
    assert_eq!(backup.hash.len(), 64);
    assert!(
        backup.path.to_string_lossy().contains(".bak."),
        "backup no formato <path>.bak.<hash>: {:?}",
        backup.path
    );
    assert!(
        backup.path.to_string_lossy().ends_with(&backup.hash[..12]),
        "sufixo e' o hash curto: {:?}",
        backup.path
    );
    assert_eq!(
        std::fs::read(&backup.path).expect("read backup"),
        content,
        "backup byte-identico"
    );
}

#[test]
fn backup_hash_is_stable_for_the_same_content() {
    let dir = TempDir::new().expect("tempdir");
    let a = dir.path().join("a.conf");
    let b = dir.path().join("b.conf");
    std::fs::write(&a, b"same").unwrap();
    std::fs::write(&b, b"same").unwrap();

    assert_eq!(
        backup_conf(&a).expect("backup a").hash,
        backup_conf(&b).expect("backup b").hash
    );
}

#[test]
fn restore_brings_the_original_bytes_back() {
    let dir = TempDir::new().expect("tempdir");
    let conf = dir.path().join("nginx.generated.conf");
    let original = b"http { server { listen 80; } }\n";
    std::fs::write(&conf, original).expect("write");

    let backup = backup_conf(&conf).expect("backup");
    std::fs::write(&conf, b"broken\n").expect("corrompe o conf");

    restore_conf(&backup).expect("restore");

    assert_eq!(
        std::fs::read(&conf).expect("read conf"),
        original,
        "restore devolve os bytes originais"
    );
}

#[test]
fn backup_of_missing_file_is_a_typed_error() {
    let dir = TempDir::new().expect("tempdir");
    let err = backup_conf(&dir.path().join("absent.conf")).expect_err("deve falhar");
    assert!(matches!(err, HealthError::Read(_)), "got {err:?}");
    assert_eq!(err.code(), "read_failed");
}

// ---------------------------------------------------------------------------
// probe_health
// ---------------------------------------------------------------------------

#[tokio::test]
async fn probe_accepts_2xx_and_3xx() {
    let ok = FakeHttp::start(200, "ok", Duration::from_millis(0));
    let report = probe_health(&ok.base_url, Duration::from_secs(2))
        .await
        .expect("200 ok");
    assert_eq!(report.status, 200);
    assert_eq!(report.url, ok.base_url);

    let redirect = FakeHttp::start(301, "", Duration::from_millis(0));
    let report = probe_health(&redirect.base_url, Duration::from_secs(2))
        .await
        .expect("3xx ok");
    assert_eq!(report.status, 301);
}

#[tokio::test]
async fn probe_rejects_4xx_and_5xx_with_typed_status() {
    for status in [404u16, 500] {
        let server = FakeHttp::start(status, "nope", Duration::from_millis(0));
        let err = probe_health(&server.base_url, Duration::from_secs(2))
            .await
            .expect_err("status de erro deve falhar");
        assert!(
            matches!(err, HealthError::Status(s) if s == status),
            "got {err:?}"
        );
        assert_eq!(err.code(), "probe_status");
    }
}

#[tokio::test]
async fn probe_maps_timeout_and_connection_refused() {
    let slow = FakeHttp::start(200, "late", Duration::from_millis(500));
    let err = probe_health(&slow.base_url, Duration::from_millis(100))
        .await
        .expect_err("deve estourar o timeout");
    assert!(matches!(err, HealthError::Timeout(_)), "got {err:?}");
    assert_eq!(err.code(), "probe_timeout");

    let err = probe_health(&closed_port_url(), Duration::from_secs(2))
        .await
        .expect_err("porta fechada deve falhar");
    assert!(matches!(err, HealthError::Connection(_)), "got {err:?}");
    assert_eq!(err.code(), "probe_connection");
}

// ---------------------------------------------------------------------------
// decide_rollback
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rollback_only_when_both_health_checks_pass() {
    let ok = FakeHttp::start(200, "ok", Duration::from_millis(0));
    let healthy = probe_health(&ok.base_url, Duration::from_secs(2))
        .await
        .expect("healthy probe");
    let broken = probe_health(&closed_port_url(), Duration::from_secs(2)).await;

    assert!(
        !decide_rollback(true, &Ok(healthy.clone())),
        "conf e sonda ok = sem rollback"
    );
    assert!(
        decide_rollback(false, &Ok(healthy)),
        "nginx -t falhou = rollback"
    );
    assert!(decide_rollback(true, &broken), "sonda falhou = rollback");
    assert!(
        decide_rollback(false, &broken),
        "os dois falharam = rollback"
    );
}
