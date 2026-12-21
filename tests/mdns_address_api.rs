//! Task 3 — boot gerenciado + `GET /mdns/address` (RED antes do GREEN).
//!
//! O hub sobe de verdade (binário + SQLite temporário). O `avahi-publish` do PATH é um
//! stub que grava os argumentos e dorme, então o teste prova o publish sem D-Bus.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

const BIN: &str = env!("CARGO_BIN_EXE_nervature");
const TOKEN: &str = "mdns-test-token";
const DOMAIN: &str = "ravipc-cachy.local";
const ADDRESS: &str = "192.168.1.12";

struct Hub {
    child: Child,
    port: u16,
}

impl Hub {
    fn stop(self) -> String {
        let _ = Command::new("kill")
            .arg("-TERM")
            .arg(self.child.id().to_string())
            .status();
        let output = self.child.wait_with_output().expect("shutdown output");
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    }
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.local_addr().expect("addr").port()
}

fn write_json(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_string_pretty(value).expect("json")).expect("write config");
}

/// `avahi-publish` de mentira: registra a linha de comando e fica vivo até o TERM.
fn stub_avahi(dir: &Path) -> (PathBuf, PathBuf) {
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).expect("stub bin dir");
    let log = dir.join("avahi-publish.log");
    let script = bin.join("avahi-publish");
    let mut file = std::fs::File::create(&script).expect("stub script");
    writeln!(file, "#!/bin/sh").expect("shebang");
    writeln!(file, "printf '%s\\n' \"$*\" >> \"$MDNS_STUB_LOG\"").expect("log line");
    writeln!(file, "exec sleep 600").expect("sleep line");
    drop(file);
    let mut perms = std::fs::metadata(&script).expect("stat stub").permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&script, perms).expect("chmod stub");
    (bin, log)
}

fn spawn_hub(config: &Path, dir: &Path, stub_bin: &Path, extra: &[&str]) -> Hub {
    let port = free_port();
    let db = dir.join(format!("hub-{port}.db"));
    let registry = dir.join(format!("registry-{port}.json"));
    let path_env = format!(
        "{}:{}",
        stub_bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let child = Command::new(BIN)
        .args([
            "--db",
            db.to_str().expect("db path"),
            "--port",
            &port.to_string(),
            "--config",
            config.to_str().expect("config path"),
            "--mesh-name",
            "mdns-test-hub",
            "--mesh-token",
            TOKEN,
            "--mesh-registry",
            registry.to_str().expect("registry path"),
        ])
        .args(extra)
        .env("PATH", path_env)
        .env("MDNS_STUB_LOG", dir.join("avahi-publish.log"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hub");
    let hub = Hub { child, port };
    wait_health(hub.port);
    hub
}

fn wait_health(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let status = Command::new("curl")
            .args([
                "-sS",
                "-o",
                "/dev/null",
                &format!("http://127.0.0.1:{port}/health"),
            ])
            .stderr(Stdio::null())
            .status()
            .expect("curl health");
        if status.success() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("hub não respondeu /health na porta {port}");
}

/// GET com corpo e status; `token` vira o header `x-mesh-token` quando presente.
fn get(port: u16, path_and_query: &str, token: Option<&str>) -> (u16, String) {
    let url = format!("http://127.0.0.1:{port}{path_and_query}");
    let mut cmd = Command::new("curl");
    cmd.args(["-sS", "-w", "\n%{http_code}", &url]);
    if let Some(token) = token {
        cmd.args(["-H", &format!("x-mesh-token: {token}")]);
    }
    let out = cmd.output().expect("curl");
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let (body, status) = stdout.rsplit_once('\n').expect("curl status line");
    (
        status.trim().parse().expect("status code"),
        body.to_string(),
    )
}

fn managed_config(names: &[&str]) -> Value {
    json!({
        "mdns": {
            "enabled": true,
            "names": names,
            "domain": DOMAIN,
            "address": ADDRESS,
            "refresh_secs": 15
        }
    })
}

#[test]
fn boot_publishes_a_records_and_serves_the_address_with_token() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let (stub_bin, log) = stub_avahi(dir.path());
    let config = dir.path().join("events.json");
    write_json(&config, &managed_config(&["plex", "glances"]));

    let hub = spawn_hub(&config, dir.path(), &stub_bin, &[]);

    // DURANTE: o boot publicou os dois nomes com o IP do bloco (não o IP do container).
    let published = wait_for_log(&log);
    assert!(
        published.contains(&format!("-a -R plex.{DOMAIN} {ADDRESS}")),
        "registro A de plex ausente no publisher: {published}"
    );
    assert!(
        published.contains(&format!("-a -R glances.{DOMAIN} {ADDRESS}")),
        "registro A de glances ausente no publisher: {published}"
    );

    // DEPOIS: com token válido a rota devolve o contrato inteiro.
    let (status, body) = get(hub.port, "/mdns/address?name=plex", Some(TOKEN));
    assert_eq!(status, 200, "corpo: {body}");
    let payload: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(payload["name"], "plex");
    assert_eq!(payload["fqdn"], format!("plex.{DOMAIN}"));
    assert_eq!(payload["address"], ADDRESS);
    assert_eq!(payload["domain"], DOMAIN);

    // Sem token: 401 (o header é o único canal; token na query não autentica).
    let (status, _) = get(hub.port, "/mdns/address?name=plex", None);
    assert_eq!(status, 401, "sem x-mesh-token");
    let (status, _) = get(
        hub.port,
        &format!("/mdns/address?name=plex&token={TOKEN}"),
        None,
    );
    assert_eq!(status, 401, "token na query não pode autenticar");

    // Nome fora do bloco: 404 not_found, nunca 200 com endereço inventado.
    let (status, body) = get(hub.port, "/mdns/address?name=absent", Some(TOKEN));
    assert_eq!(status, 404, "corpo: {body}");
    let payload: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(payload["error"], "not_found");
    let (status, body) = get(hub.port, "/mdns/address", Some(TOKEN));
    assert_eq!(status, 404, "sem nome: {body}");

    let logs = hub.stop();
    assert!(
        !logs.contains("mdns runtime failure"),
        "warn inesperado no boot: {logs}"
    );
    assert!(logs.contains("servidor http encerrado"), "shutdown: {logs}");
}

#[test]
fn mdns_block_wins_over_legacy_flags() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let (stub_bin, _log) = stub_avahi(dir.path());
    let config = dir.path().join("events.json");
    write_json(&config, &managed_config(&["plex"]));

    // Backend legado inválido: com o bloco ativo ele não é interpretado (senão exit 3).
    let hub = spawn_hub(
        &config,
        dir.path(),
        &stub_bin,
        &["--mdns-backend", "bogus", "--mdns-name", "legacy-name"],
    );
    let (status, _) = get(hub.port, "/mdns/address?name=plex", Some(TOKEN));
    assert_eq!(
        status, 200,
        "bloco habilitado deve prevalecer sobre as flags"
    );
    let logs = hub.stop();
    assert!(
        logs.contains("legacy --mdns-backend/--mdns-name ignored"),
        "faltou o warn do ruling: {logs}"
    );
    assert!(
        !logs.contains("announce:legacy-name"),
        "flags legadas não podem publicar junto do bloco: {logs}"
    );
}

#[test]
fn legacy_flag_without_block_is_still_a_config_error() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let (stub_bin, _log) = stub_avahi(dir.path());
    let config = dir.path().join("events.json");
    write_json(&config, &json!({}));

    let port = free_port();
    let db = dir.path().join("legacy.db");
    let output = Command::new(BIN)
        .args([
            "--db",
            db.to_str().expect("db path"),
            "--port",
            &port.to_string(),
            "--config",
            config.to_str().expect("config path"),
            "--mdns-backend",
            "bogus",
        ])
        .env(
            "PATH",
            format!(
                "{}:{}",
                stub_bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .output()
        .expect("executar hub");
    assert_eq!(
        output.status.code(),
        Some(3),
        "sem bloco mdns a flag legada continua erro de boot: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn wait_for_log(path: &Path) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(text) = std::fs::read_to_string(path) {
            if text.lines().count() >= 2 {
                return text;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    std::fs::read_to_string(path).unwrap_or_default()
}
