//! Task 4 — `nrv pipeline run` (RED antes do GREEN).
//!
//! Hub fake em TCP local (mesmo padrão de `tests/nrv_nginx.rs`): grava cada request e devolve o
//! contrato fixado. O manifesto local roda em tempdir via `Command::current_dir`; o token só pode
//! aparecer no header `x-mesh-token`, nunca em stdout/stderr/URL.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "pipeline-cli-token";
const RUN_JSON: &str = r#"{"run_id":7,"applied":true,"hash":"abc"}"#;

const MANIFEST: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}]
  }]
}"#;

const TWO_PIPELINES: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [
    {"slug": "anime-tracker", "name": "Anime tracker", "stages": [{"name": "capture", "command": "pipeline-capture"}]},
    {"slug": "anime-sync", "name": "Anime sync", "stages": [{"name": "sync", "command": "pipeline-sync"}]}
  ]
}"#;

const NO_PIPELINES: &str = r#"{"version":1,"namespace":"anime2","topics":{"anime.downloaded":{}}}"#;

#[derive(Debug, Clone, PartialEq)]
struct Recorded {
    method: String,
    path: String,
    token: Option<String>,
    body: String,
}

type Responder = Arc<dyn Fn(&Recorded) -> (u16, String) + Send + Sync>;

struct FakeHub {
    base_url: String,
    requests: Arc<Mutex<Vec<Recorded>>>,
}

impl FakeHub {
    fn start(responder: impl Fn(&Recorded) -> (u16, String) + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake hub");
        let port = listener.local_addr().expect("addr").port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let responder: Responder = Arc::new(responder);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let request = read_request(&mut stream);
                let (status, body) = responder(&request);
                recorded.lock().expect("lock requests").push(request);
                write_response(&mut stream, status, &body);
            }
        });
        Self {
            base_url: format!("http://127.0.0.1:{port}"),
            requests,
        }
    }

    /// Happy path for the hub call.
    fn healthy() -> Self {
        Self::start(|request| {
            if request.method == "POST" && base_path(&request.path) == "/nerv/run" {
                (202, RUN_JSON.to_string())
            } else {
                (404, r#"{"error":"not_found"}"#.to_string())
            }
        })
    }

    fn requests(&self) -> Vec<Recorded> {
        self.requests.lock().expect("lock requests").clone()
    }
}

fn base_path(path: &str) -> &str {
    path.split('?').next().unwrap_or(path)
}

fn read_request(stream: &mut TcpStream) -> Recorded {
    let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));
    let mut line = String::new();
    reader.read_line(&mut line).expect("request line");
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();

    let mut token = None;
    let mut content_length = 0usize;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).unwrap_or(0) == 0 {
            break;
        }
        if header.trim().is_empty() {
            break;
        }
        if let Some((key, value)) = header.split_once(':') {
            if key.eq_ignore_ascii_case("x-mesh-token") {
                token = Some(value.trim().to_string());
            }
            if key.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }
    }

    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body).expect("request body");
    }

    Recorded {
        method,
        path,
        token,
        body: String::from_utf8_lossy(&body).to_string(),
    }
}

fn write_response(stream: &mut TcpStream, status: u16, body: &str) {
    let reason = match status {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        500 => "Internal Server Error",
        _ => "Not Found",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(response.as_bytes())
        .expect("write response");
    stream.flush().expect("flush response");
}

fn cli_in(dir: &std::path::Path, hub: &FakeHub, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .env("NERVATURE_TOKEN", TOKEN)
        .current_dir(dir)
        .args(["--base-url", &hub.base_url])
        .args(args)
        .output()
        .expect("executar nrv")
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).to_string()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

fn wait_requests(hub: &FakeHub, count: usize) -> Vec<Recorded> {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        let requests = hub.requests();
        if requests.len() >= count {
            return requests;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    hub.requests()
}

fn assert_no_token_leak(output: &Output) {
    assert!(
        !stderr(output).contains(TOKEN) && !stdout(output).contains(TOKEN),
        "token vazou na saída: stdout={:?} stderr={:?}",
        stdout(output),
        stderr(output)
    );
}

fn write_manifest(dir: &std::path::Path, text: &str) {
    std::fs::write(dir.join("nerv.json"), text).expect("write nerv.json");
}

// 1. Sem `nerv.json` e sem `--from`: exit 3, zero requests.
#[test]
fn missing_local_manifest_exits_3_without_requests() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hub = FakeHub::healthy();

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("nerv.json"),
        "{:?}",
        stderr(&output)
    );
    assert!(hub.requests().is_empty(), "nenhuma chamada ao hub");
    assert_no_token_leak(&output);
}

// 2. `nerv.json` local válido: aplica com namespace/config/pipeline e imprime run_id.
#[test]
fn local_manifest_posts_namespace_config_and_pipeline() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::healthy();

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert!(
        stdout(&output).contains("\"run_id\""),
        "{:?}",
        stdout(&output)
    );

    let requests = wait_requests(&hub, 1);
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/nerv/run");
    let body: serde_json::Value = serde_json::from_str(&request.body).expect("body JSON");
    assert_eq!(body["namespace"], "anime2");
    assert_eq!(body["config"], MANIFEST);
    assert_eq!(body["pipeline"], "anime-tracker");
    // Local mode: the hub has no allowlisted source to pin, so neither field is sent.
    assert!(body.get("source").is_none(), "body: {body}");
    assert!(body.get("name").is_none(), "body: {body}");
    assert_eq!(request.token.as_deref(), Some(TOKEN));
    assert!(!request.path.contains(TOKEN));
    assert_no_token_leak(&output);
}

// 3. `--from` pinado: o CLI busca a fonte antes do hub. Sem TLS acessível o fetch falha como rede
//    (exit 4) e nada vai ao hub; o mapeamento canônico/corpo é unit-tested no bin.
#[test]
fn from_source_fetches_before_hub_and_network_failure_is_exit_4() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hub = FakeHub::healthy();
    let from = "https://127.0.0.1:443/ravileal/nervature@v1/nerv.json";

    let output = cli_in(dir.path(), &hub, &["pipeline", "run", "--from", from]);
    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty(), "nada vai ao hub sem manifesto");
    assert!(
        stdout(&output).is_empty(),
        "nada impresso: {:?}",
        stdout(&output)
    );
    assert_no_token_leak(&output);
}

// 4. Hub rejeita a fonte: exit 4, mensagem clara, token fora da saída.
#[test]
fn hub_source_not_allowed_exits_4() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::start(|_| {
        (
            400,
            r#"{"error":"source_not_allowed","detail":"not in allowlist"}"#.to_string(),
        )
    });

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("source_not_allowed"),
        "{:?}",
        stderr(&output)
    );
    assert_no_token_leak(&output);
}

// 5. Hub sem token configurado (401): exit 4.
#[test]
fn hub_unauthorized_exits_4() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::start(|_| (401, r#"{"error":"unauthorized"}"#.to_string()));

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    assert_no_token_leak(&output);
}

// 6. 2xx com corpo não-JSON: exit 1 (protocolo quebrado).
#[test]
fn non_json_success_is_protocol_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::start(|_| (202, "not json".to_string()));

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(1), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("invalid JSON"),
        "{:?}",
        stderr(&output)
    );
    assert_no_token_leak(&output);
}

// 7. Sem token local: exit 3 e nenhuma chamada ao hub.
#[test]
fn missing_token_exits_3_without_requests() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::healthy();

    let output = Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .current_dir(dir.path())
        .args(["--base-url", &hub.base_url, "pipeline", "run"])
        .output()
        .expect("executar nrv");
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty());
}

// 8. `--name` sem `--from` é erro local (3), sem request; o corpo com nome/canônico é unit-tested.
#[test]
fn custom_name_requires_from() {
    let local_dir = tempfile::tempdir().expect("tempdir");
    write_manifest(local_dir.path(), MANIFEST);
    let local_hub = FakeHub::healthy();
    let output = cli_in(
        local_dir.path(),
        &local_hub,
        &["pipeline", "run", "--name", "x"],
    );
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("--name requires --from"),
        "{:?}",
        stderr(&output)
    );
    assert!(local_hub.requests().is_empty());
    assert_no_token_leak(&output);
}

// 9. Slug omitido: 1 pipeline usa; 2+ ou 0 -> exit 3 sem request.
#[test]
fn ambiguous_manifest_slug_exits_3() {
    for (manifest, expected) in [
        (TWO_PIPELINES, "anime-tracker, anime-sync"),
        (NO_PIPELINES, "no pipeline"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        write_manifest(dir.path(), manifest);
        let hub = FakeHub::healthy();
        let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
        assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
        assert!(
            stderr(&output).contains(expected),
            "esperado {expected:?} em {:?}",
            stderr(&output)
        );
        assert!(hub.requests().is_empty());
    }
}

// 10. `--from` inválido (domain-only): exit 3 sem fetch nem hub.
#[test]
fn invalid_from_exits_3_without_requests() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hub = FakeHub::healthy();
    let output = cli_in(
        dir.path(),
        &hub,
        &[
            "pipeline",
            "run",
            "--from",
            "https://cdn.example.com/nerv.json",
        ],
    );
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty());
}

// 11. Manifesto local inválido: exit 3, nenhuma chamada ao hub.
#[test]
fn invalid_local_manifest_exits_3_without_requests() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), "not a manifest {");
    let hub = FakeHub::healthy();

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("invalid manifest"),
        "{:?}",
        stderr(&output)
    );
    assert!(hub.requests().is_empty());
    assert_no_token_leak(&output);
}

// 12. 2xx com JSON sem `run_id`: exit 1 (fora do contrato), não sucesso silencioso.
#[test]
fn success_json_without_run_id_is_protocol_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::start(|_| (202, r#"{"applied":true,"hash":"abc"}"#.to_string()));

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(1), "stderr: {}", stderr(&output));
    assert!(stderr(&output).contains("run_id"), "{:?}", stderr(&output));
    assert_no_token_leak(&output);
}
