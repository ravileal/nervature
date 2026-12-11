//! Task 5a — `nrv nginx plan|apply|status` (RED antes do GREEN).
//!
//! Hub falso em TCP local: devolve o contrato JSON fixado com o T3 e grava cada
//! request para provar que o token vai só no header, nunca na query/corpo, e que
//! o `--peer` é repassado ao nerv local.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "nginx-cli-token";

const STATUS_JSON: &str = r#"{"mode":"host-docker","host_mode":true,"instances":[{"name":"anime2","hash":"abc123","health":"ok"}],"last_apply":"2026-12-11T15:00:00Z"}"#;
const PLAN_CHANGED_JSON: &str = r##"{"changed":true,"diff":"# plan\n+ instance: anime2"}"##;
const PLAN_UNCHANGED_JSON: &str = r#"{"changed":false,"diff":""}"#;
const APPLY_JSON: &str =
    r#"{"applied":true,"hash":"abc123","health":[{"name":"anime2","status":"ok"}]}"#;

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

    /// Contrato feliz do T3, com `plan` já indicando mudança.
    fn healthy() -> Self {
        Self::start(|request| match base_path(&request.path) {
            "/nginx/status" => (200, STATUS_JSON.to_string()),
            "/nginx/plan" => (200, PLAN_CHANGED_JSON.to_string()),
            "/nginx/apply" => (200, APPLY_JSON.to_string()),
            _ => (404, r#"{"error":"not_found"}"#.to_string()),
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

fn cli(hub: &FakeHub, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .env("NERVATURE_TOKEN", TOKEN)
        .args(["--base-url", &hub.base_url])
        .args(args)
        .output()
        .expect("executar nrv")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).to_string()
}

fn wait_requests(hub: &FakeHub, count: usize) -> Vec<Recorded> {
    let deadline = Instant::now() + Duration::from_secs(2);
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
        "token vazou na saída"
    );
}

// ---------------------------------------------------------------------------
// status
// ---------------------------------------------------------------------------

#[test]
fn status_prints_mode_instances_and_sends_token_only_in_header() {
    let hub = FakeHub::healthy();
    let output = cli(&hub, &["nginx", "status"]);

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("mode: host-docker"), "saída: {text}");
    assert!(text.contains("host_mode: true"), "saída: {text}");
    assert!(text.contains("anime2"), "saída: {text}");
    assert!(text.contains("abc123"), "saída: {text}");
    assert!(text.contains("ok"), "saída: {text}");
    assert!(text.contains("2026-12-11T15:00:00Z"), "saída: {text}");
    assert_no_token_leak(&output);

    let requests = wait_requests(&hub, 1);
    assert_eq!(requests.len(), 1, "uma única chamada ao hub");
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path, "/nginx/status");
    assert!(
        !requests[0].path.contains(TOKEN),
        "token nunca na query: {}",
        requests[0].path
    );
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
}

#[test]
fn status_json_is_compact_and_deterministic() {
    let hub = FakeHub::healthy();
    let first = cli(&hub, &["nginx", "status", "--json"]);
    let second = cli(&hub, &["nginx", "status", "--json"]);

    assert_eq!(first.status.code(), Some(0), "stderr: {}", stderr(&first));
    assert_eq!(second.status.code(), Some(0), "stderr: {}", stderr(&second));
    assert_eq!(stdout(&first), stdout(&second), "--json determinístico");

    let line = stdout(&first);
    assert_eq!(line.lines().count(), 1, "JSON compacto: {line}");
    let value: serde_json::Value = serde_json::from_str(line.trim_end()).expect("json válido");
    assert_eq!(value["mode"], "host-docker");
    assert_eq!(value["host_mode"], true);
    assert_eq!(value["instances"][0]["name"], "anime2");
    assert_eq!(value["last_apply"], "2026-12-11T15:00:00Z");
}

// ---------------------------------------------------------------------------
// plan
// ---------------------------------------------------------------------------

#[test]
fn plan_prints_changed_diff_and_posts() {
    let hub = FakeHub::healthy();
    let output = cli(&hub, &["nginx", "plan"]);

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("# plan"), "saída: {text}");
    assert!(text.contains("+ instance: anime2"), "saída: {text}");
    assert!(!text.contains("no changes"), "saída: {text}");
    assert_no_token_leak(&output);

    let requests = wait_requests(&hub, 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path, "/nginx/plan");
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
    let body: serde_json::Value = serde_json::from_str(&requests[0].body).expect("body JSON");
    assert!(
        body.get("token").is_none(),
        "token nunca no corpo: {}",
        requests[0].body
    );
}

#[test]
fn plan_unchanged_prints_no_changes() {
    let hub = FakeHub::start(|request| match base_path(&request.path) {
        "/nginx/plan" => (200, PLAN_UNCHANGED_JSON.to_string()),
        _ => (404, r#"{"error":"not_found"}"#.to_string()),
    });
    let output = cli(&hub, &["nginx", "plan"]);

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(stdout(&output).trim_end(), "no changes");
}

// ---------------------------------------------------------------------------
// apply
// ---------------------------------------------------------------------------

#[test]
fn apply_reports_applied_hash_and_health() {
    let hub = FakeHub::healthy();
    let output = cli(&hub, &["nginx", "apply"]);

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("applied: true"), "saída: {text}");
    assert!(text.contains("abc123"), "saída: {text}");
    assert!(text.contains("ok"), "saída: {text}");
    assert_no_token_leak(&output);

    let requests = wait_requests(&hub, 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path, "/nginx/apply");
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
}

// ---------------------------------------------------------------------------
// erros e exit codes
// ---------------------------------------------------------------------------

#[test]
fn missing_token_is_config_error_3_and_never_calls_the_hub() {
    let hub = FakeHub::healthy();
    let output = Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .args(["--base-url", &hub.base_url, "nginx", "status"])
        .output()
        .expect("executar nrv");

    assert_eq!(
        output.status.code(),
        Some(3),
        "sem token é config inválida: {}",
        stderr(&output)
    );
    assert!(
        stderr(&output).to_lowercase().contains("token"),
        "stderr deve explicar o token ausente: {}",
        stderr(&output)
    );
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
    std::thread::sleep(Duration::from_millis(150));
    assert!(
        hub.requests().is_empty(),
        "sem token a CLI não pode chamar o hub: {:?}",
        hub.requests()
    );
}

#[test]
fn unauthorized_maps_to_network_exit_code_4() {
    let hub = FakeHub::start(|_| (401, r#"{"error":"unauthorized"}"#.to_string()));
    let output = cli(&hub, &["nginx", "status"]);

    assert_eq!(
        output.status.code(),
        Some(4),
        "401 é recusa HTTP: {}",
        stderr(&output)
    );
    assert!(
        stderr(&output).contains("401") && stderr(&output).contains("unauthorized"),
        "erro deve dizer 401 unauthorized: {}",
        stderr(&output)
    );
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
}

#[test]
fn server_error_maps_to_network_exit_code_4() {
    let hub = FakeHub::start(|_| (500, "explosion".to_string()));
    let output = cli(&hub, &["nginx", "apply"]);

    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("500"),
        "stderr deve citar 500: {}",
        stderr(&output)
    );
}

#[test]
fn malformed_success_response_is_protocol_error_1() {
    let hub = FakeHub::start(|_| (200, r#"{"nope":1}"#.to_string()));
    let output = cli(&hub, &["nginx", "status"]);

    assert_eq!(
        output.status.code(),
        Some(1),
        "200 fora do contrato é protocolo: {}",
        stderr(&output)
    );
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
}

#[test]
fn plan_without_changed_field_is_protocol_error_1() {
    let hub = FakeHub::start(|_| (200, r#"{"diff":"x"}"#.to_string()));
    let output = cli(&hub, &["nginx", "plan"]);

    assert_eq!(output.status.code(), Some(1), "stderr: {}", stderr(&output));
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
}

#[test]
fn apply_without_hash_is_protocol_error_1() {
    let hub = FakeHub::start(|_| (200, r#"{"applied":true}"#.to_string()));
    let output = cli(&hub, &["nginx", "apply"]);

    assert_eq!(output.status.code(), Some(1), "stderr: {}", stderr(&output));
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
}

// ---------------------------------------------------------------------------
// --peer: repassado ao nerv local
// ---------------------------------------------------------------------------

#[test]
fn peer_is_forwarded_to_the_local_nerv() {
    let hub = FakeHub::healthy();
    let output = cli(&hub, &["nginx", "--peer", "anime2-hub", "status"]);

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let requests = wait_requests(&hub, 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(
        requests[0].path, "/nginx/status?peer=anime2-hub",
        "peer vai na query do nerv local"
    );
    assert!(
        !requests[0].path.contains(TOKEN),
        "token nunca na query: {}",
        requests[0].path
    );
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
}

#[test]
fn peer_url_is_url_encoded_and_plan_body_carries_peer() {
    let hub = FakeHub::healthy();
    let peer = "http://10.0.0.5:8097";
    let output = cli(&hub, &["nginx", "--peer", peer, "plan"]);

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let requests = wait_requests(&hub, 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path, "/nginx/plan");
    let body: serde_json::Value = serde_json::from_str(&requests[0].body).expect("body JSON");
    assert_eq!(body["peer"], peer, "peer no corpo: {}", requests[0].body);
    assert!(
        !requests[0].body.contains(TOKEN),
        "token nunca no corpo: {}",
        requests[0].body
    );
}

#[test]
fn peer_url_is_url_encoded_in_status_query() {
    let hub = FakeHub::healthy();
    let peer = "http://10.0.0.5:8097";
    let output = cli(&hub, &["nginx", "--peer", peer, "status"]);

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let requests = wait_requests(&hub, 1);
    assert!(
        requests[0]
            .path
            .contains("peer=http%3A%2F%2F10.0.0.5%3A8097"),
        "peer URL deve ir urlencoded: {}",
        requests[0].path
    );
}
