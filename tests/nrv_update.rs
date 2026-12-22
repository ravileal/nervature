//! Task 5 — `nrv update <name> [--force]` (RED antes do GREEN).
//!
//! Hub fake em TCP local no padrão de `tests/nrv_nginx.rs`: prova o corpo, o header de token e o
//! mapeamento de exit code (0/200/202, 4/409/401/404/rede, 1/2xx sem JSON).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "update-cli-token";
const OK_UNCHANGED: &str = r#"{"updated":false,"name":"anime2","hash":"aaaa"}"#;
const OK_UPDATED: &str = r#"{"updated":true,"name":"anime2","hash":"bbbb"}"#;
const MISMATCH: &str =
    r#"{"error":"hash_mismatch","name":"anime2","stored_hash":"aaaa","fetched_hash":"bbbb"}"#;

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

    fn requests(&self) -> Vec<Recorded> {
        self.requests.lock().expect("lock requests").clone()
    }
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
        401 => "Unauthorized",
        409 => "Conflict",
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
        "token vazou: stdout={:?} stderr={:?}",
        stdout(output),
        stderr(output)
    );
}

// 1. 200 `updated:false`: exit 0, corpo {name, force:false}, token só no header.
#[test]
fn unchanged_hash_exits_0_and_sends_name_without_force() {
    let hub = FakeHub::start(|_| (200, OK_UNCHANGED.to_string()));
    let output = cli(&hub, &["update", "source", "anime2"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert!(
        stdout(&output).contains("\"updated\""),
        "{:?}",
        stdout(&output)
    );

    let requests = wait_requests(&hub, 1);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path, "/nerv/update");
    let body: serde_json::Value = serde_json::from_str(&requests[0].body).expect("body JSON");
    assert_eq!(body["name"], "anime2");
    assert_eq!(body["force"], false);
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
    assert!(!requests[0].path.contains(TOKEN));
    assert_no_token_leak(&output);
}

// 2. 202 `updated:true`: exit 0 e `--force` chega no body.
#[test]
fn forced_update_exits_0_and_sends_force_true() {
    let hub = FakeHub::start(|_| (202, OK_UPDATED.to_string()));
    let output = cli(&hub, &["update", "source", "anime2", "--force"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));

    let requests = wait_requests(&hub, 1);
    let body: serde_json::Value = serde_json::from_str(&requests[0].body).expect("body JSON");
    assert_eq!(body["force"], true);
    assert_no_token_leak(&output);
}

// 3. 409 hash_mismatch: exit 4 com mensagem citando --force.
#[test]
fn hash_mismatch_exits_4_and_mentions_force() {
    let hub = FakeHub::start(|_| (409, MISMATCH.to_string()));
    let output = cli(&hub, &["update", "source", "anime2"]);
    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("hash_mismatch"), "{text:?}");
    assert!(text.contains("--force"), "{text:?}");
    assert_no_token_leak(&output);
}

// 4. 401 do hub: exit 4.
#[test]
fn unauthorized_exits_4() {
    let hub = FakeHub::start(|_| (401, r#"{"error":"unauthorized"}"#.to_string()));
    let output = cli(&hub, &["update", "source", "anime2"]);
    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    assert_no_token_leak(&output);
}

// 5. Sem token local: exit 3 e zero requests.
#[test]
#[ignore = "host-bound: reads local mesh-token file on loopback"]
fn missing_token_exits_3_without_requests() {
    let hub = FakeHub::start(|_| (200, OK_UNCHANGED.to_string()));
    let output = Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .args(["--base-url", &hub.base_url, "update", "source", "anime2"])
        .output()
        .expect("executar nrv");
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty());
}

// 6. 2xx não-JSON: exit 1.
#[test]
fn non_json_success_is_protocol_error() {
    let hub = FakeHub::start(|_| (200, "not json".to_string()));
    let output = cli(&hub, &["update", "source", "anime2"]);
    assert_eq!(output.status.code(), Some(1), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("invalid JSON"),
        "{:?}",
        stderr(&output)
    );
    assert_no_token_leak(&output);
}
