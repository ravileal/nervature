//! Task 4 — `nrv mdns address <nome>` (RED antes do GREEN).
//!
//! Hub falso em TCP local: devolve o contrato de `GET /mdns/address` e grava
//! cada request para provar que o token vai só no header, nunca na query.

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "mdns-cli-token";
const DOMAIN: &str = "ravipc-cachy.local";
const ADDRESS: &str = "192.168.1.12";

#[derive(Debug, Clone, PartialEq)]
struct Recorded {
    path: String,
    token: Option<String>,
}

struct FakeHub {
    base_url: String,
    requests: Arc<Mutex<Vec<Recorded>>>,
}

impl FakeHub {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake hub");
        let port = listener.local_addr().expect("addr").port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let request = read_request(&mut stream);
                let (status, body) = response_for(&request.path, request.token.as_deref());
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
    let path = line.split_whitespace().nth(1).unwrap_or("").to_string();
    let mut token = None;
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
        }
    }
    Recorded { path, token }
}

fn name_from(path: &str) -> Option<&str> {
    path.split_once("name=").map(|(_, name)| name)
}

fn response_for(path: &str, token: Option<&str>) -> (u16, String) {
    if token != Some(TOKEN) {
        return (401, r#"{"error":"unauthorized"}"#.to_string());
    }
    match name_from(path) {
        Some("plex") => (
            200,
            format!(
                r#"{{"name":"plex","fqdn":"plex.{DOMAIN}","address":"{ADDRESS}","domain":"{DOMAIN}"}}"#
            ),
        ),
        Some("broken") => (200, "not json".to_string()),
        Some("half") => (200, r#"{"name":"half"}"#.to_string()),
        _ => (404, r#"{"error":"not_found"}"#.to_string()),
    }
}

fn write_response(stream: &mut TcpStream, status: u16, body: &str) {
    let reason = match status {
        200 => "OK",
        401 => "Unauthorized",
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

#[test]
fn prints_fqdn_and_address_and_sends_token_only_in_header() {
    let hub = FakeHub::start();
    let output = cli(&hub, &["mdns", "address", "plex"]);

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(
        stdout(&output).trim_end(),
        format!("plex.{DOMAIN} {ADDRESS}"),
        "saída padrão deve ser `<fqdn> <address>`"
    );
    assert!(
        !stderr(&output).contains(TOKEN) && !stdout(&output).contains(TOKEN),
        "token vazou na saída"
    );

    let requests = wait_requests(&hub, 1);
    assert_eq!(requests.len(), 1, "uma única chamada ao hub");
    assert_eq!(requests[0].path, "/mdns/address?name=plex");
    assert!(
        !requests[0].path.contains(TOKEN),
        "token nunca na query: {}",
        requests[0].path
    );
    assert_eq!(
        requests[0].token.as_deref(),
        Some(TOKEN),
        "token deve ir no header x-mesh-token"
    );
}

#[test]
fn json_flag_prints_the_compact_hub_json_deterministically() {
    let hub = FakeHub::start();
    let first = cli(&hub, &["mdns", "address", "plex", "--json"]);
    let second = cli(&hub, &["mdns", "address", "plex", "--json"]);

    assert_eq!(first.status.code(), Some(0), "stderr: {}", stderr(&first));
    assert_eq!(second.status.code(), Some(0), "stderr: {}", stderr(&second));
    assert_eq!(
        stdout(&first),
        stdout(&second),
        "--json deve ser determinístico entre execuções"
    );
    let line = stdout(&first);
    assert_eq!(
        line.lines().count(),
        1,
        "JSON compacto em uma linha: {line}"
    );
    let value: serde_json::Value = serde_json::from_str(line.trim_end()).expect("json válido");
    assert_eq!(value["name"], "plex");
    assert_eq!(value["fqdn"], format!("plex.{DOMAIN}"));
    assert_eq!(value["address"], ADDRESS);
    assert_eq!(value["domain"], DOMAIN);
    assert_eq!(
        value.as_object().expect("objeto").len(),
        4,
        "JSON do hub sem chaves extras: {value}"
    );
}

#[test]
fn missing_token_is_config_error_3_and_never_calls_the_hub() {
    let hub = FakeHub::start();
    let output = Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .args(["--base-url", &hub.base_url, "mdns", "address", "plex"])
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
fn not_found_maps_to_network_exit_code_4() {
    let hub = FakeHub::start();
    let output = cli(&hub, &["mdns", "address", "absent"]);

    assert_eq!(
        output.status.code(),
        Some(4),
        "404 é família de rede: {}",
        stderr(&output)
    );
    assert!(
        stderr(&output).contains("404") && stderr(&output).contains("not_found"),
        "erro deve dizer 404 not_found: {}",
        stderr(&output)
    );
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
}

#[test]
fn invalid_json_maps_to_protocol_exit_code_1() {
    let hub = FakeHub::start();
    let output = cli(&hub, &["mdns", "address", "broken"]);

    assert_eq!(
        output.status.code(),
        Some(1),
        "JSON inválido é protocolo: {}",
        stderr(&output)
    );
    assert!(
        stderr(&output).to_lowercase().contains("json"),
        "erro deve citar JSON: {}",
        stderr(&output)
    );
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
}

#[test]
fn response_without_fqdn_or_address_is_protocol_exit_code_1() {
    let hub = FakeHub::start();
    let output = cli(&hub, &["mdns", "address", "half"]);

    assert_eq!(
        output.status.code(),
        Some(1),
        "resposta incompleta é protocolo: {}",
        stderr(&output)
    );
    assert!(
        stderr(&output).contains("fqdn") && stderr(&output).contains("address"),
        "erro deve nomear os campos: {}",
        stderr(&output)
    );
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
}

#[test]
fn token_flag_works_when_the_env_is_absent() {
    let hub = FakeHub::start();
    let output = Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .args([
            "--base-url",
            &hub.base_url,
            "--token",
            TOKEN,
            "mdns",
            "address",
            "plex",
        ])
        .output()
        .expect("executar nrv");

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(
        stdout(&output).trim_end(),
        format!("plex.{DOMAIN} {ADDRESS}")
    );
    let requests = wait_requests(&hub, 1);
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
}

#[test]
fn name_is_url_encoded_on_the_wire() {
    let hub = FakeHub::start();
    let output = cli(&hub, &["mdns", "address", "a b"]);

    // Nome fora do bloco: 404, mas o request prova a codificação.
    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    let requests = wait_requests(&hub, 1);
    assert_eq!(requests[0].path, "/mdns/address?name=a%20b");
}
