//! Task 7 — `nrv pipeline queue|cancel|events|subscriptions|subscribe|unsubscribe` (RED antes do GREEN).
//!
//! Hub fake em TCP local (mesmo padrão de `tests/nrv_pipeline_run.rs`): grava cada request e
//! devolve o contrato fixado pelo desenho (seção Superfícies) e pelo spec/49. O token só pode
//! aparecer no header `x-mesh-token`, nunca em stdout/stderr/URL; o segredo de inscrição só pode
//! viajar no corpo POST (lido de `--secret-file`), nunca em argv/URL/log/saída.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

const TOKEN: &str = "queue-cli-token";
const SECRET: &str = "hook-secret-valor-unico";

/// Contrato do desenho: `GET /pipeline-queue` com pipelines/runs/locks.
const QUEUE_JSON: &str = r#"{
  "pipelines": [
    {"slug": "anime-tracker", "service": "anideck", "stack": "anime2",
     "locks": ["stack:anime2", "volume:event-hub-gates-work"],
     "depends_on": [{"pipeline": "nervature-release", "service": "hub", "health_url": "http://anime2-hub:8095/ready"}]},
    {"slug": "hub-sync", "service": "hub", "stack": null, "locks": [], "depends_on": []}
  ],
  "runs": [
    {"id": 7, "pipeline": "anime-tracker", "status": "waiting_lock",
     "commit": "abc1234def", "environment": "gated",
     "waiting_reason": "lock busy: stack:anime2 (run 6)",
     "blocked_on": {"resources": [{"resource": "stack:anime2", "run_id": 6, "pipeline": "locker", "expires_at": "2026-12-19T18:01:00Z"}]}}
  ],
  "locks": [
    {"resource": "stack:anime2", "run_id": 6, "pipeline": "locker",
     "expires_at": "2026-12-19T18:01:00Z", "renewed_at": "2026-12-19T17:59:00Z"}
  ]
}"#;

const QUEUE_EMPTY_JSON: &str =
    r#"{"pipelines": [], "runs": [], "locks": []}"#;

const EVENTS_JSON: &str = r#"{"events": [
  {"id": 42, "type": "pipeline.blocked", "timestamp": "2026-12-19T18:00:00Z", "run_id": 7,
   "pipeline": "anime-tracker", "service": "anideck", "stack": "anime2", "environment": "gated",
   "commit": null, "stage": null, "status": "waiting_lock", "error": null, "code": "dependency_unmet",
   "blocked_on": {"dependencies": []}, "payload": {}},
  {"id": 43, "type": "pipeline.started", "timestamp": "2026-12-19T18:00:05Z", "run_id": 7,
   "pipeline": "anime-tracker", "service": "anideck", "stack": "anime2", "environment": "gated",
   "commit": "abc1234def", "stage": null, "status": "running", "error": null, "code": null,
   "payload": {}}
], "next_since": 43, "has_more": false}"#;

const EVENTS_EMPTY_JSON: &str = r#"{"events": [], "next_since": 41, "has_more": false}"#;

/// Lista de inscrições sem secret (contrato spec/49); a entrada 2 traz um campo `secret`
/// proposital para provar que o CLI nunca o imprime (redação em profundidade).
const SUBSCRIPTIONS_JSON: &str = r#"[
  {"id": 1, "name": null, "channel_kind": "chat", "channel": "ops",
   "filters": {"pipeline": "anime-tracker"}, "enabled": true,
   "created_at": "2026-12-19T17:00:00Z", "updated_at": "2026-12-19T17:00:00Z"},
  {"id": 2, "name": "webhook", "channel_kind": "http", "channel": "https://hooks.example/x",
   "filters": {}, "enabled": true, "secret": "SUPER-SECRET-NAO-DEVE-Aparecer",
   "created_at": "2026-12-19T17:05:00Z", "updated_at": "2026-12-19T17:05:00Z"}
]"#;

const SUBSCRIBE_RESULT_JSON: &str =
    r#"{"id": 3, "channel_kind": "http", "channel": "https://hooks.example/x", "filters": {"pipeline": "anime-tracker", "types": ["pipeline.queued", "pipeline.finished"]}, "enabled": true, "name": "minha-sub", "created_at": "2026-12-19T17:10:00Z"}"#;

const CANCEL_OK_JSON: &str =
    r#"{"run_id": 7, "status": "cancelled", "cancel_requested": true}"#;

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

fn base_path(path: &str) -> &str {
    path.split('?').next().unwrap_or(path)
}

fn query_of(path: &str) -> Option<&str> {
    path.split_once('?').map(|(_, query)| query)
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
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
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

fn cli_in(hub: &FakeHub, args: &[&str]) -> Output {
    let dir = tempfile::tempdir().expect("tempdir");
    cli_in_dir(dir.path(), hub, args)
}

fn cli_in_dir(dir: &std::path::Path, hub: &FakeHub, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .env("NERVATURE_TOKEN", TOKEN)
        .env_remove("MESH_TOKEN_FILE")
        .env_remove("NERVATURE_STATE_DIR")
        .env("HOME", dir)
        .current_dir(dir)
        .args(["--base-url", &hub.base_url])
        .args(args)
        .output()
        .expect("executar nrv")
}

/// Cli sem token (flag/env/arquivo): para provar exit 3 com zero requests.
fn cli_in_no_token(dir: &std::path::Path, hub: &FakeHub, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .env_remove("MESH_TOKEN_FILE")
        .env_remove("NERVATURE_STATE_DIR")
        .env("HOME", dir)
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

fn assert_no_token_leak(output: &Output) {
    assert!(
        !stderr(output).contains(TOKEN) && !stdout(output).contains(TOKEN),
        "token vazou na saída: stdout={:?} stderr={:?}",
        stdout(output),
        stderr(output)
    );
}

// ---------------------------------------------------------------------------------------------
// CHK-2: `nrv pipeline queue`
// ---------------------------------------------------------------------------------------------

#[test]
fn queue_json_prints_pipelines_runs_and_locks() {
    let hub = FakeHub::start(|request| {
        if request.method == "GET" && base_path(&request.path) == "/pipeline-queue" {
            (200, QUEUE_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    let output = cli_in(&hub, &["pipeline", "queue", "--json"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));

    let requests = hub.requests();
    assert_eq!(requests.len(), 1, "requests: {:?}", requests);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(base_path(&requests[0].path), "/pipeline-queue");
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));

    let value: serde_json::Value = serde_json::from_str(stdout(&output).trim()).expect("stdout JSON");
    // pipelines com service/stack/locks/depends_on
    assert_eq!(value["pipelines"][0]["slug"], "anime-tracker");
    assert_eq!(value["pipelines"][0]["service"], "anideck");
    assert_eq!(value["pipelines"][0]["stack"], "anime2");
    assert_eq!(value["pipelines"][0]["locks"][1], "volume:event-hub-gates-work");
    assert_eq!(value["pipelines"][0]["depends_on"][0]["pipeline"], "nervature-release");
    // run não terminal com status/bloqueador/commit
    assert_eq!(value["runs"][0]["id"], 7);
    assert_eq!(value["runs"][0]["status"], "waiting_lock");
    assert_eq!(value["runs"][0]["commit"], "abc1234def");
    assert!(value["runs"][0]["waiting_reason"]
        .as_str()
        .unwrap_or("")
        .contains("stack:anime2"));
    // lock com holder/expiração
    assert_eq!(value["locks"][0]["resource"], "stack:anime2");
    assert_eq!(value["locks"][0]["run_id"], 6);
    assert_eq!(value["locks"][0]["pipeline"], "locker");
    assert_eq!(value["locks"][0]["expires_at"], "2026-12-19T18:01:00Z");
    assert_no_token_leak(&output);
}

#[test]
fn queue_json_is_deterministic_across_runs() {
    let hub = FakeHub::start(|request| {
        if base_path(&request.path) == "/pipeline-queue" {
            (200, QUEUE_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    let first = cli_in(&hub, &["pipeline", "queue", "--json"]);
    let second = cli_in(&hub, &["pipeline", "queue", "--json"]);
    assert_eq!(first.status.code(), Some(0));
    assert_eq!(second.status.code(), Some(0));
    assert_eq!(
        stdout(&first), stdout(&second),
        "saída --json precisa ser byte-a-byte determinística"
    );
}

#[test]
fn queue_human_output_names_blocker_lock_holder_and_expiry() {
    let hub = FakeHub::start(|request| {
        if base_path(&request.path) == "/pipeline-queue" {
            (200, QUEUE_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    let output = cli_in(&hub, &["pipeline", "queue"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("anime-tracker"), "{text}");
    assert!(text.contains("service=anideck"), "{text}");
    assert!(text.contains("stack=anime2"), "{text}");
    assert!(
        text.contains("stack:anime2,volume:event-hub-gates-work"),
        "locks na linha da pipeline: {text}"
    );
    assert!(text.contains("depends_on=nervature-release"), "{text}");
    // run bloqueado com motivo e commit
    assert!(text.contains("#7"), "{text}");
    assert!(text.contains("waiting_lock"), "{text}");
    assert!(text.contains("lock busy: stack:anime2 (run 6)"), "{text}");
    assert!(text.contains("commit=abc1234def"), "{text}");
    // lock com holder e expiração
    assert!(text.contains("holder=run 6"), "{text}");
    assert!(text.contains("expires_at=2026-12-19T18:01:00Z"), "{text}");
    assert_no_token_leak(&output);
}

#[test]
fn queue_empty_is_clean_and_negative() {
    let hub = FakeHub::start(|request| {
        if base_path(&request.path) == "/pipeline-queue" {
            (200, QUEUE_EMPTY_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    let output = cli_in(&hub, &["pipeline", "queue"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("pipelines: 0"), "{text}");
    assert!(text.contains("runs: 0"), "{text}");
    assert!(text.contains("locks: 0"), "{text}");
    // negativa: sem detalhes de bloqueio/holder quando a fila está limpa
    assert!(!text.contains("holder="), "{text}");
    assert!(!text.contains("blocked="), "{text}");
    assert!(!text.contains("#"), "{text}");

    let json_output = cli_in(&hub, &["pipeline", "queue", "--json"]);
    assert_eq!(json_output.status.code(), Some(0));
    let value: serde_json::Value =
        serde_json::from_str(stdout(&json_output).trim()).expect("stdout JSON");
    assert_eq!(value["pipelines"].as_array().unwrap().len(), 0);
    assert_eq!(value["runs"].as_array().unwrap().len(), 0);
    assert_eq!(value["locks"].as_array().unwrap().len(), 0);
}

#[test]
fn queue_protocol_error_exits_1() {
    let hub = FakeHub::start(|request| {
        if base_path(&request.path) == "/pipeline-queue" {
            (200, r#"{"unexpected": true}"#.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    let output = cli_in(&hub, &["pipeline", "queue"]);
    assert_eq!(output.status.code(), Some(1), "stderr: {}", stderr(&output));
    assert!(!stderr(&output).trim().is_empty(), "erro claro no stderr");
    assert_no_token_leak(&output);
}

// ---------------------------------------------------------------------------------------------
// CHK-3: `nrv pipeline cancel <run_id>`
// ---------------------------------------------------------------------------------------------

#[test]
fn cancel_posts_and_prints_resulting_state() {
    let hub = FakeHub::start(|request| {
        if request.method == "POST" && base_path(&request.path) == "/pipeline-runs/7/cancel" {
            (202, CANCEL_OK_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    let output = cli_in(&hub, &["pipeline", "cancel", "7"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let requests = hub.requests();
    assert_eq!(requests.len(), 1, "requests: {:?}", requests);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(base_path(&requests[0].path), "/pipeline-runs/7/cancel");
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
    assert!(!requests[0].path.contains(TOKEN), "token nunca na URL");
    let text = stdout(&output);
    assert!(text.contains("cancelled"), "{text}");
    assert!(text.contains("7"), "{text}");
    assert_no_token_leak(&output);

    // --json imprime o corpo
    let json_output = cli_in(&hub, &["pipeline", "cancel", "7", "--json"]);
    assert_eq!(json_output.status.code(), Some(0));
    let value: serde_json::Value =
        serde_json::from_str(stdout(&json_output).trim()).expect("stdout JSON");
    assert_eq!(value["run_id"], 7);
    assert_eq!(value["status"], "cancelled");
    assert_eq!(value["cancel_requested"], true);
}

#[test]
fn cancel_404_exits_nonzero_with_clear_message() {
    let hub = FakeHub::start(|request| {
        if request.method == "POST" && base_path(&request.path) == "/pipeline-runs/9/cancel" {
            (404, r#"{"error":"pipeline_run_not_found"}"#.to_string())
        } else {
            (500, r#"{"error":"unexpected"}"#.to_string())
        }
    });

    let output = cli_in(&hub, &["pipeline", "cancel", "9"]);
    assert_ne!(output.status.code(), Some(0), "404 precisa falhar");
    let message = stderr(&output);
    assert!(message.contains("404"), "{message}");
    assert!(
        message.contains("pipeline_run_not_found"),
        "mensagem clara com o código do hub: {message}"
    );
    assert_no_token_leak(&output);
}

#[test]
fn cancel_409_exits_nonzero_named() {
    let hub = FakeHub::start(|request| {
        if request.method == "POST" && base_path(&request.path) == "/pipeline-runs/8/cancel" {
            (
                409,
                r#"{"error":"run_not_cancellable","run_id":8,"status":"succeeded","cancel_requested":false}"#
                    .to_string(),
            )
        } else {
            (500, r#"{"error":"unexpected"}"#.to_string())
        }
    });

    let output = cli_in(&hub, &["pipeline", "cancel", "8"]);
    assert_ne!(output.status.code(), Some(0), "409 precisa falhar");
    let message = stderr(&output);
    assert!(message.contains("409"), "{message}");
    assert!(message.contains("run_not_cancellable"), "{message}");
    assert_no_token_leak(&output);
}

#[test]
fn cancel_without_token_sends_nothing() {
    let hub = FakeHub::start(|_request| (500, r#"{"error":"must_not_be_called"}"#.to_string()));
    let dir = tempfile::tempdir().expect("tempdir");

    let output = cli_in_no_token(dir.path(), &hub, &["pipeline", "cancel", "7"]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty(), "nenhuma chamada sem token");
    assert!(stderr(&output).to_lowercase().contains("token"), "{:?}", stderr(&output));
}

// ---------------------------------------------------------------------------------------------
// CHK-4: `nrv pipeline events`
// ---------------------------------------------------------------------------------------------

#[test]
fn events_sends_since_and_filters_and_prints_events() {
    let hub = FakeHub::start(|request| {
        if request.method == "GET" && base_path(&request.path) == "/pipeline-events" {
            (200, EVENTS_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    let output = cli_in(
        &hub,
        &[
            "pipeline", "events",
            "--since", "40",
            "--limit", "5",
            "--pipeline", "anime-tracker",
            "--service", "anideck",
            "--stack", "anime2",
            "--environment", "gated",
            "--run-id", "7",
            "--status", "waiting_lock",
            "--type", "pipeline.blocked",
            "--stage", "build",
        ],
    );
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));

    let requests = hub.requests();
    assert_eq!(requests.len(), 1, "requests: {:?}", requests);
    assert_eq!(requests[0].method, "GET");
    let query = query_of(&requests[0].path).expect("query string");
    for expected in [
        "since=40",
        "limit=5",
        "pipeline=anime-tracker",
        "service=anideck",
        "stack=anime2",
        "environment=gated",
        "run_id=7",
        "status=waiting_lock",
        "type=pipeline.blocked",
        "stage=build",
    ] {
        assert!(query.contains(expected), "query {query} sem {expected}");
    }
    assert!(!requests[0].path.contains(TOKEN), "token nunca na query");

    let text = stdout(&output);
    assert!(text.contains("#42"), "{text}");
    assert!(text.contains("pipeline.blocked"), "{text}");
    assert!(text.contains("#43"), "{text}");
    assert!(text.contains("pipeline.started"), "{text}");
    // paginação visível
    assert!(text.contains("next_since=43"), "{text}");
    assert!(text.contains("has_more=false"), "{text}");
    assert_no_token_leak(&output);
}

#[test]
fn events_json_is_deterministic_and_shows_pagination() {
    let hub = FakeHub::start(|request| {
        if base_path(&request.path) == "/pipeline-events" {
            (200, EVENTS_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    let first = cli_in(&hub, &["pipeline", "events", "--json"]);
    let second = cli_in(&hub, &["pipeline", "events", "--json"]);
    assert_eq!(first.status.code(), Some(0));
    assert_eq!(second.status.code(), Some(0));
    assert_eq!(stdout(&first), stdout(&second), "--json determinístico");

    let value: serde_json::Value = serde_json::from_str(stdout(&first).trim()).expect("stdout JSON");
    assert_eq!(value["next_since"], 43);
    assert_eq!(value["has_more"], false);
    assert_eq!(value["events"].as_array().unwrap().len(), 2);
    // ordem crescente por id preservada (sem reordenar de forma instável)
    assert_eq!(value["events"][0]["id"], 42);
    assert_eq!(value["events"][1]["id"], 43);
}

#[test]
fn events_empty_lists_zero_without_error() {
    let hub = FakeHub::start(|request| {
        if base_path(&request.path) == "/pipeline-events" {
            (200, EVENTS_EMPTY_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    let output = cli_in(&hub, &["pipeline", "events"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("events: 0"), "{text}");
    assert!(text.contains("next_since=41"), "{text}");
    assert!(!text.contains('#'), "nenhum evento impresso: {text}");
}

#[test]
fn events_invalid_arguments_exit_3_without_requests() {
    let hub = FakeHub::start(|_request| (500, r#"{"error":"must_not_be_called"}"#.to_string()));

    for args in [
        vec!["pipeline", "events", "--limit", "0"],
        vec!["pipeline", "events", "--run-id", "0"],
        vec!["pipeline", "events", "--limit", "-1"],
    ] {
        let output = cli_in(&hub, &args);
        assert_ne!(
            output.status.code(),
            Some(0),
            "{args:?} precisa falhar"
        );
    }
    assert!(hub.requests().is_empty(), "argumento inválido não toca o hub");
}

// ---------------------------------------------------------------------------------------------
// CHK-5: `subscribe` / `unsubscribe` / `subscriptions`
// ---------------------------------------------------------------------------------------------

#[test]
fn subscribe_reads_secret_from_file_and_never_prints_it() {
    let hub = FakeHub::start(|request| {
        if request.method == "POST"
            && base_path(&request.path) == "/pipeline-events/subscriptions"
        {
            (201, SUBSCRIBE_RESULT_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });
    let dir = tempfile::tempdir().expect("tempdir");
    let secret_path = dir.path().join("hook.secret");
    std::fs::write(&secret_path, format!("{SECRET}\n")).expect("write secret file");

    let output = cli_in_dir(
        dir.path(),
        &hub,
        &[
            "pipeline", "subscribe",
            "--channel-kind", "http",
            "--channel", "https://hooks.example/x",
            "--pipeline", "anime-tracker",
            "--types", "pipeline.queued,pipeline.finished",
            "--name", "minha-sub",
            "--idempotency-key", "chave-1",
            "--secret-file", secret_path.to_str().unwrap(),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));

    let requests = hub.requests();
    assert_eq!(requests.len(), 1, "requests: {:?}", requests);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(
        base_path(&requests[0].path),
        "/pipeline-events/subscriptions"
    );
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
    assert!(!requests[0].path.contains(SECRET), "segredo nunca na URL");

    let body: serde_json::Value =
        serde_json::from_str(&requests[0].body).expect("body JSON");
    assert_eq!(body["channel_kind"], "http");
    assert_eq!(body["channel"], "https://hooks.example/x");
    assert_eq!(body["filters"]["pipeline"], "anime-tracker");
    assert_eq!(body["filters"]["types"][0], "pipeline.queued");
    assert_eq!(body["filters"]["types"][1], "pipeline.finished");
    assert_eq!(body["name"], "minha-sub");
    assert_eq!(body["idempotency_key"], "chave-1");
    // segredo só no corpo, nunca em argv/URL/log/saída
    assert_eq!(body["secret"], SECRET);
    assert!(
        !stdout(&output).contains(SECRET) && !stderr(&output).contains(SECRET),
        "segredo vazou na saída: {:?} / {:?}",
        stdout(&output),
        stderr(&output)
    );
    // confirmação legível com o id; corpo é o único lugar onde o segredo pode existir
    let text = stdout(&output);
    assert!(text.contains("id=3"), "id da inscrição impresso: {text}");
    assert!(text.contains("channel=https://hooks.example/x"), "{text}");
    assert_no_token_leak(&output);

    // --json imprime o corpo sem secret
    let json_output = cli_in_dir(
        dir.path(),
        &hub,
        &[
            "pipeline", "subscribe", "--json",
            "--channel-kind", "chat",
            "--channel", "ops",
            "--secret-file", secret_path.to_str().unwrap(),
        ],
    );
    assert_eq!(json_output.status.code(), Some(0), "stderr: {}", stderr(&json_output));
    assert!(!stdout(&json_output).contains(SECRET));
}

#[test]
fn subscribe_missing_secret_file_sends_nothing() {
    let hub = FakeHub::start(|_request| (500, r#"{"error":"must_not_be_called"}"#.to_string()));
    let dir = tempfile::tempdir().expect("tempdir");
    let missing = dir.path().join("nao-existe.secret");

    let output = cli_in_dir(
        dir.path(),
        &hub,
        &[
            "pipeline", "subscribe",
            "--channel-kind", "http",
            "--channel", "https://hooks.example/x",
            "--secret-file", missing.to_str().unwrap(),
        ],
    );
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty(), "arquivo ausente não toca o hub");
}

#[test]
fn subscribe_invalid_channel_kind_is_rejected_without_requests() {
    let hub = FakeHub::start(|_request| (500, r#"{"error":"must_not_be_called"}"#.to_string()));

    let output = cli_in(
        &hub,
        &[
            "pipeline", "subscribe",
            "--channel-kind", "ftp",
            "--channel", "x",
        ],
    );
    assert_ne!(output.status.code(), Some(0), "channel-kind inválido falha");
    assert!(hub.requests().is_empty(), "nenhuma chamada");
}

#[test]
fn subscribe_without_token_sends_nothing() {
    let hub = FakeHub::start(|_request| (500, r#"{"error":"must_not_be_called"}"#.to_string()));
    let dir = tempfile::tempdir().expect("tempdir");

    let output = cli_in_no_token(
        dir.path(),
        &hub,
        &[
            "pipeline", "subscribe",
            "--channel-kind", "chat",
            "--channel", "ops",
        ],
    );
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty(), "sem token nada é enviado");
}

#[test]
fn subscribe_http_error_is_clear_and_redacted() {
    let hub = FakeHub::start(|request| {
        if request.method == "POST"
            && base_path(&request.path) == "/pipeline-events/subscriptions"
        {
            (400, r#"{"error":"invalid_channel_kind"}"#.to_string())
        } else {
            (500, r#"{"error":"unexpected"}"#.to_string())
        }
    });
    let dir = tempfile::tempdir().expect("tempdir");
    let secret_path = dir.path().join("hook.secret");
    std::fs::write(&secret_path, SECRET).expect("write secret file");

    let output = cli_in_dir(
        dir.path(),
        &hub,
        &[
            "pipeline", "subscribe",
            "--channel-kind", "http",
            "--channel", "https://hooks.example/x",
            "--secret-file", secret_path.to_str().unwrap(),
        ],
    );
    assert_ne!(output.status.code(), Some(0));
    let message = stderr(&output);
    assert!(message.contains("400"), "{message}");
    assert!(message.contains("invalid_channel_kind"), "{message}");
    assert!(!message.contains(SECRET), "segredo nunca na mensagem de erro");
    assert_no_token_leak(&output);
}

#[test]
fn subscriptions_lists_without_secret() {
    let hub = FakeHub::start(|request| {
        if request.method == "GET"
            && base_path(&request.path) == "/pipeline-events/subscriptions"
        {
            (200, SUBSCRIPTIONS_JSON.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    });

    // legível: campos conhecidos, nunca o secret
    let output = cli_in(&hub, &["pipeline", "subscriptions"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("subscriptions: 2"), "{text}");
    assert!(text.contains("id=1"), "{text}");
    assert!(text.contains("kind=chat"), "{text}");
    assert!(text.contains("channel=ops"), "{text}");
    assert!(text.contains("id=2"), "{text}");
    assert!(text.contains("https://hooks.example/x"), "{text}");
    assert!(
        !text.contains("SUPER-SECRET-NAO-DEVE-Aparecer"),
        "secret não pode aparecer na saída legível: {text}"
    );

    // --json: redação de profundidade mesmo se o servidor devolver `secret`
    let json_output = cli_in(&hub, &["pipeline", "subscriptions", "--json"]);
    assert_eq!(json_output.status.code(), Some(0));
    assert!(
        !stdout(&json_output).contains("SUPER-SECRET-NAO-DEVE-Aparecer"),
        "secret não pode aparecer no --json: {:?}",
        stdout(&json_output)
    );
    let value: serde_json::Value =
        serde_json::from_str(stdout(&json_output).trim()).expect("stdout JSON");
    assert_eq!(value.as_array().unwrap().len(), 2);
    assert_no_token_leak(&output);
}

#[test]
fn unsubscribe_deletes_and_confirms() {
    let hub = FakeHub::start(|request| {
        if request.method == "DELETE"
            && base_path(&request.path) == "/pipeline-events/subscriptions/3"
        {
            (204, String::new())
        } else if request.method == "DELETE"
            && base_path(&request.path) == "/pipeline-events/subscriptions/99"
        {
            (404, r#"{"error":"subscription_not_found"}"#.to_string())
        } else {
            (500, r#"{"error":"unexpected"}"#.to_string())
        }
    });

    let output = cli_in(&hub, &["pipeline", "unsubscribe", "3"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let requests = hub.requests();
    assert_eq!(requests.len(), 1, "requests: {:?}", requests);
    assert_eq!(requests[0].method, "DELETE");
    assert_eq!(
        base_path(&requests[0].path),
        "/pipeline-events/subscriptions/3"
    );
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
    assert!(stdout(&output).contains('3'), "confirmação com o id: {:?}", stdout(&output));
    assert_no_token_leak(&output);

    // --json confirma com objeto determinístico
    let json_output = cli_in(&hub, &["pipeline", "unsubscribe", "3", "--json"]);
    assert_eq!(json_output.status.code(), Some(0));
    let value: serde_json::Value =
        serde_json::from_str(stdout(&json_output).trim()).expect("stdout JSON");
    assert_eq!(value["deleted"], true);
    assert_eq!(value["id"], 3);

    // 404 → exit não-zero com mensagem clara
    let missing = cli_in(&hub, &["pipeline", "unsubscribe", "99"]);
    assert_ne!(missing.status.code(), Some(0));
    assert!(stderr(&missing).contains("404"), "{:?}", stderr(&missing));
    assert!(
        stderr(&missing).contains("subscription_not_found"),
        "{:?}",
        stderr(&missing)
    );
}

#[test]
fn unsubscribe_without_token_sends_nothing() {
    let hub = FakeHub::start(|_request| (500, r#"{"error":"must_not_be_called"}"#.to_string()));
    let dir = tempfile::tempdir().expect("tempdir");

    let output = cli_in_no_token(dir.path(), &hub, &["pipeline", "unsubscribe", "3"]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty(), "sem token nada é enviado");
}