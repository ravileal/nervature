//! Task 4 — `nrv pipeline run` (RED antes do GREEN).
//!
//! Hub fake em TCP local (mesmo padrão de `tests/nrv_nginx.rs`): grava cada request e devolve o
//! contrato fixado. O manifesto local roda em tempdir via `Command::current_dir`; o token só pode
//! aparecer no header `x-mesh-token`, nunca em stdout/stderr/URL.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "pipeline-cli-token";
const RUN_JSON: &str = r#"{"run_id":7,"applied":true,"hash":"abc"}"#;

/// Terminal `GET /pipeline-runs/7` for the healthy fixture (one succeeded step).
const RUN_SUCCEEDED_JSON: &str = r#"{"run":{"id":7,"pipeline_slug":"anime-tracker","status":"succeeded","error":null},"steps":[{"name":"capture","status":"succeeded","exit_code":0,"output":"ok","error":null}]}"#;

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
                if request.method == "GET" && base_path(&request.path) == "/health" {
                    write_response(&mut stream, 200, r#"{"ok":true}"#);
                    continue;
                }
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
            } else if request.method == "GET" && base_path(&request.path) == "/pipeline-runs/7" {
                (200, RUN_SUCCEEDED_JSON.to_string())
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
        .env_remove("MESH_TOKEN_FILE")
        .env_remove("NERVATURE_STATE_DIR")
        .env("HOME", dir)
        .env("NERV_PIPELINE_POLL_MS", "10")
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

    // Default follow: POST /nerv/run + the terminal GET /pipeline-runs/7 poll.
    let requests = wait_requests(&hub, 2);
    assert_eq!(requests.len(), 2, "requests: {:?}", requests);
    assert_eq!(requests[1].method, "GET");
    assert_eq!(requests[1].path, "/pipeline-runs/7");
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
        .env_remove("MESH_TOKEN_FILE")
        .env_remove("NERVATURE_STATE_DIR")
        .env("HOME", dir.path())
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

// ---------------------------------------------------------------------------------------------
// Spec 3 (ids 9+15): follow do run ate o terminal, erro detalhado, --detach, Ctrl-C.
// ---------------------------------------------------------------------------------------------

/// Hub que responde ao follow com uma sequencia roteada de `GET /pipeline-runs/7`.
fn sequence_hub(polls: Vec<&'static str>) -> FakeHub {
    let counter = Arc::new(AtomicUsize::new(0));
    FakeHub::start(move |request| {
        if request.method == "POST" && base_path(&request.path) == "/nerv/run" {
            (202, RUN_JSON.to_string())
        } else if request.method == "GET" && base_path(&request.path) == "/pipeline-runs/7" {
            let idx = counter.fetch_add(1, Ordering::SeqCst);
            let body = polls[idx.min(polls.len() - 1)];
            (200, body.to_string())
        } else {
            (404, r#"{"error":"not_found"}"#.to_string())
        }
    })
}

fn poll_count(hub: &FakeHub) -> usize {
    hub.requests()
        .iter()
        .filter(|r| r.method == "GET" && base_path(&r.path) == "/pipeline-runs/7")
        .count()
}

const POLL_RUNNING_STEP_OK: &str = r#"{"run":{"id":7,"status":"running","error":null},"steps":[{"name":"capture","status":"succeeded","output":"ok","error":null},{"name":"sync","status":"running","output":"","error":null}]}"#;
const POLL_RUNNING: &str = r#"{"run":{"id":7,"status":"running","error":null},"steps":[{"name":"capture","status":"running","output":"","error":null}]}"#;

// 13. Follow: sucesso intermediario de stage NAO encerra; so o terminal do run encerra (exit 0).
#[test]
fn follow_waits_until_run_terminal_success() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = sequence_hub(vec![
        POLL_RUNNING_STEP_OK,
        POLL_RUNNING_STEP_OK,
        RUN_SUCCEEDED_JSON,
    ]);

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(poll_count(&hub), 3, "CLI encerrou antes do terminal do run");
    assert!(
        stdout(&output).contains("\"succeeded\""),
        "stdout: {}",
        stdout(&output)
    );
    assert!(
        hub.requests()
            .iter()
            .all(|r| r.token.as_deref() == Some(TOKEN)),
        "toda request (inclusive polling) leva o token no header"
    );
    assert_no_token_leak(&output);
}

// 14. Follow: falha do run -> stderr detalhado (etapa+erro+cauda), exit != 0, sem token.
#[test]
fn follow_failure_prints_stage_error_and_exits_nonzero() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    const FAILED: &str = r#"{"run":{"id":7,"status":"failed","error":"exit 3"},"steps":[{"name":"capture","status":"failed","exit_code":3,"output":"primeira linha\nERRO_DETALHADO_AQUI","error":"boom-capture"}]}"#;
    let hub = sequence_hub(vec![POLL_RUNNING, FAILED]);

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_ne!(output.status.code(), Some(0), "falha nao pode sair 0");
    let err = stderr(&output);
    assert!(err.contains("capture"), "etapa que falhou ausente: {err}");
    assert!(err.contains("boom-capture"), "erro da etapa ausente: {err}");
    assert!(
        err.contains("ERRO_DETALHADO_AQUI"),
        "cauda da saida ausente: {err}"
    );
    assert!(err.contains("o que houve"), "cabeca PT-BR ausente: {err}");
    assert!(err.contains("o que fazer"), "acao corretiva ausente: {err}");
    assert_no_token_leak(&output);
}

// 15. --detach (e alias --no-wait): retorna imediato com run_id, zero polling.
#[test]
fn detach_returns_immediately_without_polling() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = sequence_hub(vec![POLL_RUNNING]);

    let output = cli_in(dir.path(), &hub, &["pipeline", "run", "--detach"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let parsed: serde_json::Value =
        serde_json::from_str(stdout(&output).trim()).expect("stdout deve ser JSON com run_id");
    assert_eq!(
        parsed["run_id"],
        serde_json::json!(7),
        "stdout: {}",
        stdout(&output)
    );
    assert_eq!(poll_count(&hub), 0, "detach nao pode fazer polling");

    let hub2 = sequence_hub(vec![POLL_RUNNING]);
    let output2 = cli_in(dir.path(), &hub2, &["pipeline", "run", "--no-wait"]);
    assert_eq!(
        output2.status.code(),
        Some(0),
        "stderr: {}",
        stderr(&output2)
    );
    assert_eq!(poll_count(&hub2), 0, "--no-wait nao pode fazer polling");
    assert_no_token_leak(&output);
}

// 16. HTTP 400 com detail: stderr expoe codigo+detail+acao corretiva (allowlist), exit 4.
#[test]
fn http_400_detail_is_shown_with_corrective_action() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::start(|_| {
        (
            400,
            r#"{"error":"source_not_allowed","detail":"source \"https://raw.githubusercontent.com/evil/repo/v1/nerv.json\" is not in the hub allowlist"}"#.to_string(),
        )
    });

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    let err = stderr(&output);
    assert!(err.contains("source_not_allowed"), "codigo ausente: {err}");
    assert!(err.contains("evil/repo"), "detail do hub ausente: {err}");
    assert!(
        err.contains("nerv_sources"),
        "acao corretiva (allowlist) ausente: {err}"
    );
    assert!(err.contains("o que fazer"), "rotulo de acao ausente: {err}");
    assert_no_token_leak(&output);
}

// 17. --json: um unico objeto final parseavel, com status/error alem de applied/hash/run_id.
#[test]
fn json_mode_emits_single_final_object_with_status() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = sequence_hub(vec![POLL_RUNNING, RUN_SUCCEEDED_JSON]);

    let output = cli_in(dir.path(), &hub, &["--json", "pipeline", "run"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let parsed: serde_json::Value = serde_json::from_str(stdout(&output).trim())
        .expect("stdout --json deve ser um objeto unico");
    assert_eq!(parsed["run_id"], serde_json::json!(7));
    assert_eq!(parsed["applied"], serde_json::json!(true));
    assert_eq!(parsed["status"], serde_json::json!("succeeded"));
    assert!(
        parsed["error"].is_null(),
        "error deve ser null no sucesso: {parsed}"
    );
    assert_no_token_leak(&output);
}

// 18. Ctrl-C durante o follow: desanexa, imprime run_id/instrucao e sai; run continua no hub.
#[cfg(unix)]
#[test]
fn ctrl_c_detaches_with_run_id_instruction() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = sequence_hub(vec![POLL_RUNNING]);

    let mut child = Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .env("NERVATURE_TOKEN", TOKEN)
        .env_remove("MESH_TOKEN_FILE")
        .env_remove("NERVATURE_STATE_DIR")
        .env("HOME", dir.path())
        .env("NERV_PIPELINE_POLL_MS", "10")
        .current_dir(dir.path())
        .args(["--base-url", &hub.base_url, "pipeline", "run"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn nrv");

    // Espera o CLI entrar no follow (primeiro GET registrado) e interrompe com SIGINT.
    let deadline = Instant::now() + Duration::from_secs(5);
    while poll_count(&hub) == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(poll_count(&hub) >= 1, "CLI nunca fez polling");
    let status = Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .expect("kill -INT");
    assert!(status.success(), "kill -INT falhou");

    let started = Instant::now();
    let output = loop {
        match child.try_wait().expect("try_wait") {
            Some(_) => break child.wait_with_output().expect("wait_with_output"),
            None if started.elapsed() > Duration::from_secs(5) => {
                child.kill().expect("kill apos timeout");
                panic!("CLI nao desanexou em 5s apos SIGINT");
            }
            None => std::thread::sleep(Duration::from_millis(20)),
        }
    };
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let combined = format!("{}{}", stdout(&output), stderr(&output));
    assert!(
        combined.contains('7'),
        "run_id ausente na instrucao de detach: {combined}"
    );
    assert!(!combined.contains(TOKEN), "token vazou: {combined}");
}

// 19. Status desconhecido/ausente no poll: erro de protocolo imediato, nunca poll infinito.
#[test]
fn follow_unknown_status_is_protocol_error_not_hang() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    const WEIRD: &str = r#"{"run":{"id":7,"status":"weird","error":null},"steps":[]}"#;
    let hub = sequence_hub(vec![WEIRD]);

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(1), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("protocol error"),
        "erro deve nomear o protocolo: {}",
        stderr(&output)
    );
    assert_no_token_leak(&output);
}

// 20. Stage concluido no meio do run: a saida do stage aparece no stderr ao concluir (nao-TTY, sem ANSI).
#[test]
fn follow_surfaces_finished_stage_output_before_run_ends() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    const RUNNING_DONE: &str = r#"{"run":{"id":7,"status":"running","error":null},"steps":[{"name":"capture","status":"succeeded","output":"saida-do-stage\nultima-linha-do-stage","error":null},{"name":"sync","status":"running","output":"","error":null}]}"#;
    const RUNNING_SYNC: &str = r#"{"run":{"id":7,"status":"running","error":null},"steps":[{"name":"capture","status":"running","output":"","error":null}]}"#;
    let hub = sequence_hub(vec![RUNNING_SYNC, RUNNING_DONE, RUN_SUCCEEDED_JSON]);

    let output = cli_in(dir.path(), &hub, &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let err = stderr(&output);
    assert!(err.contains("capture"), "transicao do stage visivel: {err}");
    assert!(
        err.contains("ultima-linha-do-stage"),
        "saida do stage ao concluir ausente: {err}"
    );
    assert!(
        !err.contains("\u{1b}["),
        "nao-TTY nao pode ter ANSI: {err:?}"
    );
    assert_no_token_leak(&output);
}
