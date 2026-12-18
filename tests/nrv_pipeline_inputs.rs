//! Task 4 — `nrv pipeline run` com os campos declarados em `pipeline.inputs`.
//!
//! O processo do CLI sempre roda com stdio em pipe, então `stdin` nunca é TTY: o caminho de
//! prompt é coberto pelos testes unitários do fake `Prompter` no próprio bin. Aqui ficam o
//! contrato não interativo (`--input`, `--values`, `NERVATURE_INPUT_*`, default), a recusa de
//! segredo em argv e a normalização `{inputs:{...}}` no corpo de `/nerv/run`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "pipeline-cli-token";
const RUN_JSON: &str = r#"{"run_id":11,"applied":true,"hash":"abc"}"#;

/// Terminal follow poll answer (spec 3): the CLI polls `GET /pipeline-runs/{id}` after the
/// POST, so the stub must answer it with a terminal run or the CLI follows forever.
const RUN_SUCCEEDED_JSON: &str = r#"{"run":{"id":11,"pipeline_slug":"anime-tracker","status":"succeeded","error":null},"steps":[{"name":"capture","status":"succeeded","exit_code":0,"output":"ok","error":null}]}"#;

const MANIFEST: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}]
  }]
}"#;

const MANIFEST_CLIP: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [{"name": "CLIP", "label": "Clip to capture", "required": true}]
  }]
}"#;

const MANIFEST_OPTIONAL: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [{"name": "CLIP", "label": "Clip to capture", "required": false}]
  }]
}"#;

const MANIFEST_TYPES: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [
      {"name": "MODE", "label": "Mode", "kind": "select", "required": true, "options": ["fast", "slow"]},
      {"name": "DRY", "label": "Dry run?", "kind": "confirm", "required": true}
    ]
  }]
}"#;

const MANIFEST_DEFAULT: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [{"name": "LIMIT", "label": "Limit", "required": true, "default": "10"}]
  }]
}"#;

const MANIFEST_SECRET: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [{"name": "TOKEN", "label": "API token", "kind": "secret", "required": true}]
  }]
}"#;

#[derive(Debug, Clone, PartialEq)]
struct Recorded {
    method: String,
    path: String,
    token: Option<String>,
    body: String,
}

struct FakeHub {
    base_url: String,
    requests: Arc<Mutex<Vec<Recorded>>>,
}

impl FakeHub {
    fn healthy() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake hub");
        let port = listener.local_addr().expect("addr").port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let request = read_request(&mut stream);
                let path = request.path.split('?').next().unwrap_or(&request.path);
                let (status, body) = if request.method == "GET" && path == "/health" {
                    (200, r#"{"ok":true}"#.to_string())
                } else if request.method == "GET" && path == "/pipeline-runs/11" {
                    (200, RUN_SUCCEEDED_JSON.to_string())
                } else {
                    (202, RUN_JSON.to_string())
                };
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
        self.requests
            .lock()
            .expect("lock requests")
            .iter()
            .filter(|request| !(request.method == "GET" && request.path == "/health"))
            .cloned()
            .collect()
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
    let reason = if status == 202 { "Accepted" } else { "OK" };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(response.as_bytes())
        .expect("write response");
    stream.flush().expect("flush response");
}

fn cli(dir: &std::path::Path, hub: &FakeHub, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nervature-cli"));
    command
        .env_remove("NERVATURE_TOKEN")
        .env("NERVATURE_TOKEN", TOKEN)
        .env_remove("NERVATURE_INPUT_CLIP")
        .env_remove("NERVATURE_INPUT_LIMIT")
        .env_remove("NERVATURE_INPUT_MODE")
        .env_remove("NERVATURE_INPUT_DRY")
        .env_remove("NERVATURE_INPUT_TOKEN")
        .env_remove("MESH_TOKEN_FILE")
        .env_remove("NERVATURE_STATE_DIR")
        .env("HOME", dir)
        .current_dir(dir)
        .args(["--base-url", &hub.base_url, "pipeline", "run"])
        .args(args);
    for (key, value) in env {
        command.env(key, value);
    }
    command.output().expect("executar nrv")
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).to_string()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

fn write_manifest(dir: &std::path::Path, text: &str) {
    std::fs::write(dir.join("nerv.json"), text).expect("write nerv.json");
}

fn write_values(dir: &std::path::Path, text: &str) -> String {
    let path = dir.join("values.json");
    std::fs::write(&path, text).expect("write values.json");
    path.display().to_string()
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

fn body_inputs(request: &Recorded) -> serde_json::Value {
    let body: serde_json::Value = serde_json::from_str(&request.body).expect("body JSON");
    body.get("input")
        .and_then(|input| input.get("inputs"))
        .cloned()
        .unwrap_or_else(|| panic!("corpo sem input.inputs: {body}"))
}

fn assert_no_token_leak(output: &Output) {
    assert!(
        !stderr(output).contains(TOKEN) && !stdout(output).contains(TOKEN),
        "token vazou na saída: stdout={:?} stderr={:?}",
        stdout(output),
        stderr(output)
    );
}

// 1. Sem TTY, campo obrigatório sem valor em nenhuma fonte: exit 3 e nada vai ao hub.
#[test]
fn no_tty_required_without_value_exits_3_without_requests() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_CLIP);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &[], &[]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("CLIP"),
        "o campo faltante é nomeado: {:?}",
        stderr(&output)
    );
    assert!(hub.requests().is_empty(), "nada vai ao hub");
    assert_no_token_leak(&output);
}

// 2. `--input NOME=valor` chega normalizado em `input.inputs`.
#[test]
fn input_flag_normalizes_values_into_inputs() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_CLIP);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &["--input", "CLIP=anime-01"], &[]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));

    // POST /nerv/run + the follow's terminal GET (output() returns only after the follow).
    let requests = wait_requests(&hub, 2);
    assert_eq!(requests.len(), 2, "requests: {:?}", requests);
    assert_eq!(requests[1].method, "GET");
    assert_eq!(requests[1].path, "/pipeline-runs/11");
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path, "/nerv/run");
    let body: serde_json::Value = serde_json::from_str(&requests[0].body).expect("body JSON");
    assert_eq!(body["pipeline"], "anime-tracker");
    assert_eq!(body_inputs(&requests[0])["CLIP"], "anime-01");
    assert_no_token_leak(&output);
}

// 3. `--values arquivo.json` plano é lido e normalizado.
#[test]
fn values_file_normalizes_plain_json() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_CLIP);
    let path = write_values(dir.path(), r#"{"CLIP":"from-values"}"#);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &["--values", &path], &[]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(
        body_inputs(&wait_requests(&hub, 1)[0])["CLIP"],
        "from-values"
    );
}

// 4. Precedência: `--input` vence `--values` e env.
#[test]
fn cli_input_beats_values_and_env() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_CLIP);
    let path = write_values(dir.path(), r#"{"CLIP":"from-values"}"#);
    let hub = FakeHub::healthy();

    let output = cli(
        dir.path(),
        &hub,
        &["--values", &path, "--input", "CLIP=from-cli"],
        &[("NERVATURE_INPUT_CLIP", "from-env")],
    );
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(body_inputs(&wait_requests(&hub, 1)[0])["CLIP"], "from-cli");
}

// 5. Precedência: `--values` vence env.
#[test]
fn values_beat_env() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_CLIP);
    let path = write_values(dir.path(), r#"{"CLIP":"from-values"}"#);
    let hub = FakeHub::healthy();

    let output = cli(
        dir.path(),
        &hub,
        &["--values", &path],
        &[("NERVATURE_INPUT_CLIP", "from-env")],
    );
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(
        body_inputs(&wait_requests(&hub, 1)[0])["CLIP"],
        "from-values"
    );
}

// 6. Sem TTY, o default do manifesto é aplicado pela CLI antes do POST (o hub sozinho daria
//    `missing_input` para `required` + default; a regra é do CLI).
#[test]
fn default_is_applied_without_tty_before_post() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_DEFAULT);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &[], &[]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(body_inputs(&wait_requests(&hub, 1)[0])["LIMIT"], "10");
}

// 7. `--input` para campo secret é recusado antes do POST; o valor não ecoa.
#[test]
fn secret_input_flag_is_rejected_before_post() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_SECRET);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &["--input", "TOKEN=s3cr3t-argv"], &[]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("TOKEN") && stderr(&output).contains("secret"),
        "recusa nomeia o campo secret: {:?}",
        stderr(&output)
    );
    assert!(
        !stdout(&output).contains("s3cr3t-argv"),
        "valor vazou em stdout"
    );
    assert!(
        !stderr(&output).contains("s3cr3t-argv"),
        "valor vazou em stderr"
    );
    assert!(hub.requests().is_empty(), "nada vai ao hub");
}

// 8. Sem TTY, segredo vem de `NERVATURE_INPUT_<NAME>`; vai no corpo e não aparece na saída.
#[test]
fn secret_from_env_is_sent_but_never_printed() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_SECRET);
    let hub = FakeHub::healthy();
    let secret = "s3cr3t-env-9f2";

    let output = cli(dir.path(), &hub, &[], &[("NERVATURE_INPUT_TOKEN", secret)]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_eq!(body_inputs(&wait_requests(&hub, 1)[0])["TOKEN"], secret);
    assert!(!stdout(&output).contains(secret), "segredo vazou em stdout");
    assert!(!stderr(&output).contains(secret), "segredo vazou em stderr");
    assert_no_token_leak(&output);
}

// 9. Campo não declarado em `--input` é erro 3, não silêncio.
#[test]
fn unknown_input_flag_exits_3() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_CLIP);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &["--input", "NOPE=x"], &[]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(stderr(&output).contains("NOPE"), "{:?}", stderr(&output));
    assert!(hub.requests().is_empty());
}

// 10. Campo não declarado no `--values` também é erro 3 antes do POST.
#[test]
fn values_unknown_field_exits_3() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_CLIP);
    let path = write_values(dir.path(), r#"{"NOPE":"x"}"#);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &["--values", &path], &[]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(stderr(&output).contains("NOPE"), "{:?}", stderr(&output));
    assert!(hub.requests().is_empty());
}

// 11. Select fora das options é recusado pela CLI antes do POST.
#[test]
fn select_invalid_option_exits_3() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_TYPES);
    let hub = FakeHub::healthy();

    let output = cli(
        dir.path(),
        &hub,
        &["--input", "MODE=bogus", "--input", "DRY=true"],
        &[],
    );
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(stderr(&output).contains("MODE"), "{:?}", stderr(&output));
    assert!(
        !stderr(&output).contains("bogus"),
        "valor vazou: {:?}",
        stderr(&output)
    );
    assert!(hub.requests().is_empty());
}

// 12. Confirm aceita "true"/"false" e é enviado como string; outro valor é erro 3.
#[test]
fn confirm_accepts_true_false_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_TYPES);
    let hub = FakeHub::healthy();

    let ok = cli(
        dir.path(),
        &hub,
        &["--input", "MODE=fast", "--input", "DRY=true"],
        &[],
    );
    assert_eq!(ok.status.code(), Some(0), "stderr: {}", stderr(&ok));
    let inputs = body_inputs(&wait_requests(&hub, 1)[0]);
    assert_eq!(inputs["MODE"], "fast");
    assert_eq!(inputs["DRY"], "true");

    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_TYPES);
    let hub = FakeHub::healthy();
    let bad = cli(
        dir.path(),
        &hub,
        &["--input", "MODE=fast", "--input", "DRY=maybe"],
        &[],
    );
    assert_eq!(bad.status.code(), Some(3), "stderr: {}", stderr(&bad));
    assert!(stderr(&bad).contains("DRY"), "{:?}", stderr(&bad));
    assert!(hub.requests().is_empty());
}

// 13. Pipeline sem `inputs` mantém o corpo exatamente como antes (sem chave `input`).
#[test]
fn pipeline_without_inputs_keeps_body_unchanged() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &[], &[]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let requests = wait_requests(&hub, 1);
    let body: serde_json::Value = serde_json::from_str(&requests[0].body).expect("body JSON");
    assert_eq!(body["namespace"], "anime2");
    assert_eq!(body["config"], MANIFEST);
    assert_eq!(body["pipeline"], "anime-tracker");
    assert!(body.get("input").is_none(), "corpo ganhou input: {body}");
}

// 14. `--input` em pipeline sem declaração é erro 3, não silêncio.
#[test]
fn input_flag_on_pipeline_without_declaration_exits_3() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &["--input", "X=1"], &[]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty());
}

// 15. Campo opcional ausente não entra no corpo.
#[test]
fn optional_missing_input_is_not_sent() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_OPTIONAL);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &[], &[]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let requests = wait_requests(&hub, 1);
    let body: serde_json::Value = serde_json::from_str(&requests[0].body).expect("body JSON");
    assert!(
        body.get("input").is_none(),
        "opcional vazio foi enviado: {body}"
    );
}

// 16b. Ramos de erro do `--values` falham com exit 3 e nenhum POST.
#[test]
fn values_file_errors_exit_3_without_post() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_CLIP);
    let hub = FakeHub::healthy();
    let invalid = write_values(dir.path(), "{not json");
    let array = write_values(dir.path(), "[]");
    let number = write_values(dir.path(), r#"{"CLIP": 3}"#);
    let missing = dir.path().join("absent.json").display().to_string();

    for path in [
        invalid.as_str(),
        array.as_str(),
        number.as_str(),
        missing.as_str(),
    ] {
        let output = cli(dir.path(), &hub, &["--values", path], &[]);
        assert_eq!(
            output.status.code(),
            Some(3),
            "path={path} stderr: {}",
            stderr(&output)
        );
        assert_no_token_leak(&output);
    }
    assert!(hub.requests().is_empty(), "nada vai ao hub");
}

// 16c. Segredo de env não vaza para a URL, para o stdout `--json` nem para o stderr.
#[test]
fn secret_never_reaches_the_request_url_or_json_output() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_SECRET);
    let hub = FakeHub::healthy();
    let secret = "s3cr3t-url-7c1";

    let output = cli(
        dir.path(),
        &hub,
        &["--json"],
        &[("NERVATURE_INPUT_TOKEN", secret)],
    );
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let requests = wait_requests(&hub, 1);
    assert_eq!(requests[0].path, "/nerv/run", "segredo na URL");
    assert!(
        !requests[0].path.contains(secret),
        "segredo na URL: {}",
        requests[0].path
    );
    let printed = format!("{}{}", stdout(&output), stderr(&output));
    assert!(!printed.contains(secret), "segredo na saída: {printed}");
    // Positive control: the value reached the body as declared input.
    assert_eq!(body_inputs(&requests[0])["TOKEN"], secret);
}

// 16. Segredo em `--values` também é recusado antes do POST; o valor não ecoa.
#[test]
fn secret_from_values_file_is_rejected_before_post() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(dir.path(), MANIFEST_SECRET);
    let path = write_values(dir.path(), r#"{"TOKEN":"s3cr3t-file"}"#);
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &["--values", &path], &[]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("TOKEN") && stderr(&output).contains("secret"),
        "{:?}",
        stderr(&output)
    );
    assert!(
        !stdout(&output).contains("s3cr3t-file"),
        "valor vazou em stdout"
    );
    assert!(
        !stderr(&output).contains("s3cr3t-file"),
        "valor vazou em stderr"
    );
    assert!(hub.requests().is_empty(), "nada vai ao hub");
}

// 17. Default token `$cwd`: resolvido para o diretorio de execucao do processo (tempdir),
// nunca enviado como literal ao hub.
#[test]
fn cwd_default_token_resolves_to_process_cwd_without_tty() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_manifest(
        dir.path(),
        r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [{"name": "DIR", "label": "Directory", "required": true, "default": "$cwd"}]
  }]
}"#,
    );
    let hub = FakeHub::healthy();

    let output = cli(dir.path(), &hub, &[], &[]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let expected = dir
        .path()
        .canonicalize()
        .expect("tempdir canonico")
        .to_string_lossy()
        .into_owned();
    let sent = body_inputs(&wait_requests(&hub, 1)[0])["DIR"]
        .as_str()
        .expect("DIR string")
        .to_string();
    assert_eq!(sent, expected);
    assert_ne!(sent, "$cwd", "token literal vazou para o corpo");
    assert_no_token_leak(&output);
}

// ---------------------------------------------------------------------------------------------
// Spec 10 (FRENTE A): token automatico por arquivo local, somente em base-url loopback.
// ---------------------------------------------------------------------------------------------

fn cli_home(dir: &std::path::Path, hub: &FakeHub, home: &std::path::Path, args: &[&str]) -> Output {
    cli_home_at(dir, &hub.base_url, home, args)
}

fn cli_home_at(
    dir: &std::path::Path,
    base_url: &str,
    home: &std::path::Path,
    args: &[&str],
) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .env_remove("NERVATURE_TOKEN")
        .env_remove("MESH_TOKEN_FILE")
        .env_remove("NERVATURE_STATE_DIR")
        .env("HOME", home)
        .current_dir(dir)
        .args(["--base-url", base_url])
        .args(args)
        .output()
        .expect("executar nrv")
}

fn write_home_token(home: &std::path::Path, value: &str) {
    let dir = home.join(".config/event-hub");
    std::fs::create_dir_all(&dir).expect("home config dir");
    std::fs::write(dir.join("mesh-token"), value).expect("token fixture");
}

// 18. Sem --token/env, com base loopback: o token vem do arquivo em $HOME/.config/event-hub/.
#[test]
fn token_falls_back_to_home_file_on_loopback() {
    let dir = tempfile::tempdir().expect("tempdir");
    let home = tempfile::tempdir().expect("home fake");
    write_manifest(dir.path(), MANIFEST);
    write_home_token(home.path(), "fixture-token-home\n");
    let hub = FakeHub::healthy();

    let output = cli_home(dir.path(), &hub, home.path(), &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let requests = wait_requests(&hub, 1);
    assert_eq!(requests[0].token.as_deref(), Some("fixture-token-home"));
    assert!(
        !stdout(&output).contains("fixture-token-home")
            && !stderr(&output).contains("fixture-token-home"),
        "valor do token vazou na saida"
    );
}

// 19. Base nao-loopback: o arquivo local NAO e lido; sem flag/env o erro e o de token ausente.
#[test]
fn token_file_is_not_read_for_non_loopback_base() {
    let dir = tempfile::tempdir().expect("tempdir");
    let home = tempfile::tempdir().expect("home fake");
    write_manifest(dir.path(), MANIFEST);
    write_home_token(home.path(), "fixture-token-home\n");
    let hub = FakeHub::healthy();

    let output = cli_home_at(
        dir.path(),
        "http://203.0.113.10:8097",
        home.path(),
        &["pipeline", "run"],
    );
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("token"),
        "erro deve nomear token: {}",
        stderr(&output)
    );
    assert!(
        hub.requests().is_empty(),
        "hub real nao-loopback nao e o stub; nada deve sair daqui"
    );
}

// 20. Loopback sem arquivo e sem flag/env: erro claro atual de token ausente.
#[test]
fn token_absent_everywhere_is_clear_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let home = tempfile::tempdir().expect("home fake vazio");
    write_manifest(dir.path(), MANIFEST);
    let hub = FakeHub::healthy();

    let output = cli_home(dir.path(), &hub, home.path(), &["pipeline", "run"]);
    assert_eq!(output.status.code(), Some(3), "stderr: {}", stderr(&output));
    assert!(hub.requests().is_empty());
}
