//! Task 5 of the online config reload: final `routes` swap, ephemeral reconcile and `nrv config
//! reload`.
//!
//! Hub side (real router + temp SQLite):
//! - the new `nerv_sources` allowlist is used by `POST /nerv/run` without a restart, and the old
//!   one stops authorizing (the slot is replaced, not merged);
//! - `EphemeralManager::reconcile` runs on reload, so a service added to the file exists in memory
//!   and one removed from the file is disabled in memory (the DB apply alone is not enough).
//!
//! CLI side (fake TCP hub): the report is printed and the exit code follows the contract —
//! `0` without `failed`, `5` when `failed` is not empty, `4` for HTTP/network failures — with the
//! token only in the `x-mesh-token` header.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use tokio::sync::watch;
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::ephemeral::EphemeralManager;
use nervature::mesh;
use nervature::routes::EventsConfig;

const TOKEN: &str = "reload-cli-token";

fn state(
    pool: SqlitePool,
    token: Option<&str>,
    config_path: PathBuf,
    routes: Option<Arc<EventsConfig>>,
    ephemeral: Option<Arc<EphemeralManager>>,
) -> AppState {
    let (recarga, _rx) = watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(routes)),
        config_path,
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        mesh: mesh::MeshConfig {
            name: Some("node-a".into()),
            token: token.map(str::to_string),
            ..Default::default()
        },
        group_gate: None,
        ephemeral,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx: None,
    }
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (pool, dir)
}

fn write_config(path: &std::path::Path, body: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, body).unwrap();
}

fn routes_with(allowed: Value) -> Arc<EventsConfig> {
    Arc::new(
        serde_json::from_value(json!({ "nerv_sources": { "allowed": allowed } }))
            .expect("routes config"),
    )
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
    (status, value)
}

async fn reload(app: &Router) -> (StatusCode, Value) {
    send(app, Method::POST, "/config/reload", Some("secret"), None).await
}

const MANIFEST: &str = r#"{
  "version": 1,
  "namespace": "anime2"
}"#;

fn run_body(source: &str) -> Value {
    json!({
        "namespace": "anime2",
        "config": MANIFEST,
        "name": "novo",
        "source": source,
    })
}

fn section<'a>(report: &'a Value, key: &str) -> Vec<&'a str> {
    report[key]
        .as_array()
        .unwrap_or_else(|| panic!("relatório sem {key}: {report}"))
        .iter()
        .filter_map(Value::as_str)
        .collect()
}

// ---------------------------------------------------------------------------
// allowlist swap: `/nerv/run` uses the new `nerv_sources` without restart
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reload_swaps_the_allowlist_for_nerv_run_without_restart() {
    let (pool, dir) = pool_temporario().await;
    let path = dir.path().join("events.json");
    // The file trusts `novo/repo`; the boot config only trusted `antigo/repo`.
    write_config(
        &path,
        r#"{"nerv_sources":{"allowed":[{"domain":"https://raw.githubusercontent.com","repos":["novo/repo"]}]}}"#,
    );
    let boot = routes_with(json!([
        {"domain": "https://raw.githubusercontent.com", "repos": ["antigo/repo"]}
    ]));
    let app = api::router(state(pool.clone(), Some("secret"), path, Some(boot), None));

    // ANTES: the new source is refused by the boot allowlist and nothing is persisted.
    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(run_body("https://github.com/novo/repo@v1:nerv.json")),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("source_not_allowed"));
    let (status, _) = send(
        &app,
        Method::GET,
        "/nerv/source?name=novo",
        Some("secret"),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "nada persistido antes do reload"
    );

    // DURANTE: the reload reports the final `routes` swap and no failure.
    let (status, report) = reload(&app).await;
    assert_eq!(status, StatusCode::OK, "relatório: {report}");
    assert!(
        section(&report, "applied").contains(&"routes"),
        "o swap de routes é reportado: {report}"
    );
    assert!(section(&report, "failed").is_empty(), "relatório: {report}");
    // The file declares no topology: the DB section stays untouched.
    assert!(
        section(&report, "unchanged").contains(&"db"),
        "arquivo só com nerv_sources não provisiona: {report}"
    );

    // DEPOIS: the same request passes the allowlist and applies the manifest (no restart).
    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(run_body("https://github.com/novo/repo@v1:nerv.json")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["applied"], json!(true), "body: {body}");
    let (status, record) = send(
        &app,
        Method::GET,
        "/nerv/source?name=novo",
        Some("secret"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "fonte persistida depois do reload");
    assert_eq!(
        record["source"],
        json!("https://raw.githubusercontent.com/novo/repo/v1/nerv.json")
    );

    // Negative: the old allowlist entry was replaced, not merged.
    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(run_body("https://github.com/antigo/repo@v1:nerv.json")),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("source_not_allowed"));
}

// ---------------------------------------------------------------------------
// ephemeral: reconcile runs on reload and the in-memory map follows the file
// ---------------------------------------------------------------------------

fn ephemeral_config(name: &str, gate_port: u16) -> String {
    format!(
        r#"{{"ephemeral_services":[{{
            "name":"{name}","namespace":"anime2","containers":["svc"],
            "target_url":"http://127.0.0.1:3000","gate_port":{gate_port},
            "idle_after_seconds":60,"wake_timeout_ms":5000}}]}}"#
    )
}

#[tokio::test]
async fn reload_reconciles_a_new_ephemeral_service_into_memory() {
    let (pool, dir) = pool_temporario().await;
    let path = dir.path().join("events.json");
    write_config(&path, &ephemeral_config("wakeup", 18081));
    let manager = Arc::new(EphemeralManager::new(pool.clone(), None));
    let app = api::router(state(
        pool.clone(),
        Some("secret"),
        path,
        None,
        Some(manager.clone()),
    ));

    // ANTES: the manager does not know the service yet.
    assert!(
        manager.list_status().await.is_empty(),
        "manager vazio antes do reload"
    );

    let (status, report) = reload(&app).await;
    assert_eq!(status, StatusCode::OK, "relatório: {report}");
    assert!(
        section(&report, "applied").contains(&"db"),
        "o serviço novo muda a seção db: {report}"
    );

    // DEPOIS: reload (not boot) put it in memory, idle and with its gate port.
    let status = manager.list_status().await;
    let wakeup = status
        .iter()
        .find(|svc| svc.name == "wakeup")
        .unwrap_or_else(|| panic!("wakeup ausente do manager: {status:?}"));
    assert_eq!(wakeup.gate_port, 18081);
    assert_eq!(wakeup.state.as_str(), "idle");
}

#[tokio::test]
async fn reload_disables_an_ephemeral_service_removed_from_the_file() {
    let (pool, dir) = pool_temporario().await;
    let path = dir.path().join("events.json");
    write_config(&path, &ephemeral_config("wakeup", 18082));
    let manager = Arc::new(EphemeralManager::new(pool.clone(), None));
    let app = api::router(state(
        pool.clone(),
        Some("secret"),
        path.clone(),
        None,
        Some(manager.clone()),
    ));

    let (status, report) = reload(&app).await;
    assert_eq!(status, StatusCode::OK, "primeiro reload: {report}");
    assert!(manager
        .list_status()
        .await
        .iter()
        .any(|svc| svc.name == "wakeup" && svc.state.as_str() == "idle"));

    // Swap the file: `wakeup` leaves, `outro` enters.
    write_config(&path, &ephemeral_config("outro", 18083));
    let (status, report) = reload(&app).await;
    assert_eq!(status, StatusCode::OK, "segundo reload: {report}");

    let status = manager.list_status().await;
    let wakeup = status
        .iter()
        .find(|svc| svc.name == "wakeup")
        .unwrap_or_else(|| panic!("wakeup sumiu do manager: {status:?}"));
    assert_eq!(
        wakeup.state.as_str(),
        "disabled",
        "serviço removido do arquivo é desabilitado em memória"
    );
    assert!(
        status
            .iter()
            .any(|svc| svc.name == "outro" && svc.state.as_str() == "idle"),
        "serviço novo entra idle: {status:?}"
    );
}

#[tokio::test]
async fn reload_disables_every_ephemeral_service_when_the_file_declares_none() {
    let (pool, dir) = pool_temporario().await;
    let path = dir.path().join("events.json");
    // Two services from the previous file, so "disable all" is not a single-row accident.
    write_config(
        &path,
        r#"{"ephemeral_services":[
            {"name":"wakeup","namespace":"anime2","containers":["svc"],
             "target_url":"http://127.0.0.1:3000","gate_port":18084,
             "idle_after_seconds":60,"wake_timeout_ms":5000},
            {"name":"outro","namespace":"anime2","containers":["svc2"],
             "target_url":"http://127.0.0.1:3001","gate_port":18085,
             "idle_after_seconds":60,"wake_timeout_ms":5000}]}"#,
    );
    let manager = Arc::new(EphemeralManager::new(pool.clone(), None));
    let app = api::router(state(
        pool.clone(),
        Some("secret"),
        path.clone(),
        None,
        Some(manager.clone()),
    ));

    let (status, report) = reload(&app).await;
    assert_eq!(status, StatusCode::OK, "primeiro reload: {report}");
    let before = manager.list_status().await;
    assert_eq!(before.len(), 2, "dois serviços ativos antes: {before:?}");
    assert!(
        before.iter().all(|svc| svc.state.as_str() == "idle"),
        "ambos idle antes: {before:?}"
    );

    // The new file declares nothing: the reload must disable every service it no longer lists.
    write_config(&path, "{}");
    let (status, report) = reload(&app).await;
    assert_eq!(status, StatusCode::OK, "segundo reload: {report}");
    assert!(
        section(&report, "failed").is_empty(),
        "lista vazia não é falha: {report}"
    );
    // The disable is a DB change even though the file declares no topology.
    assert!(
        section(&report, "applied").contains(&"db"),
        "desabilitar em massa é seção db aplicada: {report}"
    );
    assert!(
        !section(&report, "unchanged").contains(&"db"),
        "db não pode ser unchanged quando desabilitou: {report}"
    );

    // POSITIVO: both rows are disabled in memory...
    let after = manager.list_status().await;
    let states: Vec<(&str, &str)> = after
        .iter()
        .map(|svc| (svc.name.as_str(), svc.state.as_str()))
        .collect();
    assert!(
        states.contains(&("wakeup", "disabled")),
        "wakeup deve ficar disabled: {states:?}"
    );
    assert!(
        states.contains(&("outro", "disabled")),
        "outro deve ficar disabled: {states:?}"
    );
    // NEGATIVO: nothing stays idle/running after the file stopped declaring it.
    assert!(
        after
            .iter()
            .all(|svc| !matches!(svc.state.as_str(), "idle" | "running" | "starting")),
        "nenhum serviço pode continuar ativo: {after:?}"
    );

    // The DB rows follow the same decision (single owner: `EphemeralManager::reconcile`).
    let rows = db::ephemeral::list_services(&pool).await.expect("rows");
    assert_eq!(rows.len(), 2, "rows: {rows:?}");
    assert!(
        rows.iter().all(|row| row.state == "disabled"),
        "rows disabled no banco: {rows:?}"
    );
}

// ---------------------------------------------------------------------------
// CLI: fake hub over TCP (report + exit codes + token hygiene)
// ---------------------------------------------------------------------------

const OK_REPORT: &str = r#"{"applied":["db","routes"],"unchanged":["mdns","nginx"],"failed":[],"requires_restart":["mesh","token","dashboard"]}"#;
const FAILED_REPORT: &str = r#"{"applied":["db"],"unchanged":["nginx","routes"],"failed":["mdns"],"requires_restart":["mesh","token","dashboard"]}"#;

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

fn cli(hub: &FakeHub, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nrv"))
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

#[test]
fn reload_prints_the_report_and_exits_0_without_failures() {
    let hub = FakeHub::start(|_| (200, OK_REPORT.to_string()));
    let output = cli(&hub, &["config", "reload"]);

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("applied: db, routes"), "saída: {text}");
    assert!(text.contains("unchanged: mdns, nginx"), "saída: {text}");
    assert!(text.contains("failed: -"), "sem failed: {text}");
    assert!(
        text.contains("requires_restart: mesh, token, dashboard"),
        "saída: {text}"
    );
    assert_no_token_leak(&output);

    let requests = wait_requests(&hub, 1);
    assert_eq!(requests.len(), 1, "uma única chamada ao hub");
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path, "/config/reload");
    assert!(
        !requests[0].path.contains(TOKEN),
        "token nunca na query: {}",
        requests[0].path
    );
    assert!(!requests[0].body.contains(TOKEN), "token nunca no corpo");
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
}

#[test]
fn reload_with_a_failed_section_prints_it_and_exits_5() {
    let hub = FakeHub::start(|_| (200, FAILED_REPORT.to_string()));
    let output = cli(&hub, &["config", "reload"]);

    assert_eq!(
        output.status.code(),
        Some(5),
        "failed não vazio é exit 5: {}",
        stderr(&output)
    );
    let text = stdout(&output);
    assert!(text.contains("applied: db"), "saída: {text}");
    assert!(text.contains("failed: mdns"), "saída: {text}");
    assert_no_token_leak(&output);
}

#[test]
fn reload_http_error_is_exit_4() {
    let hub = FakeHub::start(|_| (400, r#"{"error":"invalid_config"}"#.to_string()));
    let output = cli(&hub, &["config", "reload"]);

    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("400") && stderr(&output).contains("invalid_config"),
        "stderr deve citar o 400: {}",
        stderr(&output)
    );
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
}

#[test]
fn reload_connection_failure_is_exit_4() {
    // Reserve a free port and close it: connecting there is refused, not an HTTP response.
    let port = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind probe");
        listener.local_addr().expect("addr").port()
    };
    let base_url = format!("http://127.0.0.1:{port}");
    let output = Command::new(env!("CARGO_BIN_EXE_nrv"))
        .env_remove("NERVATURE_TOKEN")
        .env("NERVATURE_TOKEN", TOKEN)
        .args(["--base-url", &base_url, "config", "reload"])
        .output()
        .expect("executar nrv");

    assert_eq!(
        output.status.code(),
        Some(4),
        "rede morta é exit 4: {}",
        stderr(&output)
    );
    assert!(
        stderr(&output).contains("network error"),
        "stderr deve citar o erro de rede: {}",
        stderr(&output)
    );
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
    assert_no_token_leak(&output);
}

#[test]
fn reload_unauthorized_is_exit_4() {
    let hub = FakeHub::start(|_| (401, r#"{"error":"unauthorized"}"#.to_string()));
    let output = cli(&hub, &["config", "reload"]);

    assert_eq!(output.status.code(), Some(4), "stderr: {}", stderr(&output));
    assert!(
        stderr(&output).contains("401") && stderr(&output).contains("unauthorized"),
        "stderr: {}",
        stderr(&output)
    );
    assert_no_token_leak(&output);
}

#[test]
fn reload_without_a_token_is_exit_3_and_never_calls_the_hub() {
    let hub = FakeHub::start(|_| (200, OK_REPORT.to_string()));
    let output = Command::new(env!("CARGO_BIN_EXE_nrv"))
        .env_remove("NERVATURE_TOKEN")
        .args(["--base-url", &hub.base_url, "config", "reload"])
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
fn reload_with_a_malformed_report_is_exit_1() {
    let hub = FakeHub::start(|_| (200, r#"{"applied":[]}"#.to_string()));
    let output = cli(&hub, &["config", "reload"]);

    assert_eq!(
        output.status.code(),
        Some(1),
        "200 fora do contrato é protocolo: {}",
        stderr(&output)
    );
    assert!(stdout(&output).is_empty(), "nada vai para stdout");
}

#[test]
fn reload_json_is_compact_and_deterministic() {
    let hub = FakeHub::start(|_| (200, FAILED_REPORT.to_string()));
    let first = cli(&hub, &["config", "reload", "--json"]);
    let second = cli(&hub, &["config", "reload", "--json"]);

    assert_eq!(first.status.code(), Some(5), "stderr: {}", stderr(&first));
    assert_eq!(second.status.code(), Some(5), "stderr: {}", stderr(&second));
    assert_eq!(stdout(&first), stdout(&second), "--json determinístico");

    let text = stdout(&first);
    assert_eq!(text.lines().count(), 1, "JSON compacto: {text}");
    let value: Value = serde_json::from_str(text.trim_end()).expect("json válido");
    assert_eq!(value["failed"], json!(["mdns"]));
    assert_eq!(
        value["requires_restart"],
        json!(["mesh", "token", "dashboard"])
    );
    assert_no_token_leak(&first);
}

#[test]
fn reload_accepts_the_token_flag_without_env_and_keeps_it_in_the_header() {
    let hub = FakeHub::start(|_| (200, OK_REPORT.to_string()));
    let output = Command::new(env!("CARGO_BIN_EXE_nrv"))
        .env_remove("NERVATURE_TOKEN")
        .args([
            "--base-url",
            &hub.base_url,
            "--token",
            TOKEN,
            "config",
            "reload",
        ])
        .output()
        .expect("executar nrv");

    assert_eq!(output.status.code(), Some(0), "stderr: {}", stderr(&output));
    assert_no_token_leak(&output);
    let requests = wait_requests(&hub, 1);
    assert_eq!(requests[0].path, "/config/reload");
    assert_eq!(requests[0].token.as_deref(), Some(TOKEN));
}
