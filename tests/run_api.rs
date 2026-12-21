//! `POST /run` — execução síncrona, sem Docker.
//!
//! O que estes testes provam, em ordem de importância:
//! 1. o stdout e o exit code do command chegam ao chamador (com `Executor::Local`, o mesmo
//!    caminho de lifecycle que o Docker usa);
//! 2. o env é o da entrega (`EVENT_HUB_EVENT`, `EVENT_HUB_EVENT_ID`, `EVENT_HUB_ATTEMPT`);
//! 3. cada corpo inválido vira 400 com o motivo, antes de qualquer spawn;
//! 4. um run não é delivery: `deliveries`/`attempts` continuam vazios.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let pool = db::init(dir.path().join("run.db").to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

/// Estado com o executor local (sem Docker) e o MESMO `ExecutorConfig` que o binário monta.
fn app_local(pool: SqlitePool, timeout_ms: u64, run_timeout_max_ms: u64) -> Router {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    let ctx = Arc::new(DeliveryContext {
        http: reqwest::Client::new(),
        executor: Executor::Local,
        config: ExecutorConfig {
            socket: String::new(),
            image: String::new(),
            network: String::new(),
            timeout_ms,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms,
            limits: std::sync::Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: nervature::stream::StreamHub::new(),
        group: None,
    });

    router(AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: Some(ctx),
        mesh: nervature::mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    })
}

async fn post_run(app: Router, body: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri("/run")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("request");
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

#[tokio::test]
async fn run_returns_stdout_and_exit_code_of_the_command() {
    let (pool, _dir) = pool_temporario().await;
    let app = app_local(pool.clone(), 20_000, 60_000);

    // `env` sem argumentos imprime o ambiente e sai 0. O env do child é exatamente o da entrega.
    // O PATH do processo de teste é fixado para que um wrapper `env` do operador (ex.:
    // ~/.local/bin/env) não seja resolvido no lugar de /usr/bin/env.
    std::env::set_var("PATH", "/usr/local/bin:/usr/bin:/bin");
    let (status, body) = post_run(app, r#"{"command":"env","event":{"a":1}}"#).await;

    assert_eq!(status, StatusCode::OK, "corpo: {body}");
    assert_eq!(body["ok"], json!(true));
    assert_eq!(body["command"], json!("env"));
    assert_eq!(body["exit_code"], json!(0));
    assert_eq!(body["timed_out"], json!(false));
    assert!(body["ms"].as_u64().is_some());
    assert_eq!(body["result"], Value::Null, "env não imprime JSON");

    let stdout = body["stdout"].as_str().expect("stdout");
    assert!(
        stdout.contains(r#"EVENT_HUB_EVENT={"a":1}"#),
        "stdout sem o event: {stdout}"
    );
    assert!(
        stdout.contains("EVENT_HUB_ATTEMPT=1"),
        "stdout sem a tentativa: {stdout}"
    );
    let id = stdout
        .lines()
        .find_map(|linha| linha.strip_prefix("EVENT_HUB_EVENT_ID="))
        .expect("EVENT_HUB_EVENT_ID no stdout");
    assert_eq!(id.len(), 36, "run id deveria ser um uuid v4: {id}");

    // Um run não é delivery.
    let deliveries = db::count(&pool, "SELECT COUNT(*) FROM deliveries")
        .await
        .expect("contando deliveries");
    let attempts = db::count(&pool, "SELECT COUNT(*) FROM attempts")
        .await
        .expect("contando attempts");
    assert_eq!((deliveries, attempts), (0, 0));
}

#[tokio::test]
async fn run_nonzero_exit_is_200_with_ok_false_and_stderr() {
    let (pool, _dir) = pool_temporario().await;
    let app = app_local(pool, 20_000, 60_000);

    // `mkdir` sem argumentos sai 1 com "missing operand" no stderr.
    let (status, body) = post_run(app, r#"{"command":"mkdir","event":{"a":1}}"#).await;

    assert_eq!(status, StatusCode::OK, "corpo: {body}");
    assert_eq!(body["ok"], json!(false));
    assert_eq!(body["exit_code"], json!(1));
    assert_eq!(body["timed_out"], json!(false));
    assert_eq!(body["result"], Value::Null);
    let stderr = body["stderr"].as_str().expect("stderr");
    assert!(!stderr.is_empty(), "stderr vazio para um comando que falhou");
}

#[tokio::test]
async fn run_invalid_bodies_are_400_before_spawning() {
    let (pool, _dir) = pool_temporario().await;

    let casos = [
        (r#"{"event":{"a":1}}"#, "command is required"),
        (r#"{"command":"","event":{"a":1}}"#, "command is required"),
        (r#"{"command":"Echo","event":{"a":1}}"#, "command invalid"),
        (r#"{"command":"echo"}"#, "event is required"),
        (r#"{"command":"echo","event":[1]}"#, "event must be a JSON object"),
        (
            r#"{"command":"echo","event":{"a":1},"timeout_ms":0}"#,
            "timeout_ms must be a positive integer",
        ),
        (
            r#"{"command":"echo","event":{"a":1},"timeout_ms":1.5}"#,
            "timeout_ms must be a positive integer",
        ),
        ("not json", "body is not valid JSON"),
    ];

    for (corpo, esperado) in casos {
        let app = app_local(pool.clone(), 20_000, 60_000);
        let (status, body) = post_run(app, corpo).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "corpo: {corpo}");
        let erro = body["error"].as_str().unwrap_or_default();
        assert!(
            erro.contains(esperado),
            "corpo {corpo}: erro {erro:?} não contém {esperado:?}"
        );
    }
}
