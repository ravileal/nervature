//! `GET /update` — read-only update metadata consumed by `nrv update` (spec 56).
//!
//! One sequential test on purpose: the endpoint reads `HUB_UPDATE_*` / `DEPLOY_PROJECT`
//! from the process environment at request time, so the env-dependent states (no env =
//! defaults, `HUB_UPDATE_*` overrides, `DEPLOY_PROJECT` namespace fallback) run in order
//! on the same router instead of racing parallel tests through shared env. The original
//! environment is captured before the first mutation and restored on drop, even on panic.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use serde_json::Value;
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;

/// Env keys the handler reads; captured/restored around the env-mutating states.
const ENV_KEYS: [&str; 5] = [
    "HUB_UPDATE_CONFIG",
    "HUB_UPDATE_PIPELINE",
    "HUB_UPDATE_ENVIRONMENT",
    "HUB_UPDATE_NAMESPACE",
    "DEPLOY_PROJECT",
];

/// Config file paths the handler probes on disk, in probe order (handler source order).
const CONFIG_PROBE_PATHS: [&str; 2] = ["/data/events.json", "/opt/stacks/anime2/events.json"];

/// `config_candidates` always lists these two paths (env config prepends when set).
const DEFAULT_CANDIDATES: [&str; 2] = ["/opt/stacks/anime2/events.json", "/data/events.json"];

struct EnvSnapshot(Vec<(&'static str, Option<String>)>);

impl EnvSnapshot {
    fn capture() -> Self {
        Self(
            ENV_KEYS
                .iter()
                .map(|key| (*key, std::env::var(key).ok()))
                .collect(),
        )
    }
}

impl Drop for EnvSnapshot {
    fn drop(&mut self) {
        for (key, value) in self.0.drain(..) {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
    }
}

/// Mirrors the handler's disk probe: first existing path, else None.
fn first_existing_config() -> Option<String> {
    CONFIG_PROBE_PATHS
        .iter()
        .find(|path| std::path::Path::new(path).is_file())
        .map(|path| (*path).to_string())
}

fn app_state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(
            nervature::pipeline_events::PipelineEventHub::default(),
        ),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

async fn get(app: Router, uri: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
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
async fn update_info_reports_defaults_env_overrides_and_deploy_project_fallback() {
    // Snapshot primeiro: qualquer panic no meio do teste ainda devolve o env ao estado original.
    let _env = EnvSnapshot::capture();
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let pool = db::init(dir.path().join("update.db").to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    let app = router(app_state(pool.clone()));

    // --- Estado 1: sem nenhum env relacionado -> defaults do handler. ---
    for key in ENV_KEYS {
        std::env::remove_var(key);
    }
    let (status, body) = get(app.clone(), "/update").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "GET /update sem token responde 200: {body}"
    );
    // Positiva: version vem do binario e nao esta vazia.
    assert_eq!(
        body["version"],
        Value::String(env!("CARGO_PKG_VERSION").to_string()),
        "version e a versao do pacote: {body}"
    );
    assert!(
        body["version"].as_str().is_some_and(|v| !v.is_empty()),
        "version nao vazia: {body}"
    );
    // Negativa: 200 nao carrega campo de erro nem chave extra fora do contrato.
    assert!(body.get("error").is_none(), "200 sem campo error: {body}");
    assert_eq!(
        body.as_object().map(|o| o.len()),
        Some(2),
        "contrato top-level e exatamente version+hub_update: {body}"
    );
    let hub = &body["hub_update"];
    assert!(hub.is_object(), "hub_update e objeto: {body}");
    assert_eq!(
        hub["pipeline"], "nervature-release",
        "pipeline default: {body}"
    );
    assert_eq!(hub["environment"], "release", "environment default: {body}");
    assert_eq!(hub["namespace"], "anime2", "namespace default: {body}");
    // Positiva+negativa: config espelha o disco (null sem arquivo, string com arquivo);
    // nunca string vazia nem outro tipo.
    match first_existing_config() {
        None => assert!(
            hub["config"].is_null(),
            "sem env e sem arquivo config e null: {body}"
        ),
        Some(path) => assert_eq!(
            hub["config"],
            Value::String(path),
            "config aponta o primeiro arquivo existente: {body}"
        ),
    }
    let candidates = hub["config_candidates"]
        .as_array()
        .expect("config_candidates e array de strings");
    assert_eq!(
        candidates.len(),
        2,
        "sem env os candidatos sao os dois paths default: {body}"
    );
    assert!(
        candidates.iter().all(|cand| cand.is_string()),
        "todos os candidatos sao strings: {body}"
    );
    for (cand, expected) in candidates.iter().zip(DEFAULT_CANDIDATES.iter()) {
        assert_eq!(cand, *expected, "candidatos na ordem do handler: {body}");
    }

    // --- Estado 2: env HUB_UPDATE_* presente -> override em tudo, config do env sem checagem de disco. ---
    std::env::set_var("HUB_UPDATE_PIPELINE", "pipe-test");
    std::env::set_var("HUB_UPDATE_ENVIRONMENT", "staging-test");
    std::env::set_var("HUB_UPDATE_NAMESPACE", "ns-test");
    std::env::set_var("HUB_UPDATE_CONFIG", "/tmp/hub-update-test/events.json");
    let (status, body) = get(app.clone(), "/update").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let hub = &body["hub_update"];
    assert_eq!(hub["pipeline"], "pipe-test", "pipeline override: {body}");
    assert_eq!(
        hub["environment"], "staging-test",
        "environment override: {body}"
    );
    assert_eq!(hub["namespace"], "ns-test", "namespace override: {body}");
    // Negativa: override nao vaza para os defaults.
    assert_ne!(hub["pipeline"], "nervature-release");
    assert_ne!(hub["namespace"], "anime2");
    // Positiva+negativa: config do env e string mesmo o arquivo nao existindo (nao e null).
    assert_eq!(
        hub["config"], "/tmp/hub-update-test/events.json",
        "config do env e string sem checagem de existencia: {body}"
    );
    assert!(
        !hub["config"].is_null(),
        "config do env nunca e null: {body}"
    );
    let candidates = hub["config_candidates"]
        .as_array()
        .expect("config_candidates e array de strings");
    assert_eq!(
        candidates.len(),
        3,
        "env adiciona um candidato no inicio: {body}"
    );
    assert_eq!(
        candidates[0], "/tmp/hub-update-test/events.json",
        "env primeiro candidato: {body}"
    );
    for (cand, expected) in candidates[1..].iter().zip(DEFAULT_CANDIDATES.iter()) {
        assert_eq!(
            cand, *expected,
            "paths default continuam depois do env: {body}"
        );
    }

    // --- Estado 3: sem HUB_UPDATE_NAMESPACE, com DEPLOY_PROJECT -> namespace cai no fallback. ---
    std::env::remove_var("HUB_UPDATE_CONFIG");
    std::env::remove_var("HUB_UPDATE_PIPELINE");
    std::env::remove_var("HUB_UPDATE_ENVIRONMENT");
    std::env::remove_var("HUB_UPDATE_NAMESPACE");
    std::env::set_var("DEPLOY_PROJECT", "proj-from-deploy");
    let (status, body) = get(app.clone(), "/update").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let hub = &body["hub_update"];
    assert_eq!(
        hub["namespace"], "proj-from-deploy",
        "namespace usa DEPLOY_PROJECT sem HUB_UPDATE_NAMESPACE: {body}"
    );
    // Negativa: fallback nao usa o default hardcodado.
    assert_ne!(
        hub["namespace"], "anime2",
        "DEPLOY_PROJECT substitui o default: {body}"
    );
    // Pipeline/environment voltam ao default quando o env some.
    assert_eq!(
        hub["pipeline"], "nervature-release",
        "pipeline volta ao default: {body}"
    );
    assert_eq!(
        hub["environment"], "release",
        "environment volta ao default: {body}"
    );
    // Config volta a espelhar o disco (negativa: nao sobra o valor do env anterior).
    match first_existing_config() {
        None => assert!(
            hub["config"].is_null(),
            "config volta a null sem env: {body}"
        ),
        Some(path) => assert_eq!(
            hub["config"],
            Value::String(path),
            "config volta ao disco: {body}"
        ),
    }
    let candidates = hub["config_candidates"]
        .as_array()
        .expect("config_candidates e array de strings");
    assert_eq!(
        candidates.len(),
        2,
        "sem env os candidatos voltam aos dois defaults: {body}"
    );

    pool.close().await;
    // Env restaurado pelo Drop de EnvSnapshot (inclui o caso de assert panic acima).
}
