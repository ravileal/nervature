//! Rotas `/nginx/*` (Task 3): status/plan/apply com token `x-mesh-token` **fail closed**;
//! T6c: renderer real, probe HTTP de health, backup e rollback no `apply`.
//!
//! Contrato HTTP fixado com o CLI (`nrv nginx`):
//! - `GET  /nginx/status` -> `{mode, host_mode, instances:[{name, hash, health}], last_apply}`
//! - `POST /nginx/plan`   -> `{changed, diff}` (nunca escreve)
//! - `POST /nginx/apply`  -> `{applied, hash, health}`
//! - erro sempre `{error}` com o status HTTP correto.

use axum::body::Body;
use axum::extract::State;
use axum::http::{Method, Request, StatusCode};
use axum::routing::get;
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::docker_plugin::{
    ContainerInfo, DockerControl, DockerError, DockerFuture, NoOpDockerPlugin,
};
use nervature::mesh;
use nervature::nginx_plugin::{ConfRenderer, NginxRuntime};
use nervature::routes::{NginxConfig, NginxInstanceConfig, NginxMode, NginxRenderConfig};

/// Registra as chamadas do Docker plugin na ordem em que o handler as fez.
struct FakeDocker {
    calls: tokio::sync::Mutex<Vec<String>>,
    write_to_disk: bool,
    exec_script: tokio::sync::Mutex<VecDeque<bool>>,
    default_exec: bool,
    /// Diretório cujo `*.bak.*` é corrompido no `exec` (para provar restore falho).
    corrupt_backup_dir: Option<std::path::PathBuf>,
}

impl FakeDocker {
    fn new(write_to_disk: bool, exec_result: bool) -> Self {
        Self {
            calls: tokio::sync::Mutex::new(Vec::new()),
            write_to_disk,
            exec_script: tokio::sync::Mutex::new(VecDeque::new()),
            default_exec: exec_result,
            corrupt_backup_dir: None,
        }
    }

    fn with_exec_script(write_to_disk: bool, results: Vec<bool>) -> Self {
        Self {
            calls: tokio::sync::Mutex::new(Vec::new()),
            write_to_disk,
            exec_script: tokio::sync::Mutex::new(results.into()),
            default_exec: true,
            corrupt_backup_dir: None,
        }
    }

    fn corrupting_backups(mut self, dir: std::path::PathBuf) -> Self {
        self.corrupt_backup_dir = Some(dir);
        self
    }

    async fn calls(&self) -> Vec<String> {
        self.calls.lock().await.clone()
    }
}

impl DockerControl for FakeDocker {
    fn inspect<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
    ) -> DockerFuture<'a, Result<ContainerInfo, DockerError>> {
        Box::pin(async move {
            self.calls
                .lock()
                .await
                .push(format!("inspect {project}/{service}"));
            Ok(ContainerInfo {
                id: "cid".into(),
                name: "nginx".into(),
                running: true,
            })
        })
    }

    fn write_bind_file<'a>(
        &'a self,
        path: &'a Path,
        content: &'a str,
    ) -> DockerFuture<'a, Result<(), DockerError>> {
        Box::pin(async move {
            self.calls
                .lock()
                .await
                .push(format!("write {}", path.display()));
            if self.write_to_disk {
                tokio::fs::write(path, content)
                    .await
                    .map_err(|e| DockerError::Write(e.to_string()))?;
            }
            Ok(())
        })
    }

    fn recreate<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
    ) -> DockerFuture<'a, Result<(), DockerError>> {
        Box::pin(async move {
            self.calls
                .lock()
                .await
                .push(format!("recreate {project}/{service}"));
            Ok(())
        })
    }

    fn exec_ok<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
        cmd: &'a [&'a str],
    ) -> DockerFuture<'a, Result<bool, DockerError>> {
        Box::pin(async move {
            let scripted = self.exec_script.lock().await.pop_front();
            self.calls
                .lock()
                .await
                .push(format!("exec {project}/{service} {}", cmd.join(" ")));
            if let Some(dir) = self.corrupt_backup_dir.as_ref() {
                if let Ok(entries) = std::fs::read_dir(dir) {
                    for entry in entries.flatten() {
                        let path = entry.path();
                        let is_backup = path
                            .file_name()
                            .and_then(|name| name.to_str())
                            .map(|name| name.contains(".bak."))
                            .unwrap_or(false);
                        if is_backup {
                            use std::io::Write;
                            if let Ok(mut file) =
                                std::fs::OpenOptions::new().append(true).open(&path)
                            {
                                let _ = file.write_all(b"corrupt");
                            }
                        }
                    }
                }
            }
            Ok(scripted.unwrap_or(self.default_exec))
        })
    }
}

struct StaticRenderer(String);

impl ConfRenderer for StaticRenderer {
    fn render(&self, _config: &NginxConfig) -> Result<String, String> {
        Ok(self.0.clone())
    }
}

#[derive(Clone, Copy)]
struct HealthCode(StatusCode);

async fn health_handler(State(code): State<HealthCode>) -> StatusCode {
    code.0
}

/// Sobe um endpoint de health falso e devolve a URL usada no `health_url`.
async fn spawn_health(status: StatusCode) -> String {
    let app = Router::new()
        .route("/healthz", get(health_handler))
        .with_state(HealthCode(status));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind health");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve health");
    });
    format!("http://{addr}/healthz")
}

fn host_config(conf_path: &Path, health_url: &str) -> NginxConfig {
    // O conf mora dentro do `render.stack` (confinamento do apply não é circular).
    let stack = conf_path
        .parent()
        .map(|parent| parent.display().to_string())
        .unwrap_or_else(|| "/opt/stacks/anime2".to_string());
    NginxConfig {
        mode: NginxMode::HostDocker,
        instances: vec![NginxInstanceConfig {
            name: "anime2".into(),
            compose_project: "anime2".into(),
            service: "nginx".into(),
            config_path: conf_path.display().to_string(),
            health_url: health_url.to_string(),
        }],
        render: NginxRenderConfig {
            stack,
            player: "anime2".into(),
            lan_domain: "lan.local".into(),
            vpn_domain: "vpn.local".into(),
            netns: "anime2".into(),
            name_prefix: "anime2".into(),
            headless: false,
        },
        remote: None,
    }
}

fn state_with(pool: SqlitePool, token: Option<&str>, nginx: Option<Arc<NginxRuntime>>) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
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
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (pool, dir)
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    let body = match body {
        Some(v) => {
            builder = builder.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let res = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

fn sha256_hex(s: &str) -> String {
    nervature::mesh::sha256_hex(s.as_bytes())
}

#[tokio::test]
async fn token_not_configured_closes_every_route() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, "http://127.0.0.1:1/healthz"),
        Arc::new(FakeDocker::new(true, true)),
        true,
        Arc::new(StaticRenderer("server {}".into())),
    ));
    let app = api::router(state_with(pool, None, Some(runtime)));

    for (method, uri) in [
        (Method::GET, "/nginx/status"),
        (Method::POST, "/nginx/plan"),
        (Method::POST, "/nginx/apply"),
    ] {
        // Even a token in the header must not open a hub with no token configured.
        let (status, body) =
            send(&app, method.clone(), uri, Some(json!({})), Some("anything")).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{method} {uri} must fail closed: {body}"
        );
        assert!(body["error"].as_str().is_some(), "body: {body}");
    }
}

#[tokio::test]
async fn missing_or_wrong_token_is_unauthorized() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        Arc::new(FakeDocker::new(true, true)),
        true,
        Arc::new(StaticRenderer("server {}".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    for token in [None, Some("wrong"), Some("")] {
        let (status, _) = send(&app, Method::GET, "/nginx/status", None, token).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "token {token:?}");
    }

    let (status, body) = send(&app, Method::GET, "/nginx/status", None, Some("secret")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
}

#[tokio::test]
async fn token_in_query_never_authenticates() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        Arc::new(FakeDocker::new(true, true)),
        true,
        Arc::new(StaticRenderer("server {}".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    for uri in [
        "/nginx/status?token=secret",
        "/nginx/status?peer=anime2&token=secret",
    ] {
        let (status, body) = send(&app, Method::GET, uri, None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {body}");
    }
}

#[tokio::test]
async fn status_reports_mode_host_mode_instances_and_last_apply() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    tokio::fs::write(&conf, "server { listen 80; }\n")
        .await
        .unwrap();
    let health = spawn_health(StatusCode::OK).await;
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        Arc::new(FakeDocker::new(true, true)),
        true,
        Arc::new(StaticRenderer("server { listen 8080; }\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(&app, Method::GET, "/nginx/status", None, Some("secret")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["mode"], "host-docker");
    assert_eq!(body["host_mode"], true);
    assert_eq!(body["instances"][0]["name"], "anime2");
    assert_eq!(
        body["instances"][0]["hash"],
        sha256_hex("server { listen 80; }\n")
    );
    assert_eq!(body["instances"][0]["health"], "ok");
    assert!(body["last_apply"].is_null(), "nothing applied yet: {body}");
}

#[tokio::test]
async fn status_reports_health_down_when_the_probe_fails() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::INTERNAL_SERVER_ERROR).await;
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        Arc::new(FakeDocker::new(true, true)),
        true,
        Arc::new(StaticRenderer("server {}".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(&app, Method::GET, "/nginx/status", None, Some("secret")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["instances"][0]["health"], "down");
}

#[tokio::test]
async fn plan_reports_change_and_never_writes() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    tokio::fs::write(&conf, "old line\n").await.unwrap();
    let docker = Arc::new(FakeDocker::new(true, true));

    // Desired differs -> changed.
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, "http://127.0.0.1:1/healthz"),
        docker.clone(),
        true,
        Arc::new(StaticRenderer("new line\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/plan",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["changed"], true);
    let diff = body["diff"].as_str().unwrap_or_default();
    assert!(diff.contains("- old line"), "diff: {diff}");
    assert!(diff.contains("+ new line"), "diff: {diff}");
    assert!(
        docker.calls().await.is_empty(),
        "plan must never touch the Docker plugin"
    );
    assert_eq!(
        tokio::fs::read_to_string(&conf).await.unwrap(),
        "old line\n",
        "plan must not write the conf"
    );
}

#[tokio::test]
async fn plan_with_equal_content_reports_unchanged() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    tokio::fs::write(&conf, "same\n").await.unwrap();
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, "http://127.0.0.1:1/healthz"),
        Arc::new(FakeDocker::new(true, true)),
        true,
        Arc::new(StaticRenderer("same\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/plan",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["changed"], false);
    assert_eq!(body["diff"], "");
}

#[tokio::test]
async fn apply_writes_recreates_in_order_and_reports_hash() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let docker = Arc::new(FakeDocker::new(true, true));
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        docker.clone(),
        true,
        Arc::new(StaticRenderer("rendered\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["applied"], true);
    assert_eq!(body["hash"], sha256_hex("rendered\n"));
    assert_eq!(body["health"], "ok");

    let calls = docker.calls().await;
    let order: Vec<&str> = calls.iter().map(|c| c.split(' ').next().unwrap()).collect();
    assert_eq!(
        order,
        vec!["inspect", "write", "exec", "recreate", "exec"],
        "calls: {calls:?}"
    );
    assert_eq!(
        tokio::fs::read_to_string(&conf).await.unwrap(),
        "rendered\n"
    );
}

#[tokio::test]
async fn apply_rolls_back_when_nginx_test_fails_before_recreate() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    tokio::fs::write(&conf, "old conf\n").await.unwrap();
    let docker = Arc::new(FakeDocker::with_exec_script(true, vec![false]));
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, "http://127.0.0.1:1/healthz"),
        docker.clone(),
        true,
        Arc::new(StaticRenderer("bad conf\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
    assert_eq!(
        tokio::fs::read_to_string(&conf).await.unwrap(),
        "old conf\n",
        "rollback must restore the previous conf"
    );
    let calls = docker.calls().await;
    assert!(
        !calls.iter().any(|c| c.starts_with("recreate")),
        "must not recreate with a rejected conf: {calls:?}"
    );
}

#[tokio::test]
async fn apply_rolls_back_the_file_when_the_health_probe_fails() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    tokio::fs::write(&conf, "old conf\n").await.unwrap();
    let health = spawn_health(StatusCode::INTERNAL_SERVER_ERROR).await;
    let docker = Arc::new(FakeDocker::new(true, true));
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        docker.clone(),
        true,
        Arc::new(StaticRenderer("new conf\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("health"),
        "body: {body}"
    );
    assert_eq!(
        tokio::fs::read_to_string(&conf).await.unwrap(),
        "old conf\n",
        "rollback must restore the previous conf"
    );
    let calls = docker.calls().await;
    let recreates = calls.iter().filter(|c| c.starts_with("recreate")).count();
    assert_eq!(
        recreates, 2,
        "recreate with the new conf, then recreate with the restored conf: {calls:?}"
    );

    let (_, status_body) = send(&app, Method::GET, "/nginx/status", None, Some("secret")).await;
    assert!(
        status_body["last_apply"].is_null(),
        "failed apply must not be recorded: {status_body}"
    );
}

#[tokio::test]
async fn apply_removes_the_written_conf_when_it_was_the_first_install_and_failed() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::INTERNAL_SERVER_ERROR).await;
    let docker = Arc::new(FakeDocker::new(true, true));
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        docker.clone(),
        true,
        Arc::new(StaticRenderer("new conf\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, _) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        !conf.exists(),
        "no previous conf: the rejected file is removed"
    );
    let calls = docker.calls().await;
    let recreates = calls.iter().filter(|c| c.starts_with("recreate")).count();
    assert_eq!(
        recreates, 1,
        "first install has no conf to restore: do not recreate again: {calls:?}"
    );
}

#[tokio::test]
async fn apply_reports_restore_failure_and_never_claims_recovered() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    tokio::fs::write(&conf, "old conf\n").await.unwrap();
    // `nginx -t` falha antes do recreate e o fake corrompe o backup no exec: o restore falha.
    let docker = Arc::new(
        FakeDocker::with_exec_script(true, vec![false])
            .corrupting_backups(dir.path().to_path_buf()),
    );
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, "http://127.0.0.1:1/healthz"),
        docker.clone(),
        true,
        Arc::new(StaticRenderer("new conf\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "body: {body}");
    let message = body["error"].as_str().unwrap_or_default();
    assert!(message.contains("restore_failed"), "body: {body}");
    assert!(
        !message.contains("conf restored"),
        "must not claim a recovery that did not happen: {body}"
    );
    assert!(
        !docker
            .calls()
            .await
            .iter()
            .any(|c| c.starts_with("recreate")),
        "restore failed: do not recreate with an unknown state"
    );
}

#[tokio::test]
async fn apply_reports_the_partial_instances_when_a_later_instance_fails() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf_a = dir.path().join("nginx-a.conf");
    let conf_b = dir.path().join("nginx-b.conf");
    let health_ok = spawn_health(StatusCode::OK).await;
    let health_bad = spawn_health(StatusCode::INTERNAL_SERVER_ERROR).await;

    let mut config = host_config(&conf_a, &health_ok);
    config.instances.push(NginxInstanceConfig {
        name: "anime2-b".into(),
        compose_project: "anime2".into(),
        service: "nginx-b".into(),
        config_path: conf_b.display().to_string(),
        health_url: health_bad,
    });
    let docker = Arc::new(FakeDocker::new(true, true));
    let runtime = Arc::new(NginxRuntime::new(
        config,
        docker.clone(),
        true,
        Arc::new(StaticRenderer("rendered\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
    assert_eq!(body["applied"], json!(["anime2"]));
    assert_eq!(body["failed"], "anime2-b");
    assert!(body["error"].as_str().is_some());

    let (_, status_body) = send(&app, Method::GET, "/nginx/status", None, Some("secret")).await;
    assert_eq!(
        status_body["last_apply"]["instance"], "anime2",
        "the successful instance stays recorded: {status_body}"
    );
}

#[tokio::test]
async fn apply_refuses_container_mode_without_writing() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let mut config = host_config(&conf, "http://127.0.0.1:1/healthz");
    config.mode = NginxMode::Container;
    let docker = Arc::new(FakeDocker::new(true, true));
    // host_mode true on purpose: the refusal must come from the config mode, not the gate.
    let runtime = Arc::new(NginxRuntime::new(
        config,
        docker.clone(),
        true,
        Arc::new(StaticRenderer("rendered\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "body: {body}");
    assert!(body["error"].as_str().is_some());
    assert!(
        docker.calls().await.is_empty(),
        "container mode must never write/recreate"
    );
    assert!(!conf.exists(), "conf must not be created");
}

#[tokio::test]
async fn apply_without_host_gate_is_unavailable() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, "http://127.0.0.1:1/healthz"),
        Arc::new(NoOpDockerPlugin),
        false,
        Arc::new(StaticRenderer("rendered\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body: {body}");
    assert!(body["error"].as_str().is_some());
    assert!(!conf.exists(), "disabled plugin must not write");
}

#[tokio::test]
async fn routes_are_unavailable_without_a_runtime() {
    let (pool, _dir) = pool_temporario().await;
    let app = api::router(state_with(pool, Some("secret"), None));

    for (method, uri) in [
        (Method::GET, "/nginx/status"),
        (Method::POST, "/nginx/plan"),
        (Method::POST, "/nginx/apply"),
    ] {
        let (status, body) = send(&app, method.clone(), uri, Some(json!({})), Some("secret")).await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{method} {uri}: {body}"
        );
    }
}

#[tokio::test]
async fn status_reports_last_apply_after_success() {
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        Arc::new(FakeDocker::new(true, true)),
        true,
        Arc::new(StaticRenderer("rendered\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, _) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, body) = send(&app, Method::GET, "/nginx/status", None, Some("secret")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["last_apply"]["instance"], "anime2");
    assert_eq!(body["last_apply"]["hash"], sha256_hex("rendered\n"));
    assert!(
        body["last_apply"]["at"].as_str().is_some(),
        "timestamp missing: {body}"
    );
    assert_eq!(body["instances"][0]["health"], "ok");
}

#[tokio::test]
async fn auth_answers_401_before_the_body_is_parsed() {
    // "Sem token -> 401" vale mesmo sem corpo (415) e com JSON malformado (400): a auth roda
    // em layer, antes dos extractors de body.
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        Arc::new(FakeDocker::new(true, true)),
        true,
        Arc::new(StaticRenderer("rendered\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    // Sem token e sem corpo: 401, nunca 415.
    let (status, body) = send(&app, Method::POST, "/nginx/plan", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");

    // Sem token e JSON malformado: 401, nunca 400.
    let request = Request::builder()
        .method(Method::POST)
        .uri("/nginx/apply")
        .header("content-type", "application/json")
        .body(Body::from("{not json"))
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    // Token errado e sem corpo: 401.
    let (status, _) = send(&app, Method::POST, "/nginx/apply", None, Some("wrong")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Token válido e sem corpo: aí sim o extractor responde 415.
    let (status, _) = send(&app, Method::POST, "/nginx/plan", None, Some("secret")).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn apply_refuses_a_config_path_outside_the_declared_stack() {
    let (pool, _dir) = pool_temporario().await;
    let stack_dir = tempfile::tempdir().unwrap();
    let outside_dir = tempfile::tempdir().unwrap();
    let conf = outside_dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let mut config = host_config(&conf, &health);
    // Stack declarado não contém o config_path da instância: escrita recusada.
    config.render.stack = stack_dir.path().display().to_string();
    let docker = Arc::new(FakeDocker::new(true, true));
    let runtime = Arc::new(NginxRuntime::new(
        config,
        docker.clone(),
        true,
        Arc::new(StaticRenderer("rendered\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert!(
        docker.calls().await.is_empty(),
        "must refuse before touching Docker"
    );
    assert!(!conf.exists(), "must not write outside the stack");
}

#[tokio::test]
async fn apply_uses_the_trimmed_config_path() {
    // A validação trima o caminho; o uso também precisa (sem escrever em '<path>   ').
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let mut config = host_config(&real, &health);
    config.instances[0].config_path = format!("   {}   ", real.display());
    let docker = Arc::new(FakeDocker::new(true, true));
    let runtime = Arc::new(NginxRuntime::new(
        config,
        docker.clone(),
        true,
        Arc::new(StaticRenderer("rendered\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    let (status, body) = send(
        &app,
        Method::POST,
        "/nginx/apply",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        tokio::fs::read_to_string(&real).await.unwrap(),
        "rendered\n",
        "the trimmed path must be the one written"
    );
    let calls = docker.calls().await;
    assert!(
        calls
            .iter()
            .any(|call| call == &format!("write {}", real.display())),
        "calls: {calls:?}"
    );
}

#[tokio::test]
async fn peer_field_takes_the_remote_path_instead_of_the_local_runtime() {
    // T4: `{peer}`/`?peer=` desviam para o proxy remoto; um peer desconhecido falha em 400
    // antes de tocar no runtime local (que está saudável aqui de propósito).
    let (pool, _dir) = pool_temporario().await;
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("nginx.conf");
    tokio::fs::write(&conf, "same\n").await.unwrap();
    let health = spawn_health(StatusCode::OK).await;
    let runtime = Arc::new(NginxRuntime::new(
        host_config(&conf, &health),
        Arc::new(FakeDocker::new(true, true)),
        true,
        Arc::new(StaticRenderer("same\n".into())),
    ));
    let app = api::router(state_with(pool, Some("secret"), Some(runtime)));

    for (method, uri, body) in [
        (Method::POST, "/nginx/plan", Some(json!({"peer": "ghost"}))),
        (Method::POST, "/nginx/apply", Some(json!({"peer": "ghost"}))),
        (Method::GET, "/nginx/status?peer=ghost", None),
    ] {
        let (status, payload) = send(&app, method.clone(), uri, body, Some("secret")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {uri}: {payload}");
    }
}
