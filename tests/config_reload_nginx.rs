//! Task 4 of the online config reload: apply the `nginx` block incrementally.
//!
//! `reload()` compares the freshly loaded block with the copy the runtime already owns:
//! - identical block -> `unchanged`, no Docker call at all (an mDNS-only reload never bounces nginx);
//! - changed block -> one apply (inspect/write/`nginx -t`/recreate/probe), then the runtime copy
//!   is swapped so `/nginx/status` and `/nginx/plan` read the file state;
//! - `mode`, `render.stack`, `host_mode` divergence or an absent block -> `requires_restart`,
//!   never a write attempt;
//! - a failed apply is reported in `failed` and leaves the previous copy (and the conf) alone.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use tokio::sync::watch;

use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::config_reload::{reload, reload_with};
use nervature::db;
use nervature::docker_plugin::{ContainerInfo, DockerControl, DockerError, DockerFuture};
use nervature::mesh;
use nervature::nginx_plugin::{ConfRenderer, NginxRuntime};
use nervature::routes::{
    EventsConfig, NginxConfig, NginxInstanceConfig, NginxMode, NginxRemoteConfig, NginxRenderConfig,
};

/// Registers the Docker calls in the order the apply made them.
struct FakeDocker {
    calls: tokio::sync::Mutex<Vec<String>>,
    exec_script: tokio::sync::Mutex<VecDeque<bool>>,
}

impl FakeDocker {
    fn new() -> Self {
        Self {
            calls: tokio::sync::Mutex::new(Vec::new()),
            exec_script: tokio::sync::Mutex::new(VecDeque::new()),
        }
    }

    async fn calls(&self) -> Vec<String> {
        self.calls.lock().await.clone()
    }

    async fn call_count(&self) -> usize {
        self.calls.lock().await.len()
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
            tokio::fs::write(path, content)
                .await
                .map_err(|e| DockerError::Write(e.to_string()))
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
            Ok(scripted.unwrap_or(true))
        })
    }
}

struct StaticRenderer(Result<String, String>);

impl ConfRenderer for StaticRenderer {
    fn render(&self, _config: &NginxConfig) -> Result<String, String> {
        self.0.clone()
    }
}

#[derive(Clone, Copy)]
struct HealthCode(StatusCode);

async fn health_handler(State(code): State<HealthCode>) -> StatusCode {
    code.0
}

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

fn runtime(
    config: NginxConfig,
    docker: Arc<FakeDocker>,
    host_mode: bool,
    renderer: Result<&'static str, &'static str>,
) -> Arc<NginxRuntime> {
    Arc::new(NginxRuntime::new(
        config,
        docker,
        host_mode,
        Arc::new(StaticRenderer(
            renderer.map(str::to_string).map_err(str::to_string),
        )),
    ))
}

fn base_state(pool: SqlitePool, config_path: PathBuf, nginx: Arc<NginxRuntime>) -> AppState {
    let (recarga, _rx) = watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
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
            token: Some("secret".into()),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx: Some(nginx),
    }
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (pool, dir)
}

fn write_config(path: &Path, body: Value) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, body.to_string()).unwrap();
}

fn as_json(config: &NginxConfig) -> Value {
    serde_json::to_value(config).expect("serialize nginx block")
}

#[tokio::test]
async fn identical_nginx_block_is_unchanged_and_never_touches_docker() {
    let (pool, _dir) = pool_temporario().await;
    let conf_dir = tempfile::tempdir().unwrap();
    let conf = conf_dir.path().join("nginx.conf");
    let config = host_config(&conf, "http://127.0.0.1:1/healthz");
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(config.clone(), docker.clone(), true, Ok("rendered\n"));
    let state_dir = tempfile::tempdir().unwrap();
    let path = state_dir.path().join("events.json");
    write_config(&path, json!({ "nginx": as_json(&config) }));
    let state = base_state(pool, path, runtime.clone());

    let report = reload(&state).await;

    assert!(
        report.unchanged.contains(&"nginx".to_string()),
        "identical block must be unchanged: {report:?}"
    );
    assert!(
        !report.applied.contains(&"nginx".to_string()),
        "identical block must not be applied: {report:?}"
    );
    assert!(
        report.failed.is_empty(),
        "identical block must not fail: {report:?}"
    );
    assert!(
        !report.requires_restart.contains(&"nginx".to_string()),
        "identical block needs no restart: {report:?}"
    );
    // NEGATIVO: no inspect, no write, no recreate — nginx is not bounced for an mDNS-only reload.
    assert!(
        docker.calls().await.is_empty(),
        "identical block must not reach Docker: {:?}",
        docker.calls().await
    );
}

#[tokio::test]
async fn changed_nginx_block_applies_once_and_updates_the_runtime() {
    let (pool, _dir) = pool_temporario().await;
    let conf_dir = tempfile::tempdir().unwrap();
    let conf = conf_dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let config = host_config(&conf, &health);
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(config.clone(), docker.clone(), true, Ok("rendered\n"));
    let state_dir = tempfile::tempdir().unwrap();
    let path = state_dir.path().join("events.json");
    let mut changed = config.clone();
    changed.instances[0].name = "anime2b".into();
    write_config(&path, json!({ "nginx": as_json(&changed) }));
    let state = base_state(pool, path, runtime.clone());

    // ANTES: no Docker call, old copy in the runtime.
    assert_eq!(docker.call_count().await, 0);
    assert_eq!(runtime.config().instances[0].name, "anime2");

    let report = reload(&state).await;

    // DURANTE/DEPOIS: exactly one apply and the runtime copy now mirrors the file.
    assert!(
        report.applied.contains(&"nginx".to_string()),
        "changed block must be applied: {report:?}"
    );
    assert!(
        !report.failed.contains(&"nginx".to_string()),
        "changed block must not fail: {report:?}"
    );
    assert_eq!(
        docker.calls().await,
        vec![
            "inspect anime2/nginx".to_string(),
            format!("write {}", conf.display()),
            "exec anime2/nginx nginx -t".to_string(),
            "recreate anime2/nginx".to_string(),
            "exec anime2/nginx nginx -t".to_string(),
        ],
        "one apply in the existing order"
    );
    assert_eq!(runtime.config().instances[0].name, "anime2b");

    // DEPOIS de aplicar: o mesmo bloco no arquivo é `unchanged` e não reaplica.
    let report = reload(&state).await;
    assert!(
        report.unchanged.contains(&"nginx".to_string()),
        "second identical reload must be unchanged: {report:?}"
    );
    assert_eq!(
        docker.call_count().await,
        5,
        "the second reload must not call Docker again"
    );
    assert_eq!(runtime.config().instances[0].name, "anime2b");
}

#[tokio::test]
async fn mode_change_requires_restart_and_never_writes() {
    let (pool, _dir) = pool_temporario().await;
    let conf_dir = tempfile::tempdir().unwrap();
    let conf = conf_dir.path().join("nginx.conf");
    let config = host_config(&conf, "http://127.0.0.1:1/healthz");
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(config.clone(), docker.clone(), true, Ok("rendered\n"));
    let state_dir = tempfile::tempdir().unwrap();
    let path = state_dir.path().join("events.json");
    let changed = NginxConfig {
        mode: NginxMode::Container,
        instances: Vec::new(),
        render: NginxRenderConfig::default(),
        remote: None,
    };
    write_config(&path, json!({ "nginx": as_json(&changed) }));
    let state = base_state(pool, path, runtime.clone());

    let report = reload(&state).await;

    assert!(
        report.requires_restart.contains(&"nginx".to_string()),
        "mode change needs a restart: {report:?}"
    );
    assert!(
        !report.applied.contains(&"nginx".to_string()),
        "mode change must not be applied: {report:?}"
    );
    assert!(
        docker.calls().await.is_empty(),
        "mode change must not reach Docker: {:?}",
        docker.calls().await
    );
    // NEGATIVO: the runtime keeps the boot copy, not the rejected file.
    assert_eq!(runtime.config().mode, NginxMode::HostDocker);
    assert_eq!(runtime.config().instances.len(), 1);
}

#[tokio::test]
async fn render_stack_change_requires_restart_and_never_writes() {
    let (pool, _dir) = pool_temporario().await;
    let conf_dir = tempfile::tempdir().unwrap();
    let conf = conf_dir.path().join("nginx.conf");
    let config = host_config(&conf, "http://127.0.0.1:1/healthz");
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(config.clone(), docker.clone(), true, Ok("rendered\n"));
    let state_dir = tempfile::tempdir().unwrap();
    let path = state_dir.path().join("events.json");
    let mut changed = config.clone();
    changed.render.stack = "/opt/stacks/other".into();
    write_config(&path, json!({ "nginx": as_json(&changed) }));
    let state = base_state(pool, path, runtime.clone());

    let report = reload(&state).await;

    assert!(
        report.requires_restart.contains(&"nginx".to_string()),
        "render.stack change needs a restart: {report:?}"
    );
    assert!(
        docker.calls().await.is_empty(),
        "render.stack change must not reach Docker: {:?}",
        docker.calls().await
    );
    assert_eq!(
        runtime.config().render.stack,
        config.render.stack,
        "runtime keeps the boot stack"
    );
}

#[tokio::test]
async fn absent_nginx_block_requires_restart() {
    let (pool, _dir) = pool_temporario().await;
    let conf_dir = tempfile::tempdir().unwrap();
    let conf = conf_dir.path().join("nginx.conf");
    let config = host_config(&conf, "http://127.0.0.1:1/healthz");
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(config.clone(), docker.clone(), true, Ok("rendered\n"));
    let state_dir = tempfile::tempdir().unwrap();
    let path = state_dir.path().join("events.json");
    write_config(&path, json!({}));
    let state = base_state(pool, path, runtime.clone());

    let report = reload(&state).await;

    assert!(
        report.requires_restart.contains(&"nginx".to_string()),
        "an absent block needs a restart: {report:?}"
    );
    assert!(
        !report.unchanged.contains(&"nginx".to_string()),
        "an absent block is not `unchanged`: {report:?}"
    );
    assert!(
        docker.calls().await.is_empty(),
        "an absent block must not reach Docker: {:?}",
        docker.calls().await
    );
    assert_eq!(runtime.config().mode, NginxMode::HostDocker);
}

#[tokio::test]
async fn host_mode_off_requires_restart_for_a_change() {
    let (pool, _dir) = pool_temporario().await;
    let conf_dir = tempfile::tempdir().unwrap();
    let conf = conf_dir.path().join("nginx.conf");
    let config = host_config(&conf, "http://127.0.0.1:1/healthz");
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(config.clone(), docker.clone(), false, Ok("rendered\n"));
    let state_dir = tempfile::tempdir().unwrap();
    let path = state_dir.path().join("events.json");
    let mut changed = config.clone();
    changed.instances[0].name = "anime2b".into();
    write_config(&path, json!({ "nginx": as_json(&changed) }));
    let state = base_state(pool, path, runtime.clone());

    let report = reload(&state).await;

    assert!(
        report.requires_restart.contains(&"nginx".to_string()),
        "host_mode off cannot apply a change: {report:?}"
    );
    assert!(
        docker.calls().await.is_empty(),
        "host_mode off must not reach Docker: {:?}",
        docker.calls().await
    );
    assert_eq!(
        runtime.config().instances[0].name,
        "anime2",
        "runtime keeps the boot copy"
    );
}

#[tokio::test]
async fn render_failure_marks_nginx_failed_and_keeps_the_previous_config() {
    let (pool, _dir) = pool_temporario().await;
    let conf_dir = tempfile::tempdir().unwrap();
    let conf = conf_dir.path().join("nginx.conf");
    let config = host_config(&conf, "http://127.0.0.1:1/healthz");
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(config.clone(), docker.clone(), true, Err("boom"));
    let state_dir = tempfile::tempdir().unwrap();
    let path = state_dir.path().join("events.json");
    let mut changed = config.clone();
    changed.instances[0].name = "anime2b".into();
    write_config(&path, json!({ "nginx": as_json(&changed) }));
    let state = base_state(pool, path, runtime.clone());

    let report = reload(&state).await;

    assert!(
        report.failed.contains(&"nginx".to_string()),
        "a failed render is reported in the nginx section: {report:?}"
    );
    assert!(
        !report.failed.contains(&"config".to_string()),
        "a section failure is not a rejected manifest: {report:?}"
    );
    assert!(
        !report.requires_restart.contains(&"nginx".to_string()),
        "a failed apply is not a requires_restart: {report:?}"
    );
    assert!(
        docker.calls().await.is_empty(),
        "render fails before any Docker call: {:?}",
        docker.calls().await
    );
    assert_eq!(
        runtime.config().instances[0].name,
        "anime2",
        "a failed apply must not swap the runtime copy"
    );
}

#[tokio::test]
async fn apply_if_changed_is_false_when_equal_and_true_once_when_changed() {
    let conf_dir = tempfile::tempdir().unwrap();
    let conf = conf_dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let config = host_config(&conf, &health);
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(config.clone(), docker.clone(), true, Ok("rendered\n"));

    // Identical: no apply, no Docker call.
    let applied = runtime
        .apply_if_changed(&config)
        .await
        .expect("identical block is not an error");
    assert!(!applied, "identical block must report `false`");
    assert_eq!(docker.call_count().await, 0);

    // Changed once: applied, Docker called, the owned copy updates.
    let mut changed = config.clone();
    changed.instances[0].name = "anime2b".into();
    let applied = runtime
        .apply_if_changed(&changed)
        .await
        .expect("changed block applies");
    assert!(applied, "changed block must report `true`");
    assert_eq!(docker.call_count().await, 5);
    assert_eq!(runtime.config().instances[0].name, "anime2b");

    // Same changed block again: no new apply.
    let applied = runtime
        .apply_if_changed(&changed)
        .await
        .expect("the same block is not an error");
    assert!(!applied, "the same block must report `false`");
    assert_eq!(docker.call_count().await, 5);
}

fn remote_config(base_url: &str, peer_name: Option<&str>) -> NginxConfig {
    NginxConfig {
        mode: NginxMode::RemoteNerv,
        remote: Some(NginxRemoteConfig {
            peer_name: peer_name.map(str::to_string),
            base_url: Some(base_url.to_string()),
        }),
        ..NginxConfig::default()
    }
}

/// `remote-nerv` owns no local conf: a changed block only moves the destination of the next
/// `/nginx/*` call, so the reload swaps the in-memory copy and reports `unchanged` (never
/// `applied`, never a Docker write). The next call reads exactly the new destination.
#[tokio::test]
async fn remote_block_updates_only_the_next_destination_and_reports_unchanged() {
    let (pool, _dir) = pool_temporario().await;
    let config = remote_config("http://10.0.0.2:8097", None);
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(
        config.clone(),
        docker.clone(),
        false,
        Err("remote never renders"),
    );
    let state_dir = tempfile::tempdir().unwrap();
    let path = state_dir.path().join("events.json");
    let changed = remote_config("http://10.0.0.3:8097", None);
    write_config(&path, json!({ "nginx": as_json(&changed) }));
    let state = base_state(pool, path, runtime.clone());

    let report = reload(&state).await;

    // DEPOIS: unchanged (nothing applied to the remote hub), no restart, no Docker.
    assert!(
        report.unchanged.contains(&"nginx".to_string()),
        "remote destination change is reported unchanged: {report:?}"
    );
    assert!(
        !report.applied.contains(&"nginx".to_string()),
        "remote never reports applied: {report:?}"
    );
    assert!(
        !report.failed.contains(&"nginx".to_string()),
        "a destination swap cannot fail: {report:?}"
    );
    assert!(
        !report.requires_restart.contains(&"nginx".to_string()),
        "the same mode needs no restart: {report:?}"
    );
    assert!(
        docker.calls().await.is_empty(),
        "remote-nerv never reaches the local Docker: {:?}",
        docker.calls().await
    );

    // The next call reads the new destination from the runtime copy.
    let seen = runtime.config().remote.expect("remote block");
    assert_eq!(seen.base_url.as_deref(), Some("http://10.0.0.3:8097"));
    assert_eq!(seen.peer_name, None);
    assert_eq!(runtime.config().mode, NginxMode::RemoteNerv);

    // A second identical block is still a no-op and never reports applied.
    let again = runtime
        .apply_if_changed(&changed)
        .await
        .expect("identical remote block is not an error");
    assert!(!again, "remote changes never report an apply");
}

/// A written file must not influence the reload after the snapshot was taken: with one read,
/// the parsed config and the `nginx` presence both come from the same bytes.
///
/// The seam swaps the file to a `container` block (which would be `requires_restart`) after the
/// loader returned the host-docker snapshot. If the decision re-read the file, the report would
/// flip; it must stay bound to the snapshot.
#[tokio::test]
async fn concurrent_write_after_the_snapshot_does_not_change_the_decision() {
    let (pool, _dir) = pool_temporario().await;
    let conf_dir = tempfile::tempdir().unwrap();
    let conf = conf_dir.path().join("nginx.conf");
    let health = spawn_health(StatusCode::OK).await;
    let config = host_config(&conf, &health);
    let docker = Arc::new(FakeDocker::new());
    let runtime = runtime(config.clone(), docker.clone(), true, Ok("rendered\n"));
    let state_dir = tempfile::tempdir().unwrap();
    let path = state_dir.path().join("events.json");
    let mut snapshot_block = config.clone();
    snapshot_block.instances[0].name = "anime2b".into();
    write_config(&path, json!({ "nginx": as_json(&snapshot_block) }));
    let state = base_state(pool, path.clone(), runtime.clone());

    let report = reload_with(&state, |file| {
        // Deterministic seam: snapshot first, then swap the file before the nginx decision.
        // The replacement **removes** the `nginx` key: a second read would report
        // `requires_restart: ["nginx"]`, so only the loaded snapshot can produce `applied`.
        let snapshot = EventsConfig::load_with_document(file).expect("snapshot read");
        let replacement = json!({});
        std::fs::write(file, replacement.to_string()).expect("swap file");
        Ok(snapshot)
    })
    .await;

    // The snapshot (host-docker, renamed instance) was applied.
    assert!(
        report.applied.contains(&"nginx".to_string()),
        "the loaded snapshot must drive the decision: {report:?}"
    );
    assert_eq!(runtime.config().instances[0].name, "anime2b");
    assert_eq!(runtime.config().mode, NginxMode::HostDocker);
    assert_eq!(docker.call_count().await, 5);

    // NEGATIVO: the swapped document (no `nginx` key) was never consulted; a re-read would set
    // `requires_restart: ["nginx"]`.
    assert!(
        !report.requires_restart.contains(&"nginx".to_string()),
        "the decision must bind to the loaded snapshot, not the swapped file: {report:?}"
    );
    // Prove the swap actually happened: the file on disk no longer declares `nginx`.
    let on_disk: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert!(
        on_disk.get("nginx").is_none(),
        "the swap must remove the nginx key: {on_disk}"
    );
}
