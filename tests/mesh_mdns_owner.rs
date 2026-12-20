//! Task 3 of the mesh mDNS replication plan: the owner applies and publishes the transported
//! block through the mesh path, without a restart, and a failed apply never promotes the head.
//!
//! Observables: `AppState.mdns` (publisher identity, `spawn_count`, `address_of`), the
//! `avahi-publish` stub log (real child process, one per name), `AppState.mdns_config`, the
//! namespace head and the revision rows.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mdns::{Backend, BackendKind, MdnsError, MdnsManager, State};
use nervature::mesh;
use nervature::routes::{MdnsConfig, MDNS_REFRESH_SECS_DEFAULT};

fn base_state(pool: SqlitePool, mesh_cfg: mesh::MeshConfig) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        mesh: mesh_cfg,
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(RwLock::new(None)),
        mdns_config: Arc::new(RwLock::new(Default::default())),
        legacy_mdns: Arc::new(RwLock::new(None)),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

fn mesh_cfg() -> mesh::MeshConfig {
    mesh::MeshConfig {
        name: Some("node-a".into()),
        token: Some("secret".into()),
        ..Default::default()
    }
}

fn enabled_mdns() -> MdnsConfig {
    MdnsConfig {
        enabled: true,
        names: vec!["plex".into()],
        services: Vec::new(),
        template: None,
        domain: "ravipc-cachy.local".into(),
        address: "192.168.1.12".into(),
        refresh_secs: MDNS_REFRESH_SECS_DEFAULT,
    }
}

/// Backend that counts publishes without spawning a child (`kind() == Avahi` so the manager
/// also counts `spawn_count`).
#[derive(Clone, Default)]
struct CountingBackend {
    alive: Arc<Mutex<BTreeMap<String, bool>>>,
}

impl CountingBackend {
    fn alive(&self, name: &str) -> bool {
        lock(&self.alive).get(name).copied().unwrap_or(false)
    }
}

impl Backend for CountingBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Avahi
    }

    fn announce(&self, _name: &str, _port: u16) -> Result<(), MdnsError> {
        Ok(())
    }

    fn announce_address(&self, name: &str, _domain: &str, _address: &str) -> Result<(), MdnsError> {
        lock(&self.alive).insert(name.to_string(), true);
        Ok(())
    }

    fn withdraw_address(&self, name: &str) {
        lock(&self.alive).insert(name.to_string(), false);
    }

    fn withdraw(&self) {
        for alive in lock(&self.alive).values_mut() {
            *alive = false;
        }
    }

    fn cleanup(&self) {
        self.withdraw();
    }

    fn signal_only(&self) {}
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (pool, dir)
}

async fn seed_identity(pool: &SqlitePool) -> mesh::NodeIdentity {
    db::mesh::ensure_node_identity(pool, "node-a", "lab", "0.1.0")
        .await
        .expect("identity")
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
    let req = builder.body(body).expect("request");
    let resp = app.clone().oneshot(req).await.expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, value)
}

fn manifest_json(topic: &str, mdns: Option<Value>) -> Value {
    let mut v = json!({
        "namespace": "lab",
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {},
        "default_topic": topic,
        "topics": { (topic): {"description": "from mesh", "subscribers": []} },
        "activities": []
    });
    if let Some(block) = mdns {
        v["mdns"] = block;
    }
    v
}

/// Builds a signed ingest body (same contract as `tests/mesh_mdns_apply.rs`).
fn make_revision(
    token: &str,
    namespace: &str,
    author_node_id: &str,
    prev_hash: &str,
    created_at: &str,
    manifest: Value,
) -> Value {
    let manifest_typed: mesh::ConfigManifest = serde_json::from_value(manifest).unwrap();
    let body_json = mesh::canonical_json(&manifest_typed).unwrap();
    let body_hash = mesh::body_hash(&manifest_typed).unwrap();
    let revision_id =
        mesh::revision_id_for(&body_hash, prev_hash, namespace, author_node_id, created_at);
    let signature = mesh::sign_hmac(
        token,
        &revision_id,
        &body_hash,
        prev_hash,
        namespace,
        author_node_id,
    );
    json!({
        "revision_id": revision_id,
        "namespace": namespace,
        "author_node_id": author_node_id,
        "prev_hash": prev_hash,
        "body_hash": body_hash,
        "body_json": body_json,
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "app_version": "0.1.0",
        "signature": signature,
        "created_at": created_at
    })
}

async fn put_apply_subscription(app: &Router) {
    let (status, _) = send(
        app,
        Method::PUT,
        "/mesh/subscriptions/lab",
        Some(json!({"mode":"apply"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

/// `PATH` is process-global: every test that installs a stub serializes on this lock.
fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Fake `avahi-publish`: logs its PID and args, then stays alive until TERM.
fn stub_avahi(dir: &Path) -> (PathBuf, PathBuf) {
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).expect("stub bin dir");
    let log = dir.join("avahi-publish.log");
    let script = bin.join("avahi-publish");
    std::fs::write(
        &script,
        "#!/bin/sh\nprintf '%s %s\\n' \"$$\" \"$*\" >> \"$MDNS_STUB_LOG\"\nexec sleep 600\n",
    )
    .expect("stub script");
    let mut perms = std::fs::metadata(&script).expect("stat stub").permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&script, perms).expect("chmod stub");
    (bin, log)
}

/// Restores `PATH` (and the stub log var) even when the test panics.
struct PathGuard(Option<String>);

impl PathGuard {
    fn install(bin: &Path, log: &Path) -> Self {
        let previous = std::env::var("PATH").ok();
        let path_env = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        std::env::set_var("PATH", path_env);
        std::env::set_var("MDNS_STUB_LOG", log);
        Self(previous)
    }

    fn broken(bin: &Path) -> Self {
        let previous = std::env::var("PATH").ok();
        std::env::set_var("PATH", bin.display().to_string());
        Self(previous)
    }
}

impl Drop for PathGuard {
    fn drop(&mut self) {
        std::env::remove_var("MDNS_STUB_LOG");
        match &self.0 {
            Some(path) => std::env::set_var("PATH", path),
            None => std::env::remove_var("PATH"),
        }
    }
}

fn broken_bin(dir: &Path) -> PathBuf {
    let bin = dir.join("broken-bin");
    std::fs::create_dir_all(&bin).expect("broken bin dir");
    bin
}

fn wait_for_log_lines(path: &Path, count: usize) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(text) = std::fs::read_to_string(path) {
            if text.lines().count() >= count {
                return text;
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    std::fs::read_to_string(path).unwrap_or_default()
}

#[tokio::test]
async fn owner_applies_and_publishes_the_block_on_propose_without_restart() {
    let _env = env_lock();
    let dir = tempfile::tempdir().expect("tmpdir");
    let (bin, log) = stub_avahi(dir.path());
    let _path = PathGuard::install(&bin, &log);
    let (pool, _dbdir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let state = base_state(pool.clone(), mesh_cfg());
    let mdns_slot = state.mdns.clone();
    let mdns_config = state.mdns_config.clone();
    let app = api::router(state);

    // ANTES: no publisher and the runtime block is off.
    assert!(mdns_slot.read().unwrap().is_none());
    assert!(!mdns_config.read().unwrap().enabled);

    let manifest = manifest_json("t1", Some(json!(enabled_mdns())));
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body={body}");
    assert_eq!(body["author_node_id"], identity.node_id);

    // DEPOIS: the owner created the managed publisher in place (no restart of the hub).
    let manager = mdns_slot
        .read()
        .unwrap()
        .clone()
        .expect("propose must apply the block and leave the manager in the slot");
    assert_eq!(manager.state(), State::Active);
    assert_eq!(
        manager.spawn_count(),
        1,
        "one publisher for the single name"
    );
    assert_eq!(
        manager.address_of("plex").as_deref(),
        Some("192.168.1.12"),
        "the name is published with the transported address"
    );
    assert_eq!(
        mdns_slot.read().unwrap().as_ref().unwrap().spawn_count(),
        1,
        "no duplicate publisher was created"
    );

    // The runtime block fed to `/mdns/address` now reflects the revision.
    let applied = mdns_config.read().unwrap().clone();
    assert!(applied.enabled);
    assert_eq!(applied.names, vec!["plex".to_string()]);
    assert_eq!(applied.address, "192.168.1.12");
    assert_eq!(applied.domain, "ravipc-cachy.local");

    // Proof against the real backend surface: exactly one `avahi-publish` child, for `plex`.
    let text = wait_for_log_lines(&log, 1);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 1, "one publisher process: {text}");
    assert!(
        lines[0].contains("-a -R plex.ravipc-cachy.local 192.168.1.12"),
        "{text}"
    );

    // Head promoted only after the apply, and active.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["revision_id"], body["revision_id"]);
    assert_eq!(head["status"], "active");

    manager.withdraw();
}

#[tokio::test]
async fn failed_owner_apply_keeps_the_previous_head_and_stores_no_revision() {
    let _env = env_lock();
    let dir = tempfile::tempdir().expect("tmpdir");
    let broken = broken_bin(dir.path());
    let _path = PathGuard::broken(&broken);
    let (pool, _dbdir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let state = base_state(pool.clone(), mesh_cfg());
    let mdns_slot = state.mdns.clone();
    let mdns_config = state.mdns_config.clone();
    let app = api::router(state);

    // First revision without the block: legacy path, head promoted.
    let (status, first) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest_json("t1", None)})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body={first}");
    assert!(mdns_slot.read().unwrap().is_none());

    // Second revision carries the block, but `avahi-publish` is absent from PATH: the apply
    // fails after the DB provision call.
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest_json("t2", Some(json!(enabled_mdns())))})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "body={body}");
    assert!(
        body["error"].as_str().unwrap_or_default().contains("mdns"),
        "error must name the failed mDNS apply: {body}"
    );

    // The head is still the previous revision, active; the failed one was not stored.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["revision_id"], first["revision_id"]);
    assert_eq!(head["status"], "active");
    let (status, revisions) = send(
        &app,
        Method::GET,
        "/mesh/namespaces/lab/revisions",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        revisions.as_array().unwrap().len(),
        1,
        "a failed owner apply must not store the revision: {revisions}"
    );

    // Nothing was published and the runtime block stayed off.
    assert!(mdns_slot.read().unwrap().is_none());
    assert!(!mdns_config.read().unwrap().enabled);

    // The DB was provisioned before the failed apply and stays (idempotent, best-effort).
    assert!(
        db::topics::find_topic_por_name(&pool, "t2")
            .await
            .unwrap()
            .is_some(),
        "the provisioned topology remains after the blocked head"
    );
}

#[tokio::test]
async fn foreign_author_in_the_local_namespace_keeps_the_local_publisher_untouched() {
    let (pool, _dbdir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let state = base_state(pool.clone(), mesh_cfg());
    let mdns_slot = state.mdns.clone();
    let mdns_config = state.mdns_config.clone();

    // ANTES: the local hub is publishing its own names (enabled runtime block).
    let backend = CountingBackend::default();
    let manager = Arc::new(MdnsManager::with_backend(Box::new(backend.clone())));
    manager
        .announce_addresses(&enabled_mdns())
        .expect("local publisher");
    *mdns_slot.write().unwrap() = Some(manager.clone());
    *mdns_config.write().unwrap() = enabled_mdns();
    let app = api::router(state);
    put_apply_subscription(&app).await;

    let rev1 = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        "",
        "2026-06-06T12:00:00Z",
        manifest_json("t1", None),
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(rev1.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert_eq!(body["applied"], true);
    assert_eq!(
        manager.spawn_count(),
        1,
        "the local publisher did not change"
    );

    // A third party publishes in the local namespace with a hostile block.
    let rev2 = make_revision(
        "secret",
        "lab",
        "node-b",
        rev1["body_hash"].as_str().unwrap(),
        "2026-06-06T13:00:00Z",
        manifest_json(
            "t2",
            Some(json!({
                "enabled": true,
                "names": ["evil"],
                "domain": "ravipc-cachy.local",
                "address": "10.0.0.66",
                "refresh_secs": 15
            })),
        ),
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(rev2),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert_eq!(body["stored"], true);
    assert_eq!(body["applied"], true, "non-mDNS fields still apply");

    // DEPOIS: same manager instance, same spawn count, same published name.
    let after = mdns_slot
        .read()
        .unwrap()
        .clone()
        .expect("the local manager must stay in the slot");
    assert!(
        Arc::ptr_eq(&manager, &after),
        "the local publisher was replaced (restart-like)"
    );
    assert_eq!(after.spawn_count(), 1, "consumer spawn_count is stable");
    assert_eq!(after.address_of("plex").as_deref(), Some("192.168.1.12"));
    assert!(
        after.address_of("evil").is_none(),
        "a foreign author must never publish its names"
    );
    assert!(!backend.alive("evil"));
    assert!(backend.alive("plex"));

    let runtime = mdns_config.read().unwrap().clone();
    assert!(runtime.enabled);
    assert_eq!(runtime.names, vec!["plex".to_string()]);
    assert_eq!(runtime.address, "192.168.1.12");

    // The block itself is transported: head carries it, the local runtime does not.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["author_node_id"], "node-b");
    assert_eq!(head["manifest"]["mdns"]["address"], "10.0.0.66");
}

#[tokio::test]
async fn propose_with_a_disabled_block_keeps_the_owner_publisher() {
    let (pool, _dbdir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let state = base_state(pool.clone(), mesh_cfg());
    let mdns_slot = state.mdns.clone();
    let mdns_config = state.mdns_config.clone();

    // ANTES: the owner is live on its own names.
    let backend = CountingBackend::default();
    let manager = Arc::new(MdnsManager::with_backend(Box::new(backend.clone())));
    manager
        .announce_addresses(&enabled_mdns())
        .expect("local publisher");
    *mdns_slot.write().unwrap() = Some(manager.clone());
    *mdns_config.write().unwrap() = enabled_mdns();
    let app = api::router(state);

    // ARTESANAL: a client sends an explicit `enabled:false` block in the propose body. A
    // replicated disabled block means "no mDNS desired here", not "stop publishing": disabling
    // is a local action on the owner, so the block must be inert instead of withdrawing.
    let disabled = json!({
        "enabled": false,
        "names": ["ignored"],
        "domain": "ravipc-cachy.local",
        "address": "192.168.1.12",
        "refresh_secs": 15
    });
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest_json("t2", Some(disabled))})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body={body}");

    // DEPOIS: same publisher instance, same names, runtime block untouched.
    let after = mdns_slot
        .read()
        .unwrap()
        .clone()
        .expect("a disabled replicated block must not withdraw the owner publisher");
    assert!(
        Arc::ptr_eq(&manager, &after),
        "the owner publisher was replaced by a disabled block"
    );
    assert_eq!(after.spawn_count(), 1);
    assert_eq!(after.address_of("plex").as_deref(), Some("192.168.1.12"));
    assert!(
        after.address_of("ignored").is_none(),
        "a disabled block must never publish its names"
    );
    assert!(backend.alive("plex"));
    assert!(!backend.alive("ignored"));

    let runtime = mdns_config.read().unwrap().clone();
    assert!(runtime.enabled, "the runtime block must stay enabled");
    assert_eq!(runtime.names, vec!["plex".to_string()]);

    // The revision itself is still stored, head active.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["revision_id"], body["revision_id"]);
    assert_eq!(head["status"], "active");

    manager.withdraw();
}
