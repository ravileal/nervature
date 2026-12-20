//! Task 2 of the mesh mDNS replication plan: `propose` fills the optional `mdns`
//! block only when the local config enables it, and a peer transports the block
//! without storing or publishing it (only the authoring node may apply it).
//!
//! Observables: the revision view/head (`manifest.mdns`), `AppState.mdns` and
//! `AppState.mdns_config` (must stay untouched on the consumer), the provisioned
//! topics and the head promotion order when an apply fails.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mdns::{Backend, BackendKind, MdnsError, MdnsManager, State};
use nervature::mesh;
use nervature::routes::{EventsConfig, MdnsConfig, TopicConfig};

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
        refresh_secs: nervature::routes::MDNS_REFRESH_SECS_DEFAULT,
    }
}

/// Backend that counts publishes without spawning a child (`kind() == Avahi` so the manager
/// also counts `spawn_count`). Consumer tests start from an enabled runtime block: the pin is
/// "the publisher that was already live is the one that survives".
#[derive(Clone, Default)]
struct CountingBackend {
    alive: Arc<Mutex<BTreeMap<String, bool>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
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

/// Installs a live publisher in `state` (the precondition the negative assertions start from).
fn seed_live_publisher(state: &AppState, cfg: &MdnsConfig) -> (Arc<MdnsManager>, CountingBackend) {
    let backend = CountingBackend::default();
    let manager = Arc::new(MdnsManager::with_backend(Box::new(backend.clone())));
    manager.announce_addresses(cfg).expect("seeded publisher");
    *state.mdns.write().unwrap() = Some(manager.clone());
    *state.mdns_config.write().unwrap() = cfg.clone();
    assert_eq!(manager.state(), State::Active);
    assert_eq!(manager.spawn_count(), cfg.names.len());
    (manager, backend)
}

/// Routes config whose `mdns` block is whatever the test injected.
fn routes_with(mdns: MdnsConfig) -> Arc<EventsConfig> {
    let mut topics = BTreeMap::new();
    topics.insert(
        "t1".to_string(),
        TopicConfig {
            description: Some("demo".into()),
            subscribers: Vec::new(),
        },
    );
    Arc::new(EventsConfig {
        default_topic: Some("t1".into()),
        topics,
        mdns,
        ..Default::default()
    })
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

/// Builds a signed ingest body. `namespace` is the wire namespace (the path), while the
/// manifest may carry a different `namespace` field on purpose (used by the apply-failure
/// cases below).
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

#[tokio::test]
async fn propose_fills_the_mdns_block_when_the_local_config_enables_it() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let mut state = base_state(pool.clone(), mesh_cfg());
    state.routes = Arc::new(RwLock::new(Some(routes_with(enabled_mdns()))));
    let mdns_manager = state.mdns.clone();
    let mdns_config = state.mdns_config.clone();
    // Owner-side apply (Task 3): `propose` reconciles the transported block in place. Start
    // from a live publisher pointing elsewhere, so "applied" means a repoint, not a restart.
    let started = MdnsConfig {
        address: "192.168.1.13".into(),
        ..enabled_mdns()
    };
    let (manager, backend) = seed_live_publisher(&state, &started);
    let app = api::router(state);

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body={body}");
    assert_eq!(body["author_node_id"], identity.node_id);
    let block = &body["manifest"]["mdns"];
    assert_eq!(block["enabled"], true, "body={body}");
    assert_eq!(block["names"], json!(["plex"]));
    assert_eq!(block["domain"], "ravipc-cachy.local");
    assert_eq!(block["address"], "192.168.1.12");

    // Owner applies the transported block without a restart: same manager, one repoint, and
    // the runtime copy that feeds `/mdns/address` follows the revision.
    let after = mdns_manager
        .read()
        .unwrap()
        .clone()
        .expect("the managed publisher stays in the slot");
    assert!(
        Arc::ptr_eq(&manager, &after),
        "propose must not rebuild the publisher"
    );
    assert_eq!(
        after.spawn_count(),
        2,
        "one republish for the changed address, never a restart"
    );
    assert_eq!(after.address_of("plex").as_deref(), Some("192.168.1.12"));
    assert!(backend.alive("plex"), "the publisher must stay live");
    let runtime = mdns_config.read().unwrap().clone();
    assert!(runtime.enabled);
    assert_eq!(runtime.address, "192.168.1.12");
    assert_eq!(runtime.domain, "ravipc-cachy.local");

    // The stored head carries the same block, so peers receive it on ingest.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["manifest"]["mdns"], body["manifest"]["mdns"]);
}

#[tokio::test]
async fn propose_without_enabled_mdns_omits_the_block_and_keeps_the_legacy_hash() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let mut state = base_state(pool.clone(), mesh_cfg());
    state.routes = Arc::new(RwLock::new(Some(routes_with(MdnsConfig::default()))));
    let app = api::router(state);

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body={body}");
    assert!(
        body["manifest"].get("mdns").is_none(),
        "disabled block must never be serialized: {body}"
    );

    // Byte-identical hash to the same manifest without the field: revisions published
    // before this feature keep their canonical shape.
    let mut topics = BTreeMap::new();
    topics.insert(
        "t1".to_string(),
        TopicConfig {
            description: Some("demo".into()),
            subscribers: Vec::new(),
        },
    );
    let legacy = mesh::ConfigManifest {
        namespace: "lab".to_string(),
        schema_version: mesh::MESH_SCHEMA_VERSION,
        producers: BTreeMap::new(),
        default_topic: Some("t1".to_string()),
        topics,
        activities: Vec::new(),
        pipelines: Vec::new(),
        ephemeral_services: Vec::new(),
        mdns: None,
    };
    assert_eq!(body["body_hash"], mesh::body_hash(&legacy).unwrap());
}

#[tokio::test]
async fn foreign_author_mdns_block_is_transported_but_never_stored_or_published() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let state = base_state(pool.clone(), mesh_cfg());
    let mdns_manager = state.mdns.clone();
    let mdns_config = state.mdns_config.clone();
    // Precondition: the consumer is already publishing its own names.
    let (manager, backend) = seed_live_publisher(&state, &enabled_mdns());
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

    // A third-party peer publishes a revision in the local namespace carrying a valid
    // (and dangerous) mDNS block.
    let block = json!({
        "enabled": true,
        "names": ["evil"],
        "domain": "ravipc-cachy.local",
        "address": "10.0.0.66",
        "refresh_secs": 15
    });
    let rev2 = make_revision(
        "secret",
        "lab",
        "node-b",
        rev1["body_hash"].as_str().unwrap(),
        "2026-06-06T13:00:00Z",
        manifest_json("t2", Some(block)),
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(rev2.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert_eq!(body["stored"], true);
    assert_eq!(body["applied"], true, "non-mDNS fields still apply");
    let topic = db::topics::find_topic_por_name(&pool, "t2").await.unwrap();
    assert!(topic.is_some(), "topics of the revision still provision");

    // Consumer invariant, measured against a live publisher: same manager instance, same
    // spawn count, same published name — the foreign block never reaches the backend.
    let after = mdns_manager
        .read()
        .unwrap()
        .clone()
        .expect("the local publisher must stay in the slot");
    assert!(
        Arc::ptr_eq(&manager, &after),
        "a foreign author must not replace the local publisher"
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

    // The block is only transported: head keeps it, the local config does not.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["author_node_id"], "node-b");
    assert_eq!(head["manifest"]["mdns"]["address"], "10.0.0.66");
    assert_eq!(head["manifest"]["mdns"]["names"], json!(["evil"]));
}

#[tokio::test]
async fn invalid_mdns_block_rejects_the_revision_without_mutating_anything() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let state = base_state(pool.clone(), mesh_cfg());
    let mdns_manager = state.mdns.clone();
    let mdns_config = state.mdns_config.clone();
    // Precondition: a live publisher that the rejection must leave alone.
    let (manager, backend) = seed_live_publisher(&state, &enabled_mdns());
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
    let (status, _) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(rev1.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // enabled + empty names is invalid: must be rejected before the revision is stored.
    let invalid = json!({
        "enabled": true,
        "names": [],
        "domain": "ravipc-cachy.local",
        "address": "192.168.1.12",
        "refresh_secs": 15
    });
    let rev2 = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        rev1["body_hash"].as_str().unwrap(),
        "2026-06-06T13:00:00Z",
        manifest_json("t-bad", Some(invalid)),
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(rev2.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body={body}");
    assert!(
        body["error"].as_str().unwrap_or_default().contains("mdns"),
        "error must name the invalid block: {body}"
    );

    // Nothing mutated: the head is still the first revision and the topic never existed.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["revision_id"], rev1["revision_id"]);
    let (status, revisions) = send(
        &app,
        Method::GET,
        "/mesh/namespaces/lab/revisions",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(revisions.as_array().unwrap().len(), 1);
    assert!(db::topics::find_topic_por_name(&pool, "t-bad")
        .await
        .unwrap()
        .is_none());

    // The live publisher is untouched: validation rejected the revision before any mDNS call.
    let after = mdns_manager
        .read()
        .unwrap()
        .clone()
        .expect("the local publisher must stay in the slot");
    assert!(
        Arc::ptr_eq(&manager, &after),
        "an invalid block must not replace the publisher"
    );
    assert_eq!(after.spawn_count(), 1, "nothing was republished");
    assert_eq!(after.address_of("plex").as_deref(), Some("192.168.1.12"));
    assert!(backend.alive("plex"));
    let runtime = mdns_config.read().unwrap().clone();
    assert!(runtime.enabled);
    assert_eq!(runtime.address, "192.168.1.12");
}

#[tokio::test]
async fn mdns_revision_promotes_the_head_only_after_a_successful_apply() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = api::router(base_state(pool.clone(), mesh_cfg()));
    put_apply_subscription(&app).await;

    let rev1 = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        "",
        "2026-06-06T12:00:00Z",
        manifest_json("t1", None),
    );
    let (status, _) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(rev1.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // The manifest carries a valid mDNS block but its namespace field disagrees with the wire
    // namespace: the apply fails deterministically after the revision is stored.
    let mut manifest = manifest_json("t2", Some(json!(enabled_mdns())));
    manifest["namespace"] = json!("other");
    let rev2 = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        rev1["body_hash"].as_str().unwrap(),
        "2026-06-06T13:00:00Z",
        manifest,
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(rev2.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "body={body}");
    assert_eq!(body["stored"], true);
    assert_eq!(body["applied"], false);
    assert_eq!(body["revision_id"], rev2["revision_id"]);

    // Head stays on the previous revision: an mDNS revision is only promoted after the apply.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "head must remain the previous revision"
    );
    assert_eq!(head["revision_id"], rev1["revision_id"]);
    assert_eq!(head["status"], "active");

    // The failed revision is stored as rejected, never active.
    let (status, revisions) = send(
        &app,
        Method::GET,
        "/mesh/namespaces/lab/revisions",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let failed = revisions
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["revision_id"] == rev2["revision_id"])
        .expect("failed revision stored");
    assert_eq!(failed["status"], "rejected");
}

#[tokio::test]
async fn revision_without_mdns_keeps_the_legacy_apply_order() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = api::router(base_state(pool.clone(), mesh_cfg()));
    put_apply_subscription(&app).await;

    let rev1 = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        "",
        "2026-06-06T12:00:00Z",
        manifest_json("t1", None),
    );
    let (status, _) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(rev1.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let mut manifest = manifest_json("t2", None);
    manifest["namespace"] = json!("other");
    let rev2 = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        rev1["body_hash"].as_str().unwrap(),
        "2026-06-06T13:00:00Z",
        manifest,
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(rev2.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "body={body}");
    assert_eq!(body["stored"], true);

    // Legacy order pin: without an mDNS block the head is still superseded before the apply,
    // so a failed apply leaves no active head. Reordering is restricted to mDNS revisions.
    let (status, _) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, revisions) = send(
        &app,
        Method::GET,
        "/mesh/namespaces/lab/revisions",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rows = revisions.as_array().unwrap();
    let first = rows
        .iter()
        .find(|r| r["revision_id"] == rev1["revision_id"])
        .expect("first revision");
    assert_eq!(first["status"], "superseded");
    let second = rows
        .iter()
        .find(|r| r["revision_id"] == rev2["revision_id"])
        .expect("second revision");
    assert_eq!(second["status"], "rejected");
}

#[tokio::test]
async fn disabled_block_authored_locally_is_absence_and_never_withdraws() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let state = base_state(pool.clone(), mesh_cfg());
    let mdns_manager = state.mdns.clone();
    let mdns_config = state.mdns_config.clone();
    let (manager, backend) = seed_live_publisher(&state, &enabled_mdns());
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

    // The authoring node replicates an explicit `enabled:false` block (artisanal body). It means
    // "nothing to apply here", never "withdraw the publisher": disabling is a local action.
    let rev2 = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        rev1["body_hash"].as_str().unwrap(),
        "2026-06-06T13:00:00Z",
        manifest_json(
            "t2",
            Some(json!({
                "enabled": false,
                "names": ["ignored"],
                "domain": "ravipc-cachy.local",
                "address": "192.168.1.12",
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
    assert_eq!(body["applied"], true, "the topology fields still apply");

    let after = mdns_manager
        .read()
        .unwrap()
        .clone()
        .expect("a disabled replicated block must not withdraw the publisher");
    assert!(Arc::ptr_eq(&manager, &after), "publisher was replaced");
    assert_eq!(after.spawn_count(), 1, "nothing new was published");
    assert_eq!(after.address_of("plex").as_deref(), Some("192.168.1.12"));
    assert!(after.address_of("ignored").is_none());
    assert!(backend.alive("plex"));
    assert!(!backend.alive("ignored"));

    let runtime = mdns_config.read().unwrap().clone();
    assert!(runtime.enabled, "the runtime block must stay enabled");
    assert_eq!(runtime.names, vec!["plex".to_string()]);
}

#[tokio::test]
async fn shared_token_lets_a_peer_claim_the_author_and_publish_mdns() {
    // DOCUMENTED LIMITATION (not a regression to fix in this branch): the mesh token is shared
    // by every node, so `author_node_id` is a self-declared claim and the HMAC only proves
    // "someone holding the shared token wrote this". The author gate is an operational
    // convention, not a security boundary; the token already authorizes writing the namespace,
    // so a peer claiming the local author gains no privilege it did not already have.
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let state = base_state(pool.clone(), mesh_cfg());
    let mdns_manager = state.mdns.clone();
    let (manager, backend) = seed_live_publisher(&state, &enabled_mdns());
    let app = api::router(state);
    put_apply_subscription(&app).await;

    // A peer signs a revision that claims the local node as author (the token is the same).
    let block = json!({
        "enabled": true,
        "names": ["spoofed"],
        "domain": "ravipc-cachy.local",
        "address": "10.0.0.66",
        "refresh_secs": 15
    });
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
    let rev2 = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        rev1["body_hash"].as_str().unwrap(),
        "2026-06-06T13:00:00Z",
        manifest_json("t2", Some(block)),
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
    assert_eq!(body["applied"], true);

    // The claimed author is the local node, so the gate passes: the block applies.
    let after = mdns_manager
        .read()
        .unwrap()
        .clone()
        .expect("consumer publisher stays in the slot");
    assert!(
        Arc::ptr_eq(&manager, &after),
        "the existing manager reconciles in place"
    );
    assert_eq!(
        after.address_of("spoofed").as_deref(),
        Some("10.0.0.66"),
        "holding the shared token is enough to claim the local author"
    );
    assert!(backend.alive("spoofed"));
}
