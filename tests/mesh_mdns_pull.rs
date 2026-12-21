//! mDNS is applied by the owner at `propose`/`ingest`; the background pull path only stores,
//! provisions the topology and promotes the head.
//!
//! This test pins that separation explicitly (gate ruling 2): pull is not a recovery/apply path
//! for the owner's mDNS block. A locally-authored revision finalized by pull provisions the
//! topics and becomes the head, but no publisher is created and the runtime block stays off.

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::{Arc, RwLock};

use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh;
use nervature::mesh_group::PendingKey;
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

fn manifest_json(topic: &str, mdns: Option<Value>) -> Value {
    let mut v = json!({
        "namespace": "lab",
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {},
        "default_topic": topic,
        "topics": { (topic): {"description": "from pull", "subscribers": []} },
        "activities": []
    });
    if let Some(block) = mdns {
        v["mdns"] = block;
    }
    v
}

async fn serve(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (format!("http://{}", addr), handle)
}

async fn head(State(revision_id): State<String>) -> Json<Value> {
    Json(json!({"revision_id": revision_id, "namespace": "lab", "status": "active"}))
}

#[tokio::test]
async fn pull_finalize_provisions_the_topology_but_never_publishes_the_mdns_block() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let state = base_state(pool.clone(), mesh_cfg());
    let mdns_slot = state.mdns.clone();
    let mdns_config = state.mdns_config.clone();

    db::mesh::upsert_subscription(&pool, "lab", "apply")
        .await
        .expect("apply subscription");

    // A locally-authored revision carrying an ENABLED block, stored as pending_owner_ack.
    let manifest: mesh::ConfigManifest =
        serde_json::from_value(manifest_json("t2", Some(json!(enabled_mdns())))).expect("manifest");
    let body_json = mesh::canonical_json(&manifest).expect("canonical");
    let body_hash = mesh::body_hash(&manifest).expect("hash");
    let created_at = "2026-06-06T12:00:00Z";
    let revision_id = mesh::revision_id_for(&body_hash, "", "lab", &identity.node_id, created_at);
    let signature = mesh::sign_hmac(
        "secret",
        &revision_id,
        &body_hash,
        "",
        "lab",
        &identity.node_id,
    );
    db::mesh::insert_revision(
        &pool,
        &db::mesh::NewRevision {
            revision_id: revision_id.clone(),
            namespace: "lab".into(),
            author_node_id: identity.node_id.clone(),
            prev_hash: String::new(),
            body_hash,
            body_json,
            schema_version: mesh::MESH_SCHEMA_VERSION,
            app_version: "0.1.0".into(),
            signature,
            status: mesh::RevisionStatus::PendingOwnerAck.as_str().to_string(),
            created_at: created_at.into(),
        },
    )
    .await
    .expect("insert revision");
    db::mesh::upsert_pending(
        &pool,
        &PendingKey {
            namespace: "lab".into(),
            revision_id: revision_id.clone(),
            owner_node_id: identity.node_id.clone(),
            since: Some(created_at.into()),
        },
    )
    .await
    .expect("pending key");

    // Stub owner (the peer the finalize round asks for the head).
    let stub = Router::new()
        .route("/mesh/namespaces/lab/head", get(head))
        .with_state(revision_id.clone());
    let (url, handle) = serve(stub).await;
    db::mesh::upsert_peer(
        &pool,
        &db::mesh::UpsertPeerInput {
            node_id: identity.node_id.clone(),
            name: "node-a".into(),
            namespace: "lab".into(),
            base_url: url,
            public_key: String::new(),
            app_version: "0.1.0".into(),
            schema_version: mesh::MESH_SCHEMA_VERSION,
        },
    )
    .await
    .expect("peer");

    // ANTES: no head, no publisher, no runtime block.
    assert!(db::mesh::get_namespace_head(&pool, "lab")
        .await
        .unwrap()
        .is_none());
    assert!(mdns_slot.read().unwrap().is_none());
    assert!(!mdns_config.read().unwrap().enabled);

    let ctx = nervature::mesh_sync::SyncContext {
        pool: pool.clone(),
        mesh: state.mesh.clone(),
        routes: None,
        gate: None,
    };
    nervature::mesh_sync::run_pending_finalize_round(&ctx, &reqwest::Client::new()).await;
    handle.abort();

    // DEPOIS: the revision is promoted and the topology reaches the DB...
    let head = db::mesh::get_namespace_head(&pool, "lab")
        .await
        .unwrap()
        .expect("pull must promote the head");
    assert_eq!(head.revision_id, revision_id);
    assert_eq!(head.status, "active");
    assert!(
        db::topics::find_topic_por_name(&pool, "t2")
            .await
            .unwrap()
            .is_some(),
        "the pull applies the topology"
    );
    assert!(db::mesh::list_pending(&pool).await.unwrap().is_empty());

    // ... but the mDNS block is NOT applied by pull: the owner publishes at propose/ingest.
    assert!(
        mdns_slot.read().unwrap().is_none(),
        "pull must never create a publisher for the transported block"
    );
    let runtime = mdns_config.read().unwrap().clone();
    assert!(
        !runtime.enabled && runtime.names.is_empty(),
        "pull must not touch the local runtime block: {runtime:?}"
    );
}
