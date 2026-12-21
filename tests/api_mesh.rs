use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh;

fn base_state(pool: SqlitePool, mesh_cfg: mesh::MeshConfig) -> AppState {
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
        mesh: mesh_cfg,
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

fn group_cfg() -> mesh::MeshConfig {
    mesh::MeshConfig {
        name: Some("node-a".into()),
        token: Some("secret".into()),
        group: mesh::MeshGroupConfig {
            group_id: Some("host-1".into()),
            priority: 10,
            idle_timeout_secs: 120,
            ..mesh::MeshGroupConfig::default()
        },
        ..Default::default()
    }
}

fn app_with_group_gate(pool: SqlitePool, cfg: mesh::MeshConfig, identity: &mesh::NodeIdentity) -> Router {
    let gate = Arc::new(nervature::mesh_group::GroupGate::new(
        cfg.group.clone(),
        identity.node_id.clone(),
        identity.namespace.clone(),
        nervature::mesh_group::PersistedGroupState::default(),
    ));
    gate.set_self(identity.name.clone(), "http://127.0.0.1:8095".into());
    app_with_gate(pool, cfg, Some(gate))
}

fn app_with_gate(pool: SqlitePool, cfg: mesh::MeshConfig, gate: Option<Arc<nervature::mesh_group::GroupGate>>) -> Router {
    let mut state = base_state(pool, cfg);
    state.group_gate = gate;
    api::router(state)
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (pool, dir)
}

fn app(pool: SqlitePool, mesh_cfg: mesh::MeshConfig) -> Router {
    api::router(base_state(pool, mesh_cfg))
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

async fn seed_identity(pool: &SqlitePool) -> mesh::NodeIdentity {
    db::mesh::ensure_node_identity(pool, "node-a", "lab", "0.1.0")
        .await
        .expect("identity")
}

#[tokio::test]
async fn identity_returns_public_view() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, body) = send(&app, Method::GET, "/mesh/identity", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["node_id"], identity.node_id);
    assert_eq!(body["name"], "node-a");
    assert_eq!(body["namespace"], "lab");
    assert_eq!(body["public_key"], identity.public_key);
    assert_eq!(body["app_version"], "0.1.0");
    assert_eq!(body["schema_version"], mesh::MESH_SCHEMA_VERSION);
    assert_eq!(body["mesh_schema_version"], mesh::MESH_SCHEMA_VERSION);
    assert!(body.get("private_key").is_none(), "private key must not leak");
}

#[tokio::test]
async fn status_returns_mesh_view() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    db::mesh::upsert_subscription(&pool, "lab", "observe")
        .await
        .expect("subscription");

    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            ..Default::default()
        },
    );

    let (status, body) = send(&app, Method::GET, "/mesh/status", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["node"]["node_id"], identity.node_id);
    assert_eq!(body["schema_supported"], mesh::MESH_SCHEMA_VERSION);
    assert!(body["peers"].is_array());
    assert!(body["subscriptions"].is_array());
    assert_eq!(body["subscriptions"][0]["namespace"], "lab");
    assert!(body["sync_states"].is_array());
    assert!(body["heads"].is_array());
    assert!(body["conflicts"].is_array());
}

#[tokio::test]
async fn add_peer_then_list() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            ..Default::default()
        },
    );

    let (status, created) = send(
        &app,
        Method::POST,
        "/mesh/peers",
        Some(json!({
            "name": "node-b",
            "base_url": "http://127.0.0.1:9002",
            "namespace": "lab-b"
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["name"], "node-b");
    assert_eq!(created["base_url"], "http://127.0.0.1:9002");
    assert_eq!(created["namespace"], "lab-b");
    assert_eq!(created["trust"], "pending");
    assert!(created["node_id"].as_str().unwrap().len() > 10);

    let (status, list) = send(&app, Method::GET, "/mesh/peers", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let arr = list.as_array().expect("array");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["name"], "node-b");
}

#[tokio::test]
async fn mutating_peer_endpoint_rejects_bad_token() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/peers",
        Some(json!({
            "name": "node-b",
            "base_url": "http://127.0.0.1:9002"
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"], "unauthorized");

    // wrong token also rejected
    let (status, _body) = send(
        &app,
        Method::POST,
        "/mesh/peers",
        Some(json!({
            "name": "node-b",
            "base_url": "http://127.0.0.1:9002"
        })),
        Some("wrong"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // correct token accepted
    let (status, created) = send(
        &app,
        Method::POST,
        "/mesh/peers",
        Some(json!({
            "name": "node-b",
            "base_url": "http://127.0.0.1:9002"
        })),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["name"], "node-b");
}

#[tokio::test]
async fn hello_upserts_peer_and_returns_identity() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/peers/hello",
        Some(json!({
            "node_id": "peer-123",
            "name": "node-b",
            "namespace": "lab-b",
            "base_url": "http://127.0.0.1:9002",
            "public_key": "pubkey-b",
            "app_version": "0.1.0",
            "schema_version": 1
        })),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["identity"]["node_id"], identity.node_id);
    assert_eq!(body["peer"]["node_id"], "peer-123");
    assert_eq!(body["peer"]["trust"], "pending");
    assert!(body["peer"]["last_seen_at"].as_str().is_some());

    // hello again updates fields (upsert) and keeps trust
    let (status, body2) = send(
        &app,
        Method::POST,
        "/mesh/peers/hello",
        Some(json!({
            "node_id": "peer-123",
            "name": "node-b-renamed",
            "namespace": "lab-b",
            "base_url": "http://127.0.0.1:9999",
            "public_key": "pubkey-b",
            "app_version": "0.2.0",
            "schema_version": 1
        })),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body2["peer"]["name"], "node-b-renamed");
    assert_eq!(body2["peer"]["base_url"], "http://127.0.0.1:9999");
    assert_eq!(body2["peer"]["trust"], "pending");
}

#[tokio::test]
async fn patch_peer_updates_trust_name_base_url() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (_status, created) = send(
        &app,
        Method::POST,
        "/mesh/peers",
        Some(json!({"name": "node-b", "base_url": "http://127.0.0.1:9002"})),
        Some("secret"),
    )
    .await;
    let node_id = created["node_id"].as_str().unwrap().to_string();

    let (status, patched) = send(
        &app,
        Method::PATCH,
        &format!("/mesh/peers/{node_id}"),
        Some(json!({"trust": "trusted", "name": "node-b2", "base_url": "http://10.0.0.2:9002"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(patched["trust"], "trusted");
    assert_eq!(patched["name"], "node-b2");
    assert_eq!(patched["base_url"], "http://10.0.0.2:9002");
}

#[tokio::test]
async fn mesh_routes_not_mounted_when_disabled() {
    let (pool, _dir) = pool_temporario().await;
    // mesh disabled (default config)
    let app = app(pool, mesh::MeshConfig::default());

    let (status, _body) = send(&app, Method::GET, "/mesh/identity", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn propose_creates_active_revision_and_supersedes_previous() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let manifest = json!({
        "namespace": "lab",
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {},
        "default_topic": "t1",
        "topics": {"t1": {"description": "demo", "subscribers": []}},
        "activities": []
    });

    let (status, rev1) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(rev1["namespace"], "lab");
    assert_eq!(rev1["status"], "active");
    assert_eq!(rev1["author_node_id"], identity.node_id);
    assert_eq!(rev1["prev_hash"], "");
    assert!(rev1["revision_id"].as_str().unwrap().len() == 64);
    assert!(rev1["body_hash"].as_str().unwrap().len() == 64);
    assert!(!rev1["signature"].as_str().unwrap().is_empty());
    let rev1_id = rev1["revision_id"].as_str().unwrap().to_string();
    let rev1_body_hash = rev1["body_hash"].as_str().unwrap().to_string();

    // second propose supersedes previous
    let manifest2 = json!({
        "namespace": "lab",
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {},
        "default_topic": "t2",
        "topics": {"t2": {"description": "demo2", "subscribers": []}},
        "activities": []
    });
    let (status, rev2) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest2})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(rev2["status"], "active");
    assert_eq!(rev2["prev_hash"], rev1_body_hash);
    let rev2_id = rev2["revision_id"].as_str().unwrap().to_string();
    assert_ne!(rev1_id, rev2_id);

    // head is rev2
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["revision_id"], rev2_id);

    // revisions list shows both
    let (status, list) = send(&app, Method::GET, "/mesh/namespaces/lab/revisions", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let arr = list.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["revision_id"], rev1_id);
    assert_eq!(arr[0]["status"], "superseded");
    assert_eq!(arr[1]["revision_id"], rev2_id);
    assert_eq!(arr[1]["status"], "active");
}

#[tokio::test]
async fn propose_redacts_secret_in_returned_manifest() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let manifest = json!({
        "namespace": "lab",
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {},
        "default_topic": null,
        "topics": {"t1": {"description": "demo", "subscribers": [{"name":"s1","kind":"webhook","url":"http://x","secret":"real-secret"}]}},
        "activities": []
    });

    let (status, rev) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let subs = rev["manifest"]["topics"]["t1"]["subscribers"].as_array().unwrap();
    assert_eq!(subs[0]["secret"], "***");
}

#[tokio::test]
async fn ingest_revision_classifies_and_stores() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // Build a valid revision payload (as a remote peer would).
    let manifest = mesh::ConfigManifest {
        namespace: "lab".into(),
        schema_version: mesh::MESH_SCHEMA_VERSION,
        producers: std::collections::BTreeMap::new(),
        default_topic: Some("t1".into()),
        topics: std::collections::BTreeMap::from([(
            "t1".to_string(),
            nervature::routes::TopicConfig {
                description: Some("demo".into()),
                subscribers: vec![],
            },
        )]),
        activities: vec![],
        pipelines: Vec::new(),
        ephemeral_services: Vec::new(),
        mdns: None,
    };
    let body_json = mesh::canonical_json(&manifest).unwrap();
    let body_hash = mesh::body_hash(&manifest).unwrap();
    let prev_hash = "";
    let created_at = "2026-06-06T12:00:00Z";
    let revision_id = mesh::revision_id_for(&body_hash, prev_hash, "lab", &identity.node_id, created_at);
    let signature = mesh::sign_hmac("secret", &revision_id, &body_hash, prev_hash, "lab", &identity.node_id);

    let req = json!({
        "revision_id": revision_id,
        "namespace": "lab",
        "author_node_id": identity.node_id,
        "prev_hash": prev_hash,
        "body_hash": body_hash,
        "body_json": body_json,
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "app_version": "0.1.0",
        "signature": signature,
        "created_at": created_at
    });

    // fast-forward
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(req.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "accepted_fast_forward");
    assert_eq!(body["stored"], true);

    // duplicate
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(req.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "duplicate");
    assert_eq!(body["stored"], false);

    // conflict (wrong prev_hash)
    let bad_prev = "not-the-head";
    let rid2 = mesh::revision_id_for(&body_hash, bad_prev, "lab", &identity.node_id, created_at);
    let sig2 = mesh::sign_hmac("secret", &rid2, &body_hash, bad_prev, "lab", &identity.node_id);
    let mut conflict_req = req.clone();
    conflict_req["revision_id"] = json!(rid2);
    conflict_req["prev_hash"] = json!(bad_prev);
    conflict_req["signature"] = json!(sig2);
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(conflict_req),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "conflict");
    assert_eq!(body["stored"], true);

    // bad signature
    let mut bad_sig = req.clone();
    bad_sig["revision_id"] = json!(mesh::revision_id_for(&body_hash, "", "lab", &identity.node_id, "2026-06-06T13:00:00Z"));
    bad_sig["created_at"] = json!("2026-06-06T13:00:00Z");
    bad_sig["signature"] = json!("00bad");
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(bad_sig),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "bad_signature");
    assert_eq!(body["stored"], false);

    // schema too new
    let mut too_new = req.clone();
    too_new["schema_version"] = json!(999);
    too_new["revision_id"] = json!(mesh::revision_id_for(&too_new["body_hash"].as_str().unwrap(), "", "lab", &identity.node_id, "2026-06-06T14:00:00Z"));
    too_new["created_at"] = json!("2026-06-06T14:00:00Z");
    // signature won't match but schema check comes first
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(too_new),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "schema_too_new");
    assert_eq!(body["stored"], false);

    // bad hash (tampered body_json)
    let mut bad_hash = req.clone();
    bad_hash["body_json"] = json!("{\"namespace\":\"lab\",\"schema_version\":1,\"producers\":{},\"default_topic\":\"tampered\",\"topics\":{},\"activities\":[]}");
    // keep body_hash/signature as before -> mismatch
    bad_hash["revision_id"] = json!(mesh::revision_id_for(&bad_hash["body_hash"].as_str().unwrap(), "", "lab", &identity.node_id, "2026-06-06T15:00:00Z"));
    bad_hash["created_at"] = json!("2026-06-06T15:00:00Z");
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(bad_hash),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "bad_hash");
    assert_eq!(body["stored"], false);
}

#[tokio::test]
async fn propose_requires_token_when_configured() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );
    let manifest = json!({
        "namespace": "lab",
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {},
        "default_topic": null,
        "topics": {},
        "activities": []
    });
    let (status, _body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

fn make_revision(
    token: &str,
    namespace: &str,
    author_node_id: &str,
    prev_hash: &str,
    created_at: &str,
    topics: serde_json::Value,
) -> serde_json::Value {
    let manifest = json!({
        "namespace": namespace,
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {},
        "default_topic": null,
        "topics": topics,
        "activities": []
    });
    let manifest_typed: mesh::ConfigManifest = serde_json::from_value(manifest.clone()).unwrap();
    let body_json = mesh::canonical_json(&manifest_typed).unwrap();
    let body_hash = mesh::body_hash(&manifest_typed).unwrap();
    let revision_id = mesh::revision_id_for(&body_hash, prev_hash, namespace, author_node_id, created_at);
    let signature = mesh::sign_hmac(token, &revision_id, &body_hash, prev_hash, namespace, author_node_id);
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

#[tokio::test]
async fn subscriptions_get_and_put() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, body) = send(&app, Method::GET, "/mesh/subscriptions", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_array().unwrap().len(), 0);

    let (status, body) = send(
        &app,
        Method::PUT,
        "/mesh/subscriptions/lab",
        Some(json!({"mode":"observe"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["namespace"], "lab");
    assert_eq!(body["mode"], "observe");

    let (status, body) = send(
        &app,
        Method::PUT,
        "/mesh/subscriptions/lab",
        Some(json!({"mode":"apply"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["mode"], "apply");

    let (status, body) = send(&app, Method::GET, "/mesh/subscriptions", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let arr = body.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["namespace"], "lab");
    assert_eq!(arr[0]["mode"], "apply");
}

#[tokio::test]
async fn put_subscription_rejects_invalid_mode_and_requires_token() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, _body) = send(
        &app,
        Method::PUT,
        "/mesh/subscriptions/lab",
        Some(json!({"mode":"apply"})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, body) = send(
        &app,
        Method::PUT,
        "/mesh/subscriptions/lab",
        Some(json!({"mode":"auto"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("mode invalido"));
}

#[tokio::test]
async fn observe_mode_stores_but_does_not_apply() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, _) = send(
        &app,
        Method::PUT,
        "/mesh/subscriptions/lab",
        Some(json!({"mode":"observe"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let req = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        "",
        "2026-06-06T12:00:00Z",
        json!({"mesh-topic": {"description":"from mesh", "subscribers":[]}}),
    );

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(req),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "accepted_fast_forward");
    assert_eq!(body["stored"], true);
    assert_eq!(body["applied"], false);

    // Revision was stored as active head.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["status"], "active");

    // But the topic was NOT created (observe mode does not apply).
    let topic = db::topics::find_topic_por_name(&pool, "mesh-topic").await.unwrap();
    assert!(topic.is_none(), "observe mode must not apply manifest");
}

#[tokio::test]
async fn apply_mode_applies_accepted_fast_forward() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, _) = send(
        &app,
        Method::PUT,
        "/mesh/subscriptions/lab",
        Some(json!({"mode":"apply"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let req = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        "",
        "2026-06-06T12:00:00Z",
        json!({"mesh-topic": {"description":"from mesh", "subscribers":[]}}),
    );

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(req.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "accepted_fast_forward");
    assert_eq!(body["stored"], true);
    assert_eq!(body["applied"], true);

    let topic = db::topics::find_topic_por_name(&pool, "mesh-topic").await.unwrap();
    assert!(topic.is_some(), "apply mode should create topic from manifest");
    assert_eq!(topic.unwrap().description.as_deref(), Some("from mesh"));
}

#[tokio::test]
async fn conflict_is_stored_but_not_applied() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // Subscription is apply - but conflict must still NOT be applied.
    let (status, _) = send(
        &app,
        Method::PUT,
        "/mesh/subscriptions/lab",
        Some(json!({"mode":"apply"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // First revision becomes active head.
    let req1 = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        "",
        "2026-06-06T12:00:00Z",
        json!({"topic-a": {"description":"a", "subscribers":[]}}),
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(req1.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "accepted_fast_forward");
    assert_eq!(body["applied"], true);

    // Second revision has wrong prev_hash => conflict/fork.
    let bad_prev = "not-the-head";
    let conflict_req = make_revision(
        "secret",
        "lab",
        &identity.node_id,
        bad_prev,
        "2026-06-06T13:00:00Z",
        json!({"topic-conflict": {"description":"should not apply", "subscribers":[]}}),
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(conflict_req.clone()),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["classification"], "conflict");
    assert_eq!(body["stored"], true);
    assert_eq!(body["applied"], false);

    // Conflict is surfaced in status.
    let (status, st) = send(&app, Method::GET, "/mesh/status", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let conflicts = st["conflicts"].as_array().unwrap();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0]["namespace"], "lab");
    assert_eq!(conflicts[0]["status"], "conflict");

    // Head remains the accepted one.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["revision_id"], req1["revision_id"]);

    // Conflict topic was NOT applied.
    let topic = db::topics::find_topic_por_name(&pool, "topic-conflict").await.unwrap();
    assert!(topic.is_none(), "conflict revision must not be applied");
}

#[tokio::test]
async fn namespace_isolation_for_apply_and_observe() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // ns-a is apply, ns-b is observe.
    let (status, _) = send(&app, Method::PUT, "/mesh/subscriptions/ns-a", Some(json!({"mode":"apply"})), Some("secret")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(&app, Method::PUT, "/mesh/subscriptions/ns-b", Some(json!({"mode":"observe"})), Some("secret")).await;
    assert_eq!(status, StatusCode::OK);

    let req_a = make_revision("secret", "ns-a", &identity.node_id, "", "2026-06-06T12:00:00Z", json!({"topic-a": {"description":"a", "subscribers":[]}}));
    let req_b = make_revision("secret", "ns-b", &identity.node_id, "", "2026-06-06T12:00:00Z", json!({"topic-b": {"description":"b", "subscribers":[]}}));

    let (status, body_a) = send(&app, Method::POST, "/mesh/namespaces/ns-a/revisions", Some(req_a.clone()), Some("secret")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body_a["classification"], "accepted_fast_forward");
    assert_eq!(body_a["applied"], true);

    let (status, body_b) = send(&app, Method::POST, "/mesh/namespaces/ns-b/revisions", Some(req_b.clone()), Some("secret")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body_b["classification"], "accepted_fast_forward");
    assert_eq!(body_b["stored"], true);
    assert_eq!(body_b["applied"], false);

    // ns-a topic applied, ns-b not applied.
    assert!(db::topics::find_topic_por_name(&pool, "topic-a").await.unwrap().is_some());
    assert!(db::topics::find_topic_por_name(&pool, "topic-b").await.unwrap().is_none());

    // Heads are isolated per namespace.
    let (status, head_a) = send(&app, Method::GET, "/mesh/namespaces/ns-a/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head_a["revision_id"], req_a["revision_id"]);

    let (status, head_b) = send(&app, Method::GET, "/mesh/namespaces/ns-b/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head_b["revision_id"], req_b["revision_id"]);

    // Applying to ns-a did not create ns-b resources and did not change ns-b mode.
    let (status, subs) = send(&app, Method::GET, "/mesh/subscriptions", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let arr = subs.as_array().unwrap();
    let b = arr.iter().find(|s| s["namespace"] == "ns-b").unwrap();
    assert_eq!(b["mode"], "observe");
}

#[tokio::test]
async fn resolve_accept_marks_active_and_applies_when_mode_apply() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, _) = send(&app, Method::PUT, "/mesh/subscriptions/lab", Some(json!({"mode":"apply"})), Some("secret")).await;
    assert_eq!(status, StatusCode::OK);

    // Seed an active head.
    let req1 = make_revision("secret", "lab", &identity.node_id, "", "2026-06-06T12:00:00Z", json!({"topic-base": {"description":"base","subscribers":[]}}));
    let (status, body1) = send(&app, Method::POST, "/mesh/namespaces/lab/revisions", Some(req1.clone()), Some("secret")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body1["classification"], "accepted_fast_forward");

    // Create a conflict revision (wrong prev_hash).
    let conflict_req = make_revision("secret", "lab", &identity.node_id, "bad-prev", "2026-06-06T13:00:00Z", json!({"topic-resolved": {"description":"resolved","subscribers":[]}}));
    let (status, body_conf) = send(&app, Method::POST, "/mesh/namespaces/lab/revisions", Some(conflict_req.clone()), Some("secret")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body_conf["classification"], "conflict");
    assert_eq!(body_conf["stored"], true);

    // Resolve accept.
    let (status, resolved) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/resolve",
        Some(json!({"revision_id": conflict_req["revision_id"], "action":"accept"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(resolved["action"], "accept");
    assert_eq!(resolved["applied"], true);
    assert_eq!(resolved["revision"]["status"], "active");

    // Head is now the accepted conflict revision.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["revision_id"], conflict_req["revision_id"]);

    // Manifest was applied.
    let topic = db::topics::find_topic_por_name(&pool, "topic-resolved").await.unwrap();
    assert!(topic.is_some(), "accepted conflict resolution should apply when mode is apply");
}

#[tokio::test]
async fn resolve_reject_marks_rejected_and_does_not_apply() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, _) = send(&app, Method::PUT, "/mesh/subscriptions/lab", Some(json!({"mode":"apply"})), Some("secret")).await;
    assert_eq!(status, StatusCode::OK);

    let req1 = make_revision("secret", "lab", &identity.node_id, "", "2026-06-06T12:00:00Z", json!({"topic-base": {"description":"base","subscribers":[]}}));
    let (_status, _body1) = send(&app, Method::POST, "/mesh/namespaces/lab/revisions", Some(req1.clone()), Some("secret")).await;

    let conflict_req = make_revision("secret", "lab", &identity.node_id, "bad-prev", "2026-06-06T13:00:00Z", json!({"topic-rejected": {"description":"nope","subscribers":[]}}));
    let (_status, body_conf) = send(&app, Method::POST, "/mesh/namespaces/lab/revisions", Some(conflict_req.clone()), Some("secret")).await;
    assert_eq!(body_conf["classification"], "conflict");

    let (status, resolved) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/resolve",
        Some(json!({"revision_id": conflict_req["revision_id"], "action":"reject"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(resolved["action"], "reject");
    assert_eq!(resolved["applied"], false);
    assert_eq!(resolved["revision"]["status"], "rejected");

    // Head unchanged.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head["revision_id"], req1["revision_id"]);

    let topic = db::topics::find_topic_por_name(&pool, "topic-rejected").await.unwrap();
    assert!(topic.is_none(), "rejected conflict must not be applied");
}

#[tokio::test]
async fn post_mesh_sync_returns_summary() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, body) = send(&app, Method::POST, "/mesh/sync", None, Some("secret")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["ok"], true);
    assert_eq!(body["peers_considered"], 0);
    assert!(body["results"].is_array());
}

#[tokio::test]
async fn post_mesh_sync_requires_token() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let (status, _body) = send(&app, Method::POST, "/mesh/sync", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn get_local_registry_returns_entries() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let reg_dir = tempfile::tempdir().expect("reg dir");
    let reg_path = reg_dir.path().join("mesh-registry.json");

    let entry = nervature::mesh_sync::LocalRegistryEntry {
        node_id: "n1".into(),
        name: "node-a".into(),
        namespace: "lab".into(),
        base_url: "http://127.0.0.1:8095".into(),
        pid: 1,
        started_at: "2026-01-01T00:00:00Z".into(),
        port: 8095,
    };
    nervature::mesh_sync::register_local_entry(&reg_path, entry.clone()).expect("register");

    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            registry_path: Some(reg_path.to_string_lossy().to_string()),
            ..Default::default()
        },
    );

    let (status, body) = send(&app, Method::GET, "/mesh/registry/local", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let arr = body.as_array().expect("array");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["node_id"], "n1");
    assert_eq!(arr[0]["port"], 8095);
}

#[tokio::test]
async fn manifest_redacts_secret_like_keys_recursively() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let manifest = json!({
        "namespace": "lab",
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {},
        "default_topic": "t1",
        "topics": {
            "t1": {
                "description": "demo",
                "subscribers": [{
                    "name": "sub",
                    "kind": "webhook",
                    "url": "http://example.test",
                    "secret": "topsecret"
                }]
            }
        },
        "activities": [{
            "slug": "a1",
            "name": "A1",
            "topic": "t1",
            "schedule": {"kind":"interval","interval_minutes":5},
            "payload": {"token":"should-hide","nested":{"password":"pw","api_key":"k","safe":"ok"}}
        }]
    });

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body={body}");
    let m = &body["manifest"];
    assert_eq!(m["topics"]["t1"]["subscribers"][0]["secret"], "***");
    assert_eq!(m["activities"][0]["payload"]["token"], "***");
    assert_eq!(m["activities"][0]["payload"]["nested"]["password"], "***");
    assert_eq!(m["activities"][0]["payload"]["nested"]["api_key"], "***");
    assert_eq!(m["activities"][0]["payload"]["nested"]["safe"], "ok");
}

#[tokio::test]
async fn proxy_forwards_allowed_path_and_blocks_disallowed() {
    // Upstream peer server
    let upstream = Router::new()
        .route("/health", axum::routing::get(|| async { (StatusCode::OK, axum::Json(json!({"ok": true, "source":"peer"}))) }))
        .route("/topics", axum::routing::get(|| async { (StatusCode::OK, axum::Json(json!([{"name":"t1"}]))) }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, upstream).await.expect("serve");
    });

    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    // insert peer pointing to upstream
    let peer = db::mesh::UpsertPeerInput {
        node_id: "peer-1".to_string(),
        name: "peer-1".to_string(),
        namespace: "lab".to_string(),
        base_url: format!("http://{}", addr),
        public_key: String::new(),
        app_version: String::new(),
        schema_version: 0,
    };
    db::mesh::upsert_peer(&pool, &peer).await.expect("upsert peer");

    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // allowed path forwards
    let (status, body) = send(
        &app,
        Method::GET,
        "/mesh/peers/peer-1/proxy/health",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["source"], "peer");

    // disallowed path rejected
    let (status, body) = send(
        &app,
        Method::GET,
        "/mesh/peers/peer-1/proxy/admin/secret",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body={body}");
    assert_eq!(body["error"], "proxy path not allowed");

    // unknown peer -> 404
    let (status, _body) = send(
        &app,
        Method::GET,
        "/mesh/peers/nope/proxy/health",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // missing token rejected
    let (status, _body) = send(
        &app,
        Method::GET,
        "/mesh/peers/peer-1/proxy/health",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn propose_rejects_invalid_manifest_topology() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // default_topic references a topic that does not exist
    let manifest = json!({
        "namespace": "lab",
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {},
        "default_topic": "missing-topic",
        "topics": {},
        "activities": []
    });

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let err = body["error"].as_str().unwrap_or_default();
    assert!(err.contains("invalid manifest topology"), "error: {err}");
    assert!(err.contains("missing-topic"), "error: {err}");

    // No revision should have been stored/activated.
    let (status, head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let _ = head;
}

#[tokio::test]
async fn propose_rejects_manifest_with_unknown_producer_route_topic() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let manifest = json!({
        "namespace": "lab",
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "producers": {
            "p1": {
                "selector": "/type",
                "routes": {"x": ["nope"]},
                "fields": {}
            }
        },
        "default_topic": null,
        "topics": {"t1": {"description": "ok", "subscribers": []}},
        "activities": []
    });

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/propose",
        Some(json!({"manifest": manifest})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let err = body["error"].as_str().unwrap_or_default();
    assert!(err.contains("invalid manifest topology"), "error: {err}");
    assert!(err.contains("nope"), "error: {err}");
}

#[tokio::test]
async fn ingest_rejects_invalid_manifest_topology() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // Manifest is signed/hashed correctly but topologically invalid (default_topic missing).
    let manifest = mesh::ConfigManifest {
        namespace: "lab".into(),
        schema_version: mesh::MESH_SCHEMA_VERSION,
        producers: std::collections::BTreeMap::new(),
        default_topic: Some("missing-topic".into()),
        topics: std::collections::BTreeMap::new(),
        activities: vec![],
        pipelines: Vec::new(),
        ephemeral_services: Vec::new(),
        mdns: None,
    };
    let body_json = mesh::canonical_json(&manifest).unwrap();
    let body_hash = mesh::body_hash(&manifest).unwrap();
    let prev_hash = "";
    let created_at = "2026-06-06T12:00:00Z";
    let revision_id = mesh::revision_id_for(&body_hash, prev_hash, "lab", &identity.node_id, created_at);
    let signature = mesh::sign_hmac("secret", &revision_id, &body_hash, prev_hash, "lab", &identity.node_id);

    let req = json!({
        "revision_id": revision_id,
        "namespace": "lab",
        "author_node_id": identity.node_id,
        "prev_hash": prev_hash,
        "body_hash": body_hash,
        "body_json": body_json,
        "schema_version": mesh::MESH_SCHEMA_VERSION,
        "app_version": "0.1.0",
        "signature": signature,
        "created_at": created_at
    });

    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/namespaces/lab/revisions",
        Some(req),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let err = body["error"].as_str().unwrap_or_default();
    assert!(err.contains("invalid manifest topology"), "error: {err}");
    assert!(err.contains("missing-topic"), "error: {err}");

    // Must not have become active head / stored.
    let (status, _head) = send(&app, Method::GET, "/mesh/namespaces/lab/head", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn proxy_rejects_paths_outside_allowlist() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // Disallowed path is rejected before peer lookup.
    let (status, body) = send(
        &app,
        Method::GET,
        "/mesh/peers/any-peer/proxy/api/secret-something",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "proxy path not allowed");

    // Also reject other non-allowlisted paths.
    let (status, body) = send(
        &app,
        Method::GET,
        "/mesh/peers/any-peer/proxy/admin",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "proxy path not allowed");
}

#[tokio::test]
async fn proxy_allows_explicit_allowlisted_prefix() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool.clone(),
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // Allowed path passes allowlist check, then fails on missing peer (not 403).
    let (status, body) = send(
        &app,
        Method::GET,
        "/mesh/peers/missing-peer/proxy/api/health",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "peer not found");

    // Another allowlisted prefix
    let (status, body) = send(
        &app,
        Method::GET,
        "/mesh/peers/missing-peer/proxy/topics",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "peer not found");
}

fn peer_heartbeat(node_id: &str, priority: i64, epoch: u64) -> Value {
    json!({
        "node_id": node_id,
        "name": format!("name-{node_id}"),
        "namespace": format!("ns-{node_id}"),
        "public_url": format!("http://127.0.0.1/{node_id}"),
        "group_id": "host-1",
        "priority": priority,
        "epoch": epoch,
        "state": "electing",
        "responsibilities": {
            "topics": ["movies"],
            "activities": [{"slug": "tick", "next_run_at": "2026-12-07T01:00:00Z"}],
            "pipelines": ["pipe-a"]
        },
        "pending": []
    })
}

#[tokio::test]
async fn group_routes_404_when_group_off_and_identity_has_null_group() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // ANTES/DURANTE: mesh on, group off -> identity works, group routes absent (404).
    let (status, body) = send(&app, Method::GET, "/mesh/identity", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["host_group"].is_null(), "host_group must be null when off: {body}");
    assert_eq!(body["group_priority"], 100);

    let (status, _body) = send(&app, Method::GET, "/mesh/group", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _body) = send(
        &app,
        Method::POST,
        "/mesh/group/heartbeat",
        Some(peer_heartbeat("peer-1", 50, 0)),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn group_discovery_shape_and_settle_transition() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let gate = Arc::new(nervature::mesh_group::GroupGate::new(
        group_cfg().group.clone(),
        identity.node_id.clone(),
        identity.namespace.clone(),
        nervature::mesh_group::PersistedGroupState::default(),
    ));
    gate.set_self(identity.name.clone(), "http://127.0.0.1:8095".into());
    let started = std::time::Instant::now();
    let app = app_with_gate(pool, group_cfg(), Some(gate.clone()));

    let (status, body) = send(&app, Method::GET, "/mesh/identity", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["host_group"], "host-1");
    assert_eq!(body["group_priority"], 10);

    // ANTES (electing): leader is null, self is the only member, epoch 0.
    let (status, disc) = send(&app, Method::GET, "/mesh/group", None, None).await;
    assert_eq!(status, StatusCode::OK, "body={disc}");
    assert_eq!(disc["group_id"], "host-1");
    assert!(disc["leader"].is_null(), "no leader while electing: {disc}");
    assert_eq!(disc["epoch"], 0);
    assert_eq!(disc["self_node_id"], identity.node_id);
    assert_eq!(disc["state"], "electing");
    let members = disc["members"].as_array().expect("members");
    assert_eq!(members.len(), 1);
    assert_eq!(members[0]["node_id"], identity.node_id);
    assert_eq!(members[0]["public_url"], "http://127.0.0.1:8095");

    // DEPOIS settle (single node group): self becomes leader, epoch bumps to 1.
    gate.settle(started + std::time::Duration::from_secs(30));
    let (status, disc) = send(&app, Method::GET, "/mesh/group", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(disc["state"], "leader");
    assert_eq!(disc["epoch"], 1);
    assert_eq!(disc["leader"]["node_id"], identity.node_id);
    assert_eq!(disc["leader"]["name"], identity.name);
    assert_eq!(disc["leader"]["public_url"], "http://127.0.0.1:8095");
    let members = disc["members"].as_array().expect("members");
    assert_eq!(members[0]["role"], "leader");
    assert_eq!(members[0]["state"], "leader");
}

#[tokio::test]
async fn group_heartbeat_requires_token_applies_and_foreign_group_rejected() {
    let (pool, _dir) = pool_temporario().await;
    let identity = seed_identity(&pool).await;
    let app = app_with_group_gate(pool.clone(), group_cfg(), &identity);

    // DURANTE: no/bad token -> 401, member not applied.
    let (status, _body) = send(
        &app,
        Method::POST,
        "/mesh/group/heartbeat",
        Some(peer_heartbeat("peer-1", 5, 3)),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, disc) = send(&app, Method::GET, "/mesh/group", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        disc["members"].as_array().unwrap().iter().all(|m| m["node_id"] != "peer-1"),
        "unauthenticated heartbeat must not enter directory: {disc}"
    );

    // Foreign group -> 400, not applied.
    let mut foreign = peer_heartbeat("alien", 1, 9);
    foreign["group_id"] = json!("other-host");
    let (status, _body) = send(
        &app,
        Method::POST,
        "/mesh/group/heartbeat",
        Some(foreign),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Valid heartbeat -> 200; directory now carries the member + responsibilities.
    let (status, ack) = send(
        &app,
        Method::POST,
        "/mesh/group/heartbeat",
        Some(peer_heartbeat("peer-1", 5, 3)),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ack={ack}");
    assert_eq!(ack["accepted"], true);

    let (status, disc) = send(&app, Method::GET, "/mesh/group", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let members = disc["members"].as_array().expect("members");
    assert_eq!(members.len(), 2, "self + peer: {disc}");
    let peer = members.iter().find(|m| m["node_id"] == "peer-1").expect("peer member");
    assert_eq!(peer["name"], "name-peer-1");
    assert_eq!(peer["namespace"], "ns-peer-1");
    assert_eq!(peer["priority"], 5);
    assert_eq!(peer["role"], "member");
    assert_eq!(peer["epoch"], 3);
    assert_eq!(peer["responsibilities"]["topics"], json!(["movies"]));
    assert_eq!(peer["responsibilities"]["activities"][0]["slug"], "tick");
    assert_eq!(peer["responsibilities"]["activities"][0]["next_run_at"], "2026-12-07T01:00:00Z");
    assert_eq!(peer["responsibilities"]["pipelines"], json!(["pipe-a"]));
    assert!(peer["last_seen_at"].as_str().is_some_and(|s| !s.is_empty()));
    // Negative: the foreign member never appeared.
    assert!(members.iter().all(|m| m["node_id"] != "alien"));
}

// ---------------------------------------------------------------------------------------------
// Task 2: wake/sleep gates + endpoints.
// ---------------------------------------------------------------------------------------------

fn group_cfg_priority(priority: i64) -> mesh::MeshConfig {
    mesh::MeshConfig {
        name: Some("node-a".into()),
        token: Some("secret".into()),
        group: mesh::MeshGroupConfig {
            group_id: Some("host-1".into()),
            priority,
            idle_timeout_secs: 120,
            ..mesh::MeshGroupConfig::default()
        },
        ..Default::default()
    }
}

/// A gate settled as an idle member (epoch 3) under leader "leader-1".
fn idle_gate(node_id: &str, priority: i64) -> Arc<nervature::mesh_group::GroupGate> {
    let gate = Arc::new(nervature::mesh_group::GroupGate::new(
        group_cfg_priority(priority).group.clone(),
        node_id.into(),
        format!("ns-{node_id}"),
        nervature::mesh_group::PersistedGroupState::default(),
    ));
    gate.set_self(format!("name-{node_id}"), format!("http://127.0.0.1/{node_id}"));
    let now = std::time::Instant::now();
    gate.apply_heartbeat_at(
        nervature::mesh_group::Heartbeat {
            node_id: "leader-1".into(),
            name: "name-leader-1".into(),
            namespace: "ns-leader-1".into(),
            public_url: "http://127.0.0.1/leader-1".into(),
            group_id: "host-1".into(),
            priority: 10,
            epoch: 3,
            state: nervature::mesh_group::GroupRuntime::Leader,
            responsibilities: Default::default(),
            pending: vec![],
            preferred_leader_id: None,
        },
        now,
    );
    gate.settle(now + std::time::Duration::from_secs(11));
    assert_eq!(gate.state(), nervature::mesh_group::GroupRuntime::Idle);
    assert_eq!(gate.epoch(), 3);
    gate
}

#[tokio::test]
async fn group_wake_requires_token_epoch_and_is_idempotent() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let gate = idle_gate("member-1", 200);
    let app = app_with_gate(pool.clone(), group_cfg_priority(200), Some(gate.clone()));

    let wake_body = json!({
        "reason": "manual", "responsibility": "topic:movies",
        "request_id": "req-1", "epoch": 3
    });

    // DURANTE: no token -> 401, still idle.
    let (status, _body) = send(&app, Method::POST, "/mesh/group/wake", Some(wake_body.clone()), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(gate.state(), nervature::mesh_group::GroupRuntime::Idle);

    // Wrong epoch -> 409 stale_epoch carrying the current epoch; still idle.
    let mut stale = wake_body.clone();
    stale["epoch"] = json!(2);
    let (status, body) = send(&app, Method::POST, "/mesh/group/wake", Some(stale), Some("secret")).await;
    assert_eq!(status, StatusCode::CONFLICT, "body={body}");
    assert_eq!(body["error"], "stale_epoch");
    assert_eq!(body["epoch"], 3);
    assert_eq!(gate.state(), nervature::mesh_group::GroupRuntime::Idle);

    // Correct wake -> 200 ready; gate active; snapshot persisted.
    let (status, ack) = send(&app, Method::POST, "/mesh/group/wake", Some(wake_body.clone()), Some("secret")).await;
    assert_eq!(status, StatusCode::OK, "ack={ack}");
    assert_eq!(ack["status"], "ready");
    assert_eq!(ack["node_id"], "member-1");
    assert!(ack["state_until"].as_str().is_some_and(|s| !s.is_empty()));
    assert_eq!(gate.state(), nervature::mesh_group::GroupRuntime::ActiveTemp);
    assert!(gate.allows_execution());
    let persisted = db::mesh::load_group_state(&pool).await.expect("load").expect("snapshot");
    assert_eq!(persisted.state, "active_temp");
    assert_eq!(persisted.epoch, 3);

    // Duplicate (same request_id + epoch) -> same ack verbatim.
    let (status, ack2) = send(&app, Method::POST, "/mesh/group/wake", Some(wake_body), Some("secret")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ack2, ack);
}

#[tokio::test]
async fn group_sleep_running_work_conflict_then_ok() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let gate = idle_gate("member-1", 200);
    let app = app_with_gate(pool.clone(), group_cfg_priority(200), Some(gate.clone()));

    gate.wake_at(
        nervature::mesh_group::WakeRequest {
            reason: nervature::mesh_group::WakeReason::Manual,
            responsibility: "topic:movies".into(),
            request_id: "req-1".into(),
            epoch: 3,
        },
        std::time::Instant::now(),
    )
    .expect("wake");
    let guard = gate.track_work();

    // DURANTE running work: sleep -> 409 running_work, still active.
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/group/sleep",
        Some(json!({"epoch": 3})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "body={body}");
    assert_eq!(body["error"], "running_work");
    assert_eq!(body["running"], 1);
    assert_eq!(gate.state(), nervature::mesh_group::GroupRuntime::ActiveTemp);

    drop(guard);
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/group/sleep",
        Some(json!({"epoch": 3})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert_eq!(body["status"], "idle");
    assert_eq!(gate.state(), nervature::mesh_group::GroupRuntime::Idle);
    assert!(!gate.allows_execution());
}

#[tokio::test]
async fn group_wake_sleep_routes_404_when_group_off() {
    let (pool, _dir) = pool_temporario().await;
    let _identity = seed_identity(&pool).await;
    let app = app(
        pool,
        mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some("secret".into()),
            ..Default::default()
        },
    );
    for (uri, body) in [
        ("/mesh/group/wake", json!({"reason":"manual","responsibility":"x","request_id":"r1","epoch":0})),
        ("/mesh/group/sleep", json!({"epoch": 0})),
        ("/mesh/group/wake-node/someone", json!({"reason":"manual","responsibility":"x","request_id":"r1"})),
        ("/mesh/group/sleep-node/someone", json!({})),
    ] {
        let (status, _body) = send(&app, Method::POST, uri, Some(body), Some("secret")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
    }
}

#[tokio::test]
async fn group_wake_node_via_leader_wakes_member_gate() {
    // Member node: real router on an ephemeral port, gate idle at epoch 3 (pre-discovery).
    let (member_pool, _member_dir) = pool_temporario().await;
    let _member_identity = seed_identity(&member_pool).await;
    let member_gate = idle_gate("member-1", 100);
    let mut member_state = base_state(member_pool, group_cfg_priority(100));
    member_state.group_gate = Some(member_gate.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind member");
    let member_addr = listener.local_addr().expect("member addr");
    tokio::spawn(async move {
        axum::serve(listener, api::router(member_state)).await.expect("serve member");
    });
    let member_url = format!("http://{member_addr}");
    member_gate.set_self("name-member-1".into(), member_url.clone());
    assert!(!member_gate.allows_execution(), "ANTES: member idle/gated");

    // Leader node (in-process app): gate learns the member via heartbeat, settles as leader.
    let (leader_pool, _leader_dir) = pool_temporario().await;
    let _leader_identity = seed_identity(&leader_pool).await;
    let leader_gate = Arc::new(nervature::mesh_group::GroupGate::new(
        group_cfg_priority(10).group.clone(),
        "leader-1".into(),
        "ns-leader-1".into(),
        nervature::mesh_group::PersistedGroupState::default(),
    ));
    leader_gate.set_self("name-leader-1".into(), "http://127.0.0.1/leader-1".into());
    let now = std::time::Instant::now();
    leader_gate.apply_heartbeat_at(
        nervature::mesh_group::Heartbeat {
            node_id: "member-1".into(),
            name: "name-member-1".into(),
            namespace: "ns-member-1".into(),
            public_url: member_url.clone(),
            group_id: "host-1".into(),
            priority: 100,
            epoch: 3,
            state: nervature::mesh_group::GroupRuntime::Idle,
            responsibilities: Default::default(),
            pending: vec![],
            preferred_leader_id: None,
        },
        now,
    );
    leader_gate.settle(now + std::time::Duration::from_secs(11));
    assert_eq!(leader_gate.state(), nervature::mesh_group::GroupRuntime::Leader);
    let leader_epoch = leader_gate.epoch();
    assert_eq!(leader_epoch, 4, "leader bumps epoch to max-seen + 1");

    // Member learns the new epoch the way the heartbeat response does it.
    member_gate.apply_discovery_at(
        vec![nervature::mesh_group::MemberInfo {
            node_id: "leader-1".into(),
            name: "name-leader-1".into(),
            namespace: "ns-leader-1".into(),
            public_url: "http://127.0.0.1/leader-1".into(),
            priority: 10,
            role: "leader".into(),
            state: "leader".into(),
            epoch: leader_epoch,
            responsibilities: Default::default(),
            last_seen_at: mesh::now_rfc3339(),
        }],
        Some("leader-1".into()),
        leader_epoch,
        std::time::Instant::now(),
    );
    assert_eq!(member_gate.epoch(), leader_epoch);

    let app = app_with_gate(leader_pool, group_cfg_priority(10), Some(leader_gate));

    // Unknown member -> 404.
    let (status, _body) = send(
        &app,
        Method::POST,
        "/mesh/group/wake-node/ghost",
        Some(json!({"reason":"manual","responsibility":"topic:movies","request_id":"req-ghost"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(member_gate.state(), nervature::mesh_group::GroupRuntime::Idle);

    // DURANTE: wake-node without token -> 401, member untouched.
    let (status, _body) = send(
        &app,
        Method::POST,
        "/mesh/group/wake-node/member-1",
        Some(json!({"reason":"manual","responsibility":"topic:movies","request_id":"req-node-1"})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(member_gate.state(), nervature::mesh_group::GroupRuntime::Idle);

    // DEPOIS: leader wakes the member over HTTP; member gate flips active.
    let (status, ack) = send(
        &app,
        Method::POST,
        "/mesh/group/wake-node/member-1",
        Some(json!({"reason":"manual","responsibility":"topic:movies","request_id":"req-node-1"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ack={ack}");
    assert_eq!(ack["status"], "ready");
    assert_eq!(ack["node_id"], "member-1");
    assert_eq!(member_gate.state(), nervature::mesh_group::GroupRuntime::ActiveTemp);
    assert!(member_gate.allows_execution());

    // Duplicate leader retry (same request_id) -> same ack.
    let (status, ack2) = send(
        &app,
        Method::POST,
        "/mesh/group/wake-node/member-1",
        Some(json!({"reason":"manual","responsibility":"topic:movies","request_id":"req-node-1"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ack2, ack);

    // sleep-node via leader puts the member back to sleep.
    let (status, body) = send(
        &app,
        Method::POST,
        "/mesh/group/sleep-node/member-1",
        Some(json!({})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert_eq!(member_gate.state(), nervature::mesh_group::GroupRuntime::Idle);
    assert!(!member_gate.allows_execution());

    // wake-node on a non-leader -> 409 not_leader.
    let member_app_state = {
        // Rebuild a client-side call against the member server via reqwest.
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{member_url}/mesh/group/wake-node/leader-1"))
            .header("x-mesh-token", "secret")
            .json(&json!({"reason":"manual","responsibility":"topic:movies","request_id":"req-x"}))
            .send()
            .await
            .expect("member wake-node call");
        let status = resp.status();
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        (status, body)
    };
    assert_eq!(member_app_state.0.as_u16(), 409);
    assert_eq!(member_app_state.1["error"], "not_leader");
}
