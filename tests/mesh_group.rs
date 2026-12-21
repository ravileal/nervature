use axum::Router;
use chrono::Utc;
use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh::MeshGroupConfig;
use nervature::mesh_group::{GroupBackgroundContext, GroupGate, PersistedGroupState};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::watch;

async fn pool(dir: &TempDir, name: &str) -> SqlitePool {
    let path = dir.path().join(name);
    db::init(path.to_str().unwrap()).await.unwrap()
}

async fn make_state(
    pool: SqlitePool,
    name: &str,
    group_id: &str,
    priority: i64,
    public_url: String,
    idle_timeout_secs: u64,
    peers: Vec<String>,
) -> (AppState, Arc<GroupGate>, String) {
    // create identity row so /mesh/identity works for probes
    let ident = db::mesh::ensure_node_identity(&pool, name, name, "test").await.unwrap();
    let node_id = ident.node_id;
    let cfg = nervature::mesh::MeshConfig {
        name: Some(name.into()),
        namespace: Some(name.into()),
        token: Some("secret".into()),
        peers,
        public_url: Some(public_url.clone()),
        registry_path: None,
        group: MeshGroupConfig {
            group_id: Some(group_id.into()),
            priority,
            idle_timeout_secs,
            settle_secs: 1,
            heartbeat_secs: 1,
        },
    };
    let gate = Arc::new(GroupGate::new(
        cfg.group.clone(),
        node_id.clone(),
        name.to_string(),
        PersistedGroupState::default(),
    ));
    gate.set_self(name.to_string(), public_url);
    let st = AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga: watch::channel(0u64).0,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().unwrap(),
        started: Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: cfg,
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        group_gate: Some(gate.clone()),
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    };
    (st, gate, node_id)
}

async fn serve(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{}", addr), handle)
}

async fn wait_leader(gate: &GroupGate, expected: &str) {
    for _ in 0..80 {
        if gate.leader().map(|m| m.node_id) == Some(expected.to_string()) && gate.epoch() > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("leader not elected; leader={:?} epoch={} state={:?}", gate.leader().map(|m| m.node_id), gate.epoch(), gate.state());
}

async fn wait_idle(gate: &GroupGate) {
    for _ in 0..120 {
        if !gate.allows_execution() && gate.state() == nervature::mesh_group::GroupRuntime::Idle {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("not idle: state={:?} allows={}", gate.state(), gate.allows_execution());
}

async fn wait_active(gate: &GroupGate) {
    for _ in 0..80 {
        if gate.allows_execution() { return; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("not active: state={:?}", gate.state());
}

async fn insert_webhook_subscriber(pool: &SqlitePool, topic: &str, name: &str) {
    let t = db::create_topic(pool, topic, None).await.unwrap();
    let req = nervature::models::NewSubscriberRequest {
        name: name.into(),
        url: Some("http://127.0.0.1:9/hook".into()),
        secret: Some("s".into()),
        max_attempts: Some(3),
        backoff_ms: Some(1000),
        kind: "webhook".into(),
        command: None,
        timeout_ms: None,
        docker: None,
        env: Vec::new(),
        data_dir: None,
        output_kind: None,
        output_topic: None,
        outputs: None,
    };
    db::subscribers::create_subscriber(pool, t.id, &req).await.unwrap();
}



#[tokio::test]
async fn group_event_wakes_owner_delivers_once_and_owner_sleeps() {
    let dir = TempDir::new().unwrap();
    let leader_pool = pool(&dir, "leader.db").await;
    let member_pool = pool(&dir, "member.db").await;
    insert_webhook_subscriber(&member_pool, "movies.scan", "sub1").await;

    // start servers with placeholder URLs first? easier to build after we know URLs.
    // We'll create states with empty public_url then update.
    let (mut leader_state, leader_gate, leader_id) = make_state(leader_pool.clone(), "leader", "g1", 10, String::new(), 120, vec![]).await;
    let (mut member_state, member_gate, member_id) = make_state(member_pool.clone(), "member", "g1", 100, String::new(), 1, vec![]).await;

    // Build routers and serve
    let leader_app = nervature::api::router(leader_state.clone());
    let member_app = nervature::api::router(member_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let (member_url, _mh) = serve(member_app).await;

    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    // update mesh config peers by restarting backgrounds with correct context
    leader_state.mesh.peers = vec![member_url.clone()];
    leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.peers = vec![leader_url.clone()];
    member_state.mesh.public_url = Some(member_url.clone());

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let lctx = GroupBackgroundContext { pool: leader_pool.clone(), mesh: leader_state.mesh.clone(), gate: leader_gate.clone(), http: leader_state.http.clone(), self_public_url: leader_url.clone(), shutdown: shutdown_rx.clone() };
    let mctx = GroupBackgroundContext { pool: member_pool.clone(), mesh: member_state.mesh.clone(), gate: member_gate.clone(), http: member_state.http.clone(), self_public_url: member_url.clone(), shutdown: shutdown_rx.clone() };
    tokio::spawn(nervature::mesh_group::run_group_background(lctx));
    tokio::spawn(nervature::mesh_group::run_group_background(mctx));

    wait_leader(&leader_gate, &leader_id).await;
    wait_leader(&member_gate, &leader_id).await;
    // member settles to idle after settle window
    wait_idle(&member_gate).await;

    // wait for directory to show member topics
    for _ in 0..60 {
        let has = leader_gate.directory().iter().any(|m| m.node_id==member_id && m.responsibilities.topics.iter().any(|t| t=="movies.scan"));
        if has { break; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let client = reqwest::Client::new();
    let resp = client.post(format!("{leader_url}/group/events/movies.scan"))
        .header("x-mesh-token", "secret")
        .header("idempotency-key", "k1")
        .json(&json!({"hello":"world"}))
        .send().await.unwrap();
    let status = resp.status().as_u16();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(status, 200, "body={body}");
    assert_eq!(body["request_id"], "k1");
    assert_eq!(body["results"][0]["status"], "acked");

    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events e JOIN topics t ON t.id = e.topic_id WHERE t.name = 'movies.scan'").fetch_one(&member_pool).await.unwrap();
    assert_eq!(count, 1, "delivered once");

    // owner goes back to idle after timeout (1s)
    wait_idle(&member_gate).await;
    let _ = shutdown_tx.send(true);
}

#[tokio::test]
async fn group_event_retry_same_idempotency_key_ingests_once() {
    let dir = TempDir::new().unwrap();
    let leader_pool = pool(&dir, "leader.db").await;
    let member_pool = pool(&dir, "member.db").await;
    insert_webhook_subscriber(&member_pool, "movies.scan", "sub1").await;

    let (mut leader_state, leader_gate, leader_id) = make_state(leader_pool.clone(), "leader", "g2", 10, String::new(), 120, vec![]).await;
    let (mut member_state, member_gate, member_id) = make_state(member_pool.clone(), "member", "g2", 100, String::new(), 30, vec![]).await;
    let leader_app = nervature::api::router(leader_state.clone());
    let member_app = nervature::api::router(member_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let (member_url, _mh) = serve(member_app).await;
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.peers = vec![member_url.clone()]; leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.peers = vec![leader_url.clone()]; member_state.mesh.public_url = Some(member_url.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(nervature::mesh_group::run_group_background(GroupBackgroundContext { pool: leader_pool.clone(), mesh: leader_state.mesh.clone(), gate: leader_gate.clone(), http: leader_state.http.clone(), self_public_url: leader_url.clone(), shutdown: shutdown_rx.clone() }));
    tokio::spawn(nervature::mesh_group::run_group_background(GroupBackgroundContext { pool: member_pool.clone(), mesh: member_state.mesh.clone(), gate: member_gate.clone(), http: member_state.http.clone(), self_public_url: member_url.clone(), shutdown: shutdown_rx.clone() }));
    wait_leader(&leader_gate, &leader_id).await;
    wait_idle(&member_gate).await;
    for _ in 0..60 { let has = leader_gate.directory().iter().any(|m| m.node_id==member_id && m.responsibilities.topics.iter().any(|t| t=="movies.scan")); if has { break; } tokio::time::sleep(Duration::from_millis(100)).await; }

    let client = reqwest::Client::new();
    for _ in 0..2 {
        let resp = client.post(format!("{leader_url}/group/events/movies.scan"))
            .header("x-mesh-token", "secret")
            .header("idempotency-key", "same-key")
            .json(&json!({"x":1}))
            .send().await.unwrap();
        assert!(resp.status().is_success());
    }
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events e JOIN topics t ON t.id = e.topic_id WHERE t.name = 'movies.scan'").fetch_one(&member_pool).await.unwrap();
    assert_eq!(count, 1);
    let _ = shutdown_tx.send(true);
}

#[tokio::test]
async fn direct_event_to_idle_member_is_proxied_to_leader() {
    let dir = TempDir::new().unwrap();
    let leader_pool = pool(&dir, "leader.db").await;
    let member_pool = pool(&dir, "member.db").await;
    // leader owns the topic (so leader can ingest it when proxied)
    insert_webhook_subscriber(&leader_pool, "movies.scan", "sub1").await;

    let (mut leader_state, leader_gate, leader_id) = make_state(leader_pool.clone(), "leader", "g3", 10, String::new(), 120, vec![]).await;
    let (mut member_state, member_gate, _member_id) = make_state(member_pool.clone(), "member", "g3", 100, String::new(), 30, vec![]).await;
    let leader_app = nervature::api::router(leader_state.clone());
    let member_app = nervature::api::router(member_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let (member_url, _mh) = serve(member_app).await;
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.peers = vec![member_url.clone()]; leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.peers = vec![leader_url.clone()]; member_state.mesh.public_url = Some(member_url.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(nervature::mesh_group::run_group_background(GroupBackgroundContext { pool: leader_pool.clone(), mesh: leader_state.mesh.clone(), gate: leader_gate.clone(), http: leader_state.http.clone(), self_public_url: leader_url.clone(), shutdown: shutdown_rx.clone() }));
    tokio::spawn(nervature::mesh_group::run_group_background(GroupBackgroundContext { pool: member_pool.clone(), mesh: member_state.mesh.clone(), gate: member_gate.clone(), http: member_state.http.clone(), self_public_url: member_url.clone(), shutdown: shutdown_rx.clone() }));
    wait_leader(&member_gate, &leader_id).await;
    wait_idle(&member_gate).await;

    // Call member directly (idle) -> proxied to leader -> leader ingests.
    let client = reqwest::Client::new();
    let resp = client.post(format!("{member_url}/events/movies.scan"))
        .header("x-mesh-token", "secret")
        .json(&json!({"hi":"there"}))
        .send().await.unwrap();
    assert!(resp.status().is_success(), "status {}", resp.status());
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events e JOIN topics t ON t.id = e.topic_id WHERE t.name = 'movies.scan'").fetch_one(&leader_pool).await.unwrap();
    assert_eq!(count, 1, "event executed on leader");
    let _ = shutdown_tx.send(true);
}

#[tokio::test]
async fn group_event_partial_when_one_owner_unreachable() {
    let dir = TempDir::new().unwrap();
    let leader_pool = pool(&dir, "leader.db").await;
    let member_pool = pool(&dir, "member.db").await;
    insert_webhook_subscriber(&member_pool, "movies.scan", "sub1").await;
    // fake owner also advertises topic but is unreachable
    // We'll inject a fake member into leader directory by heartbeat.
    let (mut leader_state, leader_gate, leader_id) = make_state(leader_pool.clone(), "leader", "g4", 10, String::new(), 120, vec![]).await;
    let (mut member_state, member_gate, member_id) = make_state(member_pool.clone(), "member", "g4", 100, String::new(), 30, vec![]).await;
    let leader_app = nervature::api::router(leader_state.clone());
    let member_app = nervature::api::router(member_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let (member_url, _mh) = serve(member_app).await;
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.peers = vec![member_url.clone()]; leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.peers = vec![leader_url.clone()]; member_state.mesh.public_url = Some(member_url.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(nervature::mesh_group::run_group_background(GroupBackgroundContext { pool: leader_pool.clone(), mesh: leader_state.mesh.clone(), gate: leader_gate.clone(), http: leader_state.http.clone(), self_public_url: leader_url.clone(), shutdown: shutdown_rx.clone() }));
    tokio::spawn(nervature::mesh_group::run_group_background(GroupBackgroundContext { pool: member_pool.clone(), mesh: member_state.mesh.clone(), gate: member_gate.clone(), http: member_state.http.clone(), self_public_url: member_url.clone(), shutdown: shutdown_rx.clone() }));
    wait_leader(&leader_gate, &leader_id).await;
    wait_idle(&member_gate).await;
    for _ in 0..80 {
        let has = leader_gate.directory().iter().any(|m| m.node_id == member_id && m.responsibilities.topics.iter().any(|t| t=="movies.scan"));
        if has { break; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // inject fake dead owner claiming same topic
    leader_gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
        node_id: "node-dead".into(),
        name: "dead".into(),
        namespace: "dead".into(),
        public_url: "http://127.0.0.1:9".into(),
        group_id: "g4".into(),
        priority: 200,
        epoch: 1,
        state: nervature::mesh_group::GroupRuntime::Idle,
        responsibilities: nervature::mesh_group::Responsibilities { topics: vec!["movies.scan".into()], activities: vec![], pipelines: vec![] },
        pending: vec![],
        preferred_leader_id: None,
    });

    let client = reqwest::Client::new();
    let resp = client.post(format!("{leader_url}/group/events/movies.scan"))
        .header("x-mesh-token", "secret")
        .header("idempotency-key", "k-partial")
        .json(&json!({"x":1}))
        .send().await.unwrap();
    let status = resp.status().as_u16();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(status, 207, "body={body}");
    let results = body["results"].as_array().unwrap();
    assert!(results.iter().any(|r| r["node_id"]==member_id && r["status"]=="acked"), "results={results:?} member_id={member_id}");
    assert!(results.iter().any(|r| r["node_id"]=="node-dead" && r["status"]=="error"));
    let _ = shutdown_tx.send(true);
}

#[tokio::test]
async fn schedule_wake_wakes_idle_member_for_due_activity() {
    let dir = TempDir::new().unwrap();
    let leader_pool = pool(&dir, "leader.db").await;
    let member_pool = pool(&dir, "member.db").await;
    insert_webhook_subscriber(&member_pool, "movies.scan", "sub1").await;

    // create a due activity on member (next_run_at in the past)
    let due = (Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
    let now = Utc::now().to_rfc3339();
    sqlx::query(
        "INSERT INTO activities (slug,name,description,action,topic,payload,headers,schedule_kind,interval_minutes,interval_seconds,at_time,weekday,day_of_month,once_at,starts_at,ends_at,max_runs,runs_count,status,next_run_at,last_run_at,created_at,updated_at) \
         VALUES ('scan','scan',NULL,'publish_event','movies.scan','{\"k\":\"v\"}',NULL,'every',60,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,0,'active',?,NULL,?,?)"
    ).bind(&due).bind(&now).bind(&now).execute(&member_pool).await.unwrap();

    let (mut leader_state, leader_gate, leader_id) = make_state(leader_pool.clone(), "leader", "g5", 10, String::new(), 120, vec![]).await;
    let (mut member_state, member_gate, member_id) = make_state(member_pool.clone(), "member", "g5", 100, String::new(), 60, vec![]).await;
    let leader_app = nervature::api::router(leader_state.clone());
    let member_app = nervature::api::router(member_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let (member_url, _mh) = serve(member_app).await;
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.peers = vec![member_url.clone()]; leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.peers = vec![leader_url.clone()]; member_state.mesh.public_url = Some(member_url.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(nervature::mesh_group::run_group_background(GroupBackgroundContext { pool: leader_pool.clone(), mesh: leader_state.mesh.clone(), gate: leader_gate.clone(), http: leader_state.http.clone(), self_public_url: leader_url.clone(), shutdown: shutdown_rx.clone() }));
    tokio::spawn(nervature::mesh_group::run_group_background(GroupBackgroundContext { pool: member_pool.clone(), mesh: member_state.mesh.clone(), gate: member_gate.clone(), http: member_state.http.clone(), self_public_url: member_url.clone(), shutdown: shutdown_rx.clone() }));

    wait_leader(&leader_gate, &leader_id).await;
    wait_idle(&member_gate).await;

    for _ in 0..120 {
        let seen = leader_gate.directory().iter().any(|m| m.node_id==member_id && m.responsibilities.activities.iter().any(|a| a.slug=="scan"));
        if seen { break; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // schedule wake should make member active (no external call)
    wait_active(&member_gate).await;

    let fired = nervature::scheduler::tick_once_gated(&member_pool, None, Some(&member_gate)).await.unwrap();
    assert!(fired >= 1, "fired={fired}");

    let runs: i64 = sqlx::query_scalar("SELECT runs_count FROM activities WHERE slug='scan'").fetch_one(&member_pool).await.unwrap();
    assert!(runs >= 1, "runs_count={runs}");
    let _ = shutdown_tx.send(true);
}

fn signed_revision(
    namespace: &str,
    author: &str,
    prev_hash: &str,
    token: &str,
    manifest: nervature::mesh::ConfigManifest,
) -> (String, String, String, String, String) {
    let body_json = serde_json::to_string(&manifest).unwrap();
    let body_hash = nervature::mesh::body_hash(&manifest).unwrap();
    let created_at = Utc::now().to_rfc3339();
    let revision_id = nervature::mesh::revision_id_for(&body_hash, prev_hash, namespace, author, &created_at);
    let signature = nervature::mesh::sign_hmac(token, &revision_id, &body_hash, prev_hash, namespace, author);
    (revision_id, body_hash, body_json, created_at, signature)
}

#[tokio::test]
async fn owner_first_revision_is_pending_until_owner_acks() {
    let dir = TempDir::new().unwrap();
    let leader_pool = pool(&dir, "leader.db").await;
    let member_pool = pool(&dir, "member.db").await;

    // placeholder URLs; wire after serving
    let (mut leader_state, leader_gate, leader_id) = make_state(
        leader_pool.clone(), "leader", "g1", 10, String::new(), 120, vec![],
    ).await;
    let (mut member_state, member_gate, member_id) = make_state(
        member_pool.clone(), "member", "g1", 100, String::new(), 120, vec![],
    ).await;

    let leader_app = nervature::api::router(leader_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let member_app = nervature::api::router(member_state.clone());
    let (member_url, _mh) = serve(member_app).await;

    // patch public_url in gate and state so they can talk
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.public_url = Some(member_url.clone());
    // tell leader about member
    leader_gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
        node_id: member_id.clone(),
        name: "member".into(),
        namespace: "member".into(),
        public_url: member_url.clone(),
        group_id: "g1".into(),
        priority: 100,
        epoch: 0,
        state: nervature::mesh_group::GroupRuntime::Idle,
        responsibilities: nervature::mesh_group::Responsibilities::default(),
        pending: vec![],
        preferred_leader_id: None,
    });
    // tell member about leader
    member_gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
        node_id: leader_id.clone(),
        name: "leader".into(),
        namespace: "leader".into(),
        public_url: leader_url.clone(),
        group_id: "g1".into(),
        priority: 10,
        epoch: 1,
        state: nervature::mesh_group::GroupRuntime::Leader,
        responsibilities: nervature::mesh_group::Responsibilities::default(),
        pending: vec![],
        preferred_leader_id: None,
    });
    leader_gate.begin_settle(std::time::Instant::now() - Duration::from_secs(20));
    leader_gate.settle(std::time::Instant::now());
    let epoch = leader_gate.epoch();
    // align member gate epoch so config wake (sent with leader epoch) is accepted
    member_gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
        node_id: leader_id.clone(), name: "leader".into(), namespace: "leader".into(), public_url: leader_url.clone(),
        group_id: "g1".into(), priority: 10, epoch,
        state: nervature::mesh_group::GroupRuntime::Leader,
        responsibilities: nervature::mesh_group::Responsibilities::default(), pending: vec![],
        preferred_leader_id: None,
    });

    // craft a revision for the MEMBER's namespace (foreign to leader)
    let manifest = nervature::mesh::ConfigManifest {
        namespace: "member".into(),
        schema_version: 1,
        producers: Default::default(),
        default_topic: None,
        topics: Default::default(),
        activities: vec![],
        pipelines: vec![],
        ephemeral_services: vec![],
        mdns: None,
    };
    let (revision_id, body_hash, body_json, created_at, signature) =
        signed_revision("member", &member_id, "", "secret", manifest);

    // ingest at leader (as if pushed by member/origin)
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{leader_url}/mesh/namespaces/member/revisions"))
        .header("x-mesh-token", "secret")
        .json(&json!({
            "revision_id": revision_id,
            "namespace": "member",
            "author_node_id": member_id,
            "prev_hash": "",
            "body_hash": body_hash,
            "body_json": body_json,
            "schema_version": 1,
            "app_version": "test",
            "signature": signature,
            "created_at": created_at,
        }))
        .send()
        .await
        .unwrap();
    let status = resp.status();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(status, 200, "ingest response: {body}");
    assert_eq!(body["classification"], "pending_owner_ack");
    assert_eq!(body["stored"], true);
    assert_eq!(body["applied"], false);

    // leader must NOT have an active head for member namespace
    let leader_head = db::mesh::get_namespace_head(&leader_pool, "member").await.unwrap();
    assert!(leader_head.is_none(), "leader head must remain none while pending");

    // pending key exists in DB
    let pending = db::mesh::list_pending(&leader_pool).await.unwrap();
    assert!(pending.iter().any(|p| p.revision_id == body["revision_id"].as_str().unwrap()));

    // wait for owner to receive/apply (record_pending_owner_ack pushes to owner)
    let mut owner_head = None;
    for _ in 0..40 {
        owner_head = db::mesh::get_namespace_head(&member_pool, "member").await.unwrap();
        if owner_head.is_some() { break; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(owner_head.is_some(), "owner should have applied the revision");

    // run finalize on leader context
    let ctx = nervature::mesh_sync::SyncContext {
        pool: leader_pool.clone(),
        mesh: leader_state.mesh.clone(),
        routes: None,
        gate: Some(leader_gate.clone()),
    };
    let http = reqwest::Client::new();
    nervature::mesh_sync::run_pending_finalize_round(&ctx, &http).await;

    let leader_head_after = db::mesh::get_namespace_head(&leader_pool, "member").await.unwrap();
    assert!(leader_head_after.is_some(), "leader should finalize after owner ack");
    let pending_after = db::mesh::list_pending(&leader_pool).await.unwrap();
    assert!(!pending_after.iter().any(|p| p.revision_id == body["revision_id"].as_str().unwrap()));
}

#[tokio::test]
async fn pending_owner_ack_persists_across_restart_and_appears_in_status() {
    let dir = TempDir::new().unwrap();
    let leader_pool = pool(&dir, "leader.db").await;
    let (mut leader_state, _leader_gate, _leader_id) = make_state(
        leader_pool.clone(), "leader", "g1", 10, "http://127.0.0.1:9999".into(), 120, vec![],
    ).await;
    // insert a pending row directly (simulates pending recorded before restart)
    let key = nervature::mesh_group::PendingKey {
        namespace: "member".into(),
        revision_id: "rev-dead-owner".into(),
        owner_node_id: "dead-owner".into(),
        since: Some(Utc::now().to_rfc3339()),
    };
    db::mesh::upsert_pending(&leader_pool, &key).await.unwrap();

    // Simulate restart: no wired gate in state => resolve_group_gate loads from DB (including pending).
    leader_state.group_gate = None;
    let app = nervature::api::router(leader_state);
    let (url, _h) = serve(app).await;

    let client = reqwest::Client::new();
    let resp = client.get(format!("{url}/mesh/group")).header("x-mesh-token", "secret").send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    let pending = body["pending_configs"].as_array().cloned().unwrap_or_default();
    assert!(pending.iter().any(|p| p["revision_id"] == "rev-dead-owner" && p["owner_node_id"] == "dead-owner"));
}

#[tokio::test]
async fn leader_kill_elects_next_with_epoch_bump_and_rejects_stale_epoch_wake() {
    let dir = TempDir::new().unwrap();
    let a_pool = pool(&dir, "a.db").await;
    let b_pool = pool(&dir, "b.db").await;
    let c_pool = pool(&dir, "c.db").await;

    // A has best priority (leader). We'll "kill" it by just not running it after initial election info.
    let (a_state, _a_gate, a_id) = make_state(a_pool.clone(), "a", "g1", 10, "http://127.0.0.1:1".into(), 120, vec![]).await;
    let (mut b_state, b_gate, b_id) = make_state(b_pool.clone(), "b", "g1", 20, String::new(), 120, vec![]).await;
    let (mut c_state, c_gate, c_id) = make_state(c_pool.clone(), "c", "g1", 30, String::new(), 120, vec![]).await;

    let b_app = nervature::api::router(b_state.clone());
    let (b_url, _bh) = serve(b_app).await;
    let c_app = nervature::api::router(c_state.clone());
    let (c_url, _ch) = serve(c_app).await;
    b_gate.set_self("b".into(), b_url.clone());
    c_gate.set_self("c".into(), c_url.clone());
    b_state.mesh.public_url = Some(b_url.clone());
    c_state.mesh.public_url = Some(c_url.clone());

    // Simulate that A was leader at epoch 5, then disappears. B and C see A as leader but A is dead.
    for gate in [&b_gate, &c_gate] {
        gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
            node_id: a_id.clone(), name: "a".into(), namespace: "a".into(), public_url: "http://127.0.0.1:1".into(),
            group_id: "g1".into(), priority: 10, epoch: 5, state: nervature::mesh_group::GroupRuntime::Leader,
            responsibilities: Default::default(), pending: vec![],
            preferred_leader_id: None,
        });
        gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
            node_id: b_id.clone(), name: "b".into(), namespace: "b".into(), public_url: b_url.clone(),
            group_id: "g1".into(), priority: 20, epoch: 5, state: nervature::mesh_group::GroupRuntime::Idle,
            responsibilities: Default::default(), pending: vec![],
            preferred_leader_id: None,
        });
        gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
            node_id: c_id.clone(), name: "c".into(), namespace: "c".into(), public_url: c_url.clone(),
            group_id: "g1".into(), priority: 30, epoch: 5, state: nervature::mesh_group::GroupRuntime::Idle,
            responsibilities: Default::default(), pending: vec![],
            preferred_leader_id: None,
        });
    }

    // settle: A is not reachable but is still in directory; prune makes it expire? not immediately.
    // Force election by removing A's lease via settle after expiry is simulated by using fresh gate state.
    // Easier: create gates where A is absent and epoch was 5 persisted.
    let b_gate2 = Arc::new(GroupGate::new(
        b_state.mesh.group.clone(), b_id.clone(), "b".into(),
        PersistedGroupState { node_id: b_id.clone(), group_id: "g1".into(), role: "member".into(), leader_node_id: Some(a_id.clone()), preferred_leader_id: None, epoch: 5, state: "idle".into(), idle_deadline: None, updated_at: Utc::now().to_rfc3339() },
    ));
    b_gate2.set_self("b".into(), b_url.clone());
    b_gate2.apply_heartbeat(nervature::mesh_group::Heartbeat {
        node_id: c_id.clone(), name: "c".into(), namespace: "c".into(), public_url: c_url.clone(),
        group_id: "g1".into(), priority: 30, epoch: 5, state: nervature::mesh_group::GroupRuntime::Idle,
        responsibilities: Default::default(), pending: vec![],
        preferred_leader_id: None,
    });
    // settle window elapsed: force by calling settle after begin_settle in past-like way.
    b_gate2.begin_settle(std::time::Instant::now() - Duration::from_secs(20));
    b_gate2.settle(std::time::Instant::now());
    assert_eq!(b_gate2.leader().map(|m| m.node_id), Some(b_id.clone()), "B should become leader when A absent");
    assert!(b_gate2.epoch() >= 6, "epoch must bump (was 5), got {}", b_gate2.epoch());

    // stale epoch wake rejected by member C gate (which knows epoch 5 context) -> use C gate with epoch 5
    let stale = c_gate.wake(nervature::mesh_group::WakeRequest {
        reason: nervature::mesh_group::WakeReason::Manual,
        responsibility: "x".into(),
        request_id: "r1".into(),
        epoch: 1, // stale
    });
    assert!(stale.is_err(), "stale epoch must be rejected");
}

#[tokio::test]
async fn group_event_during_pending_without_ack_returns_rules_pending() {
    let dir = TempDir::new().unwrap();
    let leader_pool = pool(&dir, "leader.db").await;
    let member_pool = pool(&dir, "member.db").await;
    insert_webhook_subscriber(&member_pool, "movies.scan", "sub1").await;

    let (mut leader_state, leader_gate, leader_id) = make_state(
        leader_pool.clone(), "leader", "g1", 10, String::new(), 120, vec![],
    ).await;
    let (mut member_state, member_gate, member_id) = make_state(
        member_pool.clone(), "member", "g1", 100, String::new(), 120, vec![],
    ).await;

    let leader_app = nervature::api::router(leader_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let member_app = nervature::api::router(member_state.clone());
    let (member_url, _mh) = serve(member_app).await;
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.public_url = Some(member_url.clone());

    // register member as topic owner in leader directory
    leader_gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
        node_id: member_id.clone(), name: "member".into(), namespace: "member".into(), public_url: member_url.clone(),
        group_id: "g1".into(), priority: 100, epoch: 0, state: nervature::mesh_group::GroupRuntime::Idle,
        responsibilities: nervature::mesh_group::Responsibilities { topics: vec!["movies.scan".into()], activities: vec![], pipelines: vec![] },
        pending: vec![],
        preferred_leader_id: None,
    });
    // make leader the leader
    leader_gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
        node_id: leader_id.clone(), name: "leader".into(), namespace: "leader".into(), public_url: leader_url.clone(),
        group_id: "g1".into(), priority: 10, epoch: 1, state: nervature::mesh_group::GroupRuntime::Leader,
        responsibilities: Default::default(), pending: vec![],
        preferred_leader_id: None,
    });
    leader_gate.begin_settle(std::time::Instant::now() - Duration::from_secs(20));
    leader_gate.settle(std::time::Instant::now());
    let epoch = leader_gate.epoch();
    member_gate.apply_heartbeat(nervature::mesh_group::Heartbeat {
        node_id: leader_id.clone(), name: "leader".into(), namespace: "leader".into(), public_url: leader_url.clone(),
        group_id: "g1".into(), priority: 10, epoch, state: nervature::mesh_group::GroupRuntime::Leader,
        responsibilities: Default::default(), pending: vec![],
        preferred_leader_id: None,
    });

    // create a pending key for the member's owner node
    let key = nervature::mesh_group::PendingKey {
        namespace: "member".into(),
        revision_id: "rev-pending-1".into(),
        owner_node_id: member_id.clone(),
        since: Some(Utc::now().to_rfc3339()),
    };
    db::mesh::upsert_pending(&leader_pool, &key).await.unwrap();
    leader_gate.upsert_pending_key(key);
    // also store a dummy pending revision row so accelerate path doesn't panic; (not required but realistic)
    // send group event while pending with no ack
    let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap();
    let resp = client
        .post(format!("{leader_url}/group/events/movies.scan"))
        .header("x-mesh-token", "secret")
        .header("content-type", "application/json")
        .body(r#"{"x":1}"#)
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(status, 409, "expected rules_pending, got {status} body={body}");
    assert_eq!(body["error"], "rules_pending");
    assert!(body["pending"].as_array().map(|a| !a.is_empty()).unwrap_or(false));
}
