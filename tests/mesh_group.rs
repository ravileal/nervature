use axum::Router;
use chrono::Utc;
use event_hub::api::AppState;
use event_hub::cache::SubscriberCache;
use event_hub::db;
use event_hub::mesh::MeshGroupConfig;
use event_hub::mesh_group::{GroupBackgroundContext, GroupGate, PersistedGroupState};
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
    let cfg = event_hub::mesh::MeshConfig {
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
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga: watch::channel(0u64).0,
        hmac_secret: None,
        routes: None,
        fila: event_hub::fila::FilaAviso::nova(),
        http: event_hub::dashboard::probe_client().unwrap(),
        started: Utc::now(),
        stream: event_hub::stream::StreamHub::new(),
        executor: None,
        mesh: cfg,
        pipeline_worker: None,
        group_gate: Some(gate.clone()),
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
        if !gate.allows_execution() && gate.state() == event_hub::mesh_group::GroupRuntime::Idle {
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
    let req = event_hub::models::NewSubscriberRequest {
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
    let leader_app = event_hub::api::router(leader_state.clone());
    let member_app = event_hub::api::router(member_state.clone());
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
    tokio::spawn(event_hub::mesh_group::run_group_background(lctx));
    tokio::spawn(event_hub::mesh_group::run_group_background(mctx));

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
    let leader_app = event_hub::api::router(leader_state.clone());
    let member_app = event_hub::api::router(member_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let (member_url, _mh) = serve(member_app).await;
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.peers = vec![member_url.clone()]; leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.peers = vec![leader_url.clone()]; member_state.mesh.public_url = Some(member_url.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(event_hub::mesh_group::run_group_background(GroupBackgroundContext { pool: leader_pool.clone(), mesh: leader_state.mesh.clone(), gate: leader_gate.clone(), http: leader_state.http.clone(), self_public_url: leader_url.clone(), shutdown: shutdown_rx.clone() }));
    tokio::spawn(event_hub::mesh_group::run_group_background(GroupBackgroundContext { pool: member_pool.clone(), mesh: member_state.mesh.clone(), gate: member_gate.clone(), http: member_state.http.clone(), self_public_url: member_url.clone(), shutdown: shutdown_rx.clone() }));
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
    let leader_app = event_hub::api::router(leader_state.clone());
    let member_app = event_hub::api::router(member_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let (member_url, _mh) = serve(member_app).await;
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.peers = vec![member_url.clone()]; leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.peers = vec![leader_url.clone()]; member_state.mesh.public_url = Some(member_url.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(event_hub::mesh_group::run_group_background(GroupBackgroundContext { pool: leader_pool.clone(), mesh: leader_state.mesh.clone(), gate: leader_gate.clone(), http: leader_state.http.clone(), self_public_url: leader_url.clone(), shutdown: shutdown_rx.clone() }));
    tokio::spawn(event_hub::mesh_group::run_group_background(GroupBackgroundContext { pool: member_pool.clone(), mesh: member_state.mesh.clone(), gate: member_gate.clone(), http: member_state.http.clone(), self_public_url: member_url.clone(), shutdown: shutdown_rx.clone() }));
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
    let leader_app = event_hub::api::router(leader_state.clone());
    let member_app = event_hub::api::router(member_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let (member_url, _mh) = serve(member_app).await;
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.peers = vec![member_url.clone()]; leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.peers = vec![leader_url.clone()]; member_state.mesh.public_url = Some(member_url.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(event_hub::mesh_group::run_group_background(GroupBackgroundContext { pool: leader_pool.clone(), mesh: leader_state.mesh.clone(), gate: leader_gate.clone(), http: leader_state.http.clone(), self_public_url: leader_url.clone(), shutdown: shutdown_rx.clone() }));
    tokio::spawn(event_hub::mesh_group::run_group_background(GroupBackgroundContext { pool: member_pool.clone(), mesh: member_state.mesh.clone(), gate: member_gate.clone(), http: member_state.http.clone(), self_public_url: member_url.clone(), shutdown: shutdown_rx.clone() }));
    wait_leader(&leader_gate, &leader_id).await;
    wait_idle(&member_gate).await;
    for _ in 0..80 {
        let has = leader_gate.directory().iter().any(|m| m.node_id == member_id && m.responsibilities.topics.iter().any(|t| t=="movies.scan"));
        if has { break; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // inject fake dead owner claiming same topic
    leader_gate.apply_heartbeat(event_hub::mesh_group::Heartbeat {
        node_id: "node-dead".into(),
        name: "dead".into(),
        namespace: "dead".into(),
        public_url: "http://127.0.0.1:9".into(),
        group_id: "g4".into(),
        priority: 200,
        epoch: 1,
        state: event_hub::mesh_group::GroupRuntime::Idle,
        responsibilities: event_hub::mesh_group::Responsibilities { topics: vec!["movies.scan".into()], activities: vec![], pipelines: vec![] },
        pending: vec![],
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
    let leader_app = event_hub::api::router(leader_state.clone());
    let member_app = event_hub::api::router(member_state.clone());
    let (leader_url, _lh) = serve(leader_app).await;
    let (member_url, _mh) = serve(member_app).await;
    leader_gate.set_self("leader".into(), leader_url.clone());
    member_gate.set_self("member".into(), member_url.clone());
    leader_state.mesh.peers = vec![member_url.clone()]; leader_state.mesh.public_url = Some(leader_url.clone());
    member_state.mesh.peers = vec![leader_url.clone()]; member_state.mesh.public_url = Some(member_url.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(event_hub::mesh_group::run_group_background(GroupBackgroundContext { pool: leader_pool.clone(), mesh: leader_state.mesh.clone(), gate: leader_gate.clone(), http: leader_state.http.clone(), self_public_url: leader_url.clone(), shutdown: shutdown_rx.clone() }));
    tokio::spawn(event_hub::mesh_group::run_group_background(GroupBackgroundContext { pool: member_pool.clone(), mesh: member_state.mesh.clone(), gate: member_gate.clone(), http: member_state.http.clone(), self_public_url: member_url.clone(), shutdown: shutdown_rx.clone() }));

    wait_leader(&leader_gate, &leader_id).await;
    wait_idle(&member_gate).await;

    for _ in 0..120 {
        let seen = leader_gate.directory().iter().any(|m| m.node_id==member_id && m.responsibilities.activities.iter().any(|a| a.slug=="scan"));
        if seen { break; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // schedule wake should make member active (no external call)
    wait_active(&member_gate).await;

    let fired = event_hub::scheduler::tick_once_gated(&member_pool, None, Some(&member_gate)).await.unwrap();
    assert!(fired >= 1, "fired={fired}");

    let runs: i64 = sqlx::query_scalar("SELECT runs_count FROM activities WHERE slug='scan'").fetch_one(&member_pool).await.unwrap();
    assert!(runs >= 1, "runs_count={runs}");
    let _ = shutdown_tx.send(true);
}
