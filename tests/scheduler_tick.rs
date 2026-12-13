//! Integration tests of the scheduler worker (§2.6 of `docs/plans/activities-scheduler.md`).
//!
//! `scheduler::tick_once` is driven directly (no 5 s sleep) over a temporary SQLite database.
//! The happy path does not stop at "the run says published": a real dispatcher is spawned against
//! the same pool and a real `TcpListener` answers the webhook, so the assertions cover the whole
//! chain — tick → claim → `service::ingest_event` → `events` → `deliveries` → HTTP POST → the
//! delivery ending as `delivered`.

use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::{Arc, Mutex};
use std::time::{Duration as StdDuration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::dispatcher;
use nervature::fila::FilaAviso;
use nervature::models::{ActivitySchedule, NewActivityRequest, NewSubscriberRequest};
use nervature::scheduler;

// ---------------------------------------------------------------------------------------------
// Harness.
// ---------------------------------------------------------------------------------------------

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("creating temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap())
        .await
        .expect("opening temp sqlite");
    (pool, dir)
}

fn interval_schedule(minutes: i64) -> ActivitySchedule {
    ActivitySchedule {
        kind: "interval".to_string(),
        interval_minutes: Some(minutes),
        ..ActivitySchedule::default()
    }
}

fn once_schedule(at: &str) -> ActivitySchedule {
    ActivitySchedule {
        kind: "once".to_string(),
        once_at: Some(at.to_string()),
        ..ActivitySchedule::default()
    }
}

/// Activity request with a payload and a header, so the published event can be recognized.
fn new_activity(name: &str, topic: &str, schedule: ActivitySchedule) -> NewActivityRequest {
    NewActivityRequest {
        slug: None,
        name: Some(name.to_string()),
        description: None,
        action: None,
        topic: Some(topic.to_string()),
        pipeline: None,
        payload: Some(Some(json!({"scope": "all"}))),
        headers: Some(Some(json!({"x-source": "scheduler"}))),
        schedule: Some(schedule),
        tags: Some(vec!["anime".to_string()]),
        pauses: None,
        starts_at: None,
        ends_at: None,
        max_runs: None,
    }
}

/// Creates the activity and forces its slot into the past, which is what "due now" means to the
/// scheduler (`status='active' AND next_run_at <= now`).
async fn seed_due_activity(
    pool: &SqlitePool,
    req: &NewActivityRequest,
    due_at: DateTime<Utc>,
) -> i64 {
    let activity = db::create_activity(pool, req).await.unwrap_or_else(|e| {
        panic!(
            "creating activity {}: {e}",
            req.name.clone().unwrap_or_default()
        )
    });
    db::set_next_run(pool, activity.id, Some(&db::formatar(due_at)), "active")
        .await
        .expect("storing the due slot");
    activity.id
}

fn webhook_subscriber(url: &str) -> NewSubscriberRequest {
    NewSubscriberRequest {
        name: "consumer".to_string(),
        url: Some(url.to_string()),
        secret: None,
        max_attempts: None,
        backoff_ms: None,
        kind: "webhook".to_string(),
        command: None,
        timeout_ms: None,
        output_kind: None,
        output_topic: None,
        outputs: None,
    
        docker: None,
        env: Vec::new(),
        data_dir: None,
}
}

/// A one-endpoint HTTP server that answers `200 OK` and keeps the raw requests it saw.
/// Returns the base URL (`http://addr`) and the shared log.
async fn spawn_webhook_listener() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binding the test listener");
    let addr = listener.local_addr().expect("listener address");
    let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = captured.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let sink = sink.clone();
            tokio::spawn(async move {
                let mut buffer: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let read = match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    buffer.extend_from_slice(&chunk[..read]);
                    if let Some(head_end) = find(&buffer, b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buffer[..head_end]).to_string();
                        let length = content_length(&head) as usize;
                        if buffer.len() >= head_end + 4 + length {
                            break;
                        }
                    }
                }
                sink.lock()
                    .expect("request log")
                    .push(String::from_utf8_lossy(&buffer).to_string());
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
                let _ = socket.flush().await;
            });
        }
    });

    (format!("http://{addr}"), captured)
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn content_length(head: &str) -> u64 {
    head.lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse::<u64>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0)
}

/// Runs the real dispatcher against the test pool. The task lives until the test ends (the
/// `encerrar` sender it holds is never flipped), which is exactly how the binary runs it.
fn spawn_dispatcher(pool: &SqlitePool, fila: FilaAviso) {
    let ctx = Arc::new(DeliveryContext {
        http: reqwest::Client::builder()
            .timeout(StdDuration::from_secs(5))
            .build()
            .expect("http client"),
        // Every subscriber here is a webhook; the command executor is never reached.
        executor: Executor::Unavailable("tests: command executor disabled".to_string()),
        config: ExecutorConfig {
            socket: String::new(),
            image: String::new(),
            network: String::new(),
            timeout_ms: 5_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 60_000,
            limits: std::sync::Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: nervature::stream::StreamHub::new(),
        group: None,
    });

    let (recarga_tx, recarga_rx) = tokio::sync::watch::channel(0u64);
    let (encerrar_tx, encerrar_rx) = tokio::sync::watch::channel(false);
    let pool = pool.clone();

    tokio::spawn(async move {
        // Keeping the senders alive keeps the worker loops alive; the runtime drops both with
        // the test.
        let _keep_alive = (recarga_tx, encerrar_tx);
        dispatcher::run(
            pool,
            Arc::new(SubscriberCache::new()),
            ctx,
            recarga_rx,
            encerrar_rx,
            fila,
            1,
        )
        .await;
    });
}

/// Waits for the single delivery to reach `delivered`, failing with the observed statuses.
async fn wait_for_delivery_status(
    pool: &SqlitePool,
    expected: &str,
    timeout: StdDuration,
) -> String {
    let deadline = Instant::now() + timeout;
    let mut last = "<none>".to_string();
    loop {
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM deliveries ORDER BY id LIMIT 1")
                .fetch_optional(pool)
                .await
                .expect("reading the delivery status");
        if let Some(status) = status {
            last = status.clone();
            if status == expected {
                return status;
            }
            if status == "permanent_failure" || status == "failed" {
                panic!("delivery ended as {status:?}, expected {expected:?}");
            }
        }
        if Instant::now() >= deadline {
            panic!("delivery never reached {expected:?} (last status: {last})");
        }
        tokio::time::sleep(StdDuration::from_millis(25)).await;
    }
}

async fn runs(pool: &SqlitePool, activity_id: i64) -> Vec<(String, Option<i64>, Option<String>)> {
    sqlx::query_as::<_, (String, Option<i64>, Option<String>)>(
        "SELECT status, event_id, detail FROM activity_runs WHERE activity_id = ? ORDER BY id",
    )
    .bind(activity_id)
    .fetch_all(pool)
    .await
    .expect("reading activity_runs")
}

// ---------------------------------------------------------------------------------------------
// Happy path: tick → publish → deliver.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn tick_publishes_a_due_activity_and_the_webhook_delivers_it() {
    let (pool, _dir) = pool_temporario().await;
    let topic = db::create_topic(&pool, "anime.scan", None)
        .await
        .expect("creating topic");
    let (url, received) = spawn_webhook_listener().await;
    db::create_subscriber(&pool, topic.id, &webhook_subscriber(&format!("{url}/hook")))
        .await
        .expect("creating subscriber");

    let fila = FilaAviso::nova();
    spawn_dispatcher(&pool, fila.clone());

    // `once` whose `once_at` is in the past: it must fire on the very next tick.
    let once_at = db::formatar(Utc::now() - Duration::hours(1));
    let activity_id = seed_due_activity(
        &pool,
        &new_activity("Anime episode scan", "anime.scan", once_schedule(&once_at)),
        Utc::now() - Duration::seconds(1),
    )
    .await;

    let fired = scheduler::tick_once(&pool).await.expect("first tick");
    assert_eq!(fired, 1, "one due activity, one dispatch");

    // The run is closed as published and points at the event it created.
    let rows = runs(&pool, activity_id).await;
    assert_eq!(rows.len(), 1, "exactly one run recorded: {rows:?}");
    let (run_status, event_id, detail) = rows[0].clone();
    assert_eq!(run_status, "published", "detail: {detail:?}");
    let event_id = event_id.unwrap_or_else(|| panic!("published run without event_id: {rows:?}"));

    // The event exists in `events`, on the activity's topic, carrying the activity payload.
    let (stored_topic, payload, headers): (i64, String, Option<String>) =
        sqlx::query_as("SELECT topic_id, payload, headers FROM events WHERE id = ?")
            .bind(event_id)
            .fetch_one(&pool)
            .await
            .expect("event row");
    assert_eq!(
        stored_topic, topic.id,
        "event published on the activity topic"
    );
    let payload: Value = serde_json::from_str(&payload).expect("payload json");
    assert_eq!(
        payload,
        json!({"scope": "all"}),
        "activity payload is the event body"
    );
    assert!(
        headers.unwrap_or_default().contains("x-source"),
        "activity headers travel with the event"
    );

    // The activity consumed its only slot and is finished, with no slot left behind.
    let activity = db::get_activity(&pool, &activity_id.to_string())
        .await
        .expect("loading activity")
        .expect("activity exists");
    assert_eq!(activity.runs_count, 1);
    assert_eq!(activity.status, "finished", "`once` has no next slot");
    assert_eq!(activity.next_run_at, None);
    assert!(activity.last_run_at.is_some(), "last_run_at moved");

    // Real delivery: the dispatcher POSTs to the listener, and the row ends as delivered.
    fila.acordar();
    wait_for_delivery_status(&pool, "delivered", StdDuration::from_secs(10)).await;
    let (delivery_event, attempts): (i64, i64) =
        sqlx::query_as("SELECT event_id, attempts FROM deliveries")
            .fetch_one(&pool)
            .await
            .expect("delivery row");
    assert_eq!(
        delivery_event, event_id,
        "the delivery belongs to the activity event"
    );
    assert_eq!(attempts, 1, "delivered on the first attempt");

    let requests = received.lock().expect("request log").clone();
    assert_eq!(requests.len(), 1, "exactly one webhook call: {requests:?}");
    assert!(
        requests[0].starts_with("POST /hook"),
        "unexpected request line: {:?}",
        requests[0]
    );
    assert!(
        requests[0].contains("\"scope\":\"all\""),
        "the webhook body is the activity payload: {:?}",
        requests[0]
    );

    // Idempotent slot: the second tick finds nothing due and must not publish again.
    let second = scheduler::tick_once(&pool).await.expect("second tick");
    assert_eq!(second, 0, "an exhausted activity is not due any more");
    assert_eq!(runs(&pool, activity_id).await.len(), 1, "no extra run");
    assert_eq!(
        db::count(&pool, "SELECT COUNT(*) FROM events")
            .await
            .expect("counting events"),
        1,
        "no extra event"
    );
    assert_eq!(
        received.lock().expect("request log").len(),
        1,
        "no extra webhook call"
    );
}

// ---------------------------------------------------------------------------------------------
// Failure path: the activity must not wedge.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn unknown_topic_records_an_error_run_and_advances_next_run() {
    let (pool, _dir) = pool_temporario().await;
    let due_at = Utc::now() - Duration::seconds(1);
    let activity_id = seed_due_activity(
        &pool,
        // No topic with this name exists: the activity can never publish, but it must keep going.
        &new_activity("Ghost scanner", "ghost.topic", interval_schedule(30)),
        due_at,
    )
    .await;

    let fired = scheduler::tick_once(&pool).await.expect("first tick");
    assert_eq!(fired, 1, "a failing activity still counts as fired");

    let rows = runs(&pool, activity_id).await;
    assert_eq!(rows.len(), 1, "the failure is history: {rows:?}");
    let (run_status, event_id, detail) = rows[0].clone();
    assert_eq!(run_status, "error");
    assert_eq!(event_id, None, "a failed run has no event");
    assert_eq!(detail.as_deref(), Some("topic_not_found"));

    let activity = db::get_activity(&pool, &activity_id.to_string())
        .await
        .expect("loading activity")
        .expect("activity exists");
    assert_eq!(
        activity.runs_count, 0,
        "a failure does not consume the run budget"
    );
    assert_eq!(activity.status, "active", "the activity is still scheduled");
    let next = activity
        .next_run_at
        .as_deref()
        .unwrap_or_else(|| panic!("error run left next_run_at NULL: the activity would wedge"));
    let next = DateTime::parse_from_rfc3339(next)
        .expect("next_run_at is RFC3339")
        .with_timezone(&Utc);
    assert!(
        next > Utc::now(),
        "the next slot is in the future, got {next}"
    );

    let second = scheduler::tick_once(&pool).await.expect("second tick");
    assert_eq!(second, 0, "the advanced slot is not due yet");
    assert_eq!(
        runs(&pool, activity_id).await.len(),
        1,
        "no second attempt yet"
    );

    let events = db::count(&pool, "SELECT COUNT(*) FROM events")
        .await
        .expect("counting events");
    assert_eq!(events, 0, "nothing was published");
}

// ---------------------------------------------------------------------------------------------
// Run ceiling.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn max_runs_reached_finishes_the_activity() {
    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "anime.scan", None)
        .await
        .expect("creating topic");

    let mut req = new_activity("Bounded scan", "anime.scan", interval_schedule(1));
    req.max_runs = Some(Some(1));
    let activity_id = seed_due_activity(&pool, &req, Utc::now() - Duration::seconds(1)).await;

    let fired = scheduler::tick_once(&pool).await.expect("first tick");
    assert_eq!(fired, 1);

    let rows = runs(&pool, activity_id).await;
    assert_eq!(
        rows[0].0, "published",
        "the slot itself published fine: {rows:?}"
    );

    let activity = db::get_activity(&pool, &activity_id.to_string())
        .await
        .expect("loading activity")
        .expect("activity exists");
    assert_eq!(activity.runs_count, 1);
    assert_eq!(
        activity.status, "finished",
        "the ceiling of 1 run is spent, even though intervals could continue"
    );
    assert_eq!(activity.next_run_at, None);

    let second = scheduler::tick_once(&pool).await.expect("second tick");
    assert_eq!(second, 0, "a finished activity is never due again");
    assert_eq!(runs(&pool, activity_id).await.len(), 1);
}

// ---------------------------------------------------------------------------------------------
// The tick contract itself.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn tick_with_nothing_due_returns_zero_and_touches_nothing() -> Result<()> {
    let (pool, _dir) = pool_temporario().await;
    assert_eq!(scheduler::tick_once(&pool).await?, 0);

    db::create_topic(&pool, "anime.scan", None).await?;
    // Active, but scheduled in the future: not due.
    let activity = db::create_activity(
        &pool,
        &new_activity(
            "Future scan",
            "anime.scan",
            once_schedule(&db::formatar(Utc::now() + Duration::hours(1))),
        ),
    )
    .await?;
    db::set_next_run(
        &pool,
        activity.id,
        Some(&db::formatar(Utc::now() + Duration::hours(1))),
        "active",
    )
    .await?;

    assert_eq!(
        scheduler::tick_once(&pool).await?,
        0,
        "future slot is not due"
    );
    assert!(runs(&pool, activity.id).await.is_empty(), "no run created");
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Host-group claim gate: idle member fires nothing (slot untouched), wake
// lets the tick fire, and after the idle timeout it sleeps again.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn gated_tick_holds_slots_while_idle_fires_after_wake_and_sleeps_after_timeout() -> Result<()> {
    use nervature::mesh_group::{GroupGate, GroupRuntime, Heartbeat, WakeReason, WakeRequest};

    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "anime.scan", None).await?;

    // Idle member gate (priority 200) under a leader at epoch 3, timeout 30s.
    let t0 = Instant::now();
    let gate = GroupGate::new(
        nervature::mesh::MeshGroupConfig {
            group_id: Some("host-1".into()),
            priority: 200,
            idle_timeout_secs: 30,
            ..nervature::mesh::MeshGroupConfig::default()
        },
        "member-1".into(),
        "ns-member-1".into(),
        Default::default(),
    );
    gate.apply_heartbeat_at(
        Heartbeat {
            node_id: "leader-1".into(),
            name: "leader".into(),
            namespace: "ns-leader-1".into(),
            public_url: "http://127.0.0.1/leader-1".into(),
            group_id: "host-1".into(),
            priority: 10,
            epoch: 3,
            state: GroupRuntime::Leader,
            responsibilities: Default::default(),
            pending: vec![],
            preferred_leader_id: None,
        },
        t0,
    );
    let t11 = t0 + StdDuration::from_secs(11);
    gate.settle(t11);
    assert_eq!(gate.state_at(t11), GroupRuntime::Idle);

    let due_at = Utc::now() - Duration::seconds(1);
    let first_id = seed_due_activity(
        &pool,
        &new_activity("Gated scan one", "anime.scan", once_schedule(&db::formatar(due_at))),
        due_at,
    )
    .await;

    // ANTES/DURANTE: idle gate -> tick fires nothing and does NOT consume the slot.
    let fired = scheduler::tick_once_gated(&pool, None, Some(&gate)).await?;
    assert_eq!(fired, 0, "idle member must not fire its own activities");
    let held = db::get_activity(&pool, &first_id.to_string())
        .await?
        .expect("activity still there");
    assert_eq!(held.status, "active");
    assert_eq!(
        held.next_run_at.as_deref(),
        Some(db::formatar(due_at).as_str()),
        "slot must remain due for after the wake"
    );
    assert_eq!(held.runs_count, 0);
    assert!(runs(&pool, first_id).await.is_empty(), "no run recorded while idle");

    // Wake -> the very next tick fires the held slot.
    gate.wake_at(
        WakeRequest {
            reason: WakeReason::Schedule,
            responsibility: "activity:gated-scan-one".into(),
            request_id: "req-sched-1".into(),
            epoch: 3,
        },
        Instant::now(),
    )?;
    assert!(gate.allows_execution());
    let fired = scheduler::tick_once_gated(&pool, None, Some(&gate)).await?;
    assert_eq!(fired, 1, "woken member fires the held slot");
    let rows = runs(&pool, first_id).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "published");

    // After the idle timeout (30s) with no running work it sleeps again, and
    // a second due activity is held untouched.
    let second_id = seed_due_activity(
        &pool,
        &new_activity("Gated scan two", "anime.scan", once_schedule(&db::formatar(due_at))),
        due_at,
    )
    .await;
    assert!(
        gate.try_sleep_at(Instant::now() + StdDuration::from_secs(31)),
        "deadline passed with nothing running"
    );
    assert_eq!(gate.state(), GroupRuntime::Idle);
    let fired = scheduler::tick_once_gated(&pool, None, Some(&gate)).await?;
    assert_eq!(fired, 0, "back to idle: nothing fires");
    let held2 = db::get_activity(&pool, &second_id.to_string())
        .await?
        .expect("second activity still there");
    assert_eq!(held2.next_run_at.as_deref(), Some(db::formatar(due_at).as_str()));
    assert!(runs(&pool, second_id).await.is_empty());
    Ok(())
}
