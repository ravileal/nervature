//! Task 1 of the CI/CD queue: schema migration + lock/state DB primitives.
//!
//! Every test uses a real temporary SQLite file through `db::init`, so the schema under test is
//! the shipped one (SCHEMA + additive migrations), never a hand-written DDL.

use chrono::{Duration, TimeZone, Utc};
use nervature::db;
use nervature::db::pipeline_queue::{self, CancelOutcome, LockAcquire};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::SqlitePool;

#[derive(Debug, sqlx::FromRow)]
struct RunState {
    status: String,
    started_at: Option<String>,
    finished_at: Option<String>,
    waiting_reason: Option<String>,
    blocked_on: Option<String>,
    cancel_requested: i64,
    cancelled_at: Option<String>,
    commit: Option<String>,
    environment: Option<String>,
}

async fn pool_test(name: &str) -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(format!("queue-{name}.db"));
    let pool = db::init(path.to_str().expect("path"))
        .await
        .expect("db init");
    (pool, dir)
}

fn ts_ms(ms: i64) -> String {
    let base = Utc.with_ymd_and_hms(2026, 12, 19, 18, 0, 0).unwrap();
    db::formatar(base + Duration::milliseconds(ms))
}

async fn seed_pipeline(pool: &SqlitePool, slug: &str) -> i64 {
    let now = ts_ms(0);
    sqlx::query_scalar(
        "INSERT INTO pipelines (slug, name, stages, enabled, created_at, updated_at) \
         VALUES (?1, ?1, '[]', 1, ?2, ?2) RETURNING id",
    )
    .bind(slug)
    .bind(&now)
    .fetch_one(pool)
    .await
    .unwrap_or_else(|e| panic!("seed pipeline {slug}: {e}"))
}

async fn seed_run(pool: &SqlitePool, slug: &str, key: &str, status: &str) -> i64 {
    let pid = match sqlx::query_scalar::<_, i64>("SELECT id FROM pipelines WHERE slug = ?")
        .bind(slug)
        .fetch_optional(pool)
        .await
        .expect("lookup pipeline")
    {
        Some(id) => id,
        None => seed_pipeline(pool, slug).await,
    };
    let run = db::pipelines::create_run(pool, pid, "manual", key, None, None)
        .await
        .expect("create run");
    if status != "queued" {
        sqlx::query("UPDATE pipeline_runs SET status = ? WHERE id = ?")
            .bind(status)
            .bind(run.id)
            .execute(pool)
            .await
            .expect("set initial status");
    }
    run.id
}

async fn run_state(pool: &SqlitePool, run_id: i64) -> RunState {
    sqlx::query_as(
        "SELECT status, started_at, finished_at, waiting_reason, blocked_on, \
         cancel_requested, cancelled_at, \"commit\", environment \
         FROM pipeline_runs WHERE id = ?",
    )
    .bind(run_id)
    .fetch_one(pool)
    .await
    .expect("run state")
}

async fn lock_count(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sql)
        .fetch_one(pool)
        .await
        .expect("lock count")
}

async fn table_names(pool: &SqlitePool) -> Vec<String> {
    sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
        .fetch_all(pool)
        .await
        .expect("tables")
}

async fn column_names(pool: &SqlitePool, table: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY name")
        .bind(table)
        .fetch_all(pool)
        .await
        .expect("columns")
}

// ---------------------------------------------------------------------------------------------
// Migration / upgrade
// ---------------------------------------------------------------------------------------------

const OLD_SCHEMA: &str = r#"
CREATE TABLE pipelines (
    id INTEGER PRIMARY KEY,
    slug TEXT UNIQUE NOT NULL,
    name TEXT NOT NULL,
    description TEXT,
    stages TEXT NOT NULL DEFAULT '[]',
    executor_source TEXT,
    enabled INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE pipeline_runs (
    id INTEGER PRIMARY KEY,
    pipeline_id INTEGER NOT NULL REFERENCES pipelines(id),
    trigger TEXT NOT NULL,
    trigger_key TEXT UNIQUE NOT NULL,
    status TEXT NOT NULL,
    input TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT
);
CREATE INDEX idx_pipeline_runs_pipeline ON pipeline_runs(pipeline_id, created_at);
CREATE UNIQUE INDEX idx_pipeline_runs_one_running
    ON pipeline_runs(pipeline_id) WHERE status = 'running';
CREATE TABLE pipeline_steps (
    id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES pipeline_runs(id),
    idx INTEGER NOT NULL,
    name TEXT NOT NULL,
    command TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    exit_code INTEGER,
    output TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    UNIQUE (run_id, idx)
);
CREATE INDEX idx_pipeline_steps_run ON pipeline_steps(run_id, idx);
CREATE TABLE pipeline_step_attempts (
    id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL,
    step_id INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    exit_code INTEGER,
    output TEXT,
    error TEXT,
    ms INTEGER,
    created_at TEXT NOT NULL
);
INSERT INTO pipelines (slug, name, stages, enabled, created_at, updated_at)
    VALUES ('legacy-pipe', 'Legacy', '[]', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
INSERT INTO pipeline_runs (pipeline_id, trigger, trigger_key, status, created_at, started_at)
    VALUES (1, 'manual', 'legacy-run-1', 'running', '2026-01-01T00:00:00Z', '2026-01-01T00:00:05Z');
"#;

#[tokio::test]
async fn upgrade_old_db_preserves_runs_and_adds_queue_schema_idempotently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("old.db");

    let opts = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .foreign_keys(true);
    let old = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .expect("old db");
    sqlx::raw_sql(OLD_SCHEMA)
        .execute(&old)
        .await
        .expect("old schema");
    old.close().await;

    let pool = db::init(path.to_str().expect("path"))
        .await
        .expect("migrate old db");

    // BEFORE/after: the existing run is still there and keeps its state.
    let state = run_state(&pool, 1).await;
    assert_eq!(state.status, "running");
    assert_eq!(state.started_at.as_deref(), Some("2026-01-01T00:00:05Z"));
    assert_eq!(state.commit, None);
    assert_eq!(state.environment, None);
    assert_eq!(state.waiting_reason, None);
    assert_eq!(state.blocked_on, None);
    assert_eq!(state.cancel_requested, 0);
    assert_eq!(state.cancelled_at, None);

    let cols = column_names(&pool, "pipeline_runs").await;
    for expected in [
        "commit",
        "environment",
        "waiting_reason",
        "blocked_on",
        "cancel_requested",
        "cancelled_at",
    ] {
        assert!(
            cols.iter().any(|c| c == expected),
            "missing column {expected}: {cols:?}"
        );
    }

    let tables = table_names(&pool).await;
    for expected in [
        "pipeline_run_locks",
        "pipeline_run_events",
        "pipeline_event_subscriptions",
        "pipeline_event_deliveries",
    ] {
        assert!(
            tables.iter().any(|t| t == expected),
            "missing table {expected}: {tables:?}"
        );
    }

    let index_sql: String = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_pipeline_runs_one_running'",
    )
    .fetch_one(&pool)
    .await
    .expect("one_running index preserved");
    assert!(
        index_sql.contains("status = 'running'") && !index_sql.contains("waiting"),
        "one_running index must stay compatible: {index_sql}"
    );

    let indexes: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'index' ORDER BY name")
            .fetch_all(&pool)
            .await
            .expect("indexes");
    for expected in [
        "idx_pipeline_run_locks_run",
        "idx_pipeline_run_events_run",
        "idx_pipeline_run_events_type",
    ] {
        assert!(
            indexes.iter().any(|i| i == expected),
            "missing index {expected}: {indexes:?}"
        );
    }

    // Schema constraints required by the design.
    let now = ts_ms(0);
    sqlx::query(
        "INSERT INTO pipeline_event_subscriptions \
         (channel_kind, channel, idempotency_key, created_at, updated_at) \
         VALUES ('chat', 'ops', 'idem-1', ?1, ?1)",
    )
    .bind(&now)
    .execute(&pool)
    .await
    .expect("valid subscription");
    let dup_sub = sqlx::query(
        "INSERT INTO pipeline_event_subscriptions \
         (channel_kind, channel, idempotency_key, created_at, updated_at) \
         VALUES ('http', 'https://example.test', 'idem-1', ?1, ?1)",
    )
    .bind(&now)
    .execute(&pool)
    .await;
    assert!(dup_sub.is_err(), "idempotency_key must be UNIQUE");
    let bad_kind = sqlx::query(
        "INSERT INTO pipeline_event_subscriptions \
         (channel_kind, channel, created_at, updated_at) VALUES ('smtp', 'x', ?1, ?1)",
    )
    .bind(&now)
    .execute(&pool)
    .await;
    assert!(bad_kind.is_err(), "channel_kind must be CHECKed");

    sqlx::query(
        "INSERT INTO pipeline_event_deliveries (subscription_id, event_id, created_at) \
         VALUES (1, 10, ?1)",
    )
    .bind(&now)
    .execute(&pool)
    .await
    .expect("delivery");
    let dup_delivery = sqlx::query(
        "INSERT INTO pipeline_event_deliveries (subscription_id, event_id, created_at) \
         VALUES (1, 10, ?1)",
    )
    .bind(&now)
    .execute(&pool)
    .await;
    assert!(dup_delivery.is_err(), "UNIQUE(subscription_id,event_id)");

    // Idempotent: running init/migration again keeps the run and schema intact.
    pool.close().await;
    let pool = db::init(path.to_str().expect("path"))
        .await
        .expect("second init");
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs")
        .fetch_one(&pool)
        .await
        .expect("count runs");
    assert_eq!(runs, 1);
    assert_eq!(run_state(&pool, 1).await.status, "running");
    let cols_again = column_names(&pool, "pipeline_runs").await;
    assert_eq!(cols, cols_again);
}

// ---------------------------------------------------------------------------------------------
// Locks: acquire / busy / partial rollback / release
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn acquire_locks_exclusive_busy_blockers_and_release() {
    let (pool, _dir) = pool_test("acquire").await;
    let run_a = seed_run(&pool, "anideck-release", "run-a", "running").await;
    let run_b = seed_run(&pool, "other-release", "run-b", "waiting_lock").await;
    let now = ts_ms(0);
    let expires = ts_ms(60_000);

    // A takes stack:x and stack:y (normalized/trimmed/deduped from the input).
    let acquired = pipeline_queue::acquire_locks(
        &pool,
        run_a,
        &[
            " stack:x ".to_string(),
            "".to_string(),
            "stack:y".to_string(),
            "stack:x".to_string(),
        ],
        60_000,
        &now,
    )
    .await
    .expect("acquire A");
    assert_eq!(acquired, LockAcquire::Acquired);
    assert_eq!(
        lock_count(&pool, "SELECT COUNT(*) FROM pipeline_run_locks").await,
        2
    );

    // B asking for one held resource is Busy, with a blocker naming holder details.
    let busy = pipeline_queue::acquire_locks(&pool, run_b, &["stack:x".to_string()], 60_000, &now)
        .await
        .expect("B busy");
    match busy {
        LockAcquire::Busy(blockers) => {
            assert_eq!(blockers.len(), 1);
            assert_eq!(blockers[0].resource, "stack:x");
            assert_eq!(blockers[0].run_id, run_a);
            assert_eq!(blockers[0].pipeline, "anideck-release");
            assert_eq!(blockers[0].expires_at, expires);
        }
        LockAcquire::Acquired => panic!("B must not acquire stack:x"),
    }
    // NEGATIVE: no lock is left attached to B.
    assert_eq!(
        lock_count(
            &pool,
            &format!("SELECT COUNT(*) FROM pipeline_run_locks WHERE run_id = {run_b}")
        )
        .await,
        0
    );
    assert_eq!(
        lock_count(&pool, "SELECT COUNT(*) FROM pipeline_run_locks").await,
        2
    );

    // All-or-none: second resource busy => first (free) resource is not acquired either.
    let partial = pipeline_queue::acquire_locks(
        &pool,
        run_b,
        &["stack:z".to_string(), "stack:x".to_string()],
        60_000,
        &now,
    )
    .await
    .expect("B partial busy");
    match partial {
        LockAcquire::Busy(blockers) => {
            assert_eq!(blockers.len(), 1);
            assert_eq!(blockers[0].resource, "stack:x");
        }
        LockAcquire::Acquired => panic!("B must not acquire with busy stack:x"),
    }
    assert_eq!(
        lock_count(
            &pool,
            "SELECT COUNT(*) FROM pipeline_run_locks WHERE resource = 'stack:z'"
        )
        .await,
        0
    );
    assert_eq!(
        lock_count(&pool, "SELECT COUNT(*) FROM pipeline_run_locks").await,
        2
    );

    // list_locks is ordered by resource and joins the pipeline slug.
    let rows = pipeline_queue::list_locks(&pool).await.expect("list locks");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].resource, "stack:x");
    assert_eq!(rows[0].run_id, run_a);
    assert_eq!(rows[0].pipeline, "anideck-release");
    assert_eq!(rows[0].acquired_at, now);
    assert_eq!(rows[0].renewed_at, now);
    assert_eq!(rows[0].expires_at, expires);
    assert_eq!(rows[1].resource, "stack:y");

    // Release only A; B can now take both.
    let released = pipeline_queue::release_locks(&pool, run_a)
        .await
        .expect("release A");
    assert_eq!(released, 2);
    assert_eq!(
        lock_count(&pool, "SELECT COUNT(*) FROM pipeline_run_locks").await,
        0
    );
    assert_eq!(
        pipeline_queue::release_locks(&pool, run_a)
            .await
            .expect("release A again"),
        0
    );

    let reacquired = pipeline_queue::acquire_locks(
        &pool,
        run_b,
        &["stack:x".to_string(), "stack:y".to_string()],
        60_000,
        &now,
    )
    .await
    .expect("B reacquire");
    assert_eq!(reacquired, LockAcquire::Acquired);
    let rows = pipeline_queue::list_locks(&pool)
        .await
        .expect("list locks B");
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .all(|row| row.run_id == run_b && row.pipeline == "other-release"));
}

#[tokio::test]
async fn expired_lock_of_another_run_does_not_block_acquire() {
    let (pool, _dir) = pool_test("expired-takeover").await;
    let run_a = seed_run(&pool, "pipe-a", "a", "running").await;
    let run_b = seed_run(&pool, "pipe-b", "b", "waiting_lock").await;

    let acquired =
        pipeline_queue::acquire_locks(&pool, run_a, &["stack:x".to_string()], 1_000, &ts_ms(0))
            .await
            .expect("A");
    assert_eq!(acquired, LockAcquire::Acquired);

    // At exactly expires_at (<= now) the old lease no longer blocks.
    let taken = pipeline_queue::acquire_locks(
        &pool,
        run_b,
        &["stack:x".to_string()],
        60_000,
        &ts_ms(1_000),
    )
    .await
    .expect("B takeover");
    assert_eq!(taken, LockAcquire::Acquired);
    let rows = pipeline_queue::list_locks(&pool).await.expect("locks");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].run_id, run_b);
    assert_eq!(rows[0].acquired_at, ts_ms(1_000));
}

// ---------------------------------------------------------------------------------------------
// expire_locks / renew_locks / release_locks
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn expire_locks_returns_only_expired_holders_and_keeps_valid_locks() {
    let (pool, _dir) = pool_test("expire").await;
    let run_short = seed_run(&pool, "pipe-short", "short", "running").await;
    let run_long = seed_run(&pool, "pipe-long", "long", "waiting").await;

    pipeline_queue::acquire_locks(
        &pool,
        run_short,
        &["stack:short".to_string()],
        1_000,
        &ts_ms(0),
    )
    .await
    .expect("short");
    pipeline_queue::acquire_locks(
        &pool,
        run_long,
        &["stack:long".to_string()],
        60_000,
        &ts_ms(0),
    )
    .await
    .expect("long");

    // DURING: one second later the short lease is expired, the long one is still valid.
    let holders = pipeline_queue::expire_locks(&pool, &ts_ms(1_000))
        .await
        .expect("expire");
    assert_eq!(holders, vec![run_short]);
    let rows = pipeline_queue::list_locks(&pool).await.expect("locks");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].resource, "stack:long");
    assert_eq!(rows[0].run_id, run_long);
    // expire does not close the holder run.
    assert_eq!(run_state(&pool, run_short).await.status, "running");

    // A repeated expire with nothing due returns empty and deletes nothing.
    let none = pipeline_queue::expire_locks(&pool, &ts_ms(1_000))
        .await
        .expect("expire again");
    assert!(none.is_empty());
    assert_eq!(
        pipeline_queue::list_locks(&pool)
            .await
            .expect("locks")
            .len(),
        1
    );

    // At the long lease boundary it is removed too.
    let holders = pipeline_queue::expire_locks(&pool, &ts_ms(60_000))
        .await
        .expect("expire long");
    assert_eq!(holders, vec![run_long]);
    assert_eq!(
        lock_count(&pool, "SELECT COUNT(*) FROM pipeline_run_locks").await,
        0
    );
}

#[tokio::test]
async fn renew_locks_only_extends_running_or_waiting_runs_and_release_is_per_run() {
    let (pool, _dir) = pool_test("renew").await;
    let run_running = seed_run(&pool, "pipe-run", "run", "running").await;
    let run_waiting = seed_run(&pool, "pipe-wait", "wait", "waiting").await;
    let run_done = seed_run(&pool, "pipe-done", "done", "succeeded").await;

    for (run, resource) in [
        (run_running, "stack:a"),
        (run_waiting, "stack:b"),
        (run_done, "stack:c"),
    ] {
        let acquired =
            pipeline_queue::acquire_locks(&pool, run, &[resource.to_string()], 1_000, &ts_ms(0))
                .await
                .expect("acquire");
        assert_eq!(acquired, LockAcquire::Acquired);
    }
    let before = pipeline_queue::list_locks(&pool).await.expect("before");
    assert_eq!(before.len(), 3);

    let renewed = pipeline_queue::renew_locks(&pool, &ts_ms(500), 5_000)
        .await
        .expect("renew");
    assert_eq!(renewed, 2);

    let after = pipeline_queue::list_locks(&pool).await.expect("after");
    let a = after.iter().find(|l| l.resource == "stack:a").unwrap();
    let b = after.iter().find(|l| l.resource == "stack:b").unwrap();
    let c = after.iter().find(|l| l.resource == "stack:c").unwrap();
    for row in [a, b] {
        assert_eq!(row.renewed_at, ts_ms(500));
        assert_eq!(row.expires_at, ts_ms(5_500));
        // acquired_at stays untouched by renew.
        assert_eq!(row.acquired_at, ts_ms(0));
    }
    // Terminal run's lock is untouched.
    assert_eq!(c.renewed_at, ts_ms(0));
    assert_eq!(c.expires_at, ts_ms(1_000));

    let released = pipeline_queue::release_locks(&pool, run_running)
        .await
        .expect("release");
    assert_eq!(released, 1);
    let remaining = pipeline_queue::list_locks(&pool).await.expect("remaining");
    assert_eq!(remaining.len(), 2);
    assert!(remaining.iter().all(|l| l.run_id != run_running));
    assert!(remaining.iter().any(|l| l.run_id == run_waiting));
    assert!(remaining.iter().any(|l| l.run_id == run_done));
}

// ---------------------------------------------------------------------------------------------
// claim_run_with_locks
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn claim_run_with_locks_is_atomic_and_preserves_state_when_busy() {
    let (pool, _dir) = pool_test("claim").await;
    let run_a = seed_run(&pool, "pipe-a", "run-a", "queued").await;
    let run_b = seed_run(&pool, "pipe-a", "run-b", "waiting_lock").await;

    // B has persisted waiting metadata; Busy must leave all of it untouched.
    let blocked_on = r#"{"resources":[{"resource":"stack:x"}]}"#;
    assert!(pipeline_queue::set_run_waiting(
        &pool,
        run_b,
        "waiting_lock",
        "resource busy: stack:x",
        Some(blocked_on),
    )
    .await
    .expect("seed waiting")
    .is_some());
    let before_b = run_state(&pool, run_b).await;

    let claimed_a = pipeline_queue::claim_run_with_locks(
        &pool,
        run_a,
        &["stack:x".to_string()],
        60_000,
        &ts_ms(0),
    )
    .await
    .expect("claim A");
    assert_eq!(claimed_a, LockAcquire::Acquired);
    let state_a = run_state(&pool, run_a).await;
    assert_eq!(state_a.status, "running");
    assert_eq!(state_a.started_at.as_deref(), Some(ts_ms(0).as_str()));
    assert_eq!(state_a.waiting_reason, None);
    assert_eq!(state_a.blocked_on, None);
    // Lock acquired in the same successful claim.
    let locks = pipeline_queue::list_locks(&pool).await.expect("locks");
    assert_eq!(locks.len(), 1);
    assert_eq!(locks[0].resource, "stack:x");
    assert_eq!(locks[0].run_id, run_a);

    // B tries the same resource: Busy names A; B's status/waiting/started stay unchanged, no lock.
    let busy = pipeline_queue::claim_run_with_locks(
        &pool,
        run_b,
        &["stack:x".to_string()],
        60_000,
        &ts_ms(10),
    )
    .await
    .expect("claim B busy");
    match busy {
        LockAcquire::Busy(blockers) => {
            assert_eq!(blockers.len(), 1);
            assert_eq!(blockers[0].resource, "stack:x");
            assert_eq!(blockers[0].run_id, run_a);
            assert_eq!(blockers[0].pipeline, "pipe-a");
            assert_eq!(blockers[0].expires_at, ts_ms(60_000));
        }
        LockAcquire::Acquired => panic!("B must be busy"),
    }
    let after_b = run_state(&pool, run_b).await;
    assert_eq!(after_b.status, before_b.status);
    assert_eq!(after_b.started_at, None);
    assert_eq!(after_b.waiting_reason, before_b.waiting_reason);
    assert_eq!(after_b.blocked_on, before_b.blocked_on);
    assert_eq!(
        lock_count(
            &pool,
            &format!("SELECT COUNT(*) FROM pipeline_run_locks WHERE run_id = {run_b}")
        )
        .await,
        0
    );

    // Duplicate claim of an already running run does nothing.
    let duplicate = pipeline_queue::claim_run_with_locks(
        &pool,
        run_a,
        &["stack:x".to_string()],
        60_000,
        &ts_ms(20),
    )
    .await
    .expect("duplicate claim");
    assert_ne!(duplicate, LockAcquire::Acquired);
    let state_a2 = run_state(&pool, run_a).await;
    assert_eq!(state_a2.status, "running");
    assert_eq!(state_a2.started_at.as_deref(), Some(ts_ms(0).as_str()));

    // A finishes and releases; B now claims and clears its waiting metadata.
    sqlx::query("UPDATE pipeline_runs SET status = 'succeeded', finished_at = ? WHERE id = ?")
        .bind(ts_ms(15))
        .bind(run_a)
        .execute(&pool)
        .await
        .expect("finish A");
    pipeline_queue::release_locks(&pool, run_a)
        .await
        .expect("release A");
    let claimed_b = pipeline_queue::claim_run_with_locks(
        &pool,
        run_b,
        &["stack:x".to_string()],
        60_000,
        &ts_ms(20),
    )
    .await
    .expect("claim B");
    assert_eq!(claimed_b, LockAcquire::Acquired);
    let state_b = run_state(&pool, run_b).await;
    assert_eq!(state_b.status, "running");
    assert_eq!(state_b.started_at.as_deref(), Some(ts_ms(20).as_str()));
    assert_eq!(state_b.waiting_reason, None);
    assert_eq!(state_b.blocked_on, None);
    let locks = pipeline_queue::list_locks(&pool).await.expect("locks B");
    assert_eq!(locks.len(), 1);
    assert_eq!(locks[0].run_id, run_b);
}

#[tokio::test]
async fn claim_run_with_locks_rejects_disallowed_statuses_and_missing_run() {
    let (pool, _dir) = pool_test("claim-status").await;
    for (idx, status) in ["succeeded", "failed", "interrupted", "waiting", "cancelled"]
        .iter()
        .enumerate()
    {
        let run = seed_run(&pool, "pipe-status", &format!("bad-{idx}"), status).await;
        let outcome = pipeline_queue::claim_run_with_locks(
            &pool,
            run,
            &[format!("stack:bad-{idx}")],
            60_000,
            &ts_ms(0),
        )
        .await
        .expect("claim disallowed");
        assert_ne!(
            outcome,
            LockAcquire::Acquired,
            "status {status} must not be promoted"
        );
        let state = run_state(&pool, run).await;
        assert_eq!(state.status, *status);
        assert_eq!(state.started_at, None);
    }
    assert_eq!(
        lock_count(&pool, "SELECT COUNT(*) FROM pipeline_run_locks").await,
        0
    );

    // Allowed queue states are promoted.
    for (idx, status) in ["queued", "waiting_dependencies", "waiting_lock"]
        .iter()
        .enumerate()
    {
        let slug = format!("pipe-ok-{idx}");
        let run = seed_run(&pool, &slug, &format!("ok-{idx}"), status).await;
        let outcome = pipeline_queue::claim_run_with_locks(
            &pool,
            run,
            &[format!("stack:ok-{idx}")],
            60_000,
            &ts_ms(0),
        )
        .await
        .expect("claim allowed");
        assert_eq!(
            outcome,
            LockAcquire::Acquired,
            "status {status} must be claimed"
        );
        assert_eq!(run_state(&pool, run).await.status, "running");
    }

    // Missing run id: no-op, no locks, no error.
    let missing = pipeline_queue::claim_run_with_locks(
        &pool,
        9_999,
        &["stack:missing".to_string()],
        60_000,
        &ts_ms(0),
    )
    .await
    .expect("missing run");
    assert_ne!(missing, LockAcquire::Acquired);
    assert_eq!(
        lock_count(
            &pool,
            "SELECT COUNT(*) FROM pipeline_run_locks WHERE resource = 'stack:missing'"
        )
        .await,
        0
    );
}

#[tokio::test]
async fn claim_run_with_locks_concurrent_calls_claim_only_once() {
    let (pool, _dir) = pool_test("claim-concurrent").await;
    let run = seed_run(&pool, "pipe-race", "race", "queued").await;
    let resource = vec!["stack:race".to_string()];
    let now = ts_ms(0);
    let (x, y) = tokio::join!(
        pipeline_queue::claim_run_with_locks(&pool, run, &resource, 60_000, &now),
        pipeline_queue::claim_run_with_locks(&pool, run, &resource, 60_000, &now),
    );
    let outcomes = [x.expect("claim 1"), y.expect("claim 2")];
    let acquired = outcomes
        .iter()
        .filter(|o| **o == LockAcquire::Acquired)
        .count();
    assert_eq!(
        acquired, 1,
        "exactly one concurrent claim wins: {outcomes:?}"
    );
    assert_eq!(
        lock_count(
            &pool,
            &format!("SELECT COUNT(*) FROM pipeline_run_locks WHERE run_id = {run}")
        )
        .await,
        1
    );
    assert_eq!(run_state(&pool, run).await.status, "running");
}

// ---------------------------------------------------------------------------------------------
// set_run_waiting
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn set_run_waiting_writes_once_and_ignores_terminal_or_running_runs() {
    let (pool, _dir) = pool_test("waiting").await;
    let run = seed_run(&pool, "pipe-wait", "wait", "queued").await;

    let blocked = r#"{"dependencies":[{"pipeline":"base"}]}"#;
    let first = pipeline_queue::set_run_waiting(
        &pool,
        run,
        "waiting_dependencies",
        "waiting for base",
        Some(blocked),
    )
    .await
    .expect("first waiting");
    assert!(first.is_some());
    let state = run_state(&pool, run).await;
    assert_eq!(state.status, "waiting_dependencies");
    assert_eq!(state.waiting_reason.as_deref(), Some("waiting for base"));
    assert_eq!(state.blocked_on.as_deref(), Some(blocked));

    // Repeat identical data: false (one event per entry, not per scheduler tick).
    let repeat = pipeline_queue::set_run_waiting(
        &pool,
        run,
        "waiting_dependencies",
        "waiting for base",
        Some(blocked),
    )
    .await
    .expect("repeat waiting");
    assert!(repeat.is_none());

    // Change of reason is a new transition/state worth reporting.
    let reason_changed = pipeline_queue::set_run_waiting(
        &pool,
        run,
        "waiting_dependencies",
        "waiting for base and db",
        Some(blocked),
    )
    .await
    .expect("reason changed");
    assert!(reason_changed.is_some());
    assert_eq!(
        run_state(&pool, run).await.waiting_reason.as_deref(),
        Some("waiting for base and db")
    );

    // Change of blocked_on also counts as changed data.
    let blocked2 = r#"{"dependencies":[]}"#;
    let blocked_changed = pipeline_queue::set_run_waiting(
        &pool,
        run,
        "waiting_dependencies",
        "waiting for base and db",
        Some(blocked2),
    )
    .await
    .expect("blocked changed");
    assert!(blocked_changed.is_some());
    assert_eq!(
        run_state(&pool, run).await.blocked_on.as_deref(),
        Some(blocked2)
    );

    // waiting_dependencies -> waiting_lock is an allowed transition.
    let to_lock = pipeline_queue::set_run_waiting(
        &pool,
        run,
        "waiting_lock",
        "resource busy: stack:x",
        Some(r#"{"resources":[]}"#),
    )
    .await
    .expect("to waiting_lock");
    assert!(to_lock.is_some());
    let state = run_state(&pool, run).await;
    assert_eq!(state.status, "waiting_lock");
    assert_eq!(
        state.waiting_reason.as_deref(),
        Some("resource busy: stack:x")
    );

    // Invalid target status is refused, leaving the row unchanged.
    let invalid = pipeline_queue::set_run_waiting(&pool, run, "running", "nope", None).await;
    assert!(invalid.is_err(), "target status must be waiting_*");
    assert_eq!(run_state(&pool, run).await.status, "waiting_lock");

    // Source running / terminal runs are immutable here.
    let running = seed_run(&pool, "pipe-run", "running", "running").await;
    assert!(
        pipeline_queue::set_run_waiting(&pool, running, "waiting_lock", "x", None)
            .await
            .expect("running source")
            .is_none()
    );
    assert_eq!(run_state(&pool, running).await.status, "running");
    assert_eq!(run_state(&pool, running).await.waiting_reason, None);

    let done = seed_run(&pool, "pipe-done", "done", "succeeded").await;
    assert!(
        pipeline_queue::set_run_waiting(&pool, done, "waiting_lock", "x", None)
            .await
            .expect("terminal source")
            .is_none()
    );
    let done_state = run_state(&pool, done).await;
    assert_eq!(done_state.status, "succeeded");
    assert_eq!(done_state.waiting_reason, None);

    // Missing run is false.
    assert!(
        pipeline_queue::set_run_waiting(&pool, 9_999, "waiting_lock", "x", None)
            .await
            .expect("missing")
            .is_none()
    );
}

// ---------------------------------------------------------------------------------------------
// request_cancel / cancel_requested
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn request_cancel_covers_queue_running_terminal_and_missing() {
    let (pool, _dir) = pool_test("cancel").await;

    // Missing run.
    assert_eq!(
        pipeline_queue::request_cancel(&pool, 9_999)
            .await
            .expect("cancel missing")
            .0,
        CancelOutcome::NotFound
    );
    assert!(!pipeline_queue::cancel_requested(&pool, 9_999)
        .await
        .expect("flag missing"));

    // Queued / waiting_* cancel immediately.
    for (idx, status) in ["queued", "waiting_dependencies", "waiting_lock"]
        .iter()
        .enumerate()
    {
        let run = seed_run(&pool, "pipe-queue", &format!("q-{idx}"), status).await;
        assert!(!pipeline_queue::cancel_requested(&pool, run).await.unwrap());
        let (outcome, ev) = pipeline_queue::request_cancel(&pool, run)
            .await
            .expect("cancel queued");
        assert_eq!(outcome, CancelOutcome::CancelledImmediate, "from {status}");
        assert!(ev.is_some(), "immediate cancel must emit pipeline.finished");
        let state = run_state(&pool, run).await;
        assert_eq!(state.status, "cancelled");
        assert!(state.finished_at.is_some());
        assert!(state.cancelled_at.is_some());
        assert_eq!(state.finished_at, state.cancelled_at);
        assert_eq!(state.cancel_requested, 0);
    }

    // Running and waiting (approval) only record the cooperative request.
    for (idx, status) in ["running", "waiting"].iter().enumerate() {
        let run = seed_run(&pool, "pipe-active", &format!("a-{idx}"), status).await;
        assert!(!pipeline_queue::cancel_requested(&pool, run).await.unwrap());
        let (outcome, ev) = pipeline_queue::request_cancel(&pool, run)
            .await
            .expect("cancel active");
        assert!(ev.is_none(), "cooperative cancel request must not emit finished yet");
        assert_eq!(outcome, CancelOutcome::Requested, "from {status}");
        assert!(pipeline_queue::cancel_requested(&pool, run).await.unwrap());
        let state = run_state(&pool, run).await;
        assert_eq!(state.status, *status);
        assert_eq!(state.cancel_requested, 1);
        assert_eq!(state.finished_at, None);
        assert_eq!(state.cancelled_at, None);

        // Idempotent second request while still active.
        assert_eq!(
            pipeline_queue::request_cancel(&pool, run)
                .await
                .expect("cancel active again")
                .0,
            CancelOutcome::Requested
        );
    }

    // Terminal states conflict with their own status name.
    for (idx, status) in ["succeeded", "failed", "interrupted", "cancelled"]
        .iter()
        .enumerate()
    {
        let run = seed_run(&pool, "pipe-term", &format!("t-{idx}"), status).await;
        assert_eq!(
            pipeline_queue::request_cancel(&pool, run)
                .await
                .expect("cancel terminal")
                .0,
            CancelOutcome::Conflict((*status).to_string())
        );
        assert_eq!(run_state(&pool, run).await.status, *status);
    }
}
