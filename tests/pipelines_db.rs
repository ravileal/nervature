//! M2a Task 2 — durable state for pipeline runs, steps and attempts.
//!
//! The database layer owns the state machine, not the worker: `create_run` is idempotent on the
//! trigger key, `claim_next_run` takes one queued run whose pipeline has no running run under a
//! `BEGIN IMMEDIATE` lock, `start_step` opens a step as `running`, and `finish_*` closes it. Every
//! transition is measured BEFORE (source state), DURING (claimed/open state) and AFTER (final
//! state), always with the positive and the negative assertion — a status that must be gone is as
//! important as the one that must be there.
use chrono::{DateTime, Utc};
use nervature::db;
use nervature::outputs::OutputSink;
use nervature::provision;
use nervature::routes::EventsConfig;
use sqlx::SqlitePool;

const CONFIG: &str = r#"{
  "topics": {
    "pipeline.deployable": {"description": "capture published a deployable image"},
    "pipeline.progress": {"subscribers": []}
  },
  "pipelines": [
    {
      "slug": "anime-tracker",
      "name": "Anime tracker",
      "stages": [
        {
          "name": "capture",
          "command": "pipeline-capture",
          "timeout_ms": 60000,
          "outputs": [{"kind": "event", "topic": "pipeline.deployable"}]
        },
        {
          "name": "deploy",
          "command": "deploy",
          "timeout_ms": 900000,
          "docker": true,
          "env": ["DEPLOY_PROJECT", "DEPLOY_SERVICE", "DEPLOY_DIR"],
          "max_attempts": 3,
          "backoff_ms": 1000,
          "outputs": [{"kind": "stream", "topic": "pipeline.progress"}]
        }
      ]
    },
    {
      "slug": "nightly",
      "name": "Nightly",
      "stages": [{"name": "run", "command": "nightly-run"}]
    }
  ]
}"#;

/// A brand new database in a temporary file (`db::init` creates the schema).
async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipelines-db-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn config() -> EventsConfig {
    let cfg: EventsConfig = serde_json::from_str(CONFIG).expect("config");
    cfg.validate().expect("config valida");
    cfg
}

async fn seeded(pool: &SqlitePool) {
    provision::aplicar(pool, &config(), false, false)
        .await
        .expect("seed pipelines");
}

async fn id(pool: &SqlitePool, slug: &str) -> i64 {
    db::pipelines::list_pipelines(pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.slug == slug)
        .unwrap_or_else(|| panic!("pipeline {slug} not found"))
        .id
}

fn parsed(timestamp: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(timestamp)
        .expect("timestamp must be RFC3339")
        .with_timezone(&Utc)
}

async fn status(pool: &SqlitePool, run_id: i64) -> (String, Option<String>, Option<String>) {
    sqlx::query_as(
        "SELECT status, started_at, finished_at FROM pipeline_runs WHERE id = ?",
    )
    .bind(run_id)
    .fetch_one(pool)
    .await
    .expect("run status")
}

async fn count(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.expect("count")
}

// ---------------------------------------------------------------------------------------------
// create_run
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn create_run_is_idempotent_on_trigger_key() {
    let pool = pool_test("idempotente").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;

    let run = db::pipelines::create_run(
        &pool,
        anime,
        "manual",
        "manual:slot-1",
        Some(r#"{"url":"https://example.test"}"#),
        None,
    )
    .await
    .expect("create");

    assert_eq!(run.pipeline_id, anime);
    assert_eq!(run.pipeline_slug, "anime-tracker");
    assert_eq!(run.trigger, "manual");
    assert_eq!(run.trigger_key, "manual:slot-1");
    assert_eq!(run.status, "queued", "a new run must wait in the queue");
    assert_eq!(run.input.as_deref(), Some(r#"{"url":"https://example.test"}"#));
    assert!(run.error.is_none(), "a new run has no error");
    assert!(run.started_at.is_none(), "BEFORE: not started");
    assert!(run.finished_at.is_none(), "BEFORE: not finished");
    let _ = parsed(&run.created_at);

    // Replay of the same slot (even with a different pipeline/input) returns the SAME row.
    let again = db::pipelines::create_run(
        &pool,
        anime,
        "manual",
        "manual:slot-1",
        Some(r#"{"url":"different"}"#),
        None,
    )
    .await
    .expect("replay");
    assert_eq!(again.id, run.id, "replay created a second run");
    assert_eq!(again.input, run.input, "replay rewrote the run input");
    assert_eq!(again.created_at, run.created_at);
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM pipeline_runs WHERE trigger_key = 'manual:slot-1'"
        )
        .await,
        1,
        "UNIQUE(trigger_key) was bypassed"
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM pipeline_steps").await,
        0,
        "create_run must not open steps"
    );
}

#[tokio::test]
async fn activity_slot_replay_uses_the_same_key_shape() {
    let pool = pool_test("activity-key").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let key = "activity:anime-tracker:2030-01-01T00:00:00.000000Z";

    let first = db::pipelines::create_run(&pool, anime, "activity", key, None, None)
        .await
        .expect("create");
    let second = db::pipelines::create_run(&pool, anime, "activity", key, None, None)
        .await
        .expect("replay");
    assert_eq!(first.id, second.id);
    assert!(second.input.is_none(), "absent input stays NULL");
    assert_eq!(second.status, "queued");
}

// ---------------------------------------------------------------------------------------------
// claim_next_run
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn claim_takes_one_run_per_pipeline_and_leaves_the_semaphore_to_the_worker() {
    let pool = pool_test("claim").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let nightly = id(&pool, "nightly").await;

    let a1 = db::pipelines::create_run(&pool, anime, "manual", "manual:a1", None, None)
        .await
        .expect("a1");
    let a2 = db::pipelines::create_run(&pool, anime, "manual", "manual:a2", None, None)
        .await
        .expect("a2");
    let b1 = db::pipelines::create_run(&pool, nightly, "manual", "manual:b1", None, None)
        .await
        .expect("b1");

    // BEFORE: every run is queued and untouched.
    for run in [&a1, &a2, &b1] {
        assert_eq!(run.status, "queued");
        assert!(run.started_at.is_none(), "BEFORE: not started");
    }

    let claimed = db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim 1")
        .expect("there is a queued run");
    assert_eq!(claimed.id, a1.id, "oldest queued run first");
    let (status_a1, started_a1, finished_a1) = status(&pool, a1.id).await;
    assert_eq!(status_a1, "running", "DURING: claimed run is running");
    assert!(started_a1.is_some(), "DURING: started_at stamped");
    let _ = parsed(started_a1.as_deref().expect("started_at"));
    assert!(finished_a1.is_none(), "DURING: not finished");
    assert_eq!(status(&pool, a2.id).await.0, "queued", "one per pipeline");
    assert_eq!(status(&pool, b1.id).await.0, "queued", "other pipeline waits");

    // Second claim: A2 is blocked by A1, but a DIFFERENT pipeline may run concurrently. The DB
    // guarantees 1/pipeline; the worker's semaphore owns the global limit.
    let claimed2 = db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim 2")
        .expect("nightly is claimable");
    assert_eq!(claimed2.id, b1.id);
    assert_eq!(status(&pool, a2.id).await.0, "queued", "still one per pipeline");
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM pipeline_runs WHERE status = 'running'").await,
        2,
        "two pipelines may run at once"
    );

    assert!(
        db::pipelines::claim_next_run(&pool)
            .await
            .expect("claim 3")
            .is_none(),
        "no pipeline is free for the third run"
    );
    assert_eq!(
        count(
            &pool,
            &format!(
                "SELECT COUNT(*) FROM pipeline_runs WHERE pipeline_id = {anime} AND status = 'running'"
            )
        )
        .await,
        1,
        "the first anime run is still running"
    );
}

#[tokio::test]
async fn claim_skips_runs_that_left_the_queue() {
    let pool = pool_test("claim-finished").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;

    let done = db::pipelines::create_run(&pool, anime, "manual", "manual:done", None, None)
        .await
        .expect("done");
    db::pipelines::finish_run(&pool, done.id, "succeeded", None)
        .await
        .expect("finish without claiming");

    assert!(
        db::pipelines::claim_next_run(&pool)
            .await
            .expect("claim")
            .is_none(),
        "a succeeded/interrupted run must never be claimed again"
    );
    assert_eq!(status(&pool, done.id).await.0, "succeeded");
    assert!(
        status(&pool, done.id).await.1.is_none(),
        "finishing an unclaimed run must not invent a start time"
    );
}

// ---------------------------------------------------------------------------------------------
// steps, attempts and transitions
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn transitions_stamp_timestamps_and_clear_the_error() {
    let pool = pool_test("transicoes").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let run = db::pipelines::create_run(&pool, anime, "manual", "manual:t", None, None)
        .await
        .expect("create");

    // A queued run cannot open a step — the transition is rejected, not silently ignored.
    let refused = db::pipelines::start_step(&pool, run.id, 0).await;
    assert!(refused.is_err(), "start_step accepted a queued run");
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM pipeline_steps").await,
        0,
        "the refused transition wrote a step"
    );

    let claimed = db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim")
        .expect("run");
    let step = db::pipelines::start_step(&pool, claimed.id, 0)
        .await
        .expect("start step");
    assert_eq!(step.status, "running", "DURING: the step is open");
    assert!(step.started_at.is_some());
    let _ = parsed(step.started_at.as_deref().expect("started_at"));
    assert!(step.finished_at.is_none(), "DURING: not finished");

    db::pipelines::add_step_attempt(
        &pool,
        step.id,
        1,
        Some(1),
        Some("partial stdout"),
        Some("boom"),
        17,
        None,
    )
    .await
    .expect("attempt");

    db::pipelines::finish_step(
        &pool,
        step.id,
        "failed",
        Some(1),
        Some("stdout"),
        Some("boom"),
        None,
        None,
    )
    .await
    .expect("finish step");
    db::pipelines::finish_run(&pool, claimed.id, "failed", Some("capture failed"))
        .await
        .expect("finish run");

    let (state, started, finished) = status(&pool, run.id).await;
    assert_eq!(state, "failed", "AFTER: run failed");
    assert_eq!(started, status(&pool, run.id).await.1, "start time preserved");
    assert!(started.is_some());
    let _ = parsed(finished.as_deref().expect("finished_at"));
    assert_ne!(finished, started, "finish timestamp must not be the start");

    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run exists");
    assert_eq!(detail.run.status, "failed");
    assert_eq!(detail.run.error.as_deref(), Some("capture failed"));
    assert_eq!(detail.steps.len(), 1);
    assert_eq!(detail.steps[0].status, "failed", "AFTER: step failed");
    assert_eq!(detail.steps[0].exit_code, Some(1));
    assert_eq!(detail.steps[0].output.as_deref(), Some("stdout"));
    assert_eq!(detail.steps[0].error.as_deref(), Some("boom"));
    let _ = parsed(detail.steps[0].finished_at.as_deref().expect("finished_at"));
    assert_eq!(detail.steps[0].attempts, 1, "attempt counter follows the rows");
    assert_eq!(detail.steps[0].attempts_rows.len(), 1);
    assert_eq!(detail.steps[0].attempts_rows[0].ms, Some(17));
    assert_eq!(detail.steps[0].attempts_rows[0].exit_code, Some(1));
    assert_eq!(detail.steps[0].attempts_rows[0].output.as_deref(), Some("partial stdout"));
    let _ = parsed(&detail.steps[0].attempts_rows[0].created_at);

    // Success clears a stale error and leaves no running row behind.
    let ok = db::pipelines::create_run(&pool, anime, "manual", "manual:ok", None, None)
        .await
        .expect("ok");
    let ok_run = db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim ok")
        .expect("ok run");
    assert_eq!(ok_run.id, ok.id);
    let ok_step = db::pipelines::start_step(&pool, ok.id, 0).await.expect("step");
    db::pipelines::add_step_attempt(&pool, ok_step.id, 1, Some(0), Some("ok"), None, 3, None)
        .await
        .expect("attempt");
    db::pipelines::finish_step(
        &pool,
        ok_step.id,
        "succeeded",
        Some(0),
        Some("ok"),
        None,
        None,
        None,
    )
    .await
    .expect("finish step");
    db::pipelines::finish_run(&pool, ok.id, "succeeded", None)
        .await
        .expect("finish run");

    let ok_detail = db::pipelines::get_run_detail(&pool, ok.id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(ok_detail.run.status, "succeeded");
    assert!(ok_detail.run.error.is_none(), "success must clear the error");
    assert!(ok_detail.run.finished_at.is_some());
    assert_eq!(ok_detail.steps[0].status, "succeeded");
    assert!(ok_detail.steps[0].error.is_none());
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM pipeline_runs WHERE status = 'running'").await,
        0,
        "no run was left running"
    );
}

#[tokio::test]
async fn start_step_uses_the_persisted_stage_config() {
    let pool = pool_test("stage-config").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let run = db::pipelines::create_run(&pool, anime, "activity", "activity:cfg:slot", None, None)
        .await
        .expect("create");
    db::pipelines::claim_next_run(&pool).await.expect("claim").expect("run");

    let capture = db::pipelines::start_step(&pool, run.id, 0)
        .await
        .expect("step 0");
    assert_eq!(capture.name, "capture");
    assert_eq!(capture.command, "pipeline-capture");
    assert_eq!(capture.timeout_ms, Some(60000));
    assert!(!capture.docker);
    assert!(capture.env.is_empty());
    assert_eq!(
        capture.outputs,
        vec![OutputSink {
            kind: "event".to_string(),
            topic: "pipeline.deployable".to_string(),
        }]
    );
    assert_eq!(capture.max_attempts, nervature::db::pipelines::DEFAULT_MAX_ATTEMPTS);
    assert_eq!(capture.backoff_ms, nervature::db::pipelines::DEFAULT_BACKOFF_MS);

    let deploy = db::pipelines::start_step(&pool, run.id, 1)
        .await
        .expect("step 1");
    assert_eq!(deploy.name, "deploy");
    assert_eq!(deploy.command, "deploy");
    assert_eq!(deploy.timeout_ms, Some(900000));
    assert!(deploy.docker, "docker flag must reach the worker");
    assert_eq!(deploy.env, vec!["DEPLOY_PROJECT", "DEPLOY_SERVICE", "DEPLOY_DIR"]);
    assert_eq!(deploy.max_attempts, 3);
    assert_eq!(deploy.backoff_ms, 1000);

    // An index outside the declared stages is refused instead of creating an empty step.
    let refused = db::pipelines::start_step(&pool, run.id, 2).await;
    assert!(refused.is_err(), "out-of-range stage was accepted");
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM pipeline_steps").await,
        2,
        "the refused step was written"
    );
}

#[tokio::test]
async fn attempts_are_ordered_by_step_and_attempt_even_when_written_out_of_order() {
    let pool = pool_test("attempts").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let run = db::pipelines::create_run(&pool, anime, "manual", "manual:ord", None, None)
        .await
        .expect("create");
    db::pipelines::claim_next_run(&pool).await.expect("claim").expect("run");
    let zero = db::pipelines::start_step(&pool, run.id, 0).await.expect("step 0");
    let one = db::pipelines::start_step(&pool, run.id, 1).await.expect("step 1");

    // Deliberately out of order: step 1 first, then step 0 attempt 2 before attempt 1.
    db::pipelines::add_step_attempt(&pool, one.id, 1, Some(0), Some("one-1"), None, 11, None)
        .await
        .expect("one-1");
    db::pipelines::add_step_attempt(&pool, zero.id, 2, Some(0), Some("zero-2"), None, 22, None)
        .await
        .expect("zero-2");
    db::pipelines::add_step_attempt(
        &pool,
        zero.id,
        1,
        Some(9),
        Some("zero-1"),
        Some("first failed"),
        33,
        None,
    )
    .await
    .expect("zero-1");

    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(detail.steps.iter().map(|s| s.idx).collect::<Vec<_>>(), vec![0, 1]);
    let zero_detail = &detail.steps[0];
    assert_eq!(zero_detail.attempts, 2);
    assert_eq!(
        zero_detail.attempts_rows.iter().map(|a| a.attempt).collect::<Vec<_>>(),
        vec![1, 2],
        "attempts must be ordered by attempt number"
    );
    assert_eq!(zero_detail.attempts_rows[0].output.as_deref(), Some("zero-1"));
    assert_eq!(zero_detail.attempts_rows[0].exit_code, Some(9));
    assert_eq!(zero_detail.attempts_rows[0].error.as_deref(), Some("first failed"));
    assert_eq!(zero_detail.attempts_rows[0].ms, Some(33));
    assert_eq!(zero_detail.attempts_rows[1].ms, Some(22));
    let one_detail = &detail.steps[1];
    assert_eq!(one_detail.attempts, 1);
    assert_eq!(one_detail.attempts_rows[0].attempt, 1);
    assert_eq!(
        one_detail.attempts_rows[0].step_id,
        one.id,
        "attempts must stay attached to their step"
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM pipeline_step_attempts").await,
        3
    );
    assert!(
        db::pipelines::get_run_detail(&pool, 9_999)
            .await
            .expect("missing detail")
            .is_none(),
        "a missing run must not materialise as an empty detail"
    );
}

// ---------------------------------------------------------------------------------------------
// recovery and listing
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn recover_running_interrupts_only_running_runs_and_steps() {
    let pool = pool_test("recuperacao").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let nightly = id(&pool, "nightly").await;

    let a = db::pipelines::create_run(&pool, anime, "manual", "manual:rec-a", None, None)
        .await
        .expect("a");
    let b = db::pipelines::create_run(&pool, nightly, "manual", "manual:rec-b", None, None)
        .await
        .expect("b");
    let queued = db::pipelines::create_run(&pool, anime, "manual", "manual:rec-queued", None, None)
        .await
        .expect("queued");
    let done = db::pipelines::create_run(&pool, nightly, "manual", "manual:rec-done", None, None)
        .await
        .expect("done");
    db::pipelines::finish_run(&pool, done.id, "succeeded", None)
        .await
        .expect("finish done");

    let claimed_a = db::pipelines::claim_next_run(&pool).await.expect("claim a").expect("a");
    assert_eq!(claimed_a.id, a.id);
    let step_a = db::pipelines::start_step(&pool, a.id, 0).await.expect("step a");
    db::pipelines::add_step_attempt(&pool, step_a.id, 1, Some(1), Some("partial"), None, 5, None)
        .await
        .expect("attempt survives recovery");
    let claimed_b = db::pipelines::claim_next_run(&pool).await.expect("claim b").expect("b");
    assert_eq!(claimed_b.id, b.id);
    let step_b = db::pipelines::start_step(&pool, b.id, 0).await.expect("step b");
    db::pipelines::finish_step(
        &pool,
        step_b.id,
        "succeeded",
        Some(0),
        Some("done"),
        None,
        None,
        None,
    )
    .await
    .expect("step b finished");

    assert_eq!(
        db::pipelines::recover_running(&pool).await,
        2,
        "two runs were left running by the crash"
    );

    let detail_a = db::pipelines::get_run_detail(&pool, a.id)
        .await
        .expect("detail a")
        .expect("a");
    assert_eq!(detail_a.run.status, "interrupted");
    assert!(detail_a.run.finished_at.is_some(), "AFTER: interrupted run is closed");
    assert_eq!(detail_a.steps[0].status, "interrupted");
    assert!(detail_a.steps[0].finished_at.is_some());
    assert_eq!(detail_a.steps[0].attempts_rows.len(), 1, "evidence survives recovery");
    // A finished step is not a running one: recovery must leave it alone.
    assert_eq!(status(&pool, b.id).await.0, "interrupted");
    let detail_b = db::pipelines::get_run_detail(&pool, b.id)
        .await
        .expect("detail b")
        .expect("b");
    assert_eq!(detail_b.steps[0].status, "succeeded", "finished step changed");
    assert_eq!(detail_b.steps[0].output.as_deref(), Some("done"));
    assert_eq!(status(&pool, queued.id).await.0, "queued", "queued run was touched");
    assert!(status(&pool, queued.id).await.1.is_none());
    let done_detail = db::pipelines::get_run_detail(&pool, done.id)
        .await
        .expect("detail done")
        .expect("done");
    assert_eq!(done_detail.run.status, "succeeded", "finished run was touched");

    // Interrupted runs never resume on their own and a second recovery is a no-op.
    assert_eq!(db::pipelines::recover_running(&pool).await, 0);
    assert_eq!(status(&pool, a.id).await.0, "interrupted");
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM pipeline_runs WHERE status = 'running'").await,
        0
    );
}

#[tokio::test]
async fn list_runs_filters_by_slug_newest_first_and_limits() {
    let pool = pool_test("listagem").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let nightly = id(&pool, "nightly").await;

    let mut ids = Vec::new();
    for n in 0..3 {
        ids.push(
            db::pipelines::create_run(&pool, anime, "manual", &format!("manual:a{n}"), None, None)
                .await
                .expect("anime run")
                .id,
        );
    }
    let other = db::pipelines::create_run(&pool, nightly, "manual", "manual:n", None, None)
        .await
        .expect("nightly run")
        .id;
    db::pipelines::finish_run(&pool, ids[0], "succeeded", None)
        .await
        .expect("finish");

    let page = db::pipelines::list_runs(&pool, "anime-tracker", 2)
        .await
        .expect("list");
    assert_eq!(page.len(), 2, "limit not applied");
    assert_eq!(page.iter().map(|r| r.id).collect::<Vec<_>>(), vec![ids[2], ids[1]]);
    assert!(page.iter().all(|r| r.pipeline_slug == "anime-tracker"));
    assert_eq!(page[0].status, "queued");
    assert_eq!(
        db::pipelines::list_runs(&pool, "nightly", 10)
            .await
            .expect("list nightly")
            .iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![other]
    );
    assert!(
        db::pipelines::list_runs(&pool, "does-not-exist", 10)
            .await
            .expect("list unknown")
            .is_empty(),
        "unknown slug should not return runs"
    );
}

#[tokio::test]
async fn padded_config_is_normalized_before_persistence() {
    let raw = r#"{
      "topics": {"pipeline.deployable": {"description": "deployable"}},
      "pipelines": [{
        "slug": "normalize",
        "name": "Normalize",
        "stages": [{
          "name": "  capture  ",
          "command": "pipeline-capture",
          "env": ["  DEPLOY_PROJECT  ", "   "],
          "outputs": [{"kind": "event", "topic": "  pipeline.deployable  "}]
        }]
      }]
    }"#;
    let cfg: EventsConfig = serde_json::from_str(raw).expect("config");
    cfg.validate().expect("validator trims before checking");
    let pool = pool_test("normalizacao").await;
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("aplicar");
    assert_eq!(r.pipelines_created, 1);

    let stored = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .pop()
        .expect("pipeline");
    assert_eq!(stored.stages[0].name, "capture", "stage name stored with padding");
    assert_eq!(stored.stages[0].env, vec!["DEPLOY_PROJECT"], "env stored raw");
    assert_eq!(
        stored.stages[0].outputs,
        vec![OutputSink {
            kind: "event".to_string(),
            topic: "pipeline.deployable".to_string(),
        }],
        "padded output topic stored raw"
    );

    // The comparison must use the same normalization or every boot would report an update.
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("2a aplicar");
    assert!(!r.mudou(), "second boot rewrote a normalized pipeline: {r:?}");
    assert_eq!(r.pipelines_updated, 0);

    // And the worker sees the normalized stage, not the raw file text.
    let run = db::pipelines::create_run(&pool, stored.id, "manual", "manual:norm", None, None)
        .await
        .expect("create");
    db::pipelines::claim_next_run(&pool).await.expect("claim").expect("run");
    let step = db::pipelines::start_step(&pool, run.id, 0)
        .await
        .expect("start step");
    assert_eq!(step.name, "capture");
    assert_eq!(step.outputs[0].topic, "pipeline.deployable");
}

#[tokio::test]
async fn update_step_live_output_only_while_running() {
    // ANTES: step running sem output. DURANTE: snapshot live grava sem
    // finalizar. DEPOIS: evidencia final vence e live tardio e ignorado.
    let pool = pool_test("live-output").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let run = db::pipelines::create_run(&pool, anime, "manual", "manual:live", None, None)
        .await
        .expect("create");
    db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim")
        .expect("run");
    let step = db::pipelines::start_step(&pool, run.id, 0)
        .await
        .expect("start step");

    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run detail");
    assert!(
        detail.steps[0].output.is_none(),
        "ANTES: output deveria estar vazio: {:?}",
        detail.steps[0].output
    );

    db::pipelines::update_step_live_output(&pool, step.id, "PROGRESS 1/17 primeira\n")
        .await
        .expect("live durante");
    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run detail");
    assert_eq!(detail.steps[0].output.as_deref(), Some("PROGRESS 1/17 primeira\n"));
    assert_eq!(detail.steps[0].status, "running", "DURANTE: live nao finaliza o step");

    db::pipelines::finish_step(
        &pool,
        step.id,
        "succeeded",
        Some(0),
        Some("saida final"),
        None,
        None,
        None,
    )
    .await
    .expect("finish");
    db::pipelines::update_step_live_output(&pool, step.id, "PROGRESS 99/99 tardio\n")
        .await
        .expect("live pos-finish nao pode erro");
    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run detail");
    assert_eq!(
        detail.steps[0].output.as_deref(),
        Some("saida final"),
        "live pos-finish sobrescreveu a evidencia final"
    );
}

// ---------------------------------------------------------------------------------------------
// TEL-1 telemetry persistence
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn step_telemetry_roundtrips_attempt_and_step_with_legacy_null() {
    let pool = pool_test("telemetry").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let run = db::pipelines::create_run(&pool, anime, "manual", "manual:tel1", None, None)
        .await
        .expect("create");
    db::pipelines::claim_next_run(&pool).await.expect("claim").expect("run");
    let step = db::pipelines::start_step(&pool, run.id, 0).await.expect("step 0");

    // ANTES: sem telemetria o campo le ausente (legado).
    let before = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(before.steps[0].telemetry, None);

    let telemetry = r#"[{"kind":"healthy","service":"vpn","container_id":"vpn-id"}]"#;
    db::pipelines::add_step_attempt(
        &pool,
        step.id,
        1,
        Some(0),
        Some("ok"),
        None,
        5,
        Some(telemetry),
    )
    .await
    .expect("attempt with telemetry");
    // Attempt legado (sem telemetria) continua gravavel e le null.
    db::pipelines::add_step_attempt(&pool, step.id, 2, Some(1), Some("boom"), Some("err"), 6, None)
        .await
        .expect("legacy attempt");
    db::pipelines::finish_step(
        &pool,
        step.id,
        "succeeded",
        Some(0),
        Some("ok"),
        None,
        Some(telemetry),
        None,
    )
    .await
    .expect("finish");

    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run");
    let finished = &detail.steps[0];
    // DEPOIS (positive): telemetria volta verbatim no step e no attempt.
    assert_eq!(finished.telemetry.as_deref(), Some(telemetry));
    assert_eq!(
        finished.attempts_rows[0].telemetry.as_deref(),
        Some(telemetry)
    );
    // DEPOIS (negative): attempt sem telemetria le null; output intacto.
    assert_eq!(finished.attempts_rows[1].telemetry, None);
    assert_eq!(finished.output.as_deref(), Some("ok"));
}

// ---------------------------------------------------------------------------------------------
// FB-1 granular progress persistence
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn update_step_progress_only_while_running_and_finish_freezes_snapshot() {
    let pool = pool_test("progress").await;
    seeded(&pool).await;
    let anime = id(&pool, "anime-tracker").await;
    let run = db::pipelines::create_run(&pool, anime, "manual", "manual:progress", None, None)
        .await
        .expect("create");
    db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim")
        .expect("run");
    let step = db::pipelines::start_step(&pool, run.id, 0)
        .await
        .expect("start step");

    // ANTES: step running sem progresso (legado nulo).
    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run detail");
    assert_eq!(detail.steps[0].status, "running");
    assert_eq!(detail.steps[0].progress, None, "ANTES: sem progresso");

    // DURANTE: update live grava sem finalizar; percentual/estado consultáveis.
    let live = r#"{"total":9,"completed":2,"percent":22,"current":{"name":"compose config","waiting":false},"last_completed":"run env","failed":null,"done":false}"#;
    db::pipelines::update_step_progress(&pool, step.id, live)
        .await
        .expect("live progress");
    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run detail");
    assert_eq!(detail.steps[0].progress.as_deref(), Some(live));
    assert_eq!(
        detail.steps[0].status, "running",
        "DURANTE: live nao finaliza"
    );
    assert_eq!(
        detail.steps[0].output, None,
        "live progress nao toca output textual"
    );

    // DEPOIS: finish_step congela o snapshot final (inclusive falha/timeout).
    let final_snapshot = r#"{"total":9,"completed":4,"percent":44,"current":{"name":"vpn healthy","waiting":true,"timeout_secs":600},"last_completed":"vpn up","failed":{"substep":"vpn healthy","cause":"timed out after 600s"},"done":false}"#;
    db::pipelines::finish_step(
        &pool,
        step.id,
        "failed",
        None,
        Some("timeout output"),
        Some("timed out"),
        None,
        Some(final_snapshot),
    )
    .await
    .expect("finish");
    // Snapshot tardio depois do término é ignorado pelo regime status='running'.
    db::pipelines::update_step_progress(&pool, step.id, r#"{"total":9,"completed":9,"percent":100,"current":null,"last_completed":"nginx healthy","failed":null,"done":true}"#)
        .await
        .expect("late update must not error");
    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run detail");
    assert_eq!(
        detail.steps[0].progress.as_deref(),
        Some(final_snapshot),
        "DEPOIS: finish congela e live tardio nao sobrescreve"
    );
    assert_eq!(detail.steps[0].status, "failed");
    assert_eq!(detail.steps[0].output.as_deref(), Some("timeout output"));

    // Step legado sem progresso continua gravável e lê None.
    let legacy = db::pipelines::start_step(&pool, run.id, 1)
        .await
        .expect("legacy step");
    db::pipelines::finish_step(
        &pool,
        legacy.id,
        "succeeded",
        Some(0),
        Some("ok"),
        None,
        None,
        None,
    )
    .await
    .expect("finish legacy");
    let detail = db::pipelines::get_run_detail(&pool, run.id)
        .await
        .expect("detail")
        .expect("run detail");
    assert_eq!(
        detail.steps[1].progress, None,
        "legado sem progresso le None"
    );
    assert_eq!(detail.steps[1].output.as_deref(), Some("ok"));
}

#[tokio::test]
async fn migration_adds_nullable_progress_text_to_legacy_pipeline_steps() {
    let path = std::env::temp_dir().join(format!(
        "hub-pipelines-db-migrate-progress-{}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    {
        let options = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true);
        let pool = SqlitePool::connect_with(options)
            .await
            .expect("legacy db connect");
        sqlx::query(
            "CREATE TABLE pipeline_steps (\
             id INTEGER PRIMARY KEY, run_id INTEGER NOT NULL, idx INTEGER NOT NULL, \
             name TEXT NOT NULL, command TEXT NOT NULL, status TEXT NOT NULL, \
             attempts INTEGER NOT NULL DEFAULT 0, exit_code INTEGER, output TEXT, error TEXT, \
             created_at TEXT NOT NULL, started_at TEXT, finished_at TEXT)",
        )
        .execute(&pool)
        .await
        .expect("legacy table");
        pool.close().await;
    }
    let pool = db::init(path.to_str().expect("path"))
        .await
        .expect("init migrates legacy db");
    let columns: Vec<(String, String, i64)> =
        sqlx::query_as("SELECT name, type, \"notnull\" FROM pragma_table_info('pipeline_steps')")
            .fetch_all(&pool)
            .await
            .expect("pragma");
    let progress = columns
        .iter()
        .find(|(name, _, _)| name == "progress")
        .expect("progress column added");
    assert_eq!(progress.1, "TEXT");
    assert_eq!(progress.2, 0, "nullable progress");
    pool.close().await;
    let _ = std::fs::remove_file(&path);
}
