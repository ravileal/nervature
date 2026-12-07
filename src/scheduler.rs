//! The scheduler worker: turns due activities into events.
//!
//! An activity says WHEN to fire and WHERE to publish; this module owns the WHEN side of the
//! lifecycle (§2.6 of `docs/plans/activities-scheduler.md`). Every [`TICK`] it looks for
//! activities whose slot is due, claims each slot with a conditional `UPDATE`, records a run and
//! publishes through `service::ingest_event` — the very same path `POST /events/{topic}` uses.
//! Delivery (dispatcher, webhook, `command`, proxy, retry) is never touched here.
//!
//! [`tick_once`] is the whole tick and [`run`] is only the loop around it, so a test can drive one
//! tick without waiting [`TICK`].

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

use crate::cache::SubscriberCache;
use crate::db;
use crate::models::{AcceptedEvent, Activity};
use crate::pipelines::PipelineWorker;
use crate::schedule;
use crate::service::{self, ErrorIngestao};

/// How often the worker looks for due activities — also the floor of every cadence.
pub const TICK: Duration = Duration::from_secs(1);

/// Slots fired per tick. A backlog drains over consecutive ticks instead of in one long burst.
const MAX_PER_TICK: i64 = 20;

const ACTION_PUBLISH_EVENT: &str = "publish_event";
/// Enqueues a declarative pipeline run instead of publishing an event.
const ACTION_RUN_PIPELINE: &str = "run_pipeline";

/// One pass over the due activities.
///
/// Reads up to [`MAX_PER_TICK`] activities that are `active` with a slot at or before now, oldest
/// slot first, and fires each one. Returns how many slots were claimed and executed — a run that
/// ends as `error` still counts as fired (it happened, and its `next_run_at` was advanced).
///
/// Nothing here holds a lock across the publish: the mutual exclusion is the conditional `UPDATE`
/// in `claim_due`, so two ticks (or two hubs on the same file) can run concurrently and the loser
/// simply skips. An error inside one activity is logged and does not abort the rest of the tick.
pub async fn tick_once(pool: &SqlitePool) -> Result<usize> {
    tick_once_with(pool, None).await
}

/// Same pass, with the pipeline worker available to `run_pipeline` activities.
///
/// `None` keeps the pre-trigger contract: a `run_pipeline` slot is recorded as an error instead
/// of silently disappearing. The binary always passes its worker.
pub async fn tick_once_with(pool: &SqlitePool, worker: Option<&PipelineWorker>) -> Result<usize> {
    tick_once_gated(pool, worker, None).await
}

/// Same pass, gated by the host group: an idle/electing member fires nothing
/// and consumes no slot — due activities stay due for after the wake.
pub async fn tick_once_gated(
    pool: &SqlitePool,
    worker: Option<&PipelineWorker>,
    gate: Option<&crate::mesh_group::GroupGate>,
) -> Result<usize> {
    if let Some(gate) = gate {
        if !gate.allows_execution() {
            return Ok(0);
        }
    }
    let now = Utc::now();
    let stamp = db::formatar(now);

    let due = db::due_activities(pool, &stamp, MAX_PER_TICK)
        .await
        .context("scheduler: listing due activities")?;

    let mut fired = 0usize;
    for activity in due {
        // Atomically admit this fire: check+increment under the gate lock so
        // an idle transition cannot slip between the check and the work.
        let _work = match gate {
            Some(g) => match g.begin_work() {
                Some(guard) => {
                    g.note_work();
                    Some(guard)
                }
                None => break,
            },
            None => None,
        };
        // `due_activities` only returns rows with a slot; keep the value for the claim.
        let Some(scheduled_for) = activity.next_run_at.clone() else {
            continue;
        };
        match fire_one(pool, &activity, &scheduled_for, now, worker).await {
            Ok(true) => fired += 1,
            // Lost the claim race (or the slot was already recorded): another worker owns it.
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(
                    activity_id = activity.id,
                    slug = %activity.slug,
                    error = %err,
                    "scheduler: activity failed, moving on"
                );
            }
        }
    }

    Ok(fired)
}

/// The worker loop: one tick each [`TICK`], until `shutdown` flips to `true` (or its sender goes
/// away, which also means the hub is going down).
///
/// A failing tick is logged and the loop keeps running — the scheduler never propagates an error
/// out of here, otherwise a single transient database error would kill scheduling for good.
pub async fn run(
    pool: SqlitePool,
    worker: Option<Arc<PipelineWorker>>,
    shutdown: watch::Receiver<bool>,
) {
    run_with_gate(pool, worker, shutdown, None).await
}

/// Same worker loop, gated by the host group when a gate is wired.
pub async fn run_with_gate(
    pool: SqlitePool,
    worker: Option<Arc<PipelineWorker>>,
    mut shutdown: watch::Receiver<bool>,
    gate: Option<Arc<crate::mesh_group::GroupGate>>,
) {
    tracing::info!(tick_secs = TICK.as_secs(), "scheduler: worker started");

    loop {
        if *shutdown.borrow() {
            break;
        }

        tokio::select! {
            _ = tokio::time::sleep(TICK) => {
                match tick_once_gated(&pool, worker.as_deref(), gate.as_deref()).await {
                    Ok(0) => {}
                    Ok(fired) => tracing::info!(fired, "scheduler: tick fired activities"),
                    Err(err) => tracing::warn!(error = %err, "scheduler: tick failed"),
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() {
                    // The sender is gone: nobody can signal shutdown any more, so this is one.
                    break;
                }
            }
        }
    }

    tracing::info!("scheduler: worker stopped");
}

/// Fires one claimed slot. `Ok(false)` means this call did not own the slot and published nothing.
async fn fire_one(
    pool: &SqlitePool,
    activity: &Activity,
    scheduled_for: &str,
    now: DateTime<Utc>,
    worker: Option<&PipelineWorker>,
) -> Result<bool> {
    let stamp = db::formatar(now);

    // Claim first. The conditional `UPDATE` also clears `next_run_at`, so the winning call is the
    // only one that can publish this slot; every later call updates zero rows.
    if !db::claim_due(pool, activity.id, scheduled_for, &stamp)
        .await
        .context("scheduler: claiming slot")?
    {
        return Ok(false);
    }

    let run_id = match db::insert_run(pool, activity.id, scheduled_for, &stamp, "running").await {
        Ok(run_id) => run_id,
        Err(err) if is_unique_violation(&err) => {
            // `UNIQUE (activity_id, scheduled_for)`: this slot already has a run. Publishing again
            // would duplicate the event, so leave it alone — but put the activity back on the
            // schedule, because the claim above left `next_run_at` at NULL.
            tracing::warn!(
                activity_id = activity.id,
                slug = %activity.slug,
                scheduled_for = %scheduled_for,
                error = %err,
                "scheduler: slot already recorded, skipping"
            );
            let stale = activity_view(activity, false, &stamp);
            let next = schedule::next_run(&stale, now);
            store_next_run(pool, &stale, next).await?;
            return Ok(false);
        }
        Err(err) => {
            // Anything else (a broken database, a foreign key gone) would keep the activity
            // claimed at `next_run_at = NULL`; give the slot back and let the next tick retry, so
            // one bad write cannot wedge the schedule.
            tracing::warn!(
                activity_id = activity.id,
                slug = %activity.slug,
                error = %err,
                "scheduler: could not record the run, releasing the slot"
            );
            db::set_next_run(pool, activity.id, Some(scheduled_for), "active")
                .await
                .context("scheduler: releasing the claimed slot")?;
            return Err(err);
        }
    };

    let outcome = dispatch(pool, activity, scheduled_for, worker).await;
    let finished_at = Utc::now();

    match outcome {
        Ok(Outcome::Event(accepted)) => {
            // Closing the run and bumping the counter are bookkeeping: if either write fails the
            // slot is still published, so the activity must go back on the schedule instead of
            // staying claimed at `next_run_at = NULL` until the hub restarts.
            if let Err(err) = db::finish_run(
                pool,
                run_id,
                "published",
                Some(accepted.id),
                None,
                &db::formatar(finished_at),
            )
            .await
            {
                tracing::warn!(
                    activity_id = activity.id,
                    slug = %activity.slug,
                    error = %err,
                    "scheduler: could not close run as published"
                );
            }

            // Only a real publication consumes the run budget and moves `last_run_at` (the base of
            // the next `interval` slot).
            let mut counted = true;
            if let Err(err) = db::bump_run(pool, activity.id, &db::formatar(finished_at)).await {
                tracing::warn!(
                    activity_id = activity.id,
                    slug = %activity.slug,
                    error = %err,
                    "scheduler: could not increment runs_count"
                );
                // The counter did not move, so the view fed to the engine must not either.
                counted = false;
            }

            let updated = activity_view(activity, counted, &db::formatar(finished_at));
            let next = schedule::next_run(&updated, finished_at);
            store_next_run(pool, &updated, next).await?;

            tracing::info!(
                activity_id = activity.id,
                slug = %activity.slug,
                topic = %activity.topic,
                event_id = accepted.id,
                deliveries_created = accepted.deliveries_created,
                duplicate = accepted.duplicado,
                "scheduler: activity published"
            );
            Ok(true)
        }
        Ok(Outcome::Pipeline(pipeline_run_id)) => {
            // A pipeline request is a successful slot too: close the activity run, consume the run
            // budget and advance the schedule exactly as a published event would.
            if let Err(err) = db::finish_run(
                pool,
                run_id,
                "published",
                None,
                Some(&format!("pipeline_run:{pipeline_run_id}")),
                &db::formatar(finished_at),
            )
            .await
            {
                tracing::warn!(
                    activity_id = activity.id,
                    slug = %activity.slug,
                    error = %err,
                    "scheduler: could not close run as published"
                );
            }

            let mut counted = true;
            if let Err(err) = db::bump_run(pool, activity.id, &db::formatar(finished_at)).await {
                tracing::warn!(
                    activity_id = activity.id,
                    slug = %activity.slug,
                    error = %err,
                    "scheduler: could not increment runs_count"
                );
                counted = false;
            }

            let updated = activity_view(activity, counted, &db::formatar(finished_at));
            let next = schedule::next_run(&updated, finished_at);
            store_next_run(pool, &updated, next).await?;

            tracing::info!(
                activity_id = activity.id,
                slug = %activity.slug,
                pipeline = %activity.pipeline.as_deref().unwrap_or("-"),
                pipeline_run_id,
                "scheduler: activity requested a pipeline run"
            );
            Ok(true)
        }
        Err(detail) => {
            if let Err(err) = db::finish_run(
                pool,
                run_id,
                "error",
                None,
                Some(&detail),
                &db::formatar(finished_at),
            )
            .await
            {
                tracing::warn!(
                    activity_id = activity.id,
                    slug = %activity.slug,
                    error = %err,
                    "scheduler: could not close run as error"
                );
            }

            // No `runs_count` bump: a failure must not consume the budget. `next_run_at` still
            // advances (same formula as the happy path) or the activity would sit at NULL forever.
            let stale = activity_view(activity, false, &stamp);
            let next = schedule::next_run(&stale, finished_at);
            store_next_run(pool, &stale, next).await?;

            tracing::warn!(
                activity_id = activity.id,
                slug = %activity.slug,
                action = %activity.action,
                detail = %detail,
                "scheduler: activity run failed"
            );
            Ok(true)
        }
    }
}

/// The activity as the schedule engine must see it right after this attempt: a counted run moves
/// `runs_count` and `last_run_at`; the claimed slot is no longer pending either way.
fn activity_view(activity: &Activity, counted: bool, stamp: &str) -> Activity {
    let mut view = activity.clone();
    view.next_run_at = None;
    if counted {
        view.runs_count += 1;
        view.last_run_at = Some(stamp.to_string());
    }
    view
}

/// Stores the next slot. `None` means the schedule is over (run ceiling, window end, `once` spent):
/// the activity becomes `finished`, which is terminal.
///
/// The stored status is re-read first: someone may have paused the activity (or `provision`
/// retired it) while the publish was in flight, and the manual pause — not this worker — decides.
/// Writing `active` blindly would resurrect it and lose the slot the user asked to drop.
async fn store_next_run(
    pool: &SqlitePool,
    activity: &Activity,
    next: Option<DateTime<Utc>>,
) -> Result<()> {
    match db::get_activity(pool, &activity.id.to_string()).await? {
        // Deleted mid-run: nothing left to schedule.
        None => return Ok(()),
        Some(current) if current.status != "active" => {
            return db::set_next_run(pool, activity.id, None, &current.status)
                .await
                .context("scheduler: clearing the slot of a non-active activity");
        }
        Some(_) => {}
    }

    match next {
        Some(slot) => {
            db::set_next_run(pool, activity.id, Some(&db::formatar(slot)), "active")
                .await
                .context("scheduler: storing next slot")?;
        }
        None => {
            tracing::info!(
                activity_id = activity.id,
                slug = %activity.slug,
                "scheduler: schedule exhausted, activity finished"
            );
            db::set_next_run(pool, activity.id, None, "finished")
                .await
                .context("scheduler: finishing activity")?;
        }
    }
    Ok(())
}

/// What a claimed slot actually did. Both variants are a successful slot and get the same
/// bookkeeping; only the evidence stored on the activity run differs.
enum Outcome {
    Event(AcceptedEvent),
    Pipeline(i64),
}

/// Dispatches by action. `publish_event` takes the old ingest path; `run_pipeline` enqueues a run
/// in the shared worker. Any other action is a run error, never a silent no-op.
async fn dispatch(
    pool: &SqlitePool,
    activity: &Activity,
    scheduled_for: &str,
    worker: Option<&PipelineWorker>,
) -> std::result::Result<Outcome, String> {
    match activity.action.as_str() {
        ACTION_PUBLISH_EVENT => publish(pool, activity, scheduled_for)
            .await
            .map(Outcome::Event),
        ACTION_RUN_PIPELINE => {
            let Some(worker) = worker else {
                return Err("pipeline_worker_unavailable".to_string());
            };
            request_pipeline_run(worker, activity, scheduled_for)
                .await
                .map(Outcome::Pipeline)
        }
        other => Err(format!("unsupported_action: {other}")),
    }
}

/// Enqueues a run for the pipeline named by the activity. The worker owns the trigger-key format:
/// passing `activity` with `scheduled_for` in the input yields
/// `activity:<pipeline_slug>:<scheduled_for>`, so a replay of the slot cannot create a second run.
pub async fn request_pipeline_run(
    worker: &PipelineWorker,
    activity: &Activity,
    scheduled_for: &str,
) -> std::result::Result<i64, String> {
    let Some(slug) = activity
        .pipeline
        .as_deref()
        .map(str::trim)
        .filter(|slug| !slug.is_empty())
    else {
        return Err("missing_field_pipeline".to_string());
    };
    let input = pipeline_input(activity, scheduled_for);
    worker
        .request(slug, "activity", input)
        .await
        .map_err(|err| format!("pipeline_request_failed: {err}"))
}

/// The activity payload is the run input; `scheduled_for` rides along so the worker can derive the
/// slot's idempotency key. Non-object payloads are kept under `payload` rather than discarded.
///
/// A `trigger_key` in the payload is removed: `PipelineWorker::trigger_key_for` gives that field
/// precedence, so leaving it in would let a caller hijack the slot identity — two slots could
/// collapse into one run, and a replay with a different key could create a duplicate. The
/// scheduler, not the payload, owns the identity of a scheduled slot.
fn pipeline_input(activity: &Activity, scheduled_for: &str) -> Value {
    let mut input = activity.payload.clone();
    match &mut input {
        Value::Object(map) => {
            map.remove("trigger_key");
            map.insert("scheduled_for".to_string(), json!(scheduled_for));
        }
        _ => {
            input = json!({
                "scheduled_for": scheduled_for,
                "payload": activity.payload,
            });
        }
    }
    input
}

/// Publishes the event through the ingest path, without HTTP and without signature (there is no
/// shared secret between the hub and itself). Errors come back as the stable code stored in
/// `activity_runs.detail`, never as an `anyhow` error: a bad topic is a run outcome, not a crash.
async fn publish(
    pool: &SqlitePool,
    activity: &Activity,
    scheduled_for: &str,
) -> std::result::Result<AcceptedEvent, String> {
    if activity.action != ACTION_PUBLISH_EVENT {
        return Err(format!("unsupported_action: {}", activity.action));
    }

    let body =
        serde_json::to_vec(&activity.payload).map_err(|err| format!("invalid_payload: {err}"))?;
    // Same rule as `db::activities`: `null` headers mean no headers at all.
    let headers = match activity.headers.as_ref() {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(value.to_string()),
    };

    // Same key on every attempt of the same slot, so a retried tick can never double publish.
    let idempotency = format!("activity:{}:{scheduled_for}", activity.slug);
    let cache = SubscriberCache::new();

    let result = service::ingest_event(
        pool,
        &cache,
        None,
        &activity.topic,
        &body,
        headers.as_deref(),
        Some(idempotency.as_str()),
        "",
    )
    .await;

    match result {
        Ok(accepted) => Ok(accepted),
        Err(ErrorIngestao::TopicNotFound) => Err("topic_not_found".to_string()),
        Err(ErrorIngestao::InvalidSignature) => Err("invalid_signature".to_string()),
        Err(ErrorIngestao::Internal(err)) => Err(err.to_string()),
    }
}

/// True when any link of the error chain is a SQLite `UNIQUE` violation — how a second writer for
/// the same slot announces itself through `activity_runs`.
fn is_unique_violation(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<sqlx::Error>()
            .and_then(|err| err.as_database_error())
            .map(|err| err.is_unique_violation())
            .unwrap_or(false)
    })
}
