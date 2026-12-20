//! Durable queue primitives: exclusive resource locks with leases, atomic claim/waiting
//! transitions and cooperative/immediate cancellation.
//!
//! Every timestamp parameter (`now`, `ttl_ms` -> `expires_at`) is an RFC3339 UTC string in the same
//! canonical format produced by `db::now()` (`YYYY-MM-DDTHH:MM:SS.ffffffZ`). Inputs are parsed and
//! normalized to that format on entry so lexical comparison in SQLite matches chronological order.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration, Utc};
use sqlx::{Row, SqliteConnection, SqlitePool};

use crate::db::formatar;
use crate::pipeline_queue::normalize_locks;

/// A resource currently held by another live run (or another run's unexpired lease).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockBlocker {
    pub resource: String,
    pub run_id: i64,
    pub pipeline: String,
    pub expires_at: String,
}

/// One row of `pipeline_run_locks` joined with the holder's pipeline slug.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct LockRow {
    pub resource: String,
    pub run_id: i64,
    pub pipeline: String,
    pub acquired_at: String,
    pub renewed_at: String,
    pub expires_at: String,
}

/// Outcome of `acquire_locks` / `claim_run_with_locks`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockAcquire {
    Acquired,
    /// One or more resources are held by another run with `expires_at > now`. Empty when a claim
    /// found the run missing or outside the claimable statuses.
    Busy(Vec<LockBlocker>),
}

/// Outcome of `request_cancel`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelOutcome {
    NotFound,
    Conflict(String),
    /// Run was already cancelled (idempotent).
    AlreadyCancelled,
    CancelledImmediate,
    Requested,
}

const WAITING_STATUSES: [&str; 2] = ["waiting_dependencies", "waiting_lock"];
const CLAIMABLE_STATUSES: [&str; 3] = ["queued", "waiting_dependencies", "waiting_lock"];
const ACTIVE_STATUSES: [&str; 2] = ["running", "waiting"];

fn parse_now(now: &str) -> Result<(String, DateTime<Utc>)> {
    let parsed = DateTime::parse_from_rfc3339(now)
        .with_context(|| format!("invalid RFC3339 timestamp: {now}"))?
        .with_timezone(&Utc);
    Ok((formatar(parsed), parsed))
}

fn expires_at(now: DateTime<Utc>, ttl_ms: u64) -> String {
    let ms = ttl_ms.min(i64::MAX as u64) as i64;
    formatar(now + Duration::milliseconds(ms))
}

/// Acquires all `resources` for `run_id` inside an already-open transaction/connection.
/// All-or-none: any blocker leaves the table untouched.
async fn acquire_locks_on(
    conn: &mut SqliteConnection,
    run_id: i64,
    resources: &[String],
    now: &str,
    expires: &str,
) -> Result<LockAcquire> {
    let normalized = normalize_locks(resources);
    if normalized.is_empty() {
        return Ok(LockAcquire::Acquired);
    }

    let mut blockers = Vec::new();
    for resource in &normalized {
        let existing: Option<(String, i64, String, String)> = sqlx::query_as(
            "SELECT l.resource, l.run_id, COALESCE(p.slug, ''), l.expires_at \
             FROM pipeline_run_locks l \
             LEFT JOIN pipeline_runs r ON r.id = l.run_id \
             LEFT JOIN pipelines p ON p.id = r.pipeline_id \
             WHERE l.resource = ?",
        )
        .bind(resource)
        .fetch_optional(&mut *conn)
        .await
        .with_context(|| format!("inspecionando lock {resource}"))?;

        if let Some((res, holder, pipeline, holder_expires)) = existing {
            // Same run re-acquiring its own live lock is not a blocker. An expired lease of
            // another run is stale and may be taken over.
            if holder != run_id && holder_expires > now.to_string() {
                blockers.push(LockBlocker {
                    resource: res,
                    run_id: holder,
                    pipeline,
                    expires_at: holder_expires,
                });
            }
        }
    }

    if !blockers.is_empty() {
        return Ok(LockAcquire::Busy(blockers));
    }

    for resource in &normalized {
        sqlx::query(
            "INSERT INTO pipeline_run_locks \
             (resource, run_id, acquired_at, renewed_at, expires_at) \
             VALUES (?1, ?2, ?3, ?3, ?4) \
             ON CONFLICT(resource) DO UPDATE SET \
                 run_id = excluded.run_id, \
                 acquired_at = excluded.acquired_at, \
                 renewed_at = excluded.renewed_at, \
                 expires_at = excluded.expires_at",
        )
        .bind(resource)
        .bind(run_id)
        .bind(now)
        .bind(expires)
        .execute(&mut *conn)
        .await
        .with_context(|| format!("adquirindo lock {resource}"))?;
    }
    Ok(LockAcquire::Acquired)
}

/// Acquires every normalized resource or none. A lock held by another run with
/// `expires_at > now` produces `Busy` naming all blockers; no lock is written in that case.
pub async fn acquire_locks(
    pool: &SqlitePool,
    run_id: i64,
    resources: &[String],
    ttl_ms: u64,
    now: &str,
) -> Result<LockAcquire> {
    let (now, dt) = parse_now(now)?;
    let expires = expires_at(dt, ttl_ms);
    let mut conn = pool
        .acquire()
        .await
        .context("adquirindo conexao para lock")?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .context("iniciando transacao de lock")?;

    let result = acquire_locks_on(&mut conn, run_id, resources, &now, &expires).await;
    match result {
        Ok(outcome) => {
            sqlx::query("COMMIT")
                .execute(&mut *conn)
                .await
                .context("confirmando transacao de lock")?;
            Ok(outcome)
        }
        Err(err) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(err)
        }
    }
}

/// Promotes `run_id` from `queued|waiting_dependencies|waiting_lock` to `running` while acquiring
/// all its locks in the same `BEGIN IMMEDIATE` transaction.
///
/// A missing run, a run outside those statuses or a busy resource leaves the run and its waiting
/// metadata untouched; busy returns `Busy(blockers)` (empty blockers for a non-claimable run).
pub async fn claim_run_with_locks(
    pool: &SqlitePool,
    run_id: i64,
    resources: &[String],
    ttl_ms: u64,
    now: &str,
) -> Result<LockAcquire> {
    let (outcome, _ev) = claim_run_with_locks_with_event(pool, run_id, resources, ttl_ms, now).await?;
    Ok(outcome)
}

pub async fn claim_run_with_locks_with_event(
    pool: &SqlitePool,
    run_id: i64,
    resources: &[String],
    ttl_ms: u64,
    now: &str,
) -> Result<(LockAcquire, Option<crate::pipeline_events::PipelineEvent>)> {
    let (now, dt) = parse_now(now)?;
    let expires = expires_at(dt, ttl_ms);
    let mut conn = pool
        .acquire()
        .await
        .context("adquirindo conexao para claim")?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .context("iniciando transacao de claim")?;

    let result: Result<(LockAcquire, Option<crate::pipeline_events::PipelineEvent>)> = async {
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
                .bind(run_id)
                .fetch_optional(&mut *conn)
                .await
                .with_context(|| format!("lendo status do run {run_id}"))?;
        let Some(status) = status else {
            return Ok((LockAcquire::Busy(Vec::new()), None));
        };
        if !CLAIMABLE_STATUSES.contains(&status.as_str()) {
            return Ok((LockAcquire::Busy(Vec::new()), None));
        }

        let outcome = acquire_locks_on(&mut conn, run_id, resources, &now, &expires).await?;
        if !matches!(outcome, LockAcquire::Acquired) {
            return Ok((outcome, None));
        }

        let updated = sqlx::query(
            "UPDATE pipeline_runs \
             SET status = 'running', started_at = ?1, waiting_reason = NULL, blocked_on = NULL \
             WHERE id = ?2 AND status IN ('queued','waiting_dependencies','waiting_lock')",
        )
        .bind(&now)
        .bind(run_id)
        .execute(&mut *conn)
        .await
        .with_context(|| format!("promovendo run {run_id} para running"))?;
        if updated.rows_affected() != 1 {
            return Err(anyhow::anyhow!(
                "run {run_id} changed status during claim; expected exactly one row"
            ));
        }

        // Record pipeline.started in the same transaction as the claim.
        // If the run row disappeared mid-claim (e.g. a test trigger), skip the event but keep
        // the claim commit so the worker can handle the missing run gracefully.
        let maybe_row = sqlx::query(
            "SELECT r.id as run_id, p.slug as pipeline, p.queue as queue, \
                    r.environment, r.\"commit\" as commit_sha, r.status, r.error, r.blocked_on \
             FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id WHERE r.id = ?",
        )
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await
        .with_context(|| format!("loading run ctx for started event {run_id}"))?;
        let started_event = if let Some(row) = maybe_row {
            let queue_raw: Option<String> = row.try_get("queue").ok();
            let qv = queue_raw
                .as_deref()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                .unwrap_or(serde_json::Value::Null);
            let service = qv.get("service").and_then(|v| v.as_str()).map(|s| s.to_string()).filter(|s| !s.is_empty());
            let stack = qv.get("stack").and_then(|v| v.as_str()).map(|s| s.to_string()).filter(|s| !s.is_empty());
            let ctx = crate::db::pipeline_events::RunCtx {
                run_id,
                pipeline: row.try_get("pipeline")?,
                service,
                stack,
                environment: row.try_get("environment")?,
                commit: row.try_get("commit_sha")?,
                status: row.try_get("status")?,
                error: row.try_get("error")?,
                blocked_on: row.try_get("blocked_on")?,
            };
            let payload = crate::db::pipeline_events::build_payload("pipeline.started", &now, &ctx, None, Some("running"), None, None, None);
            let ev = crate::pipeline_events::NewPipelineEvent {
                r#type: "pipeline.started",
                run_id: Some(run_id),
                pipeline: Some(&ctx.pipeline),
                service: ctx.service.as_deref(),
                stack: ctx.stack.as_deref(),
                environment: ctx.environment.as_deref(),
                commit: ctx.commit.as_deref(),
                stage: None,
                status: Some("running"),
                error: None,
                code: None,
                blocked_on: None,
                payload: &payload,
            };
            let ev_id: i64 = sqlx::query_scalar(
                "INSERT INTO pipeline_run_events \
                 (ts, type, run_id, pipeline, service, stack, environment, \"commit\", stage, status, error, code, payload) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13) RETURNING id",
            )
            .bind(&now)
            .bind(ev.r#type)
            .bind(ev.run_id)
            .bind(ev.pipeline)
            .bind(ev.service)
            .bind(ev.stack)
            .bind(ev.environment)
            .bind(ev.commit)
            .bind(ev.stage)
            .bind(ev.status)
            .bind(ev.error)
            .bind(ev.code)
            .bind(ev.payload)
            .fetch_one(&mut *conn)
            .await
            .context("inserting pipeline.started event")?;
            let row2 = sqlx::query(
                "SELECT id, ts, type, run_id, pipeline, service, stack, environment, \"commit\", stage, status, error, code, payload \
                 FROM pipeline_run_events WHERE id = ?",
            )
            .bind(ev_id)
            .fetch_one(&mut *conn)
            .await
            .context("reading pipeline.started event")?;
            let payload_text: String = row2.try_get("payload")?;
            let payload_val: serde_json::Value = serde_json::from_str(&payload_text).unwrap_or(serde_json::Value::Null);
            Some(crate::pipeline_events::PipelineEvent {
                id: row2.try_get("id")?,
                r#type: row2.try_get("type")?,
                timestamp: row2.try_get("ts")?,
                run_id: row2.try_get("run_id")?,
                pipeline: row2.try_get("pipeline")?,
                service: row2.try_get("service")?,
                stack: row2.try_get("stack")?,
                environment: row2.try_get("environment")?,
                commit: row2.try_get("commit")?,
                stage: row2.try_get("stage")?,
                status: row2.try_get("status")?,
                error: row2.try_get("error")?,
                code: row2.try_get("code")?,
                blocked_on: payload_val.get("blocked_on").cloned().filter(|v| !v.is_null()),
                payload: payload_val,
            })
        } else {
            None
        };

        Ok((LockAcquire::Acquired, started_event))
    }
    .await;

    match result {
        Ok((outcome, ev)) => {
            sqlx::query("COMMIT")
                .execute(&mut *conn)
                .await
                .context("confirmando claim")?;
            Ok((outcome, ev))
        }
        Err(err) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(err)
        }
    }
}

/// Removes expired leases and returns distinct holder run ids that had an expired lease.
/// Does not mutate run/step status; the scheduler decides how to handle holders.
pub async fn expire_locks(pool: &SqlitePool, now: &str) -> Result<Vec<i64>> {
    let (now, _) = parse_now(now)?;
    let mut conn = pool
        .acquire()
        .await
        .context("adquirindo conexao para expirar locks")?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .context("iniciando transacao de expirar locks")?;

    let holders: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT run_id FROM pipeline_run_locks \
         WHERE expires_at <= ? ORDER BY run_id",
    )
    .bind(&now)
    .fetch_all(&mut *conn)
    .await
    .context("listando locks expirados")?;

    if !holders.is_empty() {
        sqlx::query("DELETE FROM pipeline_run_locks WHERE expires_at <= ?")
            .bind(&now)
            .execute(&mut *conn)
            .await
            .context("removendo locks expirados")?;
    }

    sqlx::query("COMMIT")
        .execute(&mut *conn)
        .await
        .context("confirmando expirar locks")?;
    Ok(holders)
}

/// Lists distinct holder run ids that own at least one expired lease (`expires_at <= now`).
pub async fn expired_lock_holders(pool: &SqlitePool, now: &str) -> Result<Vec<i64>> {
    let (now, _) = parse_now(now)?;
    sqlx::query_scalar(
        "SELECT DISTINCT run_id FROM pipeline_run_locks \
         WHERE expires_at <= ? ORDER BY run_id",
    )
    .bind(&now)
    .fetch_all(pool)
    .await
    .context("listando holders expirados")
}

/// Atomically closes an expired-lease holder and removes its expired locks.
///
/// If the run is still `running|waiting`, its open running steps are interrupted and the run is
/// marked `failed` with `lock lease expired`. Expired locks for the holder are removed. Idempotent:
/// a terminal holder only loses its expired locks; a renewed/non-expired holder is left untouched.
/// When a run is actually closed as failed, a durable `pipeline.finished` event (code
/// `lock_expired`) is recorded in the same transaction and returned for live publish.
pub async fn close_expired_holder(
    pool: &SqlitePool,
    run_id: i64,
    now: &str,
) -> Result<Option<crate::pipeline_events::PipelineEvent>> {
    let (now, _) = parse_now(now)?;
    let mut tx = pool.begin().await.context("begin close_expired_holder tx")?;

    let result: Result<Option<crate::pipeline_events::PipelineEvent>> = async {
        let has_expired: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pipeline_run_locks WHERE run_id = ? AND expires_at <= ?)",
        )
        .bind(run_id)
        .bind(&now)
        .fetch_one(&mut *tx)
        .await
        .with_context(|| format!("checando locks expirados do holder {run_id}"))?;
        if !has_expired {
            return Ok(None);
        }

        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
                .bind(run_id)
                .fetch_optional(&mut *tx)
                .await
                .with_context(|| format!("lendo status do holder {run_id}"))?;

        let finished_event = if matches!(status.as_deref(), Some("running") | Some("waiting")) {
            sqlx::query(
                "UPDATE pipeline_steps SET status = 'interrupted', error = ?, finished_at = ? \
                 WHERE run_id = ? AND status = 'running'",
            )
            .bind("lock lease expired")
            .bind(&now)
            .bind(run_id)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("interrompendo steps do holder {run_id}"))?;

            sqlx::query(
                "UPDATE pipeline_runs SET status = 'failed', error = ?, finished_at = ? \
                 WHERE id = ? AND status IN ('running','waiting')",
            )
            .bind("lock lease expired")
            .bind(&now)
            .bind(run_id)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("fechando holder {run_id}"))?;

            let ev = crate::db::pipeline_events::record_run_event_tx(
                &mut tx,
                &now,
                run_id,
                "pipeline.finished",
                None,
                Some("failed"),
                Some("lock lease expired"),
                Some("lock_expired"),
                None,
            )
            .await?;
            Some(ev)
        } else {
            None
        };

        // Terminal-or-just-closed holder: remove its expired locks.
        sqlx::query("DELETE FROM pipeline_run_locks WHERE run_id = ? AND expires_at <= ?")
            .bind(run_id)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("removendo locks expirados do holder {run_id}"))?;

        Ok(finished_event)
    }
    .await;

    match result {
        Ok(ev) => {
            tx.commit()
                .await
                .context("confirmando expirar holder")?;
            Ok(ev)
        }
        Err(err) => {
            // tx drops and rolls back
            Err(err)
        }
    }
}

/// Renews every lease whose holder run is in `running|waiting`, setting `renewed_at = now` and
/// `expires_at = now + ttl_ms`. Only non-expired leases are renewed (an expired lease means the
/// holder is abandoned and must be reclaimed by expiry).
pub async fn renew_locks(pool: &SqlitePool, now: &str, ttl_ms: u64) -> Result<u64> {
    let (now, dt) = parse_now(now)?;
    let expires = expires_at(dt, ttl_ms);
    let result = sqlx::query(
        "UPDATE pipeline_run_locks \
         SET renewed_at = ?1, expires_at = ?2 \
         WHERE expires_at > ?1 \
           AND run_id IN (SELECT id FROM pipeline_runs WHERE status IN ('running','waiting'))",
    )
    .bind(&now)
    .bind(&expires)
    .execute(pool)
    .await
    .context("renovando locks")?;
    Ok(result.rows_affected())
}

/// Releases every lock held by `run_id`.
pub async fn release_locks(pool: &SqlitePool, run_id: i64) -> Result<u64> {
    let result = sqlx::query("DELETE FROM pipeline_run_locks WHERE run_id = ?")
        .bind(run_id)
        .execute(pool)
        .await
        .with_context(|| format!("liberando locks do run {run_id}"))?;
    Ok(result.rows_affected())
}

/// Lists locks ordered by resource, with the holder pipeline slug.
pub async fn list_locks(pool: &SqlitePool) -> Result<Vec<LockRow>> {
    sqlx::query_as(
        "SELECT l.resource, l.run_id, COALESCE(p.slug, '') AS pipeline, \
         l.acquired_at, l.renewed_at, l.expires_at \
         FROM pipeline_run_locks l \
         LEFT JOIN pipeline_runs r ON r.id = l.run_id \
         LEFT JOIN pipelines p ON p.id = r.pipeline_id \
         ORDER BY l.resource",
    )
    .fetch_all(pool)
    .await
    .context("listando locks")
}

/// Records a waiting state (`waiting_dependencies` or `waiting_lock`) only from a non-terminal
/// queue state (`queued|waiting_dependencies|waiting_lock`). Returns the emitted `pipeline.blocked`
/// event only when status/reason/blocked_on actually changed (once per entry).
pub async fn set_run_waiting(
    pool: &SqlitePool,
    run_id: i64,
    status: &str,
    reason: &str,
    blocked_on_json: Option<&str>,
) -> Result<Option<crate::pipeline_events::PipelineEvent>> {
    if !WAITING_STATUSES.contains(&status) {
        bail!(
            "invalid waiting status '{status}' for run {run_id}: expected waiting_dependencies|waiting_lock"
        );
    }
    let now = crate::db::now();
    let mut tx = pool.begin().await.context("begin set_run_waiting tx")?;
    let result = sqlx::query(
        "UPDATE pipeline_runs \
         SET status = ?1, waiting_reason = ?2, blocked_on = ?3 \
         WHERE id = ?4 \
           AND status IN ('queued','waiting_dependencies','waiting_lock') \
           AND (status IS NOT ?1 OR waiting_reason IS NOT ?2 OR blocked_on IS NOT ?3)",
    )
    .bind(status)
    .bind(reason)
    .bind(blocked_on_json)
    .bind(run_id)
    .execute(&mut *tx)
    .await
    .with_context(|| format!("registrando waiting do run {run_id}"))?;
    let ev = if result.rows_affected() > 0 {
        let code = match status {
            "waiting_dependencies" => Some("dependency_unmet"),
            "waiting_lock" => Some("lock_busy"),
            _ => None,
        };
        Some(crate::db::pipeline_events::record_run_event_tx(
            &mut tx,
            &now,
            run_id,
            "pipeline.blocked",
            None,
            Some(status),
            None,
            code,
            Some(blocked_on_json),
        ).await?)
    } else {
        None
    };
    tx.commit().await.context("commit set_run_waiting tx")?;
    Ok(ev)
}

/// Cancels a run or records a cooperative cancel request.
///
/// - missing run -> `NotFound`
/// - `queued|waiting_dependencies|waiting_lock` -> immediate `cancelled` with `finished_at` and
///   `cancelled_at` set (`CancelledImmediate`)
/// - `running|waiting` -> `cancel_requested = 1` (`Requested`)
/// - terminal statuses -> `Conflict(status)`
pub async fn request_cancel(
    pool: &SqlitePool,
    run_id: i64,
) -> Result<(CancelOutcome, Option<crate::pipeline_events::PipelineEvent>)> {
    let now = crate::db::now();
    let mut conn = pool
        .acquire()
        .await
        .context("adquirindo conexao para cancel")?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .context("iniciando transacao de cancel")?;

    let result: Result<(CancelOutcome, Option<crate::pipeline_events::PipelineEvent>)> = async {
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
                .bind(run_id)
                .fetch_optional(&mut *conn)
                .await
                .with_context(|| format!("lendo status do run {run_id}"))?;
        let Some(status) = status else {
            return Ok((CancelOutcome::NotFound, None));
        };
        if CLAIMABLE_STATUSES.contains(&status.as_str()) {
            sqlx::query(
                "UPDATE pipeline_runs SET status = 'cancelled', finished_at = ?1, cancelled_at = ?1 WHERE id = ?2 AND status IN ('queued','waiting_dependencies','waiting_lock')",
            )
            .bind(&now)
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .with_context(|| format!("cancelando run {run_id} na fila"))?;
            // Queued/waiting runs should not hold locks, but be defensive.
            sqlx::query("DELETE FROM pipeline_run_locks WHERE run_id = ?")
                .bind(run_id)
                .execute(&mut *conn)
                .await
                .with_context(|| format!("liberando locks do run {run_id} cancelado na fila"))?;

            // Durable terminal event in same tx.
            let row = sqlx::query(
                "SELECT r.id as run_id, p.slug as pipeline, p.queue as queue, r.environment, r.\"commit\" as commit_sha, r.status, r.error, r.blocked_on FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id WHERE r.id = ?",
            )
            .bind(run_id)
            .fetch_one(&mut *conn)
            .await
            .with_context(|| format!("loading run ctx for cancel event {run_id}"))?;
            let queue_raw: Option<String> = row.try_get("queue").ok();
            let qv = queue_raw.as_deref().and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok()).unwrap_or(serde_json::Value::Null);
            let service = qv.get("service").and_then(|v| v.as_str()).map(|s| s.to_string()).filter(|s| !s.is_empty());
            let stack = qv.get("stack").and_then(|v| v.as_str()).map(|s| s.to_string()).filter(|s| !s.is_empty());
            let ctx = crate::db::pipeline_events::RunCtx {
                run_id,
                pipeline: row.try_get("pipeline")?,
                service,
                stack,
                environment: row.try_get("environment")?,
                commit: row.try_get("commit_sha")?,
                status: "cancelled".to_string(),
                error: None,
                blocked_on: row.try_get("blocked_on")?,
            };
            let payload = crate::db::pipeline_events::build_payload("pipeline.finished", &now, &ctx, None, Some("cancelled"), None, Some("cancelled"), ctx.blocked_on.as_deref());
            let ev_id: i64 = sqlx::query_scalar(
                "INSERT INTO pipeline_run_events (ts,type,run_id,pipeline,service,stack,environment,\"commit\",stage,status,error,code,payload) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13) RETURNING id",
            )
            .bind(&now)
            .bind("pipeline.finished")
            .bind(Some(run_id))
            .bind(Some(ctx.pipeline.as_str()))
            .bind(ctx.service.as_deref())
            .bind(ctx.stack.as_deref())
            .bind(ctx.environment.as_deref())
            .bind(ctx.commit.as_deref())
            .bind(Option::<&str>::None)
            .bind(Some("cancelled"))
            .bind(Option::<&str>::None)
            .bind(Some("cancelled"))
            .bind(&payload)
            .fetch_one(&mut *conn)
            .await
            .context("inserting pipeline.finished event for immediate cancel")?;
            let row2 = sqlx::query(
                "SELECT id, ts, type, run_id, pipeline, service, stack, environment, \"commit\", stage, status, error, code, payload FROM pipeline_run_events WHERE id = ?",
            )
            .bind(ev_id)
            .fetch_one(&mut *conn)
            .await
            .context("reading immediate cancel event")?;
            let payload_text: String = row2.try_get("payload")?;
            let payload_val: serde_json::Value = serde_json::from_str(&payload_text).unwrap_or(serde_json::Value::Null);
            let ev = crate::pipeline_events::PipelineEvent {
                id: row2.try_get("id")?,
                r#type: row2.try_get("type")?,
                timestamp: row2.try_get("ts")?,
                run_id: row2.try_get("run_id")?,
                pipeline: row2.try_get("pipeline")?,
                service: row2.try_get("service")?,
                stack: row2.try_get("stack")?,
                environment: row2.try_get("environment")?,
                commit: row2.try_get("commit")?,
                stage: row2.try_get("stage")?,
                status: row2.try_get("status")?,
                error: row2.try_get("error")?,
                code: row2.try_get("code")?,
                blocked_on: payload_val.get("blocked_on").cloned().filter(|v| !v.is_null()),
                payload: payload_val,
            };
            return Ok((CancelOutcome::CancelledImmediate, Some(ev)));
        }
        if ACTIVE_STATUSES.contains(&status.as_str()) {
            sqlx::query(
                "UPDATE pipeline_runs SET cancel_requested = 1 WHERE id = ? AND status IN ('running','waiting')",
            )
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .with_context(|| format!("pedindo cancelamento do run {run_id}"))?;
            return Ok((CancelOutcome::Requested, None));
        }
        Ok((CancelOutcome::Conflict(status), None))
    }
    .await;

    match result {
        Ok(outcome) => {
            sqlx::query("COMMIT")
                .execute(&mut *conn)
                .await
                .context("confirmando cancel")?;
            Ok(outcome)
        }
        Err(err) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(err)
        }
    }
}

/// Whether `cancel_requested` is set for the run (`false` when the run does not exist).
pub async fn cancel_requested(pool: &SqlitePool, run_id: i64) -> Result<bool> {
    let flag: Option<i64> =
        sqlx::query_scalar("SELECT cancel_requested FROM pipeline_runs WHERE id = ?")
            .bind(run_id)
            .fetch_optional(pool)
            .await
            .with_context(|| format!("lendo cancel_requested do run {run_id}"))?;
    Ok(flag.unwrap_or(0) != 0)
}

/// Closes a run as `cancelled`: marks running/waiting steps as `cancelled`, sets run status
/// to `cancelled` with `finished_at`/`cancelled_at`, and releases locks. Idempotent for an
/// already-cancelled run (no-op on status/steps).
pub async fn finish_cancelled_run(pool: &SqlitePool, run_id: i64, reason: &str) -> Result<()> {
    let now = crate::db::now();
    let mut conn = pool
        .acquire()
        .await
        .context("adquirindo conexao para cancelar run")?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .context("iniciando transacao de cancelamento")?;

    let result: Result<()> = async {
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
                .bind(run_id)
                .fetch_optional(&mut *conn)
                .await
                .with_context(|| format!("lendo status do run {run_id} para cancelamento"))?;
        let Some(status) = status else {
            return Ok(());
        };
        if matches!(status.as_str(), "succeeded" | "failed" | "interrupted" | "cancelled") {
            // Terminal: do not overwrite; but ensure no stale lock remains.
            sqlx::query("DELETE FROM pipeline_run_locks WHERE run_id = ?")
                .bind(run_id)
                .execute(&mut *conn)
                .await
                .with_context(|| format!("liberando locks de run terminal {run_id}"))?;
            return Ok(());
        }

        sqlx::query(
            "UPDATE pipeline_steps \
             SET status = 'cancelled', error = COALESCE(error, ?1), finished_at = COALESCE(finished_at, ?2) \
             WHERE run_id = ?3 AND status IN ('running', 'waiting')",
        )
        .bind(reason)
        .bind(&now)
        .bind(run_id)
        .execute(&mut *conn)
        .await
        .with_context(|| format!("cancelando steps do run {run_id}"))?;

        sqlx::query(
            "UPDATE pipeline_runs \
             SET status = 'cancelled', error = NULL, finished_at = ?1, cancelled_at = COALESCE(cancelled_at, ?1), \
                 cancel_requested = 1 \
             WHERE id = ?2 AND status NOT IN ('succeeded','failed','interrupted','cancelled')",
        )
        .bind(&now)
        .bind(run_id)
        .execute(&mut *conn)
        .await
        .with_context(|| format!("fechando run {run_id} como cancelled"))?;

        sqlx::query("DELETE FROM pipeline_run_locks WHERE run_id = ?")
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .with_context(|| format!("liberando locks do run cancelado {run_id}"))?;
        Ok(())
    }
    .await;

    match result {
        Ok(()) => {
            sqlx::query("COMMIT")
                .execute(&mut *conn)
                .await
                .context("confirmando cancelamento de run")?;
            Ok(())
        }
        Err(err) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(err)
        }
    }
}
