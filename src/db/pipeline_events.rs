//! Durable storage for pipeline events (`pipeline_run_events`).
//!
//! `id` (AUTOINCREMENT) is the durable cursor. `payload` stores the full JSON envelope so
//! replay/SSE can re-emit without recomputing. `blocked_on` is carried inside `payload`.

use anyhow::{Context, Result};
use serde_json::Value;
use sqlx::{Row, Sqlite, SqlitePool, Transaction};

use crate::pipeline_events::{NewPipelineEvent, PipelineEvent, PipelineEventFilter, PipelineEventPage};

fn row_to_event(row: sqlx::sqlite::SqliteRow) -> Result<PipelineEvent> {
    let payload_text: String = row.try_get("payload")?;
    let payload: Value = serde_json::from_str(&payload_text).unwrap_or(Value::Null);
    let blocked_on = payload.get("blocked_on").cloned().filter(|v| !v.is_null());
    Ok(PipelineEvent {
        id: row.try_get("id")?,
        r#type: row.try_get("type")?,
        timestamp: row.try_get("ts")?,
        run_id: row.try_get("run_id")?,
        pipeline: row.try_get("pipeline")?,
        service: row.try_get("service")?,
        stack: row.try_get("stack")?,
        environment: row.try_get("environment")?,
        commit: row.try_get("commit")?,
        stage: row.try_get("stage")?,
        status: row.try_get("status")?,
        error: row.try_get("error")?,
        code: row.try_get("code")?,
        blocked_on,
        payload,
    })
}

pub async fn record_event(
    pool: &SqlitePool,
    now: &str,
    event: &NewPipelineEvent<'_>,
) -> Result<PipelineEvent> {
    let mut tx = pool.begin().await.context("begin pipeline event tx")?;
    let row = record_event_tx(&mut tx, now, event).await?;
    tx.commit().await.context("commit pipeline event tx")?;
    Ok(row)
}

pub async fn record_event_tx(
    tx: &mut Transaction<'_, Sqlite>,
    now: &str,
    event: &NewPipelineEvent<'_>,
) -> Result<PipelineEvent> {
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO pipeline_run_events \
         (ts, type, run_id, pipeline, service, stack, environment, \"commit\", stage, status, error, code, payload) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13) \
         RETURNING id",
    )
    .bind(now)
    .bind(event.r#type)
    .bind(event.run_id)
    .bind(event.pipeline)
    .bind(event.service)
    .bind(event.stack)
    .bind(event.environment)
    .bind(event.commit)
    .bind(event.stage)
    .bind(event.status)
    .bind(event.error)
    .bind(event.code)
    .bind(event.payload)
    .fetch_one(&mut **tx)
    .await
    .with_context(|| format!("inserting pipeline event {}", event.r#type))?;

    let row = sqlx::query(
        "SELECT id, ts, type, run_id, pipeline, service, stack, environment, \"commit\", stage, status, error, code, payload \
         FROM pipeline_run_events WHERE id = ?",
    )
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .context("reading inserted pipeline event")?;
    row_to_event(row)
}

#[derive(Debug, Clone)]
pub struct RunCtx {
    pub run_id: i64,
    pub pipeline: String,
    pub service: Option<String>,
    pub stack: Option<String>,
    pub environment: Option<String>,
    pub commit: Option<String>,
    pub status: String,
    pub error: Option<String>,
    pub blocked_on: Option<String>,
}

pub async fn load_run_ctx_tx(tx: &mut Transaction<'_, Sqlite>, run_id: i64) -> Result<RunCtx> {
    let row = sqlx::query(
        "SELECT r.id as run_id, p.slug as pipeline, p.queue as queue, \
                r.environment, r.\"commit\" as commit_sha, r.status, r.error, r.blocked_on \
         FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id WHERE r.id = ?",
    )
    .bind(run_id)
    .fetch_one(&mut **tx)
    .await
    .with_context(|| format!("loading pipeline event context for run {run_id}"))?;
    let queue_raw: Option<String> = row.try_get("queue").ok();
    let q = queue_raw
        .as_deref()
        .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
        .unwrap_or(serde_json::Value::Null);
    let service = q
        .get("service")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .filter(|s| !s.is_empty());
    let stack = q
        .get("stack")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .filter(|s| !s.is_empty());
    Ok(RunCtx {
        run_id: row.try_get("run_id")?,
        pipeline: row.try_get("pipeline")?,
        service,
        stack,
        environment: row.try_get("environment")?,
        commit: row.try_get("commit_sha")?,
        status: row.try_get("status")?,
        error: row.try_get("error")?,
        blocked_on: row.try_get("blocked_on")?,
    })
}

pub fn build_payload(
    typ: &str,
    now: &str,
    ctx: &RunCtx,
    stage: Option<&str>,
    status: Option<&str>,
    error: Option<&str>,
    code: Option<&str>,
    blocked_on: Option<&str>,
) -> String {
    let blocked_on_val = blocked_on.and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok());
    serde_json::json!({
        "type": typ,
        "timestamp": now,
        "run_id": ctx.run_id,
        "pipeline": ctx.pipeline,
        "service": ctx.service,
        "stack": ctx.stack,
        "environment": ctx.environment,
        "commit": ctx.commit,
        "stage": stage,
        "status": status,
        "error": error,
        "code": code,
        "blocked_on": blocked_on_val,
    })
    .to_string()
}

pub async fn record_run_event_tx(
    tx: &mut Transaction<'_, Sqlite>,
    now: &str,
    run_id: i64,
    typ: &str,
    stage: Option<&str>,
    status: Option<&str>,
    error: Option<&str>,
    code: Option<&str>,
    blocked_on_override: Option<Option<&str>>,
) -> Result<PipelineEvent> {
    let ctx = load_run_ctx_tx(tx, run_id).await?;
    let blocked_on = match blocked_on_override {
        Some(v) => v,
        None => ctx.blocked_on.as_deref(),
    };
    let payload = build_payload(typ, now, &ctx, stage, status, error, code, blocked_on);
    let ev = NewPipelineEvent {
        r#type: typ,
        run_id: Some(ctx.run_id),
        pipeline: Some(&ctx.pipeline),
        service: ctx.service.as_deref(),
        stack: ctx.stack.as_deref(),
        environment: ctx.environment.as_deref(),
        commit: ctx.commit.as_deref(),
        stage,
        status,
        error,
        code,
        blocked_on,
        payload: &payload,
    };
    record_event_tx(tx, now, &ev).await
}

pub async fn record_run_event_pool(
    pool: &SqlitePool,
    now: &str,
    run_id: i64,
    typ: &str,
    stage: Option<&str>,
    status: Option<&str>,
    error: Option<&str>,
    code: Option<&str>,
    blocked_on: Option<Option<&str>>,
) -> Result<PipelineEvent> {
    let mut tx = pool.begin().await.context("begin run event tx")?;
    let ev = record_run_event_tx(&mut tx, now, run_id, typ, stage, status, error, code, blocked_on).await?;
    tx.commit().await.context("commit run event tx")?;
    Ok(ev)
}

pub async fn list_events(
    pool: &SqlitePool,
    filter: &PipelineEventFilter,
) -> Result<PipelineEventPage> {
    let limit = filter.limit.clamp(1, 500);
    let fetch_limit = limit + 1;

    let mut qb: sqlx::QueryBuilder<Sqlite> = sqlx::QueryBuilder::new(
        "SELECT id, ts, type, run_id, pipeline, service, stack, environment, \"commit\", stage, status, error, code, payload \
         FROM pipeline_run_events WHERE id > ",
    );
    qb.push_bind(filter.since);
    if let Some(v) = &filter.pipeline {
        qb.push(" AND pipeline = ").push_bind(v.clone());
    }
    if let Some(v) = &filter.service {
        qb.push(" AND service = ").push_bind(v.clone());
    }
    if let Some(v) = &filter.stack {
        qb.push(" AND stack = ").push_bind(v.clone());
    }
    if let Some(v) = &filter.environment {
        qb.push(" AND environment = ").push_bind(v.clone());
    }
    if let Some(v) = filter.run_id {
        qb.push(" AND run_id = ").push_bind(v);
    }
    if let Some(v) = &filter.status {
        qb.push(" AND status = ").push_bind(v.clone());
    }
    if let Some(v) = &filter.r#type {
        qb.push(" AND type = ").push_bind(v.clone());
    }
    if let Some(v) = &filter.stage {
        qb.push(" AND stage = ").push_bind(v.clone());
    }
    qb.push(" ORDER BY id ASC LIMIT ").push_bind(fetch_limit);

    let rows = qb
        .build()
        .fetch_all(pool)
        .await
        .context("listing pipeline events")?;

    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        events.push(row_to_event(row)?);
    }
    let has_more = (events.len() as i64) > limit;
    if has_more {
        events.truncate(limit as usize);
    }
    let next_since = events.last().map(|e| e.id).unwrap_or(filter.since);
    Ok(PipelineEventPage {
        events,
        next_since,
        has_more,
    })
}

/// Removes events older than `days` and their deliveries. `days <= 0` disables.
pub async fn purge_expired(pool: &SqlitePool, now: &str, days: i64) -> Result<u64> {
    if days <= 0 {
        return Ok(0);
    }
    let Some(cutoff_dt) = chrono::DateTime::parse_from_rfc3339(now)
        .ok()
        .map(|dt| dt.with_timezone(&chrono::Utc) - chrono::Duration::days(days))
    else {
        return Ok(0);
    };
    let cutoff = crate::db::formatar(cutoff_dt);

    let mut tx = pool.begin().await.context("begin purge pipeline events tx")?;
    // delete deliveries linked to old events
    sqlx::query(
        "DELETE FROM pipeline_event_deliveries WHERE event_id IN (SELECT id FROM pipeline_run_events WHERE ts < ?)",
    )
    .bind(&cutoff)
    .execute(&mut *tx)
    .await
    .context("purging pipeline event deliveries")?;

    let res = sqlx::query("DELETE FROM pipeline_run_events WHERE ts < ?")
        .bind(&cutoff)
        .execute(&mut *tx)
        .await
        .context("purging pipeline events")?;
    tx.commit().await.context("commit purge pipeline events")?;
    Ok(res.rows_affected())
}
