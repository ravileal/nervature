//! Durable storage for pipeline events (`pipeline_run_events`).
//!
//! `id` (AUTOINCREMENT) is the durable cursor. `payload` stores the full JSON envelope so
//! replay/SSE can re-emit without recomputing. `blocked_on` is carried inside `payload`.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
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
    let mut last_err = None;
    for attempt in 0..3 {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(25 * attempt as u64)).await;
        }
        let mut tx = match pool.begin().await.context("begin pipeline event tx") {
            Ok(tx) => tx,
            Err(e) => { last_err = Some(e); continue; }
        };
        let row = match record_event_tx(&mut tx, now, event).await {
            Ok(ev) => ev,
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("database is locked") || msg.contains("SQLITE_BUSY") {
                    last_err = Some(e);
                    continue;
                }
                return Err(e);
            }
        };
        match tx.commit().await.context("commit pipeline event tx") {
            Ok(()) => return Ok(row),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("database is locked") || msg.contains("SQLITE_BUSY") {
                    last_err = Some(e);
                    continue;
                }
                return Err(e);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("record_event failed")))
}

pub async fn record_event_tx(
    tx: &mut Transaction<'_, Sqlite>,
    now: &str,
    event: &NewPipelineEvent<'_>,
) -> Result<PipelineEvent> {
    record_event_conn(&mut **tx, now, event).await
}

pub async fn record_event_conn(
    conn: &mut sqlx::SqliteConnection,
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
    .fetch_one(&mut *conn)
    .await
    .with_context(|| format!("inserting pipeline event {}", event.r#type))?;

    let row = sqlx::query(
        "SELECT id, ts, type, run_id, pipeline, service, stack, environment, \"commit\", stage, status, error, code, payload \
         FROM pipeline_run_events WHERE id = ?",
    )
    .bind(id)
    .fetch_one(&mut *conn)
    .await
    .context("reading inserted pipeline event")?;
    let event = row_to_event(row)?;
    enqueue_deliveries_for_event_conn(conn, now, &event).await?;
    Ok(event)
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
    let mut last_err = None;
    for attempt in 0..3 {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(25 * attempt as u64)).await;
        }
        let mut tx = match pool.begin().await.context("begin run event tx") {
            Ok(tx) => tx,
            Err(e) => { last_err = Some(e); continue; }
        };
        let ev = match record_run_event_tx(&mut tx, now, run_id, typ, stage, status, error, code, blocked_on).await {
            Ok(ev) => ev,
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("database is locked") || msg.contains("SQLITE_BUSY") {
                    last_err = Some(e);
                    continue;
                }
                return Err(e);
            }
        };
        match tx.commit().await.context("commit run event tx") {
            Ok(()) => return Ok(ev),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("database is locked") || msg.contains("SQLITE_BUSY") {
                    last_err = Some(e);
                    continue;
                }
                return Err(e);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("record_run_event_pool failed")))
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


#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq)]
pub struct SubscriptionFilters {
    pub pipeline: Option<String>,
    pub service: Option<String>,
    pub stack: Option<String>,
    pub environment: Option<String>,
    pub run_id: Option<i64>,
    pub status: Option<String>,
    pub types: Option<Vec<String>>,
}

impl SubscriptionFilters {
    pub fn normalized(mut self) -> Self {
        fn norm(v: Option<String>) -> Option<String> {
            v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
        }
        self.pipeline = norm(self.pipeline);
        self.service = norm(self.service);
        self.stack = norm(self.stack);
        self.environment = norm(self.environment);
        self.status = norm(self.status);
        self.types = self.types.map(|types| {
            types
                .into_iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
        }).filter(|v| !v.is_empty());
        self
    }

    pub fn matches_event(&self, event: &PipelineEvent) -> bool {
        if let Some(v) = &self.pipeline {
            if event.pipeline.as_deref() != Some(v.as_str()) { return false; }
        }
        if let Some(v) = &self.service {
            if event.service.as_deref() != Some(v.as_str()) { return false; }
        }
        if let Some(v) = &self.stack {
            if event.stack.as_deref() != Some(v.as_str()) { return false; }
        }
        if let Some(v) = &self.environment {
            if event.environment.as_deref() != Some(v.as_str()) { return false; }
        }
        if let Some(v) = self.run_id {
            if event.run_id != Some(v) { return false; }
        }
        if let Some(v) = &self.status {
            if event.status.as_deref() != Some(v.as_str()) { return false; }
        }
        if let Some(types) = &self.types {
            if !types.iter().any(|t| t == &event.r#type) { return false; }
        }
        true
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct NewSubscription {
    pub name: Option<String>,
    pub channel_kind: String,
    pub channel: String,
    pub filters: Value,
    pub secret: Option<String>,
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PipelineEventSubscription {
    pub id: i64,
    pub name: Option<String>,
    pub channel_kind: String,
    pub channel: String,
    pub filters: Value,
    pub enabled: bool,
    pub idempotency_key: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(skip_serializing)]
    pub secret: Option<String>,
}

fn row_to_subscription(row: sqlx::sqlite::SqliteRow) -> Result<PipelineEventSubscription> {
    let filters_text: String = row.try_get("filters")?;
    let filters: Value = serde_json::from_str(&filters_text).unwrap_or_else(|_| serde_json::json!({}));
    let enabled_i: i64 = row.try_get("enabled")?;
    Ok(PipelineEventSubscription {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        channel_kind: row.try_get("channel_kind")?,
        channel: row.try_get("channel")?,
        filters,
        enabled: enabled_i != 0,
        idempotency_key: row.try_get("idempotency_key")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        secret: row.try_get("secret")?,
    })
}

pub async fn create_subscription(
    pool: &SqlitePool,
    now: &str,
    new: &NewSubscription,
) -> Result<(PipelineEventSubscription, bool)> {
    let filters_text = serde_json::to_string(&new.filters).unwrap_or_else(|_| "{}".to_string());
    let mut tx = pool.begin().await.context("begin create subscription tx")?;
    let inserted: Option<i64> = sqlx::query_scalar(
        "INSERT INTO pipeline_event_subscriptions \
         (name, channel_kind, channel, filters, secret, enabled, idempotency_key, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6, ?7, ?7) \
         ON CONFLICT(idempotency_key) DO NOTHING \
         RETURNING id",
    )
    .bind(new.name.as_deref())
    .bind(&new.channel_kind)
    .bind(&new.channel)
    .bind(&filters_text)
    .bind(new.secret.as_deref())
    .bind(new.idempotency_key.as_deref())
    .bind(now)
    .fetch_optional(&mut *tx)
    .await
    .context("inserting pipeline event subscription")?;

    let (id, created) = if let Some(id) = inserted {
        (id, true)
    } else if let Some(key) = new.idempotency_key.as_deref() {
        let id: i64 = sqlx::query_scalar(
            "SELECT id FROM pipeline_event_subscriptions WHERE idempotency_key = ?",
        )
        .bind(key)
        .fetch_one(&mut *tx)
        .await
        .context("loading existing subscription by idempotency_key")?;
        (id, false)
    } else {
        // no key and no row returned should not happen
        anyhow::bail!("subscription insert returned no id");
    };

    let row = sqlx::query(
        "SELECT id, name, channel_kind, channel, filters, secret, enabled, idempotency_key, created_at, updated_at \
         FROM pipeline_event_subscriptions WHERE id = ?",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await
    .context("reading subscription")?;
    tx.commit().await.context("commit create subscription tx")?;
    Ok((row_to_subscription(row)?, created))
}

pub async fn list_subscriptions(pool: &SqlitePool) -> Result<Vec<PipelineEventSubscription>> {
    let rows = sqlx::query(
        "SELECT id, name, channel_kind, channel, filters, secret, enabled, idempotency_key, created_at, updated_at \
         FROM pipeline_event_subscriptions ORDER BY id ASC",
    )
    .fetch_all(pool)
    .await
    .context("listing pipeline event subscriptions")?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(row_to_subscription(row)?);
    }
    Ok(out)
}

pub async fn get_subscription(pool: &SqlitePool, id: i64) -> Result<Option<PipelineEventSubscription>> {
    let row = sqlx::query(
        "SELECT id, name, channel_kind, channel, filters, secret, enabled, idempotency_key, created_at, updated_at \
         FROM pipeline_event_subscriptions WHERE id = ?",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .context("loading pipeline event subscription")?;
    match row {
        Some(r) => Ok(Some(row_to_subscription(r)?)),
        None => Ok(None),
    }
}

/// Deletes a subscription and its pending deliveries. Returns true if a row existed.
pub async fn delete_subscription(pool: &SqlitePool, id: i64) -> Result<bool> {
    let mut tx = pool.begin().await.context("begin delete subscription tx")?;
    // remove pending deliveries first (spec: "deliveries pendentes removidas no DELETE")
    sqlx::query("DELETE FROM pipeline_event_deliveries WHERE subscription_id = ? AND status = 'pending'")
        .bind(id)
        .execute(&mut *tx)
        .await
        .context("deleting pending deliveries for subscription")?;
    // also remove other deliveries tied to subscription to keep FK-like cleanliness
    sqlx::query("DELETE FROM pipeline_event_deliveries WHERE subscription_id = ?")
        .bind(id)
        .execute(&mut *tx)
        .await
        .context("deleting deliveries for subscription")?;
    let res = sqlx::query("DELETE FROM pipeline_event_subscriptions WHERE id = ?")
        .bind(id)
        .execute(&mut *tx)
        .await
        .context("deleting pipeline event subscription")?;
    tx.commit().await.context("commit delete subscription tx")?;
    Ok(res.rows_affected() > 0)
}

pub async fn enqueue_delivery(pool: &SqlitePool, now: &str, subscription_id: i64, event_id: i64) -> Result<bool> {
    let res = sqlx::query(
        "INSERT INTO pipeline_event_deliveries (subscription_id, event_id, status, attempts, last_error, created_at, delivered_at) \
         VALUES (?1, ?2, 'pending', 0, NULL, ?3, NULL) \
         ON CONFLICT(subscription_id, event_id) DO NOTHING",
    )
    .bind(subscription_id)
    .bind(event_id)
    .bind(now)
    .execute(pool)
    .await
    .context("enqueue pipeline event delivery")?;
    Ok(res.rows_affected() > 0)
}

async fn enqueue_deliveries_for_event_conn(
    conn: &mut sqlx::SqliteConnection,
    now: &str,
    event: &PipelineEvent,
) -> Result<u64> {
    let rows = sqlx::query(
        "SELECT id, name, channel_kind, channel, filters, secret, enabled, idempotency_key, created_at, updated_at \
         FROM pipeline_event_subscriptions WHERE enabled = 1 ORDER BY id ASC",
    )
    .fetch_all(&mut *conn)
    .await
    .context("listing active subscriptions for event enqueue")?;

    let mut enqueued = 0u64;
    for row in rows {
        let sub = row_to_subscription(row)?;
        let filters: SubscriptionFilters = serde_json::from_value(sub.filters.clone()).unwrap_or_default();
        let filters = filters.normalized();
        if !filters.matches_event(event) {
            continue;
        }
        let res = sqlx::query(
            "INSERT INTO pipeline_event_deliveries (subscription_id, event_id, status, attempts, last_error, created_at, delivered_at) \
             VALUES (?1, ?2, 'pending', 0, NULL, ?3, NULL) \
             ON CONFLICT(subscription_id, event_id) DO NOTHING",
        )
        .bind(sub.id)
        .bind(event.id)
        .bind(now)
        .execute(&mut *conn)
        .await
        .context("enqueue pipeline event delivery")?;
        enqueued += res.rows_affected();
    }
    Ok(enqueued)
}

#[derive(Debug, Clone)]
pub struct PendingDelivery {
    pub delivery_id: i64,
    pub subscription_id: i64,
    pub event_id: i64,
    pub attempts: i64,
    pub channel_kind: String,
    pub channel: String,
    pub secret: Option<String>,
    pub event: PipelineEvent,
}

pub async fn list_pending_deliveries(pool: &SqlitePool, limit: i64) -> Result<Vec<PendingDelivery>> {
    let rows = sqlx::query(
        "SELECT d.id as delivery_id, d.subscription_id, d.event_id, d.attempts, \
                s.channel_kind, s.channel, s.secret, \
                e.id as e_id, e.ts, e.type, e.run_id, e.pipeline, e.service, e.stack, e.environment, e.\"commit\" as e_commit, e.stage, e.status, e.error, e.code, e.payload \
         FROM pipeline_event_deliveries d \
         JOIN pipeline_event_subscriptions s ON s.id = d.subscription_id \
         JOIN pipeline_run_events e ON e.id = d.event_id \
         WHERE d.status = 'pending' AND s.enabled = 1 \
         ORDER BY d.id ASC LIMIT ?",
    )
    .bind(limit)
    .fetch_all(pool)
    .await
    .context("listing pending pipeline deliveries")?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let payload_text: String = row.try_get("payload")?;
        let payload: Value = serde_json::from_str(&payload_text).unwrap_or(Value::Null);
        let blocked_on = payload.get("blocked_on").cloned().filter(|v| !v.is_null());
        let event = PipelineEvent {
            id: row.try_get("e_id")?,
            r#type: row.try_get("type")?,
            timestamp: row.try_get("ts")?,
            run_id: row.try_get("run_id")?,
            pipeline: row.try_get("pipeline")?,
            service: row.try_get("service")?,
            stack: row.try_get("stack")?,
            environment: row.try_get("environment")?,
            commit: row.try_get("e_commit")?,
            stage: row.try_get("stage")?,
            status: row.try_get("status")?,
            error: row.try_get("error")?,
            code: row.try_get("code")?,
            blocked_on,
            payload,
        };
        out.push(PendingDelivery {
            delivery_id: row.try_get("delivery_id")?,
            subscription_id: row.try_get("subscription_id")?,
            event_id: row.try_get("event_id")?,
            attempts: row.try_get("attempts")?,
            channel_kind: row.try_get("channel_kind")?,
            channel: row.try_get("channel")?,
            secret: row.try_get("secret")?,
            event,
        });
    }
    Ok(out)
}

pub async fn mark_delivery_delivered(pool: &SqlitePool, delivery_id: i64, now: &str) -> Result<()> {
    sqlx::query(
        "UPDATE pipeline_event_deliveries SET status='delivered', delivered_at=?, last_error=NULL WHERE id=? AND status='pending'",
    )
    .bind(now)
    .bind(delivery_id)
    .execute(pool)
    .await
    .context("marking delivery delivered")?;
    Ok(())
}

pub async fn mark_delivery_retry(pool: &SqlitePool, delivery_id: i64, attempts: i64, err: &str) -> Result<()> {
    sqlx::query(
        "UPDATE pipeline_event_deliveries SET status='pending', attempts=?, last_error=? WHERE id=? AND status='pending'",
    )
    .bind(attempts)
    .bind(err)
    .bind(delivery_id)
    .execute(pool)
    .await
    .context("marking delivery retry")?;
    Ok(())
}

pub async fn mark_delivery_failed(pool: &SqlitePool, delivery_id: i64, attempts: i64, err: &str) -> Result<()> {
    sqlx::query(
        "UPDATE pipeline_event_deliveries SET status='failed', attempts=?, last_error=? WHERE id=? AND status='pending'",
    )
    .bind(attempts)
    .bind(err)
    .bind(delivery_id)
    .execute(pool)
    .await
    .context("marking delivery failed")?;
    Ok(())
}
