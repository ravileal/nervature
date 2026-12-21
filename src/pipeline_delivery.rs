//! Delivery worker for pipeline event subscriptions (chat/http).
//!
//! Deliveries are enqueued atomically when events are recorded (`db::pipeline_events`). This
//! worker drains pending rows: chat publishes once via `AgentChatHub`, HTTP POSTs the event JSON
//! with optional HMAC signature. Retries are limited (3 attempts total); duplicates are prevented
//! by the UNIQUE(subscription_id,event_id) row and by only draining `pending` rows.

use anyhow::{Context, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tracing::{warn};

use crate::agent_chat::AgentChatHub;
use crate::db;
use crate::pipeline_events::PipelineEventHub;

pub const DELIVERY_TICK_DEFAULT_MS: u64 = 500;
const MAX_ATTEMPTS: i64 = 3;

pub struct PipelineDeliveryWorker {
    pool: sqlx::SqlitePool,
    chat_hub: AgentChatHub,
    http: reqwest::Client,
    notify: Arc<Notify>,
    shutdown_tx: watch::Sender<bool>,
    handle: Option<JoinHandle<()>>,
}

impl PipelineDeliveryWorker {
    pub fn spawn_with_options(
        pool: sqlx::SqlitePool,
        event_hub: Arc<PipelineEventHub>,
        chat_hub: AgentChatHub,
        http: reqwest::Client,
        shutdown: Option<watch::Receiver<bool>>,
        tick: Duration,
    ) -> Self {
        let notify = Arc::new(Notify::new());
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        if let Some(mut ext) = shutdown {
            if *ext.borrow() {
                let _ = shutdown_tx.send(true);
            } else {
                let tx = shutdown_tx.clone();
                tokio::spawn(async move {
                    let _ = ext.changed().await;
                    let _ = tx.send(true);
                });
            }
        }

        let loop_pool = pool.clone();
        let loop_chat = chat_hub.clone();
        let loop_http = http.clone();
        let loop_notify = notify.clone();
        let mut hub_rx = event_hub.subscribe();
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(tick.max(Duration::from_millis(10)));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = loop_notify.notified() => {}
                    msg = hub_rx.recv() => {
                        match msg {
                            Ok(_) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {}
                        }
                        // wake: drain below
                    }
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
                if *shutdown_rx.borrow() {
                    break;
                }
                if let Err(err) = drain_pending(&loop_pool, &loop_chat, &loop_http).await {
                    warn!(error = %err, "pipeline delivery: drain failed");
                }
            }
        });

        Self {
            pool,
            chat_hub,
            http,
            notify,
            shutdown_tx,
            handle: Some(handle),
        }
    }

    pub fn notify(&self) {
        self.notify.notify_waiters();
    }

    pub async fn drain_once(&self) -> Result<usize> {
        drain_pending(&self.pool, &self.chat_hub, &self.http).await
    }

    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

pub async fn drain_pending(
    pool: &sqlx::SqlitePool,
    chat_hub: &AgentChatHub,
    http: &reqwest::Client,
) -> Result<usize> {
    let pending = db::pipeline_events::list_pending_deliveries(pool, 100).await?;
    let mut delivered = 0usize;
    for item in pending {
        match item.channel_kind.as_str() {
            "chat" => {
                deliver_chat(pool, chat_hub, &item).await?;
            }
            "http" => {
                deliver_http(pool, http, &item).await?;
            }
            other => {
                let msg = format!("unknown channel_kind: {other}");
                db::pipeline_events::mark_delivery_failed(pool, item.delivery_id, item.attempts + 1, &msg).await?;
            }
        }
        delivered += 1;
    }
    Ok(delivered)
}

async fn deliver_chat(
    pool: &sqlx::SqlitePool,
    chat_hub: &AgentChatHub,
    item: &db::pipeline_events::PendingDelivery,
) -> Result<()> {
    let text = serde_json::to_string(&item.event).unwrap_or_else(|_| "{}".to_string());
    // Publish then mark delivered immediately. On failure, retry limited.
    match chat_hub.publish(&item.channel, "nervature-events", &text, None).await {
        Ok(_) => {
            db::pipeline_events::mark_delivery_delivered(pool, item.delivery_id, &db::now()).await?;
        }
        Err(err) => {
            let attempts = item.attempts + 1;
            let msg = sanitize_error(&err.to_string());
            if attempts >= MAX_ATTEMPTS {
                db::pipeline_events::mark_delivery_failed(pool, item.delivery_id, attempts, &msg).await?;
            } else {
                db::pipeline_events::mark_delivery_retry(pool, item.delivery_id, attempts, &msg).await?;
            }
        }
    }
    Ok(())
}

async fn deliver_http(
    pool: &sqlx::SqlitePool,
    http: &reqwest::Client,
    item: &db::pipeline_events::PendingDelivery,
) -> Result<()> {
    let body = serde_json::to_vec(&item.event).context("serializing event for webhook")?;
    let mut req = http
        .post(&item.channel)
        .header("Content-Type", "application/json")
        .header("X-Nervature-Event-Id", item.event_id.to_string())
        .body(body.clone());
    if let Some(secret) = item.secret.as_deref() {
        if !secret.is_empty() {
            let sig = crate::signature::sign(secret.as_bytes(), &body);
            req = req.header("X-Event-Hub-Signature", sig);
        }
    }

    let result = req.send().await;
    match result {
        Ok(resp) if resp.status().is_success() => {
            db::pipeline_events::mark_delivery_delivered(pool, item.delivery_id, &db::now()).await?;
        }
        Ok(resp) => {
            let attempts = item.attempts + 1;
            let msg = format!("http_status_{}", resp.status().as_u16());
            if attempts >= MAX_ATTEMPTS {
                db::pipeline_events::mark_delivery_failed(pool, item.delivery_id, attempts, &msg).await?;
            } else {
                db::pipeline_events::mark_delivery_retry(pool, item.delivery_id, attempts, &msg).await?;
            }
        }
        Err(err) => {
            let attempts = item.attempts + 1;
            let msg = sanitize_error(&err.to_string());
            if attempts >= MAX_ATTEMPTS {
                db::pipeline_events::mark_delivery_failed(pool, item.delivery_id, attempts, &msg).await?;
            } else {
                db::pipeline_events::mark_delivery_retry(pool, item.delivery_id, attempts, &msg).await?;
            }
        }
    }
    Ok(())
}

fn sanitize_error(msg: &str) -> String {
    // Never leak secrets; keep it short and generic-ish. Also strip URLs that may embed secrets.
    let mut out = msg.chars().take(300).collect::<String>();
    // crude redaction of anything that looks like a query/fragment secret
    if let Some(idx) = out.find('?') {
        out.truncate(idx);
        out.push_str("?<redacted>");
    }
    out
}

pub fn delivery_tick_from_env() -> Duration {
    match std::env::var("NERVATURE_PIPELINE_DELIVERY_TICK_MS") {
        Ok(raw) => match raw.trim().parse::<u64>() {
            Ok(ms) if ms > 0 => Duration::from_millis(ms),
            _ => Duration::from_millis(DELIVERY_TICK_DEFAULT_MS),
        },
        Err(_) => Duration::from_millis(DELIVERY_TICK_DEFAULT_MS),
    }
}
