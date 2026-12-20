//! Durable pipeline event envelope + live broadcast hub.
//!
//! The durable cursor is the SQLite `pipeline_run_events.id` (AUTOINCREMENT). The hub is a
//! best-effort live fan-out; replay comes from the DB.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;

/// Bounded live buffer. Lagged subscribers receive a `lag` SSE event and must resync by `since`.
pub const HUB_CAPACITY: usize = 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PipelineEvent {
    pub id: i64,
    pub r#type: String,
    pub timestamp: String,
    pub run_id: Option<i64>,
    pub pipeline: Option<String>,
    pub service: Option<String>,
    pub stack: Option<String>,
    pub environment: Option<String>,
    pub commit: Option<String>,
    pub stage: Option<String>,
    pub status: Option<String>,
    pub error: Option<String>,
    pub code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocked_on: Option<Value>,
    pub payload: Value,
}

#[derive(Debug, Clone, Default)]
pub struct NewPipelineEvent<'a> {
    pub r#type: &'a str,
    pub run_id: Option<i64>,
    pub pipeline: Option<&'a str>,
    pub service: Option<&'a str>,
    pub stack: Option<&'a str>,
    pub environment: Option<&'a str>,
    pub commit: Option<&'a str>,
    pub stage: Option<&'a str>,
    pub status: Option<&'a str>,
    pub error: Option<&'a str>,
    pub code: Option<&'a str>,
    /// JSON text (already serialized) for the blocked_on detail.
    pub blocked_on: Option<&'a str>,
    /// Full JSON payload as text.
    pub payload: &'a str,
}

#[derive(Debug, Clone, Default)]
pub struct PipelineEventFilter {
    pub since: i64,
    pub limit: i64,
    pub pipeline: Option<String>,
    pub service: Option<String>,
    pub stack: Option<String>,
    pub environment: Option<String>,
    pub run_id: Option<i64>,
    pub status: Option<String>,
    pub r#type: Option<String>,
    pub stage: Option<String>,
}

impl PipelineEventFilter {
    pub fn matches(&self, event: &PipelineEvent) -> bool {
        if let Some(v) = &self.pipeline {
            if event.pipeline.as_deref() != Some(v.as_str()) {
                return false;
            }
        }
        if let Some(v) = &self.service {
            if event.service.as_deref() != Some(v.as_str()) {
                return false;
            }
        }
        if let Some(v) = &self.stack {
            if event.stack.as_deref() != Some(v.as_str()) {
                return false;
            }
        }
        if let Some(v) = &self.environment {
            if event.environment.as_deref() != Some(v.as_str()) {
                return false;
            }
        }
        if let Some(v) = self.run_id {
            if event.run_id != Some(v) {
                return false;
            }
        }
        if let Some(v) = &self.status {
            if event.status.as_deref() != Some(v.as_str()) {
                return false;
            }
        }
        if let Some(v) = &self.r#type {
            if event.r#type != *v {
                return false;
            }
        }
        if let Some(v) = &self.stage {
            if event.stage.as_deref() != Some(v.as_str()) {
                return false;
            }
        }
        true
    }
}

#[derive(Debug, Clone)]
pub struct PipelineEventPage {
    pub events: Vec<PipelineEvent>,
    pub next_since: i64,
    pub has_more: bool,
}

#[derive(Debug, Clone)]
pub struct PipelineEventHub {
    tx: broadcast::Sender<PipelineEvent>,
}

impl PipelineEventHub {
    pub fn new(capacity: usize) -> Self {
        let (tx, _rx) = broadcast::channel(capacity.max(16));
        Self { tx }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<PipelineEvent> {
        self.tx.subscribe()
    }

    pub fn publish(&self, event: PipelineEvent) {
        let _ = self.tx.send(event);
    }
}

impl Default for PipelineEventHub {
    fn default() -> Self {
        Self::new(HUB_CAPACITY)
    }
}

/// Default retention in days (`NERVATURE_PIPELINE_EVENTS_RETENTION_DAYS`).
pub const RETENTION_DAYS_DEFAULT: i64 = 7;

pub fn retention_days_from_env() -> i64 {
    match std::env::var("NERVATURE_PIPELINE_EVENTS_RETENTION_DAYS") {
        Ok(raw) => raw.trim().parse::<i64>().unwrap_or(RETENTION_DAYS_DEFAULT),
        Err(_) => RETENTION_DAYS_DEFAULT,
    }
}
