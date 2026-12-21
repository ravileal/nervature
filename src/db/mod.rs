use anyhow::Result;
use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::SqlitePool;

pub mod activities;
pub mod agent_chat;
pub mod config_sync;
pub mod deliveries;
pub mod ephemeral;
pub mod events;
pub mod flow;
pub mod mesh;
pub mod migration;
pub mod nerv_sources;
pub mod pipeline_events;
pub mod pipeline_queue;
pub mod pipelines;
pub mod proxied;
pub mod subscribers;
pub mod topics;

pub use activities::*;
pub use deliveries::*;
pub use events::*;
pub use migration::*;
pub use nerv_sources::{AgentNervSourcesStore, NervSource};
pub use proxied::*;
pub use subscribers::*;
pub use topics::*;
// Explicit list: `finish_run` and `list_runs` already belong to `activities` at this root.
// The pipeline versions stay at `db::pipelines::finish_run` / `db::pipelines::list_runs`.
pub use flow::*;
pub use pipelines::{
    add_step_attempt, claim_next_run, create_run, disable_pipeline, finish_step, get_run_detail,
    list_pipelines, normalize_stages, recover_running, start_step, upsert_pipeline, Pipeline, Run,
    RunDetail, Step, StepAttempt, DEFAULT_BACKOFF_MS, DEFAULT_MAX_ATTEMPTS,
};

pub fn now() -> String {
    formatar(Utc::now())
}

pub fn formatar(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Micros, true)
}

pub async fn count(pool: &SqlitePool, sql: &str) -> Result<i64> {
    let total: i64 = sqlx::query_scalar(sql).fetch_one(pool).await?;
    Ok(total)
}
