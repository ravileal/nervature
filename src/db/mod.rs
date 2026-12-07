use anyhow::Result;
use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::SqlitePool;

pub mod subscribers;
pub mod deliveries;
pub mod events;
pub mod migration;
pub mod proxied;
pub mod topics;
pub mod activities;
pub mod pipelines;
pub mod flow;
pub mod mesh;
pub mod config_sync;

pub use subscribers::*;
pub use deliveries::*;
pub use events::*;
pub use migration::*;
pub use proxied::*;
pub use topics::*;
pub use activities::*;
// Explicit list: `finish_run` and `list_runs` already belong to `activities` at this root.
// The pipeline versions stay at `db::pipelines::finish_run` / `db::pipelines::list_runs`.
pub use pipelines::{
    add_step_attempt, claim_next_run, create_run, disable_pipeline, finish_step, get_run_detail,
    list_pipelines, normalize_stages, recover_running, start_step, upsert_pipeline,
    DEFAULT_BACKOFF_MS, DEFAULT_MAX_ATTEMPTS, Pipeline, Run, RunDetail, Step, StepAttempt,
};
pub use flow::*;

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
