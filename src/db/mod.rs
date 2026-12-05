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

pub use subscribers::*;
pub use deliveries::*;
pub use events::*;
pub use migration::*;
pub use proxied::*;
pub use topics::*;
pub use activities::*;
pub use pipelines::*;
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
