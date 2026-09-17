use anyhow::Result;
use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::SqlitePool;

pub mod subscribers;
pub mod deliveries;
pub mod events;
pub mod migracao;
pub mod topics;

pub use subscribers::*;
pub use deliveries::*;
pub use events::*;
pub use migracao::*;
pub use topics::*;

pub fn agora() -> String {
    formatar(Utc::now())
}

pub fn formatar(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Micros, true)
}

pub async fn contar(pool: &SqlitePool, sql: &str) -> Result<i64> {
    let total: i64 = sqlx::query_scalar(sql).fetch_one(pool).await?;
    Ok(total)
}
