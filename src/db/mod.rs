use anyhow::Result;
use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::SqlitePool;

pub mod assinantes;
pub mod entregas;
pub mod eventos;
pub mod migracao;
pub mod topicos;

pub use assinantes::*;
pub use entregas::*;
pub use eventos::*;
pub use migracao::*;
pub use topicos::*;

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
