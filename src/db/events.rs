use anyhow::{Context, Result};
use sqlx::SqlitePool;

use super::agora;
use crate::models::Event;

pub async fn event_por_key(pool: &SqlitePool, key: &str) -> Result<Option<Event>> {
    sqlx::query_as::<_, Event>("SELECT * FROM events WHERE idempotency_key = ?")
        .bind(key)
        .fetch_optional(pool)
        .await
        .context("buscando event por key de idempotencia")
}

pub async fn find_event(pool: &SqlitePool, id: i64) -> Result<Option<Event>> {
    sqlx::query_as::<_, Event>("SELECT * FROM events WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .context("buscando event")
}

pub async fn inserir_event(
    pool: &SqlitePool,
    topic_id: i64,
    payload: &str,
    headers: Option<&str>,
    idempotency_key: Option<&str>,
) -> Result<Event> {
    let event = sqlx::query_as::<_, Event>(
        "INSERT INTO events (topic_id, payload, headers, idempotency_key, received_em) \
         VALUES (?, ?, ?, ?, ?) RETURNING *",
    )
    .bind(topic_id)
    .bind(payload)
    .bind(headers)
    .bind(idempotency_key)
    .bind(agora())
    .fetch_one(pool)
    .await
    .context("inserindo event")?;

    Ok(event)
}
