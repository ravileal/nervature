use anyhow::{Context, Result};
use sqlx::SqlitePool;

use super::agora;
use crate::models::{Subscriber, NewSubscriberRequest};

pub async fn create_subscriber(
    pool: &SqlitePool,
    topic_id: i64,
    req: &NewSubscriberRequest,
) -> Result<Subscriber> {
    let max_attempts = req.max_attempts.unwrap_or(5);
    let backoff_ms = req.backoff_ms.unwrap_or(30000);

    let subscriber = sqlx::query_as::<_, Subscriber>(
        "INSERT INTO subscribers \
             (topic_id, name, url, active, secret, max_attempts, backoff_ms, created_at, kind, command, timeout_ms) \
         VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?) RETURNING *",
    )
    .bind(topic_id)
    .bind(&req.name)
    .bind(&req.url)
    .bind(&req.secret)
    .bind(max_attempts)
    .bind(backoff_ms)
    .bind(agora())
    .bind(&req.kind)
    .bind(&req.command)
    .bind(req.timeout_ms)
    .fetch_one(pool)
    .await
    .context("inserindo subscriber")?;

    Ok(subscriber)
}

/// Aposenta the subscriber (`active = 0`).
///
/// O cache so carrega `active = 1`, entao it for of receber — mas the historico of deliveries
/// fica (the FK of `deliveries.subscriber_id` not deixa apagar) and desfazer and so voltar the flag.
pub async fn deactivate_subscriber(pool: &SqlitePool, id: i64) -> Result<u64> {
    let r = sqlx::query("UPDATE subscribers SET active = 0 WHERE id = ? AND active = 1")
        .bind(id)
        .execute(pool)
        .await
        .context("aposentando subscriber")?;
    Ok(r.rows_affected())
}

/// Atualiza the campos declaraveis of_the subscriber.
///
/// `secret` fica of fora of proposito: it not vem of_the repo (the file of routes not
/// guarda key), entao not can ser apagado by the reconcile.
pub async fn update_subscriber(
    pool: &SqlitePool,
    id: i64,
    req: &NewSubscriberRequest,
) -> Result<Subscriber> {
    let max_attempts = req.max_attempts.unwrap_or(5);
    let backoff_ms = req.backoff_ms.unwrap_or(30000);
    let subscriber = sqlx::query_as::<_, Subscriber>(
        "UPDATE subscribers \
            SET name = ?, url = ?, max_attempts = ?, backoff_ms = ?, \
                kind = ?, command = ?, timeout_ms = ? \
          WHERE id = ? RETURNING *",
    )
    .bind(&req.name)
    .bind(&req.url)
    .bind(max_attempts)
    .bind(backoff_ms)
    .bind(&req.kind)
    .bind(&req.command)
    .bind(req.timeout_ms)
    .bind(id)
    .fetch_one(pool)
    .await
    .context("atualizando subscriber")?;
    Ok(subscriber)
}

pub async fn find_subscriber(pool: &SqlitePool, id: i64) -> Result<Option<Subscriber>> {
    sqlx::query_as::<_, Subscriber>("SELECT * FROM subscribers WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .context("buscando subscriber")
}
