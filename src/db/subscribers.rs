use anyhow::{Context, Result};
use sqlx::SqlitePool;

use super::now;
use crate::models::{Subscriber, NewSubscriberRequest};

fn validar_data_dir(req: &NewSubscriberRequest) -> Result<()> {
    if let Some(data_dir) = req.data_dir.as_deref() {
        if !crate::routes::data_dir_valido(data_dir) {
            anyhow::bail!(
                "data_dir invalid '{data_dir}': use an absolute host path (e.g. /srv/data)"
            );
        }
    }
    Ok(())
}

pub async fn create_subscriber(
    pool: &SqlitePool,
    topic_id: i64,
    req: &NewSubscriberRequest,
) -> Result<Subscriber> {
    validar_data_dir(req)?;
    let max_attempts = req.max_attempts.unwrap_or(5);
    let backoff_ms = req.backoff_ms.unwrap_or(30000);
    // `outputs` é gravado como JSON; o par legado continua indo para as colunas dele (uma linha
    // antiga escrita por outro caminho segue legível pelo fallback do `outputs::from_stored`).
    let outputs = req
        .outputs
        .as_deref()
        .and_then(crate::outputs::to_json);
    let env = serde_json::to_string(&crate::models::normalize_env(&req.env))
        .unwrap_or_else(|_| "[]".to_string());

    let subscriber = sqlx::query_as::<_, Subscriber>(
        "INSERT INTO subscribers \
             (topic_id, name, url, active, secret, max_attempts, backoff_ms, created_at, kind, command, timeout_ms, output_kind, output_topic, outputs, docker, env, data_dir) \
         VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING *",
    )
    .bind(topic_id)
    .bind(&req.name)
    .bind(&req.url)
    .bind(&req.secret)
    .bind(max_attempts)
    .bind(backoff_ms)
    .bind(now())
    .bind(&req.kind)
    .bind(&req.command)
    .bind(req.timeout_ms)
    .bind(&req.output_kind)
    .bind(&req.output_topic)
    .bind(outputs)
    .bind(req.docker.unwrap_or(false))
    .bind(env)
    .bind(&req.data_dir)
    .fetch_one(pool)
    .await
    .context("inserindo subscriber")?;

    Ok(subscriber)
}

/// Aposenta the subscriber (`active = 0`).
///
/// O cache so carrega `active = 1`, then it for of receber — mas the historico of deliveries
/// fica (the FK of `deliveries.subscriber_id` not leaves apagar) and desfazer and so voltar the flag.
pub async fn deactivate_subscriber(pool: &SqlitePool, id: i64) -> Result<u64> {
    let r = sqlx::query("UPDATE subscribers SET active = 0 WHERE id = ? AND active = 1")
        .bind(id)
        .execute(pool)
        .await
        .context("aposentando subscriber")?;
    Ok(r.rows_affected())
}

/// Atualiza the fields declaraveis of the subscriber.
///
/// `secret` fica of outside of proposito: it not vem of the repo (the file of routes not
/// guarda key), then not can ser apagado by the reconcile.
///
/// Tambem reativa (`active = 1`): o reconcile so chama `update_subscriber` para subscriber
/// declarado no arquivo, entao um que foi aposentado pelo `prune` e voltou ao arquivo precisa
/// voltar a receber. Id e historico de deliveries ficam (UPDATE na mesma linha).
pub async fn update_subscriber(
    pool: &SqlitePool,
    id: i64,
    req: &NewSubscriberRequest,
) -> Result<Subscriber> {
    validar_data_dir(req)?;
    let max_attempts = req.max_attempts.unwrap_or(5);
    let backoff_ms = req.backoff_ms.unwrap_or(30000);
    let outputs = req
        .outputs
        .as_deref()
        .and_then(crate::outputs::to_json);
    let env = serde_json::to_string(&crate::models::normalize_env(&req.env))
        .unwrap_or_else(|_| "[]".to_string());
    let subscriber = sqlx::query_as::<_, Subscriber>(
        "UPDATE subscribers \
            SET name = ?, url = ?, active = 1, max_attempts = ?, backoff_ms = ?, \
                kind = ?, command = ?, timeout_ms = ?, \
                output_kind = ?, output_topic = ?, outputs = ?, docker = ?, env = ?, data_dir = ? \
          WHERE id = ? RETURNING *",
    )
    .bind(&req.name)
    .bind(&req.url)
    .bind(max_attempts)
    .bind(backoff_ms)
    .bind(&req.kind)
    .bind(&req.command)
    .bind(req.timeout_ms)
    .bind(&req.output_kind)
    .bind(&req.output_topic)
    .bind(outputs)
    .bind(req.docker.unwrap_or(false))
    .bind(env)
    .bind(&req.data_dir)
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
