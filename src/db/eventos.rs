use anyhow::{Context, Result};
use sqlx::SqlitePool;

use super::agora;
use crate::modelos::Evento;

pub async fn evento_por_chave(pool: &SqlitePool, chave: &str) -> Result<Option<Evento>> {
    sqlx::query_as::<_, Evento>("SELECT * FROM eventos WHERE chave_idempotencia = ?")
        .bind(chave)
        .fetch_optional(pool)
        .await
        .context("buscando evento por chave de idempotencia")
}

pub async fn buscar_evento(pool: &SqlitePool, id: i64) -> Result<Option<Evento>> {
    sqlx::query_as::<_, Evento>("SELECT * FROM eventos WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .context("buscando evento")
}

pub async fn inserir_evento(
    pool: &SqlitePool,
    topico_id: i64,
    payload: &str,
    cabecalhos: Option<&str>,
    chave_idempotencia: Option<&str>,
) -> Result<Evento> {
    let evento = sqlx::query_as::<_, Evento>(
        "INSERT INTO eventos (topico_id, payload, cabecalhos, chave_idempotencia, recebido_em) \
         VALUES (?, ?, ?, ?, ?) RETURNING *",
    )
    .bind(topico_id)
    .bind(payload)
    .bind(cabecalhos)
    .bind(chave_idempotencia)
    .bind(agora())
    .fetch_one(pool)
    .await
    .context("inserindo evento")?;

    Ok(evento)
}
