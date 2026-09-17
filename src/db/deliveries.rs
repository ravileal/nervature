use anyhow::{Context, Result};
use sqlx::{QueryBuilder, Sqlite, SqlitePool};

use super::agora;
use crate::models::{Delivery, DeliveryResumo};

pub async fn create_deliveries_para_event(
    pool: &SqlitePool,
    event_id: i64,
    topic_id: i64,
) -> Result<u64> {
    let agora = agora();
    let resultado = sqlx::query(
        "INSERT INTO deliveries (event_id, subscriber_id, status, attempts, proxima_attempt_em, created_at, updated_at) \
         SELECT ?, id, 'pending', 0, ?, ?, ? FROM subscribers WHERE topic_id = ? AND active = 1",
    )
    .bind(event_id)
    .bind(&agora)
    .bind(&agora)
    .bind(&agora)
    .bind(topic_id)
    .execute(pool)
    .await
    .context("criando deliveries")?;

    Ok(resultado.rows_affected())
}

pub async fn pegar_lote_deliveries(pool: &SqlitePool) -> Result<Vec<Delivery>> {
    let agora = agora();
    let mut conn = pool.acquire().await?;

    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await?;

    let resultado = sqlx::query_as::<_, Delivery>(
        "UPDATE deliveries \
         SET status = 'delivering', updated_at = ? \
         WHERE id IN ( \
             SELECT id FROM deliveries \
             WHERE status IN ('pending', 'temporary_failure') \
               AND (proxima_attempt_em IS NULL OR proxima_attempt_em <= ?) \
             ORDER BY proxima_attempt_em \
             LIMIT 20 \
         ) \
         RETURNING *",
    )
    .bind(&agora)
    .bind(&agora)
    .fetch_all(&mut *conn)
    .await;

    match resultado {
        Ok(lote) => {
            sqlx::query("COMMIT").execute(&mut *conn).await?;
            Ok(lote)
        }
        Err(e) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(e).context("selecionando lote de deliveries")
        }
    }
}

pub async fn recover_delivering(pool: &SqlitePool) -> Result<u64> {
    let agora = agora();
    let resultado = sqlx::query(
        "UPDATE deliveries \
         SET status = 'pending', proxima_attempt_em = ?, updated_at = ? \
         WHERE status = 'delivering'",
    )
    .bind(&agora)
    .bind(&agora)
    .execute(pool)
    .await
    .context("recuperando deliveries presas em 'delivering'")?;

    Ok(resultado.rows_affected())
}

#[allow(clippy::too_many_arguments)]
pub async fn registrar_attempt(
    pool: &SqlitePool,
    delivery_id: i64,
    attempt_number: i64,
    status_http: Option<i64>,
    exit_code: Option<i64>,
    output: Option<&str>,
    erro: Option<&str>,
    ms: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO attempts \
             (delivery_id, attempt_number, status_http, exit_code, output, erro, ms, created_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(delivery_id)
    .bind(attempt_number)
    .bind(status_http)
    .bind(exit_code)
    .bind(output)
    .bind(erro)
    .bind(ms)
    .bind(agora())
    .execute(pool)
    .await
    .context("registrando attempt")?;
    Ok(())
}

pub async fn marcar_delivered(pool: &SqlitePool, delivery_id: i64, attempts: i64) -> Result<()> {
    sqlx::query(
        "UPDATE deliveries \
         SET status = 'delivered', attempts = ?, proxima_attempt_em = NULL, ultimo_erro = NULL, updated_at = ? \
         WHERE id = ?",
    )
    .bind(attempts)
    .bind(agora())
    .bind(delivery_id)
    .execute(pool)
    .await
    .context("marcando delivery como delivered")?;
    Ok(())
}

pub async fn marcar_failure(
    pool: &SqlitePool,
    delivery_id: i64,
    status: &str,
    attempts: i64,
    proxima_attempt_em: Option<&str>,
    ultimo_erro: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE deliveries \
         SET status = ?, attempts = ?, proxima_attempt_em = ?, ultimo_erro = ?, updated_at = ? \
         WHERE id = ?",
    )
    .bind(status)
    .bind(attempts)
    .bind(proxima_attempt_em)
    .bind(ultimo_erro)
    .bind(agora())
    .bind(delivery_id)
    .execute(pool)
    .await
    .context("marcando failure da delivery")?;
    Ok(())
}

pub async fn list_deliveries(
    pool: &SqlitePool,
    status: Option<&str>,
    topic: Option<&str>,
    limite: i64,
) -> Result<Vec<DeliveryResumo>> {
    let mut qb = QueryBuilder::<Sqlite>::new(
        "SELECT d.id, d.status, d.attempts, d.proxima_attempt_em, d.ultimo_erro, \
                e.id AS event_id, t.name AS topic, a.name AS subscriber, a.url AS url, \
                a.kind AS kind, ut.exit_code AS exit_code, \
                substr(ut.output, 1, 2000) AS output \
         FROM deliveries d \
         JOIN events e ON e.id = d.event_id \
         JOIN topics t ON t.id = e.topic_id \
         JOIN subscribers a ON a.id = d.subscriber_id \
         LEFT JOIN attempts ut ON ut.id = ( \
             SELECT id FROM attempts WHERE delivery_id = d.id ORDER BY attempt_number DESC, id DESC LIMIT 1 \
         ) \
         WHERE 1 = 1",
    );

    if let Some(status) = status {
        qb.push(" AND d.status = ").push_bind(status);
    }
    if let Some(topic) = topic {
        qb.push(" AND t.name = ").push_bind(topic);
    }

    qb.push(" ORDER BY d.id DESC LIMIT ").push_bind(limite);

    qb.build_query_as::<DeliveryResumo>()
        .fetch_all(pool)
        .await
        .context("listando deliveries")
}

pub async fn retry_delivery(pool: &SqlitePool, id: i64) -> Result<bool> {
    let agora = agora();
    let resultado = sqlx::query(
        "UPDATE deliveries \
         SET status = 'pending', attempts = 0, proxima_attempt_em = ?, ultimo_erro = NULL, updated_at = ? \
         WHERE id = ?",
    )
    .bind(&agora)
    .bind(&agora)
    .bind(id)
    .execute(pool)
    .await
    .context("reenviando delivery")?;

    Ok(resultado.rows_affected() > 0)
}

pub async fn deliveries_por_status(pool: &SqlitePool) -> Result<Vec<(String, i64)>> {
    let linhas =
        sqlx::query_as::<_, (String, i64)>("SELECT status, COUNT(*) FROM deliveries GROUP BY status")
            .fetch_all(pool)
            .await?;
    Ok(linhas)
}

pub async fn limpar_retention(pool: &SqlitePool, corte: &str) -> Result<(u64, u64, u64)> {
    let mut tx = pool.begin().await.context("iniciando transacao de retention")?;

    let attempts = sqlx::query(
        "DELETE FROM attempts \
         WHERE delivery_id IN (SELECT id FROM deliveries WHERE updated_at < ?)",
    )
    .bind(corte)
    .execute(&mut *tx)
    .await
    .context("removendo attempts antigas")?
    .rows_affected();

    let deliveries = sqlx::query("DELETE FROM deliveries WHERE updated_at < ?")
        .bind(corte)
        .execute(&mut *tx)
        .await
        .context("removendo deliveries antigas")?
        .rows_affected();

    let events = sqlx::query(
        "DELETE FROM events WHERE id NOT IN (SELECT event_id FROM deliveries)",
    )
    .execute(&mut *tx)
    .await
    .context("removendo events orphans")?
    .rows_affected();

    tx.commit().await.context("confirmando retention")?;

    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(pool)
        .await?;

    Ok((deliveries, attempts, events))
}
