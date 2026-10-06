use anyhow::{Context, Result};
use sqlx::{QueryBuilder, Sqlite, SqlitePool};

use super::now;
use crate::models::{Delivery, DeliveryResumo};

pub async fn create_deliveries_para_event(
    pool: &SqlitePool,
    event_id: i64,
    topic_id: i64,
) -> Result<u64> {
    let now = now();
    let result = sqlx::query(
        "INSERT INTO deliveries (event_id, subscriber_id, status, attempts, next_attempt_at, created_at, updated_at) \
         SELECT ?, id, 'pending', 0, ?, ?, ? FROM subscribers WHERE topic_id = ? AND active = 1",
    )
    .bind(event_id)
    .bind(&now)
    .bind(&now)
    .bind(&now)
    .bind(topic_id)
    .execute(pool)
    .await
    .context("criando deliveries")?;

    Ok(result.rows_affected())
}

pub async fn fetch_lote_deliveries(pool: &SqlitePool) -> Result<Vec<Delivery>> {
    let now = now();
    let mut conn = pool.acquire().await?;

    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await?;

    let result = sqlx::query_as::<_, Delivery>(
        "UPDATE deliveries \
         SET status = 'delivering', updated_at = ? \
         WHERE id IN ( \
             SELECT id FROM deliveries \
             WHERE status IN ('pending', 'temporary_failure') \
               AND (next_attempt_at IS NULL OR next_attempt_at <= ?) \
             ORDER BY next_attempt_at \
             LIMIT 20 \
         ) \
         RETURNING *",
    )
    .bind(&now)
    .bind(&now)
    .fetch_all(&mut *conn)
    .await;

    match result {
        Ok(lote) => {
            sqlx::query("COMMIT").execute(&mut *conn).await?;
            Ok(lote)
        }
        Err(e) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(e).context("selecionando lote of deliveries")
        }
    }
}

pub async fn recover_delivering(pool: &SqlitePool) -> Result<u64> {
    let now = now();
    let result = sqlx::query(
        "UPDATE deliveries \
         SET status = 'pending', next_attempt_at = ?, updated_at = ? \
         WHERE status = 'delivering'",
    )
    .bind(&now)
    .bind(&now)
    .execute(pool)
    .await
    .context("recuperando deliveries presas in 'delivering'")?;

    Ok(result.rows_affected())
}

#[allow(clippy::too_many_arguments)]
pub async fn registrar_attempt(
    pool: &SqlitePool,
    delivery_id: i64,
    attempt_number: i64,
    status_http: Option<i64>,
    exit_code: Option<i64>,
    output: Option<&str>,
    error: Option<&str>,
    ms: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO attempts \
             (delivery_id, attempt_number, status_http, exit_code, output, error, ms, created_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(delivery_id)
    .bind(attempt_number)
    .bind(status_http)
    .bind(exit_code)
    .bind(output)
    .bind(error)
    .bind(ms)
    .bind(now())
    .execute(pool)
    .await
    .context("registrando attempt")?;
    Ok(())
}

pub async fn marcar_delivered(pool: &SqlitePool, delivery_id: i64, attempts: i64) -> Result<()> {
    sqlx::query(
        "UPDATE deliveries \
         SET status = 'delivered', attempts = ?, next_attempt_at = NULL, last_error = NULL, updated_at = ? \
         WHERE id = ?",
    )
    .bind(attempts)
    .bind(now())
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
    next_attempt_at: Option<&str>,
    last_error: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE deliveries \
         SET status = ?, attempts = ?, next_attempt_at = ?, last_error = ?, updated_at = ? \
         WHERE id = ?",
    )
    .bind(status)
    .bind(attempts)
    .bind(next_attempt_at)
    .bind(last_error)
    .bind(now())
    .bind(delivery_id)
    .execute(pool)
    .await
    .context("marcando failure of delivery")?;
    Ok(())
}

pub async fn list_deliveries(
    pool: &SqlitePool,
    status: Option<&str>,
    topic: Option<&str>,
    limite: i64,
) -> Result<Vec<DeliveryResumo>> {
    let mut qb = QueryBuilder::<Sqlite>::new(
        "SELECT d.id, d.status, d.attempts, d.next_attempt_at, d.last_error, \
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
    let now = now();
    let result = sqlx::query(
        "UPDATE deliveries \
         SET status = 'pending', attempts = 0, next_attempt_at = ?, last_error = NULL, updated_at = ? \
         WHERE id = ?",
    )
    .bind(&now)
    .bind(&now)
    .bind(id)
    .execute(pool)
    .await
    .context("reenviando delivery")?;

    Ok(result.rows_affected() > 0)
}

/// Reprocessa em LOTE as deliveries que falharam de forma permanente.
///
/// Por que em lote: o retry por id existe (`retry_delivery`) e funciona, mas uma falha de
/// configuracao — como a chave ausente que produziu 37 `permanent_failure` no e2e — torna o
/// reprocessamento um-a-um impraticavel. Medido: os 37 casos sao 12 EVENTOS x 3 subscribers.
///
/// O filtro por `subscriber` e por `topic` existe porque reprocessar tudo cegamente repete
/// erros que nao fazem mais sentido (um payload antigo, um subscriber removido). O chamador
/// escolhe o escopo.
///
/// Devolve quantas foram recolocadas na fila.
pub async fn retry_falhas(
    pool: &SqlitePool,
    subscriber: Option<&str>,
    topic: Option<&str>,
    limite: i64,
) -> Result<i64> {
    let now = now();

    // `COALESCE` nos filtros: sem argumento, nao filtra. Construir o SQL com bind opcional e'
    // mais seguro que concatenar string (o valor nunca vira SQL).
    let sql = "UPDATE deliveries SET status = 'pending', attempts = 0, \
                      next_attempt_at = ?, last_error = NULL, updated_at = ? \
               WHERE status = 'permanent_failure' \
                 AND (? IS NULL OR subscriber_id IN (SELECT id FROM subscribers WHERE name = ?)) \
                 AND (? IS NULL OR EXISTS (SELECT 1 FROM deliveries d2 \
                        JOIN subscribers s2 ON s2.id = d2.subscriber_id \
                        JOIN topics t2 ON t2.id = s2.topic_id \
                        WHERE d2.id = deliveries.id AND t2.name = ?)) \
                 AND id IN (SELECT id FROM deliveries WHERE status = 'permanent_failure' \
                            ORDER BY id ASC LIMIT ?)";

    let r = sqlx::query(sql)
        .bind(&now)
        .bind(&now)
        .bind(subscriber)
        .bind(subscriber)
        .bind(topic)
        .bind(topic)
        .bind(limite)
        .execute(pool)
        .await
        .context("reprocessando falhas em lote")?;

    Ok(r.rows_affected() as i64)
}

/// Conta as falhas permanentes, com o mesmo escopo do `retry_falhas` — para o chamador saber o
/// tamanho do lote ANTES de disparar (e poder pedir confirmacao quando for grande).
pub async fn contar_falhas(
    pool: &SqlitePool,
    subscriber: Option<&str>,
    topic: Option<&str>,
) -> Result<i64> {
    let sql = "SELECT COUNT(*) FROM deliveries d \
               JOIN subscribers s ON s.id = d.subscriber_id \
               LEFT JOIN topics t ON t.id = s.topic_id \
               WHERE d.status = 'permanent_failure' \
                 AND (? IS NULL OR s.name = ?) \
                 AND (? IS NULL OR t.name = ?)";
    let (n,): (i64,) = sqlx::query_as(sql)
        .bind(subscriber)
        .bind(subscriber)
        .bind(topic)
        .bind(topic)
        .fetch_one(pool)
        .await
        .context("contando falhas")?;
    Ok(n)
}

pub async fn deliveries_por_status(pool: &SqlitePool) -> Result<Vec<(String, i64)>> {
    let linhas =
        sqlx::query_as::<_, (String, i64)>("SELECT status, COUNT(*) FROM deliveries GROUP BY status")
            .fetch_all(pool)
            .await?;
    Ok(linhas)
}

pub async fn limpar_retention(pool: &SqlitePool, corte: &str) -> Result<(u64, u64, u64)> {
    let mut tx = pool.begin().await.context("iniciando transacao of retention")?;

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

    // O checkpoint TRUNCATE segura o lock de escrita; se a transacao nao removeu nada (caso
    // comum), ele so' criaria colisao com o dispatcher sem liberar WAL algum.
    if deliveries + attempts + events > 0 {
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(pool)
            .await?;
    }

    Ok((deliveries, attempts, events))
}
