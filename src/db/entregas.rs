use anyhow::{Context, Result};
use sqlx::{QueryBuilder, Sqlite, SqlitePool};

use super::agora;
use crate::modelos::{Entrega, EntregaResumo};

pub async fn criar_entregas_para_evento(
    pool: &SqlitePool,
    evento_id: i64,
    topico_id: i64,
) -> Result<u64> {
    let agora = agora();
    let resultado = sqlx::query(
        "INSERT INTO entregas (evento_id, assinante_id, status, tentativas, proxima_tentativa_em, criado_em, atualizado_em) \
         SELECT ?, id, 'pendente', 0, ?, ?, ? FROM assinantes WHERE topico_id = ? AND ativo = 1",
    )
    .bind(evento_id)
    .bind(&agora)
    .bind(&agora)
    .bind(&agora)
    .bind(topico_id)
    .execute(pool)
    .await
    .context("criando entregas")?;

    Ok(resultado.rows_affected())
}

pub async fn pegar_lote_entregas(pool: &SqlitePool) -> Result<Vec<Entrega>> {
    let agora = agora();
    let mut conn = pool.acquire().await?;

    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await?;

    let resultado = sqlx::query_as::<_, Entrega>(
        "UPDATE entregas \
         SET status = 'em_entrega', atualizado_em = ? \
         WHERE id IN ( \
             SELECT id FROM entregas \
             WHERE status IN ('pendente', 'falha_temporaria') \
               AND (proxima_tentativa_em IS NULL OR proxima_tentativa_em <= ?) \
             ORDER BY proxima_tentativa_em \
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
            Err(e).context("selecionando lote de entregas")
        }
    }
}

pub async fn recuperar_em_entrega(pool: &SqlitePool) -> Result<u64> {
    let agora = agora();
    let resultado = sqlx::query(
        "UPDATE entregas \
         SET status = 'pendente', proxima_tentativa_em = ?, atualizado_em = ? \
         WHERE status = 'em_entrega'",
    )
    .bind(&agora)
    .bind(&agora)
    .execute(pool)
    .await
    .context("recuperando entregas presas em 'em_entrega'")?;

    Ok(resultado.rows_affected())
}

#[allow(clippy::too_many_arguments)]
pub async fn registrar_tentativa(
    pool: &SqlitePool,
    entrega_id: i64,
    numero: i64,
    status_http: Option<i64>,
    codigo_saida: Option<i64>,
    saida: Option<&str>,
    erro: Option<&str>,
    ms: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO tentativas \
             (entrega_id, numero, status_http, codigo_saida, saida, erro, ms, criado_em) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(entrega_id)
    .bind(numero)
    .bind(status_http)
    .bind(codigo_saida)
    .bind(saida)
    .bind(erro)
    .bind(ms)
    .bind(agora())
    .execute(pool)
    .await
    .context("registrando tentativa")?;
    Ok(())
}

pub async fn marcar_entregue(pool: &SqlitePool, entrega_id: i64, tentativas: i64) -> Result<()> {
    sqlx::query(
        "UPDATE entregas \
         SET status = 'entregue', tentativas = ?, proxima_tentativa_em = NULL, ultimo_erro = NULL, atualizado_em = ? \
         WHERE id = ?",
    )
    .bind(tentativas)
    .bind(agora())
    .bind(entrega_id)
    .execute(pool)
    .await
    .context("marcando entrega como entregue")?;
    Ok(())
}

pub async fn marcar_falha(
    pool: &SqlitePool,
    entrega_id: i64,
    status: &str,
    tentativas: i64,
    proxima_tentativa_em: Option<&str>,
    ultimo_erro: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE entregas \
         SET status = ?, tentativas = ?, proxima_tentativa_em = ?, ultimo_erro = ?, atualizado_em = ? \
         WHERE id = ?",
    )
    .bind(status)
    .bind(tentativas)
    .bind(proxima_tentativa_em)
    .bind(ultimo_erro)
    .bind(agora())
    .bind(entrega_id)
    .execute(pool)
    .await
    .context("marcando falha da entrega")?;
    Ok(())
}

pub async fn listar_entregas(
    pool: &SqlitePool,
    status: Option<&str>,
    topico: Option<&str>,
    limite: i64,
) -> Result<Vec<EntregaResumo>> {
    let mut qb = QueryBuilder::<Sqlite>::new(
        "SELECT d.id, d.status, d.tentativas, d.proxima_tentativa_em, d.ultimo_erro, \
                e.id AS evento_id, t.nome AS topico, a.nome AS assinante, a.url AS url, \
                a.tipo AS tipo, ut.codigo_saida AS codigo_saida, \
                substr(ut.saida, 1, 2000) AS saida \
         FROM entregas d \
         JOIN eventos e ON e.id = d.evento_id \
         JOIN topicos t ON t.id = e.topico_id \
         JOIN assinantes a ON a.id = d.assinante_id \
         LEFT JOIN tentativas ut ON ut.id = ( \
             SELECT id FROM tentativas WHERE entrega_id = d.id ORDER BY numero DESC, id DESC LIMIT 1 \
         ) \
         WHERE 1 = 1",
    );

    if let Some(status) = status {
        qb.push(" AND d.status = ").push_bind(status);
    }
    if let Some(topico) = topico {
        qb.push(" AND t.nome = ").push_bind(topico);
    }

    qb.push(" ORDER BY d.id DESC LIMIT ").push_bind(limite);

    qb.build_query_as::<EntregaResumo>()
        .fetch_all(pool)
        .await
        .context("listando entregas")
}

pub async fn reenviar_entrega(pool: &SqlitePool, id: i64) -> Result<bool> {
    let agora = agora();
    let resultado = sqlx::query(
        "UPDATE entregas \
         SET status = 'pendente', tentativas = 0, proxima_tentativa_em = ?, ultimo_erro = NULL, atualizado_em = ? \
         WHERE id = ?",
    )
    .bind(&agora)
    .bind(&agora)
    .bind(id)
    .execute(pool)
    .await
    .context("reenviando entrega")?;

    Ok(resultado.rows_affected() > 0)
}

pub async fn entregas_por_status(pool: &SqlitePool) -> Result<Vec<(String, i64)>> {
    let linhas =
        sqlx::query_as::<_, (String, i64)>("SELECT status, COUNT(*) FROM entregas GROUP BY status")
            .fetch_all(pool)
            .await?;
    Ok(linhas)
}

pub async fn limpar_retencao(pool: &SqlitePool, corte: &str) -> Result<(u64, u64, u64)> {
    let mut tx = pool.begin().await.context("iniciando transacao de retencao")?;

    let tentativas = sqlx::query(
        "DELETE FROM tentativas \
         WHERE entrega_id IN (SELECT id FROM entregas WHERE atualizado_em < ?)",
    )
    .bind(corte)
    .execute(&mut *tx)
    .await
    .context("removendo tentativas antigas")?
    .rows_affected();

    let entregas = sqlx::query("DELETE FROM entregas WHERE atualizado_em < ?")
        .bind(corte)
        .execute(&mut *tx)
        .await
        .context("removendo entregas antigas")?
        .rows_affected();

    let eventos = sqlx::query(
        "DELETE FROM eventos WHERE id NOT IN (SELECT evento_id FROM entregas)",
    )
    .execute(&mut *tx)
    .await
    .context("removendo eventos orfaos")?
    .rows_affected();

    tx.commit().await.context("confirmando retencao")?;

    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(pool)
        .await?;

    Ok((entregas, tentativas, eventos))
}
