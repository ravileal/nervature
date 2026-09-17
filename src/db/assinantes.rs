use anyhow::{Context, Result};
use sqlx::SqlitePool;

use super::agora;
use crate::modelos::{Assinante, NovoAssinanteRequest};

pub async fn criar_assinante(
    pool: &SqlitePool,
    topico_id: i64,
    req: &NovoAssinanteRequest,
) -> Result<Assinante> {
    let max_tentativas = req.max_tentativas.unwrap_or(5);
    let backoff_ms = req.backoff_ms.unwrap_or(30000);

    let assinante = sqlx::query_as::<_, Assinante>(
        "INSERT INTO assinantes \
             (topico_id, nome, url, ativo, segredo, max_tentativas, backoff_ms, criado_em, tipo, comando, timeout_ms) \
         VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?) RETURNING *",
    )
    .bind(topico_id)
    .bind(&req.nome)
    .bind(&req.url)
    .bind(&req.segredo)
    .bind(max_tentativas)
    .bind(backoff_ms)
    .bind(agora())
    .bind(&req.tipo)
    .bind(&req.comando)
    .bind(req.timeout_ms)
    .fetch_one(pool)
    .await
    .context("inserindo assinante")?;

    Ok(assinante)
}

/// Atualiza os campos declaraveis do assinante.
///
/// `segredo` fica de fora de proposito: ele nao vem do repo (o arquivo de rotas nao
/// guarda chave), entao nao pode ser apagado por um reconcile.
pub async fn atualizar_assinante(
    pool: &SqlitePool,
    id: i64,
    req: &NovoAssinanteRequest,
) -> Result<Assinante> {
    let max_tentativas = req.max_tentativas.unwrap_or(5);
    let backoff_ms = req.backoff_ms.unwrap_or(30000);
    let assinante = sqlx::query_as::<_, Assinante>(
        "UPDATE assinantes \
            SET nome = ?, url = ?, max_tentativas = ?, backoff_ms = ?, \
                tipo = ?, comando = ?, timeout_ms = ? \
          WHERE id = ? RETURNING *",
    )
    .bind(&req.nome)
    .bind(&req.url)
    .bind(max_tentativas)
    .bind(backoff_ms)
    .bind(&req.tipo)
    .bind(&req.comando)
    .bind(req.timeout_ms)
    .bind(id)
    .fetch_one(pool)
    .await
    .context("atualizando assinante")?;
    Ok(assinante)
}

pub async fn buscar_assinante(pool: &SqlitePool, id: i64) -> Result<Option<Assinante>> {
    sqlx::query_as::<_, Assinante>("SELECT * FROM assinantes WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .context("buscando assinante")
}
