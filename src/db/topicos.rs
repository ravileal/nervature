use anyhow::{Context, Result};
use sqlx::SqlitePool;

use super::agora;
use crate::modelos::{Assinante, AssinanteResumo, Topico, TopicoComAssinantes};

pub async fn criar_topico(pool: &SqlitePool, nome: &str, descricao: Option<&str>) -> Result<Topico> {
    let inserido = sqlx::query_as::<_, Topico>(
        "INSERT OR IGNORE INTO topicos (nome, descricao, criado_em) VALUES (?, ?, ?) RETURNING *",
    )
    .bind(nome)
    .bind(descricao)
    .bind(agora())
    .fetch_optional(pool)
    .await
    .context("inserindo topico")?;

    if let Some(topico) = inserido {
        return Ok(topico);
    }

    sqlx::query_as::<_, Topico>("SELECT * FROM topicos WHERE nome = ?")
        .bind(nome)
        .fetch_one(pool)
        .await
        .context("buscando topico existente")
}

pub async fn buscar_topico_por_nome(pool: &SqlitePool, nome: &str) -> Result<Option<Topico>> {
    sqlx::query_as::<_, Topico>("SELECT * FROM topicos WHERE nome = ?")
        .bind(nome)
        .fetch_optional(pool)
        .await
        .context("buscando topico por nome")
}

pub async fn listar_topicos(pool: &SqlitePool) -> Result<Vec<TopicoComAssinantes>> {
    let topicos = sqlx::query_as::<_, Topico>("SELECT * FROM topicos ORDER BY id")
        .fetch_all(pool)
        .await?;

    let assinantes = sqlx::query_as::<_, Assinante>("SELECT * FROM assinantes ORDER BY id")
        .fetch_all(pool)
        .await?;

    let mut resposta = Vec::with_capacity(topicos.len());
    for topico in topicos {
        let lista = assinantes
            .iter()
            .filter(|a| a.topico_id == topico.id)
            .map(|a| AssinanteResumo {
                id: a.id,
                nome: a.nome.clone(),
                url: a.url.clone(),
                ativo: a.ativo,
                max_tentativas: a.max_tentativas,
                backoff_ms: a.backoff_ms,
                tipo: a.tipo.clone(),
                comando: a.comando.clone(),
                timeout_ms: a.timeout_ms,
            })
            .collect();

        resposta.push(TopicoComAssinantes {
            id: topico.id,
            nome: topico.nome,
            descricao: topico.descricao,
            criado_em: topico.criado_em,
            assinantes: lista,
        });
    }

    Ok(resposta)
}
