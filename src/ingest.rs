use anyhow::anyhow;
use serde::Serialize;
use serde_json::Value;
use sqlx::SqlitePool;

use crate::cache::CacheAssinantes;
use crate::db;
use crate::rotas::{ConfigRotas, ErroRotas};
use crate::servico::{self, ErroIngestao};

#[derive(Debug)]
pub enum ErroIngest {
    /// `--rotas` nao foi passado; o endpoint nao existe de fato.
    Desligado,
    JsonInvalido(String),
    SemProdutores,
    ProdutorDesconhecido(String),
    ProdutorAmbiguo,
    SemTopicoPadrao,
    TopicoInexistente(String),
    Interno(anyhow::Error),
}

#[derive(Debug, Serialize)]
pub struct RespostaIngest {
    pub evento_ids: Vec<i64>,
    pub topicos: Vec<String>,
}

impl From<ErroRotas> for ErroIngest {
    fn from(erro: ErroRotas) -> Self {
        match erro {
            ErroRotas::SemProdutores => ErroIngest::SemProdutores,
            ErroRotas::ProdutorDesconhecido(nome) => ErroIngest::ProdutorDesconhecido(nome),
            ErroRotas::ProdutorAmbiguo => ErroIngest::ProdutorAmbiguo,
            ErroRotas::SemTopicoPadrao => ErroIngest::SemTopicoPadrao,
        }
    }
}

/// Recebe o payload cru do produtor, decide os topicos pela tabela de rotas e
/// publica um evento por topico com o mesmo conteudo (campos mapeados + bruto).
pub async fn processar(
    pool: &SqlitePool,
    cache: &CacheAssinantes,
    rotas: Option<&ConfigRotas>,
    origem: Option<&str>,
    corpo: &[u8],
) -> Result<RespostaIngest, ErroIngest> {
    let rotas = rotas.ok_or(ErroIngest::Desligado)?;

    let corpo: Value = serde_json::from_slice(corpo)
        .map_err(|e| ErroIngest::JsonInvalido(e.to_string()))?;

    let resolucao = rotas.resolver(origem, &corpo)?;

    // Valida todos os topicos antes de publicar para nao deixar estado parcial.
    for topico in &resolucao.topicos {
        let existe = db::buscar_topico_por_nome(pool, topico)
            .await
            .map_err(ErroIngest::Interno)?;
        if existe.is_none() {
            return Err(ErroIngest::TopicoInexistente(topico.clone()));
        }
    }

    let payload = serde_json::to_string(&resolucao.payload)
        .map_err(|e| ErroIngest::Interno(anyhow!(e)))?;

    let mut evento_ids = Vec::with_capacity(resolucao.topicos.len());
    for topico in &resolucao.topicos {
        let aceito = servico::ingerir_evento(
            pool,
            cache,
            None,
            topico,
            payload.as_bytes(),
            None,
            None,
            "",
        )
        .await
        .map_err(|e| match e {
            ErroIngestao::TopicoInexistente => ErroIngest::TopicoInexistente(topico.clone()),
            ErroIngestao::AssinaturaInvalida => {
                ErroIngest::Interno(anyhow!("assinatura invalida inesperada no /ingest"))
            }
            ErroIngestao::Interno(e) => ErroIngest::Interno(e),
        })?;
        evento_ids.push(aceito.id);
    }

    Ok(RespostaIngest {
        evento_ids,
        topicos: resolucao.topicos,
    })
}
