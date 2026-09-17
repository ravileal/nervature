use anyhow::anyhow;
use serde::Serialize;
use serde_json::Value;
use sqlx::SqlitePool;

use crate::cache::SubscriberCache;
use crate::db;
use crate::routes::{ConfigRotas, ErroRotas};
use crate::service::{self, ErroIngestao};

#[derive(Debug)]
pub enum ErroIngest {
    /// `--routes` not foi passado; the endpoint not exists of fato.
    Disabled,
    JsonInvalido(String),
    SemProdutores,
    ProdutorDesconhecido(String),
    ProdutorAmbiguo,
    SemTopicoPadrao,
    TopicNotFound(String),
    Internal(anyhow::Error),
}

#[derive(Debug, Serialize)]
pub struct RespostaIngest {
    pub event_ids: Vec<i64>,
    pub topics: Vec<String>,
}

impl From<ErroRotas> for ErroIngest {
    fn from(erro: ErroRotas) -> Self {
        match erro {
            ErroRotas::SemProdutores => ErroIngest::SemProdutores,
            ErroRotas::ProdutorDesconhecido(name) => ErroIngest::ProdutorDesconhecido(name),
            ErroRotas::ProdutorAmbiguo => ErroIngest::ProdutorAmbiguo,
            ErroRotas::SemTopicoPadrao => ErroIngest::SemTopicoPadrao,
        }
    }
}

/// Recebe the payload cru of_the produtor, decide the topics by_the table of routes and
/// publica the event by topic with the mesmo conteudo (campos mapeados + raw).
pub async fn processar(
    pool: &SqlitePool,
    cache: &SubscriberCache,
    routes: Option<&ConfigRotas>,
    origem: Option<&str>,
    body: &[u8],
) -> Result<RespostaIngest, ErroIngest> {
    let routes = routes.ok_or(ErroIngest::Disabled)?;

    let body: Value = serde_json::from_slice(body)
        .map_err(|e| ErroIngest::JsonInvalido(e.to_string()))?;

    let resolucao = routes.resolver(origem, &body)?;

    // Valida all the topics before of publicar for not deixar estado parcial.
    for topic in &resolucao.topics {
        let exists = db::find_topic_por_name(pool, topic)
            .await
            .map_err(ErroIngest::Internal)?;
        if exists.is_none() {
            return Err(ErroIngest::TopicNotFound(topic.clone()));
        }
    }

    let payload = serde_json::to_string(&resolucao.payload)
        .map_err(|e| ErroIngest::Internal(anyhow!(e)))?;

    let mut event_ids = Vec::with_capacity(resolucao.topics.len());
    for topic in &resolucao.topics {
        let accepted = service::ingest_event(
            pool,
            cache,
            None,
            topic,
            payload.as_bytes(),
            None,
            None,
            "",
        )
        .await
        .map_err(|e| match e {
            ErroIngestao::TopicNotFound => ErroIngest::TopicNotFound(topic.clone()),
            ErroIngestao::InvalidSignature => {
                ErroIngest::Internal(anyhow!("signature invalida inesperada no /ingest"))
            }
            ErroIngestao::Internal(e) => ErroIngest::Internal(e),
        })?;
        event_ids.push(accepted.id);
    }

    Ok(RespostaIngest {
        event_ids,
        topics: resolucao.topics,
    })
}
