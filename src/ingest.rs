use anyhow::anyhow;
use serde::Serialize;
use serde_json::Value;
use sqlx::SqlitePool;

use crate::cache::SubscriberCache;
use crate::db;
use crate::routes::{EventsConfig, ErrorRotas};
use crate::service::{self, ErrorIngestao};

#[derive(Debug)]
pub enum ErrorIngest {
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

impl From<ErrorRotas> for ErrorIngest {
    fn from(error: ErrorRotas) -> Self {
        match error {
            ErrorRotas::SemProdutores => ErrorIngest::SemProdutores,
            ErrorRotas::ProdutorDesconhecido(name) => ErrorIngest::ProdutorDesconhecido(name),
            ErrorRotas::ProdutorAmbiguo => ErrorIngest::ProdutorAmbiguo,
            ErrorRotas::SemTopicoPadrao => ErrorIngest::SemTopicoPadrao,
        }
    }
}

/// Receives the payload cru of the producer, decide the topics by the table of routes and
/// publica the event by topic with the same conteudo (fields mapeados + raw).
pub async fn process(
    pool: &SqlitePool,
    cache: &SubscriberCache,
    routes: Option<&EventsConfig>,
    origem: Option<&str>,
    body: &[u8],
) -> Result<RespostaIngest, ErrorIngest> {
    let routes = routes.ok_or(ErrorIngest::Disabled)?;

    let body: Value = serde_json::from_slice(body)
        .map_err(|e| ErrorIngest::JsonInvalido(e.to_string()))?;

    let resolution = routes.resolver(origem, &body)?;

    // Valida all the topics before of publicar for not deixar estado parcial.
    for topic in &resolution.topics {
        let exists = db::find_topic_por_name(pool, topic)
            .await
            .map_err(ErrorIngest::Internal)?;
        if exists.is_none() {
            return Err(ErrorIngest::TopicNotFound(topic.clone()));
        }
    }

    let payload = serde_json::to_string(&resolution.payload)
        .map_err(|e| ErrorIngest::Internal(anyhow!(e)))?;

    let mut event_ids = Vec::with_capacity(resolution.topics.len());
    for topic in &resolution.topics {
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
            ErrorIngestao::TopicNotFound => ErrorIngest::TopicNotFound(topic.clone()),
            ErrorIngestao::InvalidSignature => {
                ErrorIngest::Internal(anyhow!("signature invalid inesperada in /ingest"))
            }
            ErrorIngestao::Internal(e) => ErrorIngest::Internal(e),
        })?;
        event_ids.push(accepted.id);
    }

    Ok(RespostaIngest {
        event_ids,
        topics: resolution.topics,
    })
}
