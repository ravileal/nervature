use sqlx::SqlitePool;

use crate::signature::verify_signature;
use crate::cache::SubscriberCache;
use crate::db;
use crate::models::AcceptedEvent;

#[derive(Debug)]
pub enum ErrorIngestao {
    InvalidSignature,
    TopicNotFound,
    Internal(anyhow::Error),
}

impl From<anyhow::Error> for ErrorIngestao {
    fn from(error: anyhow::Error) -> Self {
        ErrorIngestao::Internal(error)
    }
}

/// Valida the signature (when ha secret configurado), does dedupe by key of
/// idempotencia, insere the event and creates the deliveries (fan-out for the subscribers ativos).
// One parameter per column/field mirrored from the DB row; a struct here would only add noise.
#[allow(clippy::too_many_arguments)]
pub async fn ingest_event(
    pool: &SqlitePool,
    _cache: &SubscriberCache,
    hmac_secret: Option<&str>,
    topic: &str,
    body: &[u8],
    headers: Option<&str>,
    idempotency_key: Option<&str>,
    signature: &str,
) -> Result<AcceptedEvent, ErrorIngestao> {
    if let Some(secret) = hmac_secret {
        if !verify_signature(secret.as_bytes(), body, signature) {
            return Err(ErrorIngestao::InvalidSignature);
        }
    }

    let topic = db::find_topic_por_name(pool, topic).await?;
    let Some(topic) = topic else {
        return Err(ErrorIngestao::TopicNotFound);
    };

    if let Some(key) = idempotency_key {
        if let Some(event) = db::event_por_key(pool, key).await? {
            return Ok(AcceptedEvent {
                id: event.id,
                deliveries_created: 0,
                duplicado: true,
            });
        }
    }

    let payload = String::from_utf8_lossy(body).to_string();
    let event = db::inserir_event(pool, topic.id, &payload, headers, idempotency_key).await?;
    let deliveries_created =
        db::create_deliveries_para_event(pool, event.id, topic.id).await?;

    Ok(AcceptedEvent {
        id: event.id,
        deliveries_created,
        duplicado: false,
    })
}
