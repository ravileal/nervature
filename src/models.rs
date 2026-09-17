use serde::{Deserialize, Serialize};
use sqlx::FromRow;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Topic {
    pub id: i64,
    pub name: String,
    pub description: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Subscriber {
    pub id: i64,
    pub topic_id: i64,
    pub name: String,
    pub url: Option<String>,
    pub active: i64,
    pub secret: Option<String>,
    pub max_attempts: i64,
    pub backoff_ms: i64,
    pub created_at: String,
    pub kind: String,
    pub command: Option<String>,
    pub timeout_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Event {
    pub id: i64,
    pub topic_id: i64,
    pub payload: String,
    pub headers: Option<String>,
    pub idempotency_key: Option<String>,
    pub received_em: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Delivery {
    pub id: i64,
    pub event_id: i64,
    pub subscriber_id: i64,
    pub status: String,
    pub attempts: i64,
    pub proxima_attempt_em: Option<String>,
    pub ultimo_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Attempt {
    pub id: i64,
    pub delivery_id: i64,
    pub attempt_number: i64,
    pub status_http: Option<i64>,
    pub exit_code: Option<i64>,
    pub output: Option<String>,
    pub error: Option<String>,
    pub ms: Option<i64>,
    pub created_at: String,
}

#[derive(Debug, Deserialize)]
pub struct NewTipoRequest {
    pub name: String,
    pub description: Option<String>,
}

fn kind_padrao() -> String {
    String::from("webhook")
}

#[derive(Debug, Deserialize)]
pub struct NewSubscriberRequest {
    pub name: String,
    pub url: Option<String>,
    pub secret: Option<String>,
    pub max_attempts: Option<i64>,
    pub backoff_ms: Option<i64>,
    #[serde(default = "kind_padrao")]
    pub kind: String,
    pub command: Option<String>,
    pub timeout_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct SubscriberSummary {
    pub id: i64,
    pub name: String,
    pub url: Option<String>,
    pub active: i64,
    pub max_attempts: i64,
    pub backoff_ms: i64,
    pub kind: String,
    pub command: Option<String>,
    pub timeout_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct TopicComAssinantes {
    pub id: i64,
    pub name: String,
    pub description: Option<String>,
    pub created_at: String,
    pub subscribers: Vec<SubscriberSummary>,
}

#[derive(Debug, Serialize, FromRow)]
pub struct DeliveryResumo {
    pub id: i64,
    pub status: String,
    pub attempts: i64,
    pub proxima_attempt_em: Option<String>,
    pub ultimo_error: Option<String>,
    pub event_id: i64,
    pub topic: String,
    pub subscriber: String,
    pub url: Option<String>,
    pub kind: String,
    pub exit_code: Option<i64>,
    pub output: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct AcceptedEvent {
    pub id: i64,
    pub deliveries_created: u64,
    pub duplicado: bool,
}
