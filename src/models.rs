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
    pub next_attempt_at: Option<String>,
    pub last_error: Option<String>,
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

/// E4 — uma transacao Leste-Oeste interceptada pelo proxy. So' METADADOS:
/// de onde veio, para onde foi, o que pediu, como respondeu e quanto demorou.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct ProxiedRequest {
    pub id: i64,
    pub source: String,
    pub destination: String,
    pub method: String,
    pub path: String,
    pub status_http: Option<i64>,
    pub request_bytes: i64,
    pub response_bytes: i64,
    pub ms: Option<i64>,
    pub error: Option<String>,
    pub created_at: String,
    // E13 etapa 2: o payload capturado (None quando a rota nao esta' em `capture_body`).
    // Bug encontrado no E2E: as colunas foram adicionadas ao INSERT mas NAO a esta struct, e a
    // API devolvia `null` mesmo com o corpo gravado — o dado estava la', so' nao era lido.
    pub request_body: Option<String>,
    pub response_body: Option<String>,
    pub request_body_hash: Option<String>,
    pub response_body_hash: Option<String>,
    pub request_truncated: Option<i64>,
    pub response_truncated: Option<i64>,
    pub body_encoding: Option<String>,
    // E13 etapa 3/4: a correlacao.
    pub correlation_key: Option<String>,
    pub correlation_kind: Option<String>,
    pub extracted: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct NewTipoRequest {
    pub name: String,
    pub description: Option<String>,
}

fn default_kind() -> String {
    String::from("webhook")
}

#[derive(Debug, Deserialize)]
pub struct NewSubscriberRequest {
    pub name: String,
    pub url: Option<String>,
    pub secret: Option<String>,
    pub max_attempts: Option<i64>,
    pub backoff_ms: Option<i64>,
    #[serde(default = "default_kind")]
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
    pub next_attempt_at: Option<String>,
    pub last_error: Option<String>,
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
