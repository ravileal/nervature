use serde::de::Deserializer;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;

/// Deserializer of a clearable field: absent key → `None`, JSON `null` → `Some(None)`,
/// any value → `Some(Some(value))`. Combined with `#[serde(default)]`, this is what lets PATCH
/// tell "no opinion" from "clear the column".
fn double_option<'de, D, T>(de: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(de).map(Some)
}

/// Merge rule of a clearable column, shared by persistence (`db::update_activity`) and validation
/// (`api_activities::scratch_activity`) so the two can never disagree:
/// absent → keep the stored value, `null` → clear, value → replace.
pub fn merge_clearable<T: Clone>(incoming: &Option<Option<T>>, stored: Option<T>) -> Option<T> {
    match incoming {
        None => stored,
        Some(None) => None,
        Some(Some(value)) => Some(value.clone()),
    }
}

/// Normalizes a list of environment-variable names: trims, drops empties, dedupes (order preserved).
pub fn normalize_env(names: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for name in names {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !out.iter().any(|existing| existing == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
}

/// Parses the `env` column (JSON array of strings) into a normalized `Vec<String>`.
/// Tolerant: invalid/missing becomes empty.
pub fn parse_env_column(raw: &str) -> Vec<String> {
    let parsed: Vec<String> = serde_json::from_str(raw).unwrap_or_default();
    normalize_env(&parsed)
}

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
    /// Ferramenta de output do command: legado, só `stream` (fan-out ao vivo).
    pub output_kind: Option<String>,
    /// Tópico do stream que recebe o stdout do command (legado, par de `output_kind`).
    pub output_topic: Option<String>,
    /// Destinos declarados do stdout (`[{"kind":"event"|"stream","topic":"..."}]`), em JSON.
    /// Quando presente é a fonte da verdade; o par acima só vale para linhas antigas.
    pub outputs: Option<String>,
    /// Executor container gets the Docker socket (rw) and the stack dir (ro at `/stack`).
    pub docker: i64,
    /// Names of hub environment variables forwarded into the command container (JSON array).
    pub env: String,
    /// HOST directory bind-mounted READ-WRITE at `/data` in the executor container.
    pub data_dir: Option<String>,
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
    /// Ferramenta de output do stdout do command. Legado: use `outputs`.
    pub output_kind: Option<String>,
    /// Tópico do stream que recebe o stdout do command. Legado: use `outputs`.
    pub output_topic: Option<String>,
    /// Destinos declarados do stdout: `[{"kind":"event"|"stream","topic":"..."}]`.
    ///
    /// Lista vazia = ausente. Declarar isto junto do par legado é ambíguo e vira 400.
    #[serde(default)]
    pub outputs: Option<Vec<crate::outputs::OutputSink>>,
    /// Gives the executor container the Docker socket (rw) and the stack dir (ro at `/stack`).
    #[serde(default)]
    pub docker: Option<bool>,
    /// Names of hub environment variables forwarded into this subscriber's command container.
    #[serde(default)]
    pub env: Vec<String>,
    /// HOST directory bind-mounted READ-WRITE at `/data` in the executor container.
    #[serde(default)]
    pub data_dir: Option<String>,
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
    /// Par legado, preservado na resposta para quem já consumia a topologia assim.
    pub output_kind: Option<String>,
    pub output_topic: Option<String>,
    /// Sinks normalizados (o par legado acima já convertido, quando é o caso). É o que vale.
    pub outputs: Vec<crate::outputs::OutputSink>,
    /// Whether the executor container gets the Docker socket and the stack dir.
    pub docker: bool,
    /// Names of hub environment variables forwarded into this subscriber's command container.
    pub env: Vec<String>,
    /// HOST directory bind-mounted READ-WRITE at `/data` in the executor container.
    pub data_dir: Option<String>,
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

// ---------------------------------------------------------------------------------------------
// Scheduled activities.
//
// An activity answers two questions only: WHEN to fire and WHERE to publish. It never describes
// HOW the event is delivered — that path (dispatcher/webhook/command/proxy/retry) is untouched.
// The nested `schedule` object is what the public JSON exposes; in the database the same data is
// flattened into `schedule_kind` + one column per kind.
// ---------------------------------------------------------------------------------------------

/// The `schedule` object of the public JSON (§2.3): `kind` plus the fields of that kind.
///
/// Irrelevant fields per kind are rejected by `schedule::validate` (T2), not silently dropped
/// here — deserialization stays permissive so the validator owns the error codes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivitySchedule {
    pub kind: String,
    /// `interval`: step in whole minutes, `1..=525_600`. Use `interval_seconds` below a minute.
    #[serde(default)]
    pub interval_minutes: Option<i64>,
    /// `interval`: step in whole seconds, `15..=31_536_000`, for cadences finer than a minute.
    /// Exactly one of `interval_minutes`/`interval_seconds` describes an `interval`.
    #[serde(default)]
    pub interval_seconds: Option<i64>,
    /// `HH:MM` in UTC for `daily`/`weekly`/`monthly`.
    #[serde(default)]
    pub at_time: Option<String>,
    /// `weekly`: 0 = Monday … 6 = Sunday.
    #[serde(default)]
    pub weekday: Option<i64>,
    /// `monthly`: 1..31, clamped to the last day of short months.
    #[serde(default)]
    pub day_of_month: Option<i64>,
    /// `once`: RFC3339 in UTC.
    #[serde(default)]
    pub once_at: Option<String>,
}

/// A period during which the activity must not fire: `[starts_at, ends_at)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityPause {
    pub starts_at: String,
    pub ends_at: String,
    #[serde(default)]
    pub reason: Option<String>,
}

/// A scheduled activity as returned by the API.
///
/// Deliberately **not** `FromRow`: `tags` and `pauses` live in their own tables, so the row is
/// mapped by hand inside `db::activities` and the children are loaded separately.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Activity {
    pub id: i64,
    pub slug: String,
    pub name: String,
    pub description: Option<String>,
    pub action: String,
    /// Empty for `run_pipeline` activities, which publish no event.
    pub topic: String,
    /// Pipeline slug for `run_pipeline`; `None` for `publish_event`.
    pub pipeline: Option<String>,
    /// JSON value; stored as text in the `payload` column.
    pub payload: serde_json::Value,
    /// JSON object of string headers, or `null`.
    pub headers: Option<serde_json::Value>,
    pub schedule: ActivitySchedule,
    pub tags: Vec<String>,
    pub pauses: Vec<ActivityPause>,
    pub starts_at: Option<String>,
    pub ends_at: Option<String>,
    pub max_runs: Option<i64>,
    pub runs_count: i64,
    pub status: String,
    pub next_run_at: Option<String>,
    pub last_run_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// One execution of a slot: `running` while publishing, then `published` or `error`.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct ActivityRun {
    pub id: i64,
    pub activity_id: i64,
    pub scheduled_for: String,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub event_id: Option<i64>,
    pub status: String,
    pub detail: Option<String>,
}

/// Body of `POST /activities` and `PATCH /activities/{id_or_slug}`.
///
/// Every field is optional and `#[serde(default)]`, which is what makes PATCH partial: an absent
/// field is `None` and the database leaves the column alone. `tags`/`pauses` present replace the
/// whole set.
///
/// The clearable nullable columns (`description`, `payload`, `headers`, `starts_at`, `ends_at`,
/// `max_runs`) are `Option<Option<T>>`: absent = no opinion, `null` = clear the column, value =
/// replace. `slug`, `name`, `action`, `topic` and `schedule` are `Option<T>` and cannot be
/// cleared. Derived fields (`id`, `runs_count`, `next_run_at`, `last_run_at`, `created_at`,
/// `updated_at`) are not accepted here.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NewActivityRequest {
    /// Explicit slug; derived from `name` when absent (and de-duplicated with `-2`, `-3`, …).
    #[serde(default)]
    pub slug: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default, deserialize_with = "double_option")]
    pub description: Option<Option<String>>,
    #[serde(default)]
    pub action: Option<String>,
    #[serde(default)]
    pub topic: Option<String>,
    /// Pipeline slug; required for `action: "run_pipeline"`, ignored otherwise.
    #[serde(default)]
    pub pipeline: Option<String>,
    #[serde(default, deserialize_with = "double_option")]
    pub payload: Option<Option<serde_json::Value>>,
    #[serde(default, deserialize_with = "double_option")]
    pub headers: Option<Option<serde_json::Value>>,
    #[serde(default)]
    pub schedule: Option<ActivitySchedule>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub pauses: Option<Vec<ActivityPause>>,
    #[serde(default, deserialize_with = "double_option")]
    pub starts_at: Option<Option<String>>,
    #[serde(default, deserialize_with = "double_option")]
    pub ends_at: Option<Option<String>>,
    #[serde(default, deserialize_with = "double_option")]
    pub max_runs: Option<Option<i64>>,
}

/// Filters of `GET /activities`. `tags` are combined with AND (every tag must be present), `q`
/// is a LIKE over name + description, `limit`/`offset` paginate; `total` is the count under the
/// same filters.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ActivityFilter {
    pub tags: Vec<String>,
    pub q: Option<String>,
    pub status: Option<String>,
    pub limit: i64,
    pub offset: i64,
}

impl Default for ActivityFilter {
    fn default() -> Self {
        Self {
            tags: Vec::new(),
            q: None,
            status: None,
            limit: 50,
            offset: 0,
        }
    }
}
