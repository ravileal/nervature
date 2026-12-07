use anyhow::Result;
use sqlx::SqlitePool;
use std::collections::HashMap;
use std::sync::RwLock;

use crate::destinations::DestinationKind;
use crate::models::Subscriber;

/// One subscriber exactly as the dispatcher needs it: already resolved with the topic name.
#[derive(Debug, Clone)]
pub struct CachedSubscriber {
    pub id: i64,
    pub topic_id: i64,
    pub topic_name: String,
    pub name: String,
    pub url: Option<String>,
    pub secret: Option<String>,
    pub max_attempts: i64,
    pub backoff_ms: i64,
    pub kind: DestinationKind,
    pub command: Option<String>,
    pub timeout_ms: Option<i64>,
    /// `Some("stream")` quando o stdout do command vira mensagem no stream.
    pub output_kind: Option<String>,
    pub output_topic: Option<String>,
    /// Sinks resolvidos: `outputs` da linha + par legado normalizado. Vazio = nada é publicado.
    pub outputs: Vec<crate::outputs::OutputSink>,
    /// Whether the executor container gets the Docker socket and the stack dir.
    pub docker: bool,
    /// Names of hub environment variables forwarded into this subscriber's command container.
    pub env: Vec<String>,
    /// HOST directory bind-mounted READ-WRITE at `/data` in the executor container.
    pub data_dir: Option<String>,
}

impl CachedSubscriber {
    /// Destinos declarados, na ordem em que foram gravados.
    pub fn sinks(&self) -> &[crate::outputs::OutputSink] {
        &self.outputs
    }
}

/// In-memory mirror of the `subscribers` table, indexed by topic and by id.
///
/// Reloaded whole on boot and whenever a subscriber changes. The lock is only held while the
/// map is swapped, so a read never waits on the database.
pub struct SubscriberCache {
    by_topic: RwLock<HashMap<String, Vec<CachedSubscriber>>>,
    by_id: RwLock<HashMap<i64, CachedSubscriber>>,
}

impl SubscriberCache {
    pub fn new() -> Self {
        Self {
            by_topic: RwLock::new(HashMap::new()),
            by_id: RwLock::new(HashMap::new()),
        }
    }

    /// Reads the active subscribers plus the topic names and swaps both maps at once.
    pub async fn load(&self, pool: &SqlitePool) -> Result<usize> {
        let rows =
            sqlx::query_as::<_, Subscriber>("SELECT * FROM subscribers WHERE active = 1 ORDER BY id")
                .fetch_all(pool)
                .await?;

        let topic_names: HashMap<i64, String> =
            sqlx::query_as::<_, (i64, String)>("SELECT id, name FROM topics")
                .fetch_all(pool)
                .await?
                .into_iter()
                .collect();

        let mut by_topic: HashMap<String, Vec<CachedSubscriber>> = HashMap::new();
        let mut by_id: HashMap<i64, CachedSubscriber> = HashMap::new();

        for subscriber in rows {
            let topic_name = topic_names
                .get(&subscriber.topic_id)
                .cloned()
                .unwrap_or_else(|| String::from("unknown"));

            let cached = CachedSubscriber {
                id: subscriber.id,
                topic_id: subscriber.topic_id,
                topic_name: topic_name.clone(),
                name: subscriber.name,
                url: subscriber.url,
                secret: subscriber.secret,
                max_attempts: subscriber.max_attempts,
                backoff_ms: subscriber.backoff_ms,
                kind: DestinationKind::from_db(&subscriber.kind),
                command: subscriber.command,
                timeout_ms: subscriber.timeout_ms,
                output_kind: subscriber.output_kind.clone(),
                output_topic: subscriber.output_topic.clone(),
                outputs: crate::outputs::from_stored(
                    subscriber.outputs.as_deref(),
                    subscriber.output_kind.as_deref(),
                    subscriber.output_topic.as_deref(),
                ),
                docker: subscriber.docker != 0,
                env: crate::models::parse_env_column(&subscriber.env),
                data_dir: subscriber.data_dir.clone(),
            };

            by_topic.entry(topic_name).or_default().push(cached.clone());
            by_id.insert(cached.id, cached);
        }

        let total = by_id.len();
        *self.by_topic.write().unwrap() = by_topic;
        *self.by_id.write().unwrap() = by_id;
        Ok(total)
    }

    pub fn find_by_id(&self, id: i64) -> Option<CachedSubscriber> {
        self.by_id.read().unwrap().get(&id).cloned()
    }

    pub fn by_topic(&self, topic: &str) -> Vec<CachedSubscriber> {
        self.by_topic
            .read()
            .unwrap()
            .get(topic)
            .cloned()
            .unwrap_or_default()
    }
}

impl Default for SubscriberCache {
    fn default() -> Self {
        Self::new()
    }
}
