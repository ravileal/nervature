//! Visao de sequencia do dashboard: cada event com o fan-out dele.
//!
//! O `/deliveries` responde por ENTREGA (uma linha por subscriber) e nao serve para desenhar o
//! fluxo: um event com tres destinos aparece tres vezes, sem o horario do event, sem a origem e
//! sem os events que nao tem subscriber nenhum (que sao justamente os que mostram um buraco na
//! topologia). Aqui a unidade e' o EVENT, com a lista de entregas dentro.
//!
//! A janela e' por TOPICO (`per_topic` cada), nao um `LIMIT` global: num hub com sampler de 15 s,
//! os ultimos 40 events sao 40 ticks do mesmo topico e nenhum fluxo real entra na tela.

use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::Value;
use sqlx::{QueryBuilder, Row, Sqlite, SqlitePool};

/// Quem publicou o event. `activity` sai da idempotency key (`activity:<slug>:<slot>`), `command`
/// das headers que o sink `outputs` grava, e `http` e' o resto (POST /events, /ingest).
#[derive(Debug, Clone, Serialize)]
pub struct FlowSource {
    pub kind: String,
    pub name: Option<String>,
}

/// O event que gerou este (sink `outputs` de um command). `None` = entrou pela borda HTTP.
#[derive(Debug, Clone, Serialize)]
pub struct FlowCause {
    pub event_id: i64,
    pub subscriber: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FlowDelivery {
    pub id: i64,
    pub subscriber: String,
    pub kind: String,
    pub status: String,
    pub attempts: i64,
    /// Duracao da ULTIMA tentativa, medida pelo executor. `None` para webhook e para entrega que
    /// ainda nao rodou.
    pub ms: Option<i64>,
    pub exit_code: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FlowEvent {
    pub id: i64,
    pub topic: String,
    pub received_em: String,
    pub source: FlowSource,
    pub cause: Option<FlowCause>,
    pub deliveries: Vec<FlowDelivery>,
}

/// Origem do event a partir das duas colunas que a guardam. `headers` e' o JSON cru gravado na
/// entrada (todas as headers HTTP, ou o objeto do sink `outputs`), `key` a chave de idempotencia.
fn origem(headers: Option<&str>, key: Option<&str>) -> (FlowSource, Option<FlowCause>) {
    if let Some(key) = key {
        if let Some(resto) = key.strip_prefix("activity:") {
            let slug = resto.split(':').next().unwrap_or(resto);
            return (
                FlowSource {
                    kind: "activity".to_string(),
                    name: Some(slug.to_string()),
                },
                None,
            );
        }
    }

    let json = headers.and_then(|h| serde_json::from_str::<Value>(h).ok());
    if let Some(obj) = json.as_ref().and_then(|v| v.as_object()) {
        if obj.get("origin").and_then(|v| v.as_str()) == Some("command") {
            let subscriber = obj
                .get("subscriber")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let cause = obj
                .get("source_event_id")
                .and_then(|v| v.as_i64())
                .map(|event_id| FlowCause {
                    event_id,
                    subscriber: subscriber.clone(),
                });
            return (
                FlowSource {
                    kind: "command".to_string(),
                    name: subscriber,
                },
                cause,
            );
        }
        // `origin` so' e' gravado pelo sink; um produtor HTTP pode se identificar por conta propria.
        for nome in ["x-origin", "x-producer", "x-source"] {
            if let Some(valor) = obj.get(nome).and_then(|v| v.as_str()) {
                return (
                    FlowSource {
                        kind: "http".to_string(),
                        name: Some(valor.to_string()),
                    },
                    None,
                );
            }
        }
    }

    (
        FlowSource {
            kind: "http".to_string(),
            name: None,
        },
        None,
    )
}

/// Os `per_topic` events mais recentes de cada topico (ou de um topico so'), do mais antigo para o
/// mais novo — a tela desenha o tempo de cima para baixo. Filtro por topico entra na consulta
/// externa: dentro do topico pedido o ranking e' o mesmo.
pub async fn list_flow(
    pool: &SqlitePool,
    per_topic: i64,
    topic: Option<&str>,
) -> Result<Vec<FlowEvent>> {
    let mut qb = QueryBuilder::<Sqlite>::new(
        "SELECT e.id AS event_id, t.name AS topic, e.received_em, e.headers, e.idempotency_key, \
                d.id AS delivery_id, a.name AS subscriber, a.kind AS sub_kind, \
                d.status AS delivery_status, d.attempts AS delivery_attempts, \
                ut.ms AS attempt_ms, ut.exit_code AS attempt_exit \
         FROM events e \
         JOIN topics t ON t.id = e.topic_id \
         LEFT JOIN deliveries d ON d.event_id = e.id \
         LEFT JOIN subscribers a ON a.id = d.subscriber_id \
         LEFT JOIN attempts ut ON ut.id = ( \
             SELECT id FROM attempts WHERE delivery_id = d.id \
             ORDER BY attempt_number DESC, id DESC LIMIT 1 \
         ) \
         WHERE e.id IN ( \
             SELECT id FROM ( \
                 SELECT id, ROW_NUMBER() OVER (PARTITION BY topic_id ORDER BY id DESC) AS rn \
                 FROM events \
             ) WHERE rn <= ",
    );
    qb.push_bind(per_topic);
    qb.push(" )");
    if let Some(topic) = topic {
        qb.push(" AND t.name = ").push_bind(topic.to_string());
    }
    qb.push(" ORDER BY e.id ASC, d.id ASC");

    let linhas = qb
        .build()
        .fetch_all(pool)
        .await
        .context("listando o fluxo de events")?;

    let mut events: Vec<FlowEvent> = Vec::new();
    for linha in linhas {
        let event_id: i64 = linha.try_get("event_id")?;
        if events.last().map(|e| e.id) != Some(event_id) {
            let headers: Option<String> = linha.try_get("headers")?;
            let key: Option<String> = linha.try_get("idempotency_key")?;
            let (source, cause) = origem(headers.as_deref(), key.as_deref());
            events.push(FlowEvent {
                id: event_id,
                topic: linha.try_get("topic")?,
                received_em: linha.try_get("received_em")?,
                source,
                cause,
                deliveries: Vec::new(),
            });
        }

        let delivery_id: Option<i64> = linha.try_get("delivery_id")?;
        let Some(id) = delivery_id else { continue };
        let subscriber: Option<String> = linha.try_get("subscriber")?;
        let last = events.last_mut().expect("event corrente da iteracao");
        last.deliveries.push(FlowDelivery {
            id,
            subscriber: subscriber.unwrap_or_default(),
            kind: linha.try_get::<Option<String>, _>("sub_kind")?.unwrap_or_default(),
            status: linha
                .try_get::<Option<String>, _>("delivery_status")?
                .unwrap_or_default(),
            attempts: linha
                .try_get::<Option<i64>, _>("delivery_attempts")?
                .unwrap_or(0),
            ms: linha.try_get("attempt_ms")?,
            exit_code: linha.try_get("attempt_exit")?,
        });
    }

    Ok(events)
}
