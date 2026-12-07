use anyhow::{Context, Result};
use sqlx::SqlitePool;

use super::now;
use crate::models::{Subscriber, SubscriberSummary, Topic, TopicComAssinantes};

pub async fn create_topic(pool: &SqlitePool, name: &str, description: Option<&str>) -> Result<Topic> {
    let inserido = sqlx::query_as::<_, Topic>(
        "INSERT OR IGNORE INTO topics (name, description, created_at) VALUES (?, ?, ?) RETURNING *",
    )
    .bind(name)
    .bind(description)
    .bind(now())
    .fetch_optional(pool)
    .await
    .context("inserindo topic")?;

    if let Some(topic) = inserido {
        return Ok(topic);
    }

    sqlx::query_as::<_, Topic>("SELECT * FROM topics WHERE name = ?")
        .bind(name)
        .fetch_one(pool)
        .await
        .context("buscando topic existente")
}

pub async fn find_topic_por_name(pool: &SqlitePool, name: &str) -> Result<Option<Topic>> {
    sqlx::query_as::<_, Topic>("SELECT * FROM topics WHERE name = ?")
        .bind(name)
        .fetch_optional(pool)
        .await
        .context("buscando topic by name")
}

pub async fn list_topics(pool: &SqlitePool) -> Result<Vec<TopicComAssinantes>> {
    let topics = sqlx::query_as::<_, Topic>("SELECT * FROM topics ORDER BY id")
        .fetch_all(pool)
        .await?;

    let subscribers = sqlx::query_as::<_, Subscriber>("SELECT * FROM subscribers ORDER BY id")
        .fetch_all(pool)
        .await?;

    let mut response = Vec::with_capacity(topics.len());
    for topic in topics {
        let list = subscribers
            .iter()
            .filter(|a| a.topic_id == topic.id)
            .map(|a| SubscriberSummary {
                id: a.id,
                name: a.name.clone(),
                url: a.url.clone(),
                active: a.active,
                max_attempts: a.max_attempts,
                backoff_ms: a.backoff_ms,
                kind: a.kind.clone(),
                command: a.command.clone(),
                timeout_ms: a.timeout_ms,
                docker: a.docker != 0,
                env: crate::models::parse_env_column(&a.env),
                data_dir: a.data_dir.clone(),
                output_kind: a.output_kind.clone(),
                output_topic: a.output_topic.clone(),
                outputs: crate::outputs::from_stored(
                    a.outputs.as_deref(),
                    a.output_kind.as_deref(),
                    a.output_topic.as_deref(),
                ),
            })
            .collect();

        response.push(TopicComAssinantes {
            id: topic.id,
            name: topic.name,
            description: topic.description,
            created_at: topic.created_at,
            subscribers: list,
        });
    }

    Ok(response)
}
