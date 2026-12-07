use anyhow::{Context, Result};
use sqlx::{FromRow, SqlitePool};

use super::now;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, FromRow)]
pub struct EphemeralServiceRow {
    pub name: String,
    pub namespace: String,
    pub config_json: String,
    pub state: String,
    pub last_access_at: Option<String>,
    pub last_started_at: Option<String>,
    pub last_stopped_at: Option<String>,
    pub last_error: Option<String>,
    pub updated_at: String,
}

pub async fn upsert_service(
    pool: &SqlitePool,
    name: &str,
    namespace: &str,
    config_json: &str,
    state: &str,
) -> Result<EphemeralServiceRow> {
    let now = now();
    sqlx::query_as::<_, EphemeralServiceRow>(
        "INSERT INTO ephemeral_services (name, namespace, config_json, state, last_access_at, last_started_at, last_stopped_at, last_error, updated_at) \
         VALUES (?1, ?2, ?3, ?4, NULL, NULL, NULL, NULL, ?5) \
         ON CONFLICT(name) DO UPDATE SET namespace=excluded.namespace, config_json=excluded.config_json, state=CASE WHEN ephemeral_services.state='disabled' THEN excluded.state ELSE ephemeral_services.state END, updated_at=excluded.updated_at \
         RETURNING name, namespace, config_json, state, last_access_at, last_started_at, last_stopped_at, last_error, updated_at",
    )
    .bind(name)
    .bind(namespace)
    .bind(config_json)
    .bind(state)
    .bind(&now)
    .fetch_one(pool)
    .await
    .context("upserting ephemeral service")
}

pub async fn list_services(pool: &SqlitePool) -> Result<Vec<EphemeralServiceRow>> {
    sqlx::query_as::<_, EphemeralServiceRow>(
        "SELECT name, namespace, config_json, state, last_access_at, last_started_at, last_stopped_at, last_error, updated_at \
         FROM ephemeral_services ORDER BY name",
    )
    .fetch_all(pool)
    .await
    .context("listing ephemeral services")
}

pub async fn list_by_namespace(
    pool: &SqlitePool,
    namespace: &str,
) -> Result<Vec<EphemeralServiceRow>> {
    sqlx::query_as::<_, EphemeralServiceRow>(
        "SELECT name, namespace, config_json, state, last_access_at, last_started_at, last_stopped_at, last_error, updated_at \
         FROM ephemeral_services WHERE namespace = ?1 ORDER BY name",
    )
    .bind(namespace)
    .fetch_all(pool)
    .await
    .context("listing ephemeral services by namespace")
}

pub async fn get_service(pool: &SqlitePool, name: &str) -> Result<Option<EphemeralServiceRow>> {
    sqlx::query_as::<_, EphemeralServiceRow>(
        "SELECT name, namespace, config_json, state, last_access_at, last_started_at, last_stopped_at, last_error, updated_at \
         FROM ephemeral_services WHERE name = ?1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await
    .context("getting ephemeral service")
}

pub async fn touch_access(pool: &SqlitePool, name: &str) -> Result<Option<EphemeralServiceRow>> {
    let now = now();
    sqlx::query_as::<_, EphemeralServiceRow>(
        "UPDATE ephemeral_services SET last_access_at = ?2, updated_at = ?2 WHERE name = ?1 \
         RETURNING name, namespace, config_json, state, last_access_at, last_started_at, last_stopped_at, last_error, updated_at",
    )
    .bind(name)
    .bind(&now)
    .fetch_optional(pool)
    .await
    .context("touching ephemeral service access")
}

pub async fn set_state(
    pool: &SqlitePool,
    name: &str,
    state: &str,
    last_error: Option<&str>,
) -> Result<Option<EphemeralServiceRow>> {
    let now = now();
    let (last_started_at, last_stopped_at) = match state {
        "running" => (Some(now.clone()), None),
        "idle" | "stopped" => (None, Some(now.clone())),
        _ => (None, None),
    };
    sqlx::query_as::<_, EphemeralServiceRow>(
        "UPDATE ephemeral_services SET state=?2, last_error=?3, updated_at=?4, \
         last_started_at=COALESCE(?5,last_started_at), last_stopped_at=COALESCE(?6,last_stopped_at) \
         WHERE name=?1 \
         RETURNING name, namespace, config_json, state, last_access_at, last_started_at, last_stopped_at, last_error, updated_at",
    )
    .bind(name)
    .bind(state)
    .bind(last_error)
    .bind(&now)
    .bind(last_started_at)
    .bind(last_stopped_at)
    .fetch_optional(pool)
    .await
    .context("setting ephemeral service state")
}

pub async fn mark_disabled(pool: &SqlitePool, name: &str) -> Result<()> {
    let now = now();
    sqlx::query("UPDATE ephemeral_services SET state='disabled', updated_at=?2 WHERE name=?1")
        .bind(name)
        .bind(now)
        .execute(pool)
        .await
        .context("disabling ephemeral service")?;
    Ok(())
}

pub async fn delete_service(pool: &SqlitePool, name: &str) -> Result<()> {
    sqlx::query("DELETE FROM ephemeral_services WHERE name=?1")
        .bind(name)
        .execute(pool)
        .await
        .context("deleting ephemeral service")?;
    Ok(())
}
