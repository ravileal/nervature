use anyhow::{Context, Result};
use sqlx::{FromRow, SqlitePool};

use super::now;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, FromRow)]
pub struct ConfigRepoMapping {
    pub id: i64,
    pub provider: String,
    pub repo: String,
    pub namespace: String,
    pub config_path: String,
    pub enabled: i64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, FromRow)]
pub struct ConfigSyncRun {
    pub id: i64,
    pub provider: String,
    pub repo: String,
    pub namespace: String,
    pub ref_name: Option<String>,
    pub sha: String,
    pub config_path: Option<String>,
    pub status: String,
    pub summary_json: Option<String>,
    pub error: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct NewConfigRepoMapping<'a> {
    pub provider: &'a str,
    pub repo: &'a str,
    pub namespace: &'a str,
    pub config_path: &'a str,
    pub enabled: bool,
}

pub async fn list_mappings(pool: &SqlitePool) -> Result<Vec<ConfigRepoMapping>> {
    sqlx::query_as::<_, ConfigRepoMapping>(
        "SELECT id, provider, repo, namespace, config_path, enabled, created_at, updated_at \
         FROM config_repo_mappings ORDER BY provider, repo",
    )
    .fetch_all(pool)
    .await
    .context("listing config repo mappings")
}

pub async fn find_mapping_by_repo(
    pool: &SqlitePool,
    provider: &str,
    repo: &str,
) -> Result<Option<ConfigRepoMapping>> {
    sqlx::query_as::<_, ConfigRepoMapping>(
        "SELECT id, provider, repo, namespace, config_path, enabled, created_at, updated_at \
         FROM config_repo_mappings WHERE provider = ? AND repo = ?",
    )
    .bind(provider)
    .bind(repo)
    .fetch_optional(pool)
    .await
    .context("finding config repo mapping")
}

pub async fn upsert_mapping(
    pool: &SqlitePool,
    input: &NewConfigRepoMapping<'_>,
) -> Result<ConfigRepoMapping> {
    let ts = now();
    let enabled = if input.enabled { 1_i64 } else { 0_i64 };
    sqlx::query_as::<_, ConfigRepoMapping>(
        "INSERT INTO config_repo_mappings (provider, repo, namespace, config_path, enabled, created_at, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?) \
         ON CONFLICT(provider, repo) DO UPDATE SET \
           namespace = excluded.namespace, \
           config_path = excluded.config_path, \
           enabled = excluded.enabled, \
           updated_at = excluded.updated_at \
         RETURNING id, provider, repo, namespace, config_path, enabled, created_at, updated_at",
    )
    .bind(input.provider)
    .bind(input.repo)
    .bind(input.namespace)
    .bind(input.config_path)
    .bind(enabled)
    .bind(&ts)
    .bind(&ts)
    .fetch_one(pool)
    .await
    .context("upserting config repo mapping")
}

pub async fn delete_mapping(pool: &SqlitePool, id: i64) -> Result<bool> {
    let res = sqlx::query("DELETE FROM config_repo_mappings WHERE id = ?")
        .bind(id)
        .execute(pool)
        .await
        .context("deleting config repo mapping")?;
    Ok(res.rows_affected() > 0)
}

pub async fn has_applied_run(
    pool: &SqlitePool,
    provider: &str,
    repo: &str,
    sha: &str,
) -> Result<bool> {
    let row: Option<(i64,)> = sqlx::query_as(
        "SELECT id FROM config_sync_runs \
         WHERE provider = ? AND repo = ? AND sha = ? AND status = 'applied' \
         LIMIT 1",
    )
    .bind(provider)
    .bind(repo)
    .bind(sha)
    .fetch_optional(pool)
    .await
    .context("checking config sync dedupe")?;
    Ok(row.is_some())
}

#[derive(Debug, Clone)]
pub struct NewConfigSyncRun<'a> {
    pub provider: &'a str,
    pub repo: &'a str,
    pub namespace: &'a str,
    pub ref_name: Option<&'a str>,
    pub sha: &'a str,
    pub config_path: Option<&'a str>,
    pub status: &'a str,
    pub summary_json: Option<&'a str>,
    pub error: Option<&'a str>,
}

pub async fn insert_sync_run(
    pool: &SqlitePool,
    input: &NewConfigSyncRun<'_>,
) -> Result<ConfigSyncRun> {
    sqlx::query_as::<_, ConfigSyncRun>(
        "INSERT INTO config_sync_runs \
         (provider, repo, namespace, ref_name, sha, config_path, status, summary_json, error, created_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
         RETURNING id, provider, repo, namespace, ref_name, sha, config_path, status, summary_json, error, created_at",
    )
    .bind(input.provider)
    .bind(input.repo)
    .bind(input.namespace)
    .bind(input.ref_name)
    .bind(input.sha)
    .bind(input.config_path)
    .bind(input.status)
    .bind(input.summary_json)
    .bind(input.error)
    .bind(now())
    .fetch_one(pool)
    .await
    .context("inserting config sync run")
}
