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
    /// Stored only for applied runs (<= 256KB) to support rollback. Never serialized in listings.
    #[serde(skip_serializing)]
    pub config_body: Option<String>,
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

pub const MAX_STORED_CONFIG_BODY_BYTES: usize = 256 * 1024;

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
    /// Only persisted when status is `applied` and body <= MAX_STORED_CONFIG_BODY_BYTES.
    pub config_body: Option<&'a str>,
}

pub fn storable_config_body<'a>(status: &str, body: &'a str) -> Option<&'a str> {
    if status == "applied" && body.len() <= MAX_STORED_CONFIG_BODY_BYTES {
        Some(body)
    } else {
        None
    }
}

pub async fn insert_sync_run(
    pool: &SqlitePool,
    input: &NewConfigSyncRun<'_>,
) -> Result<ConfigSyncRun> {
    let config_body = match input.config_body {
        Some(body) if input.status == "applied" && body.len() <= MAX_STORED_CONFIG_BODY_BYTES => {
            Some(body)
        }
        _ => None,
    };
    sqlx::query_as::<_, ConfigSyncRun>(
        "INSERT INTO config_sync_runs \
         (provider, repo, namespace, ref_name, sha, config_path, status, summary_json, error, config_body, created_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
         RETURNING id, provider, repo, namespace, ref_name, sha, config_path, status, summary_json, error, config_body, created_at",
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
    .bind(config_body)
    .bind(now())
    .fetch_one(pool)
    .await
    .context("inserting config sync run")
}

#[derive(Debug, Clone, Default)]
pub struct SyncRunFilter<'a> {
    pub namespace: Option<&'a str>,
    pub repo: Option<&'a str>,
    pub limit: i64,
}

pub async fn list_sync_runs(
    pool: &SqlitePool,
    filter: SyncRunFilter<'_>,
) -> Result<Vec<ConfigSyncRun>> {
    let limit = filter.limit.clamp(1, 500);
    let mut sql = String::from(
        "SELECT id, provider, repo, namespace, ref_name, sha, config_path, status, summary_json, error, config_body, created_at \
         FROM config_sync_runs WHERE 1=1",
    );
    if filter.namespace.is_some() {
        sql.push_str(" AND namespace = ?");
    }
    if filter.repo.is_some() {
        sql.push_str(" AND repo = ?");
    }
    sql.push_str(" ORDER BY id DESC LIMIT ?");

    let mut q = sqlx::query_as::<_, ConfigSyncRun>(&sql);
    if let Some(ns) = filter.namespace {
        q = q.bind(ns);
    }
    if let Some(repo) = filter.repo {
        q = q.bind(repo);
    }
    q = q.bind(limit);
    q.fetch_all(pool).await.context("listing config sync runs")
}

#[derive(Debug, Clone, serde::Serialize, FromRow)]
pub struct StatusCount {
    pub status: String,
    pub count: i64,
}

#[derive(Debug, Clone, serde::Serialize, FromRow)]
pub struct LastRunByTarget {
    pub provider: String,
    pub repo: String,
    pub namespace: String,
    pub id: i64,
    pub status: String,
    pub sha: String,
    pub ref_name: Option<String>,
    pub config_path: Option<String>,
    pub error: Option<String>,
    pub created_at: String,
}

pub async fn count_runs_by_status(pool: &SqlitePool) -> Result<Vec<StatusCount>> {
    sqlx::query_as::<_, StatusCount>(
        "SELECT status, COUNT(*) as count FROM config_sync_runs GROUP BY status ORDER BY status",
    )
    .fetch_all(pool)
    .await
    .context("counting config sync runs by status")
}

pub async fn last_runs_by_target(pool: &SqlitePool) -> Result<Vec<LastRunByTarget>> {
    // Last run per (provider,repo,namespace) by max id.
    sqlx::query_as::<_, LastRunByTarget>(
        "SELECT r.provider, r.repo, r.namespace, r.id, r.status, r.sha, r.ref_name, r.config_path, r.error, r.created_at \
         FROM config_sync_runs r \
         JOIN (SELECT MAX(id) AS id FROM config_sync_runs GROUP BY provider, repo, namespace) latest \
           ON latest.id = r.id \
         ORDER BY r.id DESC",
    )
    .fetch_all(pool)
    .await
    .context("listing last config sync runs by target")
}

pub async fn latest_applied_with_body(
    pool: &SqlitePool,
    namespace: &str,
) -> Result<Option<ConfigSyncRun>> {
    sqlx::query_as::<_, ConfigSyncRun>(
        "SELECT id, provider, repo, namespace, ref_name, sha, config_path, status, summary_json, error, config_body, created_at \
         FROM config_sync_runs \
         WHERE namespace = ? AND status = 'applied' AND config_body IS NOT NULL \
         ORDER BY id DESC LIMIT 1",
    )
    .bind(namespace)
    .fetch_optional(pool)
    .await
    .context("finding latest applied config sync run with body")
}
