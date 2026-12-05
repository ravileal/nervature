//! Persistence of the declarative `pipelines` section.
//!
//! M2a only needs what the boot reconcile owns: list the stored rows, upsert one by `slug` and
//! disable (never delete) the ones that left the file. Runs, steps and triggers get their own
//! layer in the next tasks; keeping this module small avoids two owners for the same table.

use anyhow::{Context, Result};
use sqlx::SqlitePool;

use crate::routes::{PipelineConfig, StageConfig};

/// A pipeline row as stored. `stages` is the parsed JSON column; a malformed value degrades to an
/// empty list instead of dropping the boot (same defensive reading as `outputs::from_stored`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pipeline {
    pub id: i64,
    pub slug: String,
    pub name: String,
    pub description: Option<String>,
    pub stages: Vec<StageConfig>,
    pub enabled: i64,
}

pub async fn list_pipelines(pool: &SqlitePool) -> Result<Vec<Pipeline>> {
    let rows: Vec<(i64, String, String, Option<String>, String, i64)> = sqlx::query_as(
        "SELECT id, slug, name, description, stages, enabled FROM pipelines ORDER BY slug",
    )
    .fetch_all(pool)
    .await
    .context("listando pipelines")?;

    Ok(rows
        .into_iter()
        .map(|(id, slug, name, description, stages, enabled)| Pipeline {
            id,
            slug,
            name,
            description,
            stages: serde_json::from_str(&stages).unwrap_or_default(),
            enabled,
        })
        .collect())
}

/// Creates the pipeline or rewrites it in place (same `id`, so the run history survives) and
/// re-enables it. `created_at` is preserved on conflict; `updated_at` moves with the write.
pub async fn upsert_pipeline(pool: &SqlitePool, cfg: &PipelineConfig) -> Result<i64> {
    let stages = serde_json::to_string(&cfg.stages).context("serializando os stages")?;
    let now = crate::db::now();
    sqlx::query(
        "INSERT INTO pipelines (slug, name, description, stages, enabled, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, 1, ?5, ?5)
         ON CONFLICT(slug) DO UPDATE SET
             name = excluded.name,
             description = excluded.description,
             stages = excluded.stages,
             enabled = 1,
             updated_at = excluded.updated_at",
    )
    .bind(&cfg.slug)
    .bind(&cfg.name)
    .bind(cfg.description.as_deref())
    .bind(&stages)
    .bind(&now)
    .execute(pool)
    .await
    .with_context(|| format!("gravando o pipeline {}", cfg.slug))?;

    sqlx::query_scalar("SELECT id FROM pipelines WHERE slug = ?")
        .bind(&cfg.slug)
        .fetch_one(pool)
        .await
        .with_context(|| format!("lendo o id do pipeline {}", cfg.slug))
}

/// Flags the pipeline as disabled, keeping every row and every run. Returns whether this call
/// actually flipped the flag (an already disabled row counts nothing, so re-boots are idempotent).
pub async fn disable_pipeline(pool: &SqlitePool, id: i64) -> Result<bool> {
    let result = sqlx::query(
        "UPDATE pipelines SET enabled = 0, updated_at = ? WHERE id = ? AND enabled = 1",
    )
    .bind(crate::db::now())
    .bind(id)
    .execute(pool)
    .await
    .with_context(|| format!("desabilitando o pipeline id={id}"))?;
    Ok(result.rows_affected() > 0)
}
