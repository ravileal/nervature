//! Persistence of external manifest sources (`nerv_sources` table).
//!
//! The CLI/hub upserts one row per logical source name (`anime2`, `filmes`, ...). The row pins the
//! fetched origin (`kind`/`source`/`git_ref`/`manifest_path`), the SHA-256 of the manifest and the
//! last update timestamp. `updated_at` is monotonic: an older timestamp never moves it back, so a
//! stale re-fetch cannot make a newer source look old.

use anyhow::{bail, Context, Result};
use sqlx::SqlitePool;

/// Longest source name: the same `^[a-z0-9][a-z0-9._-]*$`, 1..=64 contract used by `POST /run`.
const MAX_NAME_LEN: usize = 64;

/// One persisted external source, addressed by its logical `name`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NervSource {
    /// Logical name (`anime2`), PK of the table and the handle used by `nrv update`.
    pub name: String,
    /// Transport kind: `local`, `https` or `github`.
    pub kind: String,
    /// Origin: absolute HTTPS URL, `owner/repo`, or local path.
    pub source: String,
    /// Pinned ref for GitHub sources; empty for `local`/`https`.
    pub git_ref: String,
    /// Manifest path inside the source; empty means the default (`nerv.json`).
    pub manifest_path: String,
    /// SHA-256 of the manifest content (hex).
    pub hash: String,
    /// Last update timestamp (RFC 3339), monotonic per name.
    pub updated_at: String,
}

/// `^[a-z0-9][a-z0-9._-]*$`, 1..=64 bytes: the same name contract as `POST /run`.
pub fn valid_source_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_NAME_LEN {
        return false;
    }
    let first_ok = bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit();
    first_ok
        && bytes.iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

type SourceRow = (String, String, String, String, String, String, String);

fn from_row(row: SourceRow) -> NervSource {
    let (name, kind, source, git_ref, manifest_path, hash, updated_at) = row;
    NervSource {
        name,
        kind,
        source,
        git_ref,
        manifest_path,
        hash,
        updated_at,
    }
}

/// Store of `nerv_sources` rows over a shared pool.
#[derive(Debug, Clone)]
pub struct AgentNervSourcesStore {
    pool: SqlitePool,
}

impl AgentNervSourcesStore {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Inserts a new source or updates the existing row by `name`.
    ///
    /// `updated_at` is monotonic: the stored value only moves forward, so an out-of-order upsert
    /// never regresses the timestamp.
    pub async fn upsert(&self, source: &NervSource) -> Result<()> {
        let name = source.name.trim();
        if !valid_source_name(name) {
            bail!(
                "nerv source name invalid: use 1..={MAX_NAME_LEN} chars matching ^[a-z0-9][a-z0-9._-]*$ (got {:?})",
                source.name
            );
        }
        let updated_at = if source.updated_at.trim().is_empty() {
            crate::db::now()
        } else {
            source.updated_at.clone()
        };
        sqlx::query(
            r#"INSERT INTO nerv_sources (name, kind, source, git_ref, manifest_path, hash, updated_at)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
               ON CONFLICT(name) DO UPDATE SET
                 kind = excluded.kind,
                 source = excluded.source,
                 git_ref = excluded.git_ref,
                 manifest_path = excluded.manifest_path,
                 hash = excluded.hash,
                 updated_at = CASE
                     WHEN excluded.updated_at > nerv_sources.updated_at
                     THEN excluded.updated_at
                     ELSE nerv_sources.updated_at
                 END"#,
        )
        .bind(name)
        .bind(&source.kind)
        .bind(&source.source)
        .bind(&source.git_ref)
        .bind(&source.manifest_path)
        .bind(&source.hash)
        .bind(updated_at)
        .execute(&self.pool)
        .await
        .context("upserting nerv source")?;
        Ok(())
    }

    /// Returns the stored source for `name`, or `None` when it was never persisted.
    pub async fn get(&self, name: &str) -> Result<Option<NervSource>> {
        let row = sqlx::query_as::<_, SourceRow>(
            "SELECT name, kind, source, git_ref, manifest_path, hash, updated_at \
             FROM nerv_sources WHERE name = ?1",
        )
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .context("reading nerv source")?;
        Ok(row.map(from_row))
    }

    /// Lists every stored source, ordered by name.
    pub async fn list(&self) -> Result<Vec<NervSource>> {
        let rows = sqlx::query_as::<_, SourceRow>(
            "SELECT name, kind, source, git_ref, manifest_path, hash, updated_at \
             FROM nerv_sources ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await
        .context("listing nerv sources")?;
        Ok(rows.into_iter().map(from_row).collect())
    }
}
