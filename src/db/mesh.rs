use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, SqlitePool};

use crate::mesh::{self, NodeIdentity, MESH_SCHEMA_VERSION};

#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq, Eq)]
pub struct PeerRow {
    pub node_id: String,
    pub name: String,
    pub namespace: String,
    pub base_url: String,
    pub public_key: String,
    pub app_version: String,
    pub schema_version: i64,
    pub trust: String,
    pub last_seen_at: Option<String>,
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertPeerInput {
    pub node_id: String,
    pub name: String,
    pub namespace: String,
    pub base_url: String,
    pub public_key: String,
    pub app_version: String,
    pub schema_version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq, Eq)]
pub struct RevisionRow {
    pub revision_id: String,
    pub namespace: String,
    pub author_node_id: String,
    pub prev_hash: String,
    pub body_hash: String,
    pub body_json: String,
    pub schema_version: i64,
    pub app_version: String,
    pub signature: String,
    pub status: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewRevision {
    pub revision_id: String,
    pub namespace: String,
    pub author_node_id: String,
    pub prev_hash: String,
    pub body_hash: String,
    pub body_json: String,
    pub schema_version: i64,
    pub app_version: String,
    pub signature: String,
    pub status: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq, Eq)]
pub struct SubscriptionRow {
    pub namespace: String,
    pub mode: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq, Eq)]
pub struct SyncStateRow {
    pub peer_node_id: String,
    pub namespace: String,
    pub last_seen_revision_id: String,
    pub last_sync_at: Option<String>,
    pub status: String,
    pub detail: Option<String>,
}

pub async fn ensure_node_identity(
    pool: &SqlitePool,
    name: &str,
    namespace: &str,
    app_version: &str,
) -> Result<NodeIdentity> {
    if let Some(existing) = get_node_identity(pool).await? {
        return Ok(existing);
    }

    let identity = NodeIdentity {
        node_id: mesh::generate_node_id(),
        name: name.to_string(),
        namespace: namespace.to_string(),
        public_key: mesh::generate_placeholder_secret(),
        private_key: mesh::generate_placeholder_secret(),
        app_version: app_version.to_string(),
        schema_version: MESH_SCHEMA_VERSION,
        created_at: mesh::now_rfc3339(),
    };

    sqlx::query(
        "INSERT INTO mesh_node (node_id, name, namespace, public_key, private_key, app_version, schema_version, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(node_id) DO NOTHING",
    )
    .bind(&identity.node_id)
    .bind(&identity.name)
    .bind(&identity.namespace)
    .bind(&identity.public_key)
    .bind(&identity.private_key)
    .bind(&identity.app_version)
    .bind(identity.schema_version)
    .bind(&identity.created_at)
    .execute(pool)
    .await
    .context("inserting mesh node identity")?;

    // Re-read in case of concurrent insert race; existing row wins.
    get_node_identity(pool)
        .await?
        .context("mesh node identity missing after insert")
}

pub async fn get_node_identity(pool: &SqlitePool) -> Result<Option<NodeIdentity>> {
    sqlx::query_as::<_, NodeIdentityRow>(
        "SELECT node_id, name, namespace, public_key, private_key, app_version, schema_version, created_at
         FROM mesh_node LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .map(|opt| opt.map(Into::into))
    .context("reading mesh node identity")
}

#[derive(Debug, Clone, FromRow)]
struct NodeIdentityRow {
    node_id: String,
    name: String,
    namespace: String,
    public_key: String,
    private_key: String,
    app_version: String,
    schema_version: i64,
    created_at: String,
}

impl From<NodeIdentityRow> for NodeIdentity {
    fn from(r: NodeIdentityRow) -> Self {
        Self {
            node_id: r.node_id,
            name: r.name,
            namespace: r.namespace,
            public_key: r.public_key,
            private_key: r.private_key,
            app_version: r.app_version,
            schema_version: r.schema_version,
            created_at: r.created_at,
        }
    }
}

pub async fn upsert_peer(pool: &SqlitePool, input: &UpsertPeerInput) -> Result<PeerRow> {
    let now = mesh::now_rfc3339();
    sqlx::query(
        "INSERT INTO mesh_peers (
            node_id, name, namespace, base_url, public_key, app_version, schema_version,
            trust, last_seen_at, last_error, created_at, updated_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', NULL, NULL, ?, ?)
         ON CONFLICT(node_id) DO UPDATE SET
            name = excluded.name,
            namespace = excluded.namespace,
            base_url = excluded.base_url,
            public_key = CASE WHEN excluded.public_key = '' THEN mesh_peers.public_key ELSE excluded.public_key END,
            app_version = excluded.app_version,
            schema_version = excluded.schema_version,
            updated_at = excluded.updated_at",
    )
    .bind(&input.node_id)
    .bind(&input.name)
    .bind(&input.namespace)
    .bind(&input.base_url)
    .bind(&input.public_key)
    .bind(&input.app_version)
    .bind(input.schema_version)
    .bind(&now)
    .bind(&now)
    .execute(pool)
    .await
    .context("upserting mesh peer")?;

    get_peer(pool, &input.node_id)
        .await?
        .context("mesh peer missing after upsert")
}

pub async fn get_peer(pool: &SqlitePool, node_id: &str) -> Result<Option<PeerRow>> {
    sqlx::query_as::<_, PeerRow>(
        "SELECT node_id, name, namespace, base_url, public_key, app_version, schema_version, trust, last_seen_at, last_error, created_at, updated_at
         FROM mesh_peers WHERE node_id = ?",
    )
    .bind(node_id)
    .fetch_optional(pool)
    .await
    .context("reading mesh peer")
}

pub async fn list_peers(pool: &SqlitePool) -> Result<Vec<PeerRow>> {
    sqlx::query_as::<_, PeerRow>(
        "SELECT node_id, name, namespace, base_url, public_key, app_version, schema_version, trust, last_seen_at, last_error, created_at, updated_at
         FROM mesh_peers ORDER BY name ASC, node_id ASC",
    )
    .fetch_all(pool)
    .await
    .context("listing mesh peers")
}

pub async fn set_peer_trust(pool: &SqlitePool, node_id: &str, trust: &str) -> Result<bool> {
    let now = mesh::now_rfc3339();
    let res = sqlx::query(
        "UPDATE mesh_peers SET trust = ?, updated_at = ? WHERE node_id = ?",
    )
    .bind(trust)
    .bind(&now)
    .bind(node_id)
    .execute(pool)
    .await
    .context("updating mesh peer trust")?;
    Ok(res.rows_affected() > 0)
}

pub async fn touch_peer_seen(
    pool: &SqlitePool,
    node_id: &str,
    last_error: Option<&str>,
) -> Result<bool> {
    let now = mesh::now_rfc3339();
    let res = sqlx::query(
        "UPDATE mesh_peers SET last_seen_at = ?, last_error = ?, updated_at = ? WHERE node_id = ?",
    )
    .bind(&now)
    .bind(last_error)
    .bind(&now)
    .bind(node_id)
    .execute(pool)
    .await
    .context("touching mesh peer seen")?;
    Ok(res.rows_affected() > 0)
}

pub async fn upsert_subscription(pool: &SqlitePool, namespace: &str, mode: &str) -> Result<SubscriptionRow> {
    let now = mesh::now_rfc3339();
    sqlx::query(
        "INSERT INTO mesh_namespace_subscriptions (namespace, mode, created_at, updated_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(namespace) DO UPDATE SET
            mode = excluded.mode,
            updated_at = excluded.updated_at",
    )
    .bind(namespace)
    .bind(mode)
    .bind(&now)
    .bind(&now)
    .execute(pool)
    .await
    .context("upserting mesh subscription")?;

    get_subscription(pool, namespace)
        .await?
        .context("mesh subscription missing after upsert")
}

pub async fn get_subscription(pool: &SqlitePool, namespace: &str) -> Result<Option<SubscriptionRow>> {
    sqlx::query_as::<_, SubscriptionRow>(
        "SELECT namespace, mode, created_at, updated_at
         FROM mesh_namespace_subscriptions WHERE namespace = ?",
    )
    .bind(namespace)
    .fetch_optional(pool)
    .await
    .context("reading mesh subscription")
}

pub async fn list_subscriptions(pool: &SqlitePool) -> Result<Vec<SubscriptionRow>> {
    sqlx::query_as::<_, SubscriptionRow>(
        "SELECT namespace, mode, created_at, updated_at
         FROM mesh_namespace_subscriptions ORDER BY namespace ASC",
    )
    .fetch_all(pool)
    .await
    .context("listing mesh subscriptions")
}

pub async fn insert_revision(pool: &SqlitePool, rev: &NewRevision) -> Result<RevisionRow> {
    sqlx::query(
        "INSERT OR IGNORE INTO mesh_revisions (
            revision_id, namespace, author_node_id, prev_hash, body_hash, body_json,
            schema_version, app_version, signature, status, created_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&rev.revision_id)
    .bind(&rev.namespace)
    .bind(&rev.author_node_id)
    .bind(&rev.prev_hash)
    .bind(&rev.body_hash)
    .bind(&rev.body_json)
    .bind(rev.schema_version)
    .bind(&rev.app_version)
    .bind(&rev.signature)
    .bind(&rev.status)
    .bind(&rev.created_at)
    .execute(pool)
    .await
    .context("inserting mesh revision")?;

    get_revision(pool, &rev.revision_id)
        .await?
        .context("mesh revision missing after insert")
}

pub async fn get_revision(pool: &SqlitePool, revision_id: &str) -> Result<Option<RevisionRow>> {
    sqlx::query_as::<_, RevisionRow>(
        "SELECT revision_id, namespace, author_node_id, prev_hash, body_hash, body_json, schema_version, app_version, signature, status, created_at
         FROM mesh_revisions WHERE revision_id = ?",
    )
    .bind(revision_id)
    .fetch_optional(pool)
    .await
    .context("reading mesh revision")
}

pub async fn list_revisions(
    pool: &SqlitePool,
    namespace: &str,
    since: Option<&str>,
    limit: i64,
) -> Result<Vec<RevisionRow>> {
    let limit = limit.clamp(1, 1000);
    if let Some(since) = since {
        sqlx::query_as::<_, RevisionRow>(
            "SELECT revision_id, namespace, author_node_id, prev_hash, body_hash, body_json, schema_version, app_version, signature, status, created_at
             FROM mesh_revisions
             WHERE namespace = ? AND created_at > ?
             ORDER BY created_at ASC, revision_id ASC
             LIMIT ?",
        )
        .bind(namespace)
        .bind(since)
        .bind(limit)
        .fetch_all(pool)
        .await
        .context("listing mesh revisions since cursor")
    } else {
        sqlx::query_as::<_, RevisionRow>(
            "SELECT revision_id, namespace, author_node_id, prev_hash, body_hash, body_json, schema_version, app_version, signature, status, created_at
             FROM mesh_revisions
             WHERE namespace = ?
             ORDER BY created_at ASC, revision_id ASC
             LIMIT ?",
        )
        .bind(namespace)
        .bind(limit)
        .fetch_all(pool)
        .await
        .context("listing mesh revisions")
    }
}

pub async fn get_namespace_head(pool: &SqlitePool, namespace: &str) -> Result<Option<RevisionRow>> {
    sqlx::query_as::<_, RevisionRow>(
        "SELECT revision_id, namespace, author_node_id, prev_hash, body_hash, body_json, schema_version, app_version, signature, status, created_at
         FROM mesh_revisions
         WHERE namespace = ? AND status = 'active'
         ORDER BY created_at DESC, revision_id DESC
         LIMIT 1",
    )
    .bind(namespace)
    .fetch_optional(pool)
    .await
    .context("reading mesh namespace head")
}

pub async fn list_conflicts(pool: &SqlitePool, namespace: Option<&str>) -> Result<Vec<RevisionRow>> {
    if let Some(ns) = namespace {
        sqlx::query_as::<_, RevisionRow>(
            "SELECT revision_id, namespace, author_node_id, prev_hash, body_hash, body_json, schema_version, app_version, signature, status, created_at
             FROM mesh_revisions
             WHERE namespace = ? AND status = 'conflict'
             ORDER BY created_at DESC, revision_id DESC",
        )
        .bind(ns)
        .fetch_all(pool)
        .await
        .context("listing mesh conflicts")
    } else {
        sqlx::query_as::<_, RevisionRow>(
            "SELECT revision_id, namespace, author_node_id, prev_hash, body_hash, body_json, schema_version, app_version, signature, status, created_at
             FROM mesh_revisions
             WHERE status = 'conflict'
             ORDER BY created_at DESC, revision_id DESC",
        )
        .fetch_all(pool)
        .await
        .context("listing mesh conflicts")
    }
}

pub async fn supersede_active_heads(pool: &SqlitePool, namespace: &str, keep_revision_id: &str) -> Result<u64> {
    let res = sqlx::query(
        "UPDATE mesh_revisions SET status = 'superseded'
         WHERE namespace = ? AND status = 'active' AND revision_id <> ?",
    )
    .bind(namespace)
    .bind(keep_revision_id)
    .execute(pool)
    .await
    .context("superseding active mesh heads")?;
    Ok(res.rows_affected())
}

pub async fn mark_revision_status(pool: &SqlitePool, revision_id: &str, status: &str) -> Result<bool> {
    let res = sqlx::query("UPDATE mesh_revisions SET status = ? WHERE revision_id = ?")
        .bind(status)
        .bind(revision_id)
        .execute(pool)
        .await
        .context("updating mesh revision status")?;
    Ok(res.rows_affected() > 0)
}

pub async fn upsert_sync_state(
    pool: &SqlitePool,
    peer_node_id: &str,
    namespace: &str,
    last_seen_revision_id: &str,
    status: &str,
    detail: Option<&str>,
) -> Result<SyncStateRow> {
    let now = mesh::now_rfc3339();
    sqlx::query(
        "INSERT INTO mesh_sync_state (peer_node_id, namespace, last_seen_revision_id, last_sync_at, status, detail)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(peer_node_id, namespace) DO UPDATE SET
            last_seen_revision_id = excluded.last_seen_revision_id,
            last_sync_at = excluded.last_sync_at,
            status = excluded.status,
            detail = excluded.detail",
    )
    .bind(peer_node_id)
    .bind(namespace)
    .bind(last_seen_revision_id)
    .bind(&now)
    .bind(status)
    .bind(detail)
    .execute(pool)
    .await
    .context("upserting mesh sync state")?;

    sqlx::query_as::<_, SyncStateRow>(
        "SELECT peer_node_id, namespace, last_seen_revision_id, last_sync_at, status, detail
         FROM mesh_sync_state WHERE peer_node_id = ? AND namespace = ?",
    )
    .bind(peer_node_id)
    .bind(namespace)
    .fetch_one(pool)
    .await
    .context("reading mesh sync state after upsert")
}

pub async fn list_sync_state(pool: &SqlitePool) -> Result<Vec<SyncStateRow>> {
    sqlx::query_as::<_, SyncStateRow>(
        "SELECT peer_node_id, namespace, last_seen_revision_id, last_sync_at, status, detail
         FROM mesh_sync_state ORDER BY peer_node_id ASC, namespace ASC",
    )
    .fetch_all(pool)
    .await
    .context("listing mesh sync state")
}

// ---------------------------------------------------------------------------------------------
// Host group: persisted runtime snapshot (single row) + pending owner-ack keys.
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq, Eq)]
pub struct GroupPendingRow {
    pub namespace: String,
    pub revision_id: String,
    pub owner_node_id: String,
    pub since: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, FromRow)]
struct GroupStateRow {
    node_id: String,
    group_id: String,
    role: String,
    leader_node_id: Option<String>,
    preferred_leader_id: Option<String>,
    epoch: i64,
    state: String,
    idle_deadline: Option<String>,
    updated_at: String,
}

/// Load the single persisted group snapshot, if any.
pub async fn load_group_state(
    pool: &SqlitePool,
) -> Result<Option<crate::mesh_group::PersistedGroupState>> {
    let row = sqlx::query_as::<_, GroupStateRow>(
        "SELECT node_id, group_id, role, leader_node_id, preferred_leader_id, epoch, state, idle_deadline, updated_at
         FROM mesh_group_state LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .context("reading mesh group state")?;
    Ok(row.map(|r| crate::mesh_group::PersistedGroupState {
        node_id: r.node_id,
        group_id: r.group_id,
        role: r.role,
        leader_node_id: r.leader_node_id,
        preferred_leader_id: r.preferred_leader_id,
        epoch: u64::try_from(r.epoch).unwrap_or(0),
        state: r.state,
        idle_deadline: r.idle_deadline,
        updated_at: r.updated_at,
    }))
}

/// Persist the group snapshot as the single row (replaces any previous row).
pub async fn save_group_state(
    pool: &SqlitePool,
    state: &crate::mesh_group::PersistedGroupState,
) -> Result<()> {
    let epoch = i64::try_from(state.epoch).unwrap_or(i64::MAX);
    sqlx::query(
        "INSERT INTO mesh_group_state (
            node_id, group_id, role, leader_node_id, preferred_leader_id, epoch, state, idle_deadline, updated_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(node_id) DO UPDATE SET
            group_id = excluded.group_id,
            role = excluded.role,
            leader_node_id = excluded.leader_node_id,
            preferred_leader_id = excluded.preferred_leader_id,
            epoch = excluded.epoch,
            state = excluded.state,
            idle_deadline = excluded.idle_deadline,
            updated_at = excluded.updated_at",
    )
    .bind(&state.node_id)
    .bind(&state.group_id)
    .bind(&state.role)
    .bind(&state.leader_node_id)
    .bind(&state.preferred_leader_id)
    .bind(epoch)
    .bind(&state.state)
    .bind(&state.idle_deadline)
    .bind(&state.updated_at)
    .execute(pool)
    .await
    .context("saving mesh group state")?;
    // Keep it a single row even if the node identity changed between saves.
    sqlx::query("DELETE FROM mesh_group_state WHERE node_id <> ?")
        .bind(&state.node_id)
        .execute(pool)
        .await
        .context("pruning stale mesh group state rows")?;
    Ok(())
}

/// Insert or refresh a pending owner-ack key. `since` is preserved from the
/// first insert; only `updated_at`/owner refresh on conflict.
pub async fn upsert_pending(
    pool: &SqlitePool,
    key: &crate::mesh_group::PendingKey,
) -> Result<GroupPendingRow> {
    let now = mesh::now_rfc3339();
    let since = key
        .since
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| now.clone());
    sqlx::query(
        "INSERT INTO mesh_group_pending (namespace, revision_id, owner_node_id, since, updated_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(namespace, revision_id) DO UPDATE SET
            owner_node_id = CASE WHEN excluded.owner_node_id = ''
                THEN mesh_group_pending.owner_node_id ELSE excluded.owner_node_id END,
            updated_at = excluded.updated_at",
    )
    .bind(&key.namespace)
    .bind(&key.revision_id)
    .bind(&key.owner_node_id)
    .bind(&since)
    .bind(&now)
    .execute(pool)
    .await
    .context("upserting mesh group pending")?;

    sqlx::query_as::<_, GroupPendingRow>(
        "SELECT namespace, revision_id, owner_node_id, since, updated_at
         FROM mesh_group_pending WHERE namespace = ? AND revision_id = ?",
    )
    .bind(&key.namespace)
    .bind(&key.revision_id)
    .fetch_one(pool)
    .await
    .context("reading mesh group pending after upsert")
}

pub async fn list_pending(pool: &SqlitePool) -> Result<Vec<GroupPendingRow>> {
    sqlx::query_as::<_, GroupPendingRow>(
        "SELECT namespace, revision_id, owner_node_id, since, updated_at
         FROM mesh_group_pending ORDER BY since ASC, namespace ASC, revision_id ASC",
    )
    .fetch_all(pool)
    .await
    .context("listing mesh group pending")
}

pub async fn delete_pending(pool: &SqlitePool, namespace: &str, revision_id: &str) -> Result<bool> {
    let res = sqlx::query(
        "DELETE FROM mesh_group_pending WHERE namespace = ? AND revision_id = ?",
    )
    .bind(namespace)
    .bind(revision_id)
    .execute(pool)
    .await
    .context("deleting mesh group pending")?;
    Ok(res.rows_affected() > 0)
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct ReleaseRow {
    pub version: String,
    pub image: String,
    pub sha256: String,
    pub notes: String,
    pub url: String,
    pub published_by: String,
    pub published_at: String,
}

pub async fn get_release(pool: &SqlitePool) -> Result<ReleaseRow> {
    let row = sqlx::query_as::<_, ReleaseRow>(
        "SELECT version, image, sha256, notes, url, published_by, published_at FROM mesh_release WHERE id = 1",
    )
    .fetch_optional(pool)
    .await
    .context("reading mesh release")?;
    Ok(row.unwrap_or(ReleaseRow {
        version: String::new(),
        image: String::new(),
        sha256: String::new(),
        notes: String::new(),
        url: String::new(),
        published_by: String::new(),
        published_at: String::new(),
    }))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseInput {
    pub version: String,
    pub image: String,
    #[serde(default)]
    pub sha256: String,
    #[serde(default)]
    pub notes: String,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub published_by: String,
    #[serde(default)]
    pub published_at: String,
}

pub async fn put_release(pool: &SqlitePool, input: &ReleaseInput) -> Result<ReleaseRow> {
    let published_at = if input.published_at.trim().is_empty() {
        mesh::now_rfc3339()
    } else {
        input.published_at.clone()
    };
    sqlx::query(
        "INSERT INTO mesh_release (id, version, image, sha256, notes, url, published_by, published_at)
         VALUES (1, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(id) DO UPDATE SET
            version = excluded.version,
            image = excluded.image,
            sha256 = excluded.sha256,
            notes = excluded.notes,
            url = excluded.url,
            published_by = excluded.published_by,
            published_at = excluded.published_at",
    )
    .bind(input.version.trim())
    .bind(input.image.trim())
    .bind(input.sha256.trim())
    .bind(input.notes.trim())
    .bind(input.url.trim())
    .bind(input.published_by.trim())
    .bind(&published_at)
    .execute(pool)
    .await
    .context("upserting mesh release")?;
    get_release(pool).await
}
