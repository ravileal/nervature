use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;
use std::time::Duration;
use tracing::{info, warn};

use crate::db;
use crate::mesh::{self, RevisionClassification, RevisionInput, RevisionStatus};

pub const DEFAULT_INTERVAL_SECS: u64 = 30;
pub const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 10;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PeerNamespaceResult {
    pub peer_node_id: String,
    pub peer_name: String,
    pub namespace: String,
    pub status: String,
    pub pulled: usize,
    pub pushed: usize,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SyncSummary {
    pub ok: bool,
    pub peers_considered: usize,
    pub namespaces_considered: usize,
    pub results: Vec<PeerNamespaceResult>,
}

pub const FANOUT_PEER_LIMIT: usize = 5;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FanoutPeerResult {
    pub peer_node_id: String,
    pub status: String,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FanoutSummary {
    pub attempted: usize,
    pub sent: usize,
    pub failed: usize,
    pub results: Vec<FanoutPeerResult>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncAction {
    InSync,
    Pull,
    Push,
    PullAndPush,
}

/// Pure decision: what sync direction is needed given local/peer head ids.
pub fn decide_sync(local_head: Option<&str>, peer_head: Option<&str>) -> SyncAction {
    match (local_head, peer_head) {
        (None, None) => SyncAction::InSync,
        (None, Some(_)) => SyncAction::Pull,
        (Some(_), None) => SyncAction::Push,
        (Some(l), Some(p)) if l == p => SyncAction::InSync,
        (Some(_), Some(_)) => SyncAction::PullAndPush,
    }
}

/// Pure helper: deterministic, deduped list of namespaces to sync.
/// Includes local namespace plus all subscribed namespaces.
pub fn namespaces_to_sync(
    local_namespace: &str,
    subscriptions: &[db::mesh::SubscriptionRow],
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let local = local_namespace.trim();
    if !local.is_empty() {
        out.push(local.to_string());
    }
    for s in subscriptions {
        let ns = s.namespace.trim();
        if ns.is_empty() {
            continue;
        }
        if !out.iter().any(|n| n == ns) {
            out.push(ns.to_string());
        }
    }
    out
}

/// Pure helper: select trusted peers eligible for push fanout.
/// Keeps deterministic input order, skips peers without a usable base_url,
/// skips `exclude_peer` (node_id), dedupes by node_id, and limits to `limit`.
pub fn select_fanout_peers<'a>(
    peers: &'a [db::mesh::PeerRow],
    exclude_peer: Option<&str>,
    limit: usize,
) -> Vec<&'a db::mesh::PeerRow> {
    let exclude = exclude_peer.map(str::trim).filter(|s| !s.is_empty());
    let mut out: Vec<&'a db::mesh::PeerRow> = Vec::new();
    for peer in peers {
        if out.len() >= limit {
            break;
        }
        if peer.trust != "trusted" {
            continue;
        }
        if peer_base_url(&peer.base_url).is_none() {
            continue;
        }
        if let Some(ex) = exclude {
            if peer.node_id == ex {
                continue;
            }
        }
        if out.iter().any(|p| p.node_id == peer.node_id) {
            continue;
        }
        out.push(peer);
    }
    out
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
struct PeerIdentityResponse {
    node_id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    namespace: String,
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
struct PeerHeadResponse {
    revision_id: String,
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    body_hash: String,
    #[serde(default)]
    prev_hash: String,
    #[serde(default)]
    created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PeerRevisionView {
    revision_id: String,
    namespace: String,
    author_node_id: String,
    prev_hash: String,
    body_hash: String,
    manifest: serde_json::Value,
    schema_version: i64,
    app_version: String,
    signature: String,
    status: String,
    created_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct IngestRevisionBody {
    pub revision_id: String,
    pub namespace: String,
    pub author_node_id: String,
    pub prev_hash: String,
    pub body_hash: String,
    pub body_json: String,
    pub schema_version: i64,
    pub app_version: String,
    pub signature: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub(crate) struct IngestResponse {
    #[serde(default)]
    pub classification: String,
    #[serde(default)]
    pub stored: bool,
    #[serde(default)]
    pub applied: bool,
}

pub fn build_http_client(timeout: Duration) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .context("building mesh sync http client")
}

fn peer_base_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/').to_string();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

fn auth_header_value(token: &Option<String>) -> Option<String> {
    token
        .as_ref()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

async fn get_peer_identity(
    http: &reqwest::Client,
    base_url: &str,
    token: &Option<String>,
) -> Result<PeerIdentityResponse> {
    let mut req = http.get(format!("{}/mesh/identity", base_url));
    if let Some(t) = auth_header_value(token) {
        req = req.header("x-mesh-token", t);
    }
    let resp = req.send().await.context("GET /mesh/identity")?;
    let status = resp.status();
    let body = resp.text().await.context("reading identity body")?;
    if !status.is_success() {
        anyhow::bail!("identity status {}: {}", status, body);
    }
    serde_json::from_str(&body).context("parsing identity json")
}

fn encode_path_segment(s: &str) -> String {
    // Minimal percent-encoding for path segments (safe for namespace slugs; also handles / and spaces).
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => {
                out.push('%');
                out.push_str(&format!("{:02X}", b));
            }
        }
    }
    out
}

async fn get_peer_head(
    http: &reqwest::Client,
    base_url: &str,
    namespace: &str,
    token: &Option<String>,
) -> Result<Option<PeerHeadResponse>> {
    let mut req = http.get(format!(
        "{}/mesh/namespaces/{}/head",
        base_url,
        encode_path_segment(namespace)
    ));
    if let Some(t) = auth_header_value(token) {
        req = req.header("x-mesh-token", t);
    }
    let resp = req.send().await.context("GET /mesh/namespaces/{ns}/head")?;
    let status = resp.status();
    let body = resp.text().await.context("reading head body")?;
    if status.as_u16() == 404 {
        return Ok(None);
    }
    if !status.is_success() {
        anyhow::bail!("head status {}: {}", status, body);
    }
    let parsed: PeerHeadResponse = serde_json::from_str(&body).context("parsing head json")?;
    Ok(Some(parsed))
}

async fn get_peer_revisions(
    http: &reqwest::Client,
    base_url: &str,
    namespace: &str,
    since: Option<&str>,
    token: &Option<String>,
) -> Result<Vec<PeerRevisionView>> {
    let mut url = format!(
        "{}/mesh/namespaces/{}/revisions?limit=1000",
        base_url,
        encode_path_segment(namespace)
    );
    if let Some(since) = since.filter(|s| !s.trim().is_empty()) {
        url.push_str("&since=");
        url.push_str(&encode_path_segment(since));
    }
    let mut req = http.get(url);
    if let Some(t) = auth_header_value(token) {
        req = req.header("x-mesh-token", t);
    }
    let resp = req
        .send()
        .await
        .context("GET /mesh/namespaces/{ns}/revisions")?;
    let status = resp.status();
    let body = resp.text().await.context("reading revisions body")?;
    if !status.is_success() {
        anyhow::bail!("revisions status {}: {}", status, body);
    }
    serde_json::from_str(&body).context("parsing revisions json")
}

pub(crate) async fn post_revision_to_peer(
    http: &reqwest::Client,
    base_url: &str,
    namespace: &str,
    token: &Option<String>,
    rev: &IngestRevisionBody,
) -> Result<IngestResponse> {
    let mut req = http
        .post(format!(
            "{}/mesh/namespaces/{}/revisions",
            base_url,
            encode_path_segment(namespace)
        ))
        .json(rev);
    if let Some(t) = auth_header_value(token) {
        req = req.header("x-mesh-token", t);
    }
    let resp = req
        .send()
        .await
        .context("POST /mesh/namespaces/{ns}/revisions")?;
    let status = resp.status();
    let body = resp.text().await.context("reading ingest response body")?;
    if !status.is_success() {
        anyhow::bail!("ingest status {}: {}", status, body);
    }
    serde_json::from_str(&body).context("parsing ingest response json")
}

pub(crate) async fn push_revision_row_to_base(
    http: &reqwest::Client,
    peer_base: &str,
    token: &Option<String>,
    row: &db::mesh::RevisionRow,
) -> Result<IngestResponse> {
    let base = peer_base.trim().trim_end_matches('/');
    let body = revision_to_ingest_body(row);
    post_revision_to_peer(http, base, &row.namespace, token, &body).await
}

#[derive(Clone)]
pub struct SyncContext {
    pub pool: SqlitePool,
    pub mesh: crate::mesh::MeshConfig,
    pub routes: Option<std::sync::Arc<crate::routes::EventsConfig>>,
    pub gate: Option<std::sync::Arc<crate::mesh_group::GroupGate>>,
}

fn mode_allows_apply(mode: &str) -> bool {
    mode == "apply"
}

pub(crate) async fn finalize_pending_owner_ack(
    ctx: &SyncContext,
    namespace: &str,
    revision_id: &str,
) -> Result<bool> {
    let Some(row) = db::mesh::get_revision(&ctx.pool, revision_id).await? else {
        return Ok(false);
    };
    if row.status != RevisionStatus::PendingOwnerAck.as_str() || row.namespace != namespace {
        return Ok(false);
    }
    // Apply before promotion: a failed apply keeps the revision pending so
    // the next round retries (no head advance, no pending deletion). Pull provisions the
    // topology only; mDNS is applied by the owner at propose/ingest, never by this path.
    let _ = apply_revision_if_allowed(ctx, namespace, &row).await?;
    db::mesh::mark_revision_status(&ctx.pool, revision_id, RevisionStatus::Active.as_str()).await?;
    db::mesh::supersede_active_heads(&ctx.pool, namespace, revision_id).await?;
    db::mesh::delete_pending(&ctx.pool, namespace, revision_id).await?;
    info!(
        namespace = namespace,
        revision_id = revision_id,
        "mesh pending_owner_ack finalized"
    );
    Ok(true)
}

async fn revision_is_active_on_peer(
    http: &reqwest::Client,
    peer_base: &str,
    namespace: &str,
    revision_id: &str,
    token: &Option<String>,
) -> bool {
    let Ok(revisions) = get_peer_revisions(http, peer_base, namespace, None, token).await else {
        return false;
    };
    revisions
        .iter()
        .any(|r| r.revision_id == revision_id && r.status == "active")
}

pub async fn run_pending_finalize_round(ctx: &SyncContext, http: &reqwest::Client) {
    let pending = match db::mesh::list_pending(&ctx.pool).await {
        Ok(v) => v,
        Err(e) => {
            warn!(error = %e, "mesh pending finalize: failed to list pending keys");
            return;
        }
    };
    for p in pending {
        let owner_base = if let Some(gate) = ctx.gate.as_ref() {
            gate.directory()
                .into_iter()
                .find(|m| m.node_id == p.owner_node_id)
                .map(|m| m.public_url)
                .unwrap_or_default()
        } else {
            String::new()
        };
        let owner_base = if owner_base.trim().is_empty() {
            match db::mesh::list_peers(&ctx.pool).await {
                Ok(peers) => peers
                    .into_iter()
                    .find(|r| r.node_id == p.owner_node_id)
                    .map(|r| r.base_url)
                    .unwrap_or_default(),
                Err(_) => String::new(),
            }
        } else {
            owner_base
        };
        let owner_base = owner_base.trim().trim_end_matches('/').to_string();
        if owner_base.is_empty() {
            continue;
        }

        let head = match get_peer_head(http, &owner_base, &p.namespace, &ctx.mesh.token).await {
            Ok(v) => v,
            Err(_) => continue, // owner unreachable => pending persists
        };
        let owner_has_it = match head {
            Some(h) if h.revision_id == p.revision_id => true,
            Some(_) => {
                revision_is_active_on_peer(
                    http,
                    &owner_base,
                    &p.namespace,
                    &p.revision_id,
                    &ctx.mesh.token,
                )
                .await
            }
            None => false,
        };
        if !owner_has_it {
            continue;
        }
        match finalize_pending_owner_ack(ctx, &p.namespace, &p.revision_id).await {
            Ok(true) => {
                if let Some(gate) = ctx.gate.as_ref() {
                    gate.remove_pending_key(&p.namespace, &p.revision_id);
                }
            }
            Ok(false) => {
                let _ = db::mesh::delete_pending(&ctx.pool, &p.namespace, &p.revision_id).await;
                if let Some(gate) = ctx.gate.as_ref() {
                    gate.remove_pending_key(&p.namespace, &p.revision_id);
                }
            }
            Err(e) => {
                warn!(
                    error = %e, namespace = %p.namespace, revision_id = %p.revision_id,
                    "mesh pending finalize failed"
                );
            }
        }
    }
}

async fn apply_revision_if_allowed(
    ctx: &SyncContext,
    namespace: &str,
    revision: &db::mesh::RevisionRow,
) -> Result<bool> {
    if !mesh::is_schema_supported(revision.schema_version) {
        warn!(
            namespace = namespace,
            revision_id = %revision.revision_id,
            "mesh sync apply skipped: schema not supported"
        );
        return Ok(false);
    }

    let subscription = db::mesh::get_subscription(&ctx.pool, namespace).await?;
    let mode = subscription
        .as_ref()
        .map(|s| s.mode.as_str())
        .unwrap_or("observe");
    if !mode_allows_apply(mode) {
        info!(
            namespace = namespace,
            revision_id = %revision.revision_id,
            mode = mode,
            "mesh sync: revision stored but not applied (observe mode)"
        );
        return Ok(false);
    }

    let identity = db::mesh::get_node_identity(&ctx.pool).await?;
    let own_namespace = identity.as_ref().map(|n| n.namespace.clone());
    let is_own = own_namespace.as_deref() == Some(namespace);
    if !is_own {
        info!(
            namespace = namespace,
            revision_id = %revision.revision_id,
            own_namespace = ?own_namespace,
            "mesh sync apply: explicit apply subscription for non-local namespace"
        );
    }

    let manifest: mesh::ConfigManifest =
        serde_json::from_str(&revision.body_json).context("invalid manifest json")?;
    if manifest.namespace != namespace {
        anyhow::bail!("manifest namespace mismatch");
    }
    // Gate by author (not by namespace): only the node that authored the revision may apply
    // the transported mDNS block. A foreign block is carried but never published. The gate is an
    // operational convention (shared mesh token), not a security boundary.
    //
    // Pull deliberately does NOT apply mDNS, even when the local node authored the revision:
    // `apply_revision_if_allowed` here only provisions the topology. The owner applies its block
    // at `propose` (origin) and at the HTTP ingest; pull is a transport/head-promotion path, not
    // a recovery or apply path for the owner's publisher. Consumers stay inert either way.
    if manifest.mdns.as_ref().is_some_and(|b| b.enabled)
        && crate::api_mesh::mdns_block_for_local_author(
            &manifest,
            &revision.author_node_id,
            identity.as_ref().map(|n| n.node_id.as_str()),
        )
        .is_none()
    {
        info!(
            namespace = namespace,
            revision_id = %revision.revision_id,
            author = %revision.author_node_id,
            "mesh sync apply: mdns block transported but not applied (revision authored by another node)"
        );
    }
    let config = crate::api_mesh::manifest_to_events_config(&manifest);
    crate::provision::aplicar(&ctx.pool, &config, false, false)
        .await
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;
    info!(namespace = namespace, revision_id = %revision.revision_id, "mesh sync revision applied");
    Ok(true)
}

async fn record_pending_owner_ack_sync(
    ctx: &SyncContext,
    http: &reqwest::Client,
    owner: &crate::mesh_group::MemberInfo,
    row: &db::mesh::RevisionRow,
) {
    let key = crate::mesh_group::PendingKey {
        namespace: row.namespace.clone(),
        revision_id: row.revision_id.clone(),
        owner_node_id: owner.node_id.clone(),
        since: Some(row.created_at.clone()),
    };
    if let Err(e) = db::mesh::upsert_pending(&ctx.pool, &key).await {
        warn!(error = %e, namespace = %row.namespace, revision_id = %row.revision_id,
            "mesh sync owner-first gate: failed to persist pending key");
    }
    let epoch = if let Some(gate) = ctx.gate.as_ref() {
        gate.upsert_pending_key(key.clone());
        gate.epoch()
    } else {
        0
    };
    let base = owner.public_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return;
    }
    let wake = crate::mesh_group::WakeRequest {
        reason: crate::mesh_group::WakeReason::Config,
        responsibility: format!("config:{}", row.namespace),
        request_id: format!("config:{}:{}", row.namespace, row.revision_id),
        epoch,
    };
    let mut req = http.post(format!("{base}/mesh/group/wake")).json(&wake);
    if let Some(t) = auth_header_value(&ctx.mesh.token) {
        req = req.header("x-mesh-token", t);
    }
    let _ = req.send().await;
    if let Err(e) = push_revision_row_to_base(http, base, &ctx.mesh.token, row).await {
        warn!(error = %e, namespace = %row.namespace, revision_id = %row.revision_id,
            "mesh sync owner-first gate: failed to push pending revision to owner");
    }
}

async fn ingest_revision_locally(
    ctx: &SyncContext,
    http: &reqwest::Client,
    rev: &PeerRevisionView,
) -> Result<(RevisionClassification, bool, bool)> {
    let token = ctx.mesh.token.clone().unwrap_or_default();
    let head = db::mesh::get_namespace_head(&ctx.pool, &rev.namespace).await?;
    let head_hash = head.as_ref().map(|h| h.body_hash.as_str());
    let known = db::mesh::get_revision(&ctx.pool, &rev.revision_id)
        .await?
        .is_some();

    let body_json = serde_json::to_string(&rev.manifest).context("serializing manifest")?;
    let input = RevisionInput {
        revision_id: &rev.revision_id,
        namespace: &rev.namespace,
        author_node_id: &rev.author_node_id,
        prev_hash: &rev.prev_hash,
        body_hash: &rev.body_hash,
        body_json: &body_json,
        schema_version: rev.schema_version,
        signature: &rev.signature,
    };
    let classification = mesh::classify_revision(&input, &rev.created_at, &token, head_hash, known);

    let foreign_owner = if matches!(classification, RevisionClassification::AcceptedFastForward) {
        ctx.gate
            .as_ref()
            .and_then(|g| g.foreign_owner_for_namespace(&rev.namespace))
    } else {
        None
    };
    let effective_classification = if foreign_owner.is_some() {
        RevisionClassification::PendingOwnerAck
    } else {
        classification
    };

    let stored_status = match effective_classification {
        RevisionClassification::AcceptedFastForward => Some(RevisionStatus::Active.as_str()),
        RevisionClassification::Conflict => Some(RevisionStatus::Conflict.as_str()),
        RevisionClassification::PendingOwnerAck => Some(RevisionStatus::PendingOwnerAck.as_str()),
        _ => None,
    };

    let mut stored = false;
    let mut applied = false;
    if let Some(status) = stored_status {
        let new_rev = db::mesh::NewRevision {
            revision_id: rev.revision_id.clone(),
            namespace: rev.namespace.clone(),
            author_node_id: rev.author_node_id.clone(),
            prev_hash: rev.prev_hash.clone(),
            body_hash: rev.body_hash.clone(),
            body_json: body_json.clone(),
            schema_version: rev.schema_version,
            app_version: rev.app_version.clone(),
            signature: rev.signature.clone(),
            status: status.to_string(),
            created_at: rev.created_at.clone(),
        };
        db::mesh::insert_revision(&ctx.pool, &new_rev).await?;
        stored = true;
        if matches!(
            effective_classification,
            RevisionClassification::PendingOwnerAck
        ) {
            if let (Some(owner), Some(row)) = (
                foreign_owner.as_ref(),
                db::mesh::get_revision(&ctx.pool, &rev.revision_id).await?,
            ) {
                record_pending_owner_ack_sync(ctx, http, owner, &row).await;
            }
            warn!(
                namespace = %rev.namespace,
                revision_id = %rev.revision_id,
                "mesh sync: revision gated as pending_owner_ack (owner-first)"
            );
        } else if matches!(
            effective_classification,
            RevisionClassification::AcceptedFastForward
        ) {
            // Same order rule as the HTTP ingest: a revision carrying an mDNS block promotes
            // the head only after a successful apply, so a failed apply keeps the previous
            // head. On failure the revision is marked rejected (it would otherwise stay the
            // newest active head); revisions without the block keep the legacy order.
            let carries_mdns = serde_json::from_str::<mesh::ConfigManifest>(&body_json)
                .map(|m| m.mdns.is_some())
                .unwrap_or(false);
            if !carries_mdns {
                db::mesh::supersede_active_heads(&ctx.pool, &rev.namespace, &rev.revision_id)
                    .await?;
            }
            if let Some(row) = db::mesh::get_revision(&ctx.pool, &rev.revision_id).await? {
                match apply_revision_if_allowed(ctx, &rev.namespace, &row).await {
                    Ok(v) => applied = v,
                    Err(e) => {
                        if carries_mdns {
                            db::mesh::mark_revision_status(
                                &ctx.pool,
                                &rev.revision_id,
                                RevisionStatus::Rejected.as_str(),
                            )
                            .await?;
                        }
                        return Err(e);
                    }
                }
            }
            if carries_mdns {
                db::mesh::supersede_active_heads(&ctx.pool, &rev.namespace, &rev.revision_id)
                    .await?;
            }
        } else if matches!(effective_classification, RevisionClassification::Conflict) {
            warn!(
                namespace = %rev.namespace,
                revision_id = %rev.revision_id,
                prev_hash = %rev.prev_hash,
                "mesh sync: revision stored as conflict"
            );
        }
    }

    Ok((effective_classification, stored, applied))
}

pub(crate) fn revision_to_ingest_body(row: &db::mesh::RevisionRow) -> IngestRevisionBody {
    IngestRevisionBody {
        revision_id: row.revision_id.clone(),
        namespace: row.namespace.clone(),
        author_node_id: row.author_node_id.clone(),
        prev_hash: row.prev_hash.clone(),
        body_hash: row.body_hash.clone(),
        body_json: row.body_json.clone(),
        schema_version: row.schema_version,
        app_version: row.app_version.clone(),
        signature: row.signature.clone(),
        created_at: row.created_at.clone(),
    }
}

async fn pull_missing(
    ctx: &SyncContext,
    http: &reqwest::Client,
    peer_base: &str,
    namespace: &str,
    local_head: Option<&db::mesh::RevisionRow>,
) -> Result<(usize, Option<String>)> {
    let since = local_head.map(|h| h.created_at.as_str());
    let revisions = get_peer_revisions(http, peer_base, namespace, since, &ctx.mesh.token).await?;
    let mut pulled = 0usize;
    let mut last_issue: Option<String> = None;
    for rev in &revisions {
        let (classification, stored, _applied) = ingest_revision_locally(ctx, http, rev).await?;
        if stored {
            pulled += 1;
        }
        match classification {
            RevisionClassification::Conflict => {
                last_issue = Some(format!("conflict:{}", rev.revision_id));
            }
            RevisionClassification::PendingOwnerAck => {
                last_issue = Some(format!("pending_owner_ack:{}", rev.revision_id));
            }
            RevisionClassification::SchemaTooNew
            | RevisionClassification::BadSignature
            | RevisionClassification::BadHash => {
                last_issue = Some(format!("{}:{}", classification.as_str(), rev.revision_id));
            }
            _ => {}
        }
    }
    Ok((pulled, last_issue))
}

async fn push_missing(
    ctx: &SyncContext,
    http: &reqwest::Client,
    peer_base: &str,
    namespace: &str,
    peer_head: Option<&PeerHeadResponse>,
) -> Result<(usize, Option<String>)> {
    let local_head = db::mesh::get_namespace_head(&ctx.pool, namespace).await?;
    let Some(_local_head) = local_head else {
        return Ok((0, None));
    };

    // Determine which local revisions to push.
    let since = if let Some(peer_head) = peer_head {
        // If we know the peer head revision locally, push revisions after it.
        if let Some(local_row) = db::mesh::get_revision(&ctx.pool, &peer_head.revision_id).await? {
            Some(local_row.created_at)
        } else {
            // Peer head unknown locally: push everything (idempotent) to give peer a chance.
            None
        }
    } else {
        None
    };

    let rows = db::mesh::list_revisions(&ctx.pool, namespace, since.as_deref(), 1000).await?;
    let mut pushed = 0usize;
    let mut last_issue: Option<String> = None;
    for row in &rows {
        let body = revision_to_ingest_body(row);
        match post_revision_to_peer(http, peer_base, namespace, &ctx.mesh.token, &body).await {
            Ok(resp) => {
                if resp.stored {
                    pushed += 1;
                }
                // peer may report conflict/incompatible; record but keep going (idempotent)
                if resp.classification == "conflict" {
                    last_issue = Some(format!("peer_conflict:{}", row.revision_id));
                } else if resp.classification == "schema_too_new"
                    || resp.classification == "bad_signature"
                    || resp.classification == "bad_hash"
                {
                    last_issue = Some(format!("peer_{}:{}", resp.classification, row.revision_id));
                }
            }
            Err(e) => {
                return Err(e.context(format!("pushing revision {}", row.revision_id)));
            }
        }
    }
    Ok((pushed, last_issue))
}

/// Push a single revision to trusted peers (best-effort, fire-and-forget friendly).
/// Selects up to `FANOUT_PEER_LIMIT` trusted peers with a base_url, skips
/// `exclude_peer` (node_id), posts the revision, and marks sync_state ok on success.
pub async fn fanout_revision(
    pool: &SqlitePool,
    http: &reqwest::Client,
    mesh: &crate::mesh::MeshConfig,
    revision: &db::mesh::RevisionRow,
    exclude_peer: Option<&str>,
) -> FanoutSummary {
    let peers = match db::mesh::list_peers(pool).await {
        Ok(v) => v,
        Err(e) => {
            warn!(
                error = %e,
                revision_id = %revision.revision_id,
                namespace = %revision.namespace,
                "mesh fanout: failed to list peers"
            );
            return FanoutSummary {
                attempted: 0,
                sent: 0,
                failed: 0,
                results: Vec::new(),
            };
        }
    };

    let targets = select_fanout_peers(&peers, exclude_peer, FANOUT_PEER_LIMIT);
    let mut summary = FanoutSummary {
        attempted: targets.len(),
        sent: 0,
        failed: 0,
        results: Vec::with_capacity(targets.len()),
    };
    let body = revision_to_ingest_body(revision);

    for peer in targets {
        let Some(base) = peer_base_url(&peer.base_url) else {
            continue;
        };
        match post_revision_to_peer(http, &base, &revision.namespace, &mesh.token, &body).await {
            Ok(_resp) => {
                summary.sent += 1;
                let _ = db::mesh::upsert_sync_state(
                    pool,
                    &peer.node_id,
                    &revision.namespace,
                    &revision.revision_id,
                    "ok",
                    Some("fanout"),
                )
                .await;
                summary.results.push(FanoutPeerResult {
                    peer_node_id: peer.node_id.clone(),
                    status: "sent".to_string(),
                    detail: None,
                });
            }
            Err(e) => {
                summary.failed += 1;
                let msg = e.to_string();
                warn!(
                    peer = %peer.node_id,
                    namespace = %revision.namespace,
                    revision_id = %revision.revision_id,
                    error = %msg,
                    "mesh fanout: push failed"
                );
                summary.results.push(FanoutPeerResult {
                    peer_node_id: peer.node_id.clone(),
                    status: "failed".to_string(),
                    detail: Some(msg),
                });
            }
        }
    }

    summary
}

fn classify_issue_status(issue: &Option<String>) -> Option<&'static str> {
    let Some(issue) = issue else {
        return None;
    };
    if issue.starts_with("conflict:") || issue.starts_with("peer_conflict:") {
        Some("conflict")
    } else if issue.starts_with("pending_owner_ack:") {
        Some("pending_owner_ack")
    } else if issue.starts_with("schema_too_new:")
        || issue.starts_with("bad_signature:")
        || issue.starts_with("bad_hash:")
        || issue.starts_with("peer_schema_too_new:")
        || issue.starts_with("peer_bad_signature:")
        || issue.starts_with("peer_bad_hash:")
    {
        Some("incompatible")
    } else {
        None
    }
}

async fn sync_peer_namespace(
    ctx: &SyncContext,
    http: &reqwest::Client,
    peer: &db::mesh::PeerRow,
    peer_base: &str,
    namespace: &str,
) -> PeerNamespaceResult {
    let mut result = PeerNamespaceResult {
        peer_node_id: peer.node_id.clone(),
        peer_name: peer.name.clone(),
        namespace: namespace.to_string(),
        status: "ok".to_string(),
        pulled: 0,
        pushed: 0,
        detail: None,
    };

    let local_head = match db::mesh::get_namespace_head(&ctx.pool, namespace).await {
        Ok(v) => v,
        Err(e) => {
            result.status = "unreachable".to_string();
            result.detail = Some(format!("local head error: {e}"));
            return result;
        }
    };

    let peer_head = match get_peer_head(http, peer_base, namespace, &ctx.mesh.token).await {
        Ok(v) => v,
        Err(e) => {
            result.status = "unreachable".to_string();
            result.detail = Some(e.to_string());
            let _ = db::mesh::upsert_sync_state(
                &ctx.pool,
                &peer.node_id,
                namespace,
                local_head
                    .as_ref()
                    .map(|h| h.revision_id.as_str())
                    .unwrap_or(""),
                "unreachable",
                result.detail.as_deref(),
            )
            .await;
            return result;
        }
    };

    let local_head_id = local_head.as_ref().map(|h| h.revision_id.as_str());
    let peer_head_id = peer_head.as_ref().map(|h| h.revision_id.as_str());
    let action = decide_sync(local_head_id, peer_head_id);

    let mut issue: Option<String> = None;

    if matches!(action, SyncAction::Pull | SyncAction::PullAndPush) {
        match pull_missing(ctx, http, peer_base, namespace, local_head.as_ref()).await {
            Ok((n, pull_issue)) => {
                result.pulled = n;
                if issue.is_none() {
                    issue = pull_issue;
                }
            }
            Err(e) => {
                result.status = "unreachable".to_string();
                result.detail = Some(format!("pull failed: {e}"));
                let _ = db::mesh::upsert_sync_state(
                    &ctx.pool,
                    &peer.node_id,
                    namespace,
                    local_head
                        .as_ref()
                        .map(|h| h.revision_id.as_str())
                        .unwrap_or(""),
                    "unreachable",
                    result.detail.as_deref(),
                )
                .await;
                return result;
            }
        }
    }

    if matches!(action, SyncAction::Push | SyncAction::PullAndPush) {
        match push_missing(ctx, http, peer_base, namespace, peer_head.as_ref()).await {
            Ok((n, push_issue)) => {
                result.pushed = n;
                if issue.is_none() {
                    issue = push_issue;
                }
            }
            Err(e) => {
                result.status = "unreachable".to_string();
                result.detail = Some(format!("push failed: {e}"));
                let _ = db::mesh::upsert_sync_state(
                    &ctx.pool,
                    &peer.node_id,
                    namespace,
                    local_head
                        .as_ref()
                        .map(|h| h.revision_id.as_str())
                        .unwrap_or(""),
                    "unreachable",
                    result.detail.as_deref(),
                )
                .await;
                return result;
            }
        }
    }

    // Refresh local head after pull.
    let final_local_head = db::mesh::get_namespace_head(&ctx.pool, namespace)
        .await
        .ok()
        .flatten();
    let final_local_head_id = final_local_head
        .as_ref()
        .map(|h| h.revision_id.clone())
        .unwrap_or_default();

    // Determine final status.
    let final_peer_head = get_peer_head(http, peer_base, namespace, &ctx.mesh.token)
        .await
        .ok()
        .flatten();
    let final_peer_head_id = final_peer_head.as_ref().map(|h| h.revision_id.as_str());
    let final_local_id_opt = final_local_head.as_ref().map(|h| h.revision_id.as_str());

    if let Some(status) = classify_issue_status(&issue) {
        result.status = status.to_string();
        result.detail = issue;
    } else if matches!(
        decide_sync(final_local_id_opt, final_peer_head_id),
        SyncAction::InSync
    ) {
        result.status = "ok".to_string();
        result.detail = None;
    } else {
        // Not in sync but no explicit conflict/incompatible issue detected.
        result.status = "behind".to_string();
        result.detail = Some(format!(
            "local_head={:?} peer_head={:?}",
            final_local_id_opt, final_peer_head_id
        ));
    }

    let _ = db::mesh::upsert_sync_state(
        &ctx.pool,
        &peer.node_id,
        namespace,
        &final_local_head_id,
        &result.status,
        result.detail.as_deref(),
    )
    .await;

    result
}

async fn pull_release_from_peers(
    ctx: &SyncContext,
    http: &reqwest::Client,
    peers: &[db::mesh::PeerRow],
) {
    let local = match db::mesh::get_release(&ctx.pool).await {
        Ok(r) => r,
        Err(_) => return,
    };
    let mut best = local.clone();
    for peer in peers.iter().filter(|p| p.trust == "trusted") {
        let base = peer.base_url.trim_end_matches('/');
        let mut req = http.get(format!("{base}/mesh/release"));
        if let Some(t) = ctx
            .mesh
            .token
            .as_ref()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            req = req.header("x-mesh-token", t);
        }
        let Ok(resp) = req.send().await else { continue };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(remote) = resp.json::<db::mesh::ReleaseRow>().await else {
            continue;
        };
        if remote.version.trim().is_empty() || remote.published_at.trim().is_empty() {
            continue;
        }
        if remote.published_at > best.published_at || best.published_at.trim().is_empty() {
            best = remote;
        }
    }
    if best.published_at != local.published_at && !best.version.trim().is_empty() {
        let input = db::mesh::ReleaseInput {
            version: best.version,
            image: best.image,
            sha256: best.sha256,
            notes: best.notes,
            url: best.url,
            published_by: best.published_by,
            published_at: best.published_at,
        };
        let _ = db::mesh::put_release(&ctx.pool, &input).await;
    }
}

pub async fn run_round(ctx: &SyncContext) -> SyncSummary {
    let http = match build_http_client(Duration::from_secs(DEFAULT_HTTP_TIMEOUT_SECS)) {
        Ok(c) => c,
        Err(e) => {
            return SyncSummary {
                ok: false,
                peers_considered: 0,
                namespaces_considered: 0,
                results: vec![PeerNamespaceResult {
                    peer_node_id: "".into(),
                    peer_name: "".into(),
                    namespace: "".into(),
                    status: "unreachable".into(),
                    pulled: 0,
                    pushed: 0,
                    detail: Some(e.to_string()),
                }],
            };
        }
    };

    let local_identity = match db::mesh::get_node_identity(&ctx.pool).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return SyncSummary {
                ok: false,
                peers_considered: 0,
                namespaces_considered: 0,
                results: vec![],
            };
        }
        Err(e) => {
            return SyncSummary {
                ok: false,
                peers_considered: 0,
                namespaces_considered: 0,
                results: vec![PeerNamespaceResult {
                    peer_node_id: "".into(),
                    peer_name: "".into(),
                    namespace: "".into(),
                    status: "unreachable".into(),
                    pulled: 0,
                    pushed: 0,
                    detail: Some(format!("identity error: {e}")),
                }],
            };
        }
    };

    // Owner-first ack/finalize: if the owner has the revision active, promote
    // the local pending_owner_ack copy into the normal apply/sync cycle.
    run_pending_finalize_round(ctx, &http).await;

    let peers = match db::mesh::list_peers(&ctx.pool).await {
        Ok(v) => v,
        Err(e) => {
            return SyncSummary {
                ok: false,
                peers_considered: 0,
                namespaces_considered: 0,
                results: vec![PeerNamespaceResult {
                    peer_node_id: "".into(),
                    peer_name: "".into(),
                    namespace: "".into(),
                    status: "unreachable".into(),
                    pulled: 0,
                    pushed: 0,
                    detail: Some(format!("list peers error: {e}")),
                }],
            };
        }
    };

    // LWW pull for desired release (control-plane rollout intent).
    pull_release_from_peers(ctx, &http, &peers).await;

    let subscriptions = match db::mesh::list_subscriptions(&ctx.pool).await {
        Ok(v) => v,
        Err(_) => Vec::new(),
    };
    let namespaces = namespaces_to_sync(&local_identity.namespace, &subscriptions);

    let mut results = Vec::new();
    let mut peers_considered = 0usize;

    for peer in peers {
        if peer.trust != "trusted" {
            continue;
        }
        let Some(peer_base) = peer_base_url(&peer.base_url) else {
            continue;
        };
        peers_considered += 1;

        // Spec: GET peer /mesh/identity
        match get_peer_identity(&http, &peer_base, &ctx.mesh.token).await {
            Ok(remote) => {
                let _ = db::mesh::touch_peer_seen(&ctx.pool, &peer.node_id, None).await;
                // Opportunistic refresh of name/namespace if empty? No, don't overwrite.
                let _ = remote;
            }
            Err(e) => {
                let msg = e.to_string();
                let _ = db::mesh::touch_peer_seen(&ctx.pool, &peer.node_id, Some(&msg)).await;
                for ns in &namespaces {
                    let r = PeerNamespaceResult {
                        peer_node_id: peer.node_id.clone(),
                        peer_name: peer.name.clone(),
                        namespace: ns.clone(),
                        status: "unreachable".to_string(),
                        pulled: 0,
                        pushed: 0,
                        detail: Some(msg.clone()),
                    };
                    let _ = db::mesh::upsert_sync_state(
                        &ctx.pool,
                        &peer.node_id,
                        ns,
                        "",
                        "unreachable",
                        Some(&msg),
                    )
                    .await;
                    results.push(r);
                }
                continue;
            }
        }

        for ns in &namespaces {
            let r = sync_peer_namespace(ctx, &http, &peer, &peer_base, ns).await;
            results.push(r);
        }
    }

    let ok = results.iter().all(|r| r.status == "ok");
    SyncSummary {
        ok,
        peers_considered,
        namespaces_considered: namespaces.len(),
        results,
    }
}

pub async fn run_background(ctx: SyncContext, mut shutdown: tokio::sync::watch::Receiver<bool>) {
    let mut interval = tokio::time::interval(Duration::from_secs(DEFAULT_INTERVAL_SECS));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let summary = run_round(&ctx).await;
                info!(
                    ok = summary.ok,
                    peers = summary.peers_considered,
                    namespaces = summary.namespaces_considered,
                    results = summary.results.len(),
                    "mesh sync round complete"
                );
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    info!("mesh sync background task stopping");
                    break;
                }
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalRegistryEntry {
    pub node_id: String,
    pub name: String,
    pub namespace: String,
    pub base_url: String,
    pub pid: u32,
    pub started_at: String,
    pub port: u16,
}

pub fn default_registry_path() -> std::path::PathBuf {
    if let Some(home) = std::env::var_os("HOME") {
        return std::path::PathBuf::from(home)
            .join(".config")
            .join("event-hub")
            .join("mesh-registry.json");
    }
    std::path::PathBuf::from("mesh-registry.json")
}

pub fn registry_path(config: &crate::mesh::MeshConfig) -> std::path::PathBuf {
    config
        .registry_path
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(std::path::PathBuf::from)
        .unwrap_or_else(default_registry_path)
}

pub fn read_local_registry(path: &std::path::Path) -> Vec<LocalRegistryEntry> {
    let Ok(bytes) = std::fs::read(path) else {
        return Vec::new();
    };
    serde_json::from_slice(&bytes).unwrap_or_default()
}

fn write_local_registry(path: &std::path::Path, entries: &[LocalRegistryEntry]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).context("creating mesh registry dir")?;
    }
    let tmp = path.with_extension("json.tmp");
    let body = serde_json::to_vec_pretty(entries).context("serializing mesh registry")?;
    std::fs::write(&tmp, body).context("writing mesh registry tmp")?;
    std::fs::rename(&tmp, path).context("renaming mesh registry tmp")?;
    Ok(())
}

pub fn register_local_entry(path: &std::path::Path, entry: LocalRegistryEntry) -> Result<()> {
    let mut entries = read_local_registry(path);
    entries.retain(|e| !(e.node_id == entry.node_id && e.pid == entry.pid));
    entries.push(entry);
    entries.sort_by(|a, b| a.node_id.cmp(&b.node_id).then(a.pid.cmp(&b.pid)));
    write_local_registry(path, &entries)
}

pub fn unregister_local_entry(path: &std::path::Path, node_id: &str, pid: u32) -> Result<()> {
    let mut entries = read_local_registry(path);
    let before = entries.len();
    entries.retain(|e| !(e.node_id == node_id && e.pid == pid));
    if entries.len() != before || path.exists() {
        write_local_registry(path, &entries)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;
    use sqlx::sqlite::SqlitePoolOptions;

    #[test]
    fn decide_sync_cases() {
        assert_eq!(decide_sync(None, None), SyncAction::InSync);
        assert_eq!(decide_sync(None, Some("a")), SyncAction::Pull);
        assert_eq!(decide_sync(Some("a"), None), SyncAction::Push);
        assert_eq!(decide_sync(Some("a"), Some("a")), SyncAction::InSync);
        assert_eq!(decide_sync(Some("a"), Some("b")), SyncAction::PullAndPush);
    }

    #[test]
    fn namespaces_to_sync_is_deduped_and_includes_local() {
        let subs = vec![
            db::mesh::SubscriptionRow {
                namespace: "lab".into(),
                mode: "observe".into(),
                created_at: "t".into(),
                updated_at: "t".into(),
            },
            db::mesh::SubscriptionRow {
                namespace: "prod".into(),
                mode: "apply".into(),
                created_at: "t".into(),
                updated_at: "t".into(),
            },
            db::mesh::SubscriptionRow {
                namespace: "lab".into(),
                mode: "observe".into(),
                created_at: "t".into(),
                updated_at: "t".into(),
            },
        ];
        let got = namespaces_to_sync("lab", &subs);
        assert_eq!(got, vec!["lab".to_string(), "prod".to_string()]);
    }

    #[test]
    fn registry_register_and_unregister() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("mesh-registry.json");
        let entry = LocalRegistryEntry {
            node_id: "n1".into(),
            name: "node-a".into(),
            namespace: "lab".into(),
            base_url: "http://127.0.0.1:8095".into(),
            pid: 123,
            started_at: "2026-01-01T00:00:00Z".into(),
            port: 8095,
        };
        register_local_entry(&path, entry.clone()).expect("register");
        let entries = read_local_registry(&path);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0], entry);

        // idempotent upsert for same node+pid
        register_local_entry(&path, entry.clone()).expect("register again");
        let entries = read_local_registry(&path);
        assert_eq!(entries.len(), 1);

        unregister_local_entry(&path, "n1", 123).expect("unregister");
        let entries = read_local_registry(&path);
        assert!(entries.is_empty());
    }

    fn peer_row(node_id: &str, trust: &str, base_url: &str) -> db::mesh::PeerRow {
        db::mesh::PeerRow {
            node_id: node_id.to_string(),
            name: format!("peer-{node_id}"),
            namespace: "lab".to_string(),
            base_url: base_url.to_string(),
            public_key: String::new(),
            app_version: String::new(),
            schema_version: 0,
            trust: trust.to_string(),
            last_seen_at: None,
            last_error: None,
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
        }
    }

    #[test]
    fn select_fanout_peers_limits_to_five_trusted_with_base_url() {
        let peers: Vec<db::mesh::PeerRow> = (1..=8)
            .map(|i| {
                peer_row(
                    &format!("p{i}"),
                    "trusted",
                    &format!("http://127.0.0.1:900{i}"),
                )
            })
            .collect();

        let selected = select_fanout_peers(&peers, None, FANOUT_PEER_LIMIT);

        let ids: Vec<String> = selected.iter().map(|p| p.node_id.clone()).collect();
        assert_eq!(ids, vec!["p1", "p2", "p3", "p4", "p5"]);
        assert_eq!(selected.len(), 5);
    }

    #[test]
    fn select_fanout_peers_skips_excluded_untrusted_missing_url_and_dedupes() {
        let peers = vec![
            peer_row("p1", "trusted", "http://127.0.0.1:9001"),
            peer_row("p2", "pending", "http://127.0.0.1:9002"),
            peer_row("p3", "trusted", ""), // missing base_url
            peer_row("p4", "trusted", "http://127.0.0.1:9004"),
            peer_row("p1", "trusted", "http://127.0.0.1:9001"), // duplicate node_id
            peer_row("p5", "blocked", "http://127.0.0.1:9005"),
            peer_row("p6", "trusted", "http://127.0.0.1:9006"),
        ];

        let selected = select_fanout_peers(&peers, Some("p4"), FANOUT_PEER_LIMIT);
        let ids: Vec<String> = selected.iter().map(|p| p.node_id.clone()).collect();
        assert_eq!(ids, vec!["p1", "p6"]);
    }

    #[test]
    fn select_fanout_peers_respects_custom_limit() {
        let peers = vec![
            peer_row("p1", "trusted", "http://127.0.0.1:9001"),
            peer_row("p2", "trusted", "http://127.0.0.1:9002"),
            peer_row("p3", "trusted", "http://127.0.0.1:9003"),
        ];

        let selected = select_fanout_peers(&peers, None, 2);
        let ids: Vec<String> = selected.iter().map(|p| p.node_id.clone()).collect();
        assert_eq!(ids, vec!["p1", "p2"]);
    }

    #[tokio::test]
    async fn run_round_marks_untrusted_or_missing_peers_as_noop() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("test.db");
        let pool = db::init(path.to_str().unwrap()).await.expect("init");
        db::mesh::ensure_node_identity(&pool, "node-a", "lab", "0.1.0")
            .await
            .expect("identity");
        // pending peer should be ignored by round
        db::mesh::upsert_peer(
            &pool,
            &db::mesh::UpsertPeerInput {
                node_id: "p1".into(),
                name: "peer".into(),
                namespace: "lab".into(),
                base_url: "http://127.0.0.1:9".into(),
                public_key: String::new(),
                app_version: String::new(),
                schema_version: 0,
            },
        )
        .await
        .expect("peer");

        let ctx = SyncContext {
            pool: pool.clone(),
            mesh: crate::mesh::MeshConfig {
                name: Some("node-a".into()),
                token: Some("secret".into()),
                ..Default::default()
            },
            routes: None,
            gate: None,
        };
        let summary = run_round(&ctx).await;
        assert!(summary.ok);
        assert_eq!(summary.peers_considered, 0);
        assert!(summary.results.is_empty());
    }
}
