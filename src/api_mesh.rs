use axum::body::{Body, Bytes};
use axum::extract::{OriginalUri, Path, Query, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::api::AppState;
use crate::db;
use crate::mesh::{self, ConfigManifest, RevisionClassification, RevisionInput, RevisionStatus};
use crate::provision;
use crate::routes::EventsConfig;

#[derive(Debug, Serialize)]
struct IdentityPublic {
    node_id: String,
    name: String,
    namespace: String,
    public_key: String,
    app_version: String,
    schema_version: i64,
    mesh_schema_version: i64,
    /// Host-group id (`--mesh-host-group`); `null` when group mode is off.
    host_group: Option<String>,
    /// Election priority (`--mesh-group-priority`, lower wins); default 100.
    group_priority: i64,
}

#[derive(Debug, Serialize)]
struct PeerView {
    node_id: String,
    name: String,
    namespace: String,
    base_url: String,
    public_key: String,
    app_version: String,
    schema_version: i64,
    trust: String,
    last_seen_at: Option<String>,
    last_error: Option<String>,
    created_at: String,
    updated_at: String,
}

impl From<crate::db::mesh::PeerRow> for PeerView {
    fn from(p: crate::db::mesh::PeerRow) -> Self {
        Self {
            node_id: p.node_id,
            name: p.name,
            namespace: p.namespace,
            base_url: p.base_url,
            public_key: p.public_key,
            app_version: p.app_version,
            schema_version: p.schema_version,
            trust: p.trust,
            last_seen_at: p.last_seen_at,
            last_error: p.last_error,
            created_at: p.created_at,
            updated_at: p.updated_at,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct AddPeerRequest {
    pub name: String,
    pub base_url: String,
    pub namespace: Option<String>,
    pub public_key: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PatchPeerRequest {
    pub name: Option<String>,
    pub base_url: Option<String>,
    pub trust: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct HelloRequest {
    pub node_id: String,
    pub name: String,
    pub namespace: String,
    pub base_url: String,
    pub public_key: Option<String>,
    pub app_version: Option<String>,
    pub schema_version: Option<i64>,
}

#[derive(Debug, Serialize)]
struct HeadView {
    namespace: String,
    revision_id: String,
}

#[derive(Debug, Deserialize)]
pub struct ProposeRequest {
    pub manifest: Option<ConfigManifest>,
}

#[derive(Debug, Deserialize)]
pub struct RevisionsQuery {
    pub since: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct IngestRevisionRequest {
    pub revision_id: String,
    pub namespace: String,
    pub author_node_id: String,
    pub prev_hash: String,
    pub body_hash: String,
    pub body_json: String,
    pub schema_version: i64,
    pub app_version: Option<String>,
    pub signature: String,
    pub created_at: Option<String>,
    pub status: Option<String>,
}

#[derive(Debug, Serialize)]
struct RevisionView {
    revision_id: String,
    namespace: String,
    author_node_id: String,
    prev_hash: String,
    body_hash: String,
    manifest: Value,
    schema_version: i64,
    app_version: String,
    signature: String,
    status: String,
    created_at: String,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/mesh/identity", get(get_identity))
        .route("/mesh/status", get(get_status))
        .route("/mesh/peers", get(list_peers).post(add_peer))
        .route("/mesh/peers/{node_id}", axum::routing::patch(patch_peer))
        .route(
            "/mesh/peers/{node_id}/proxy/{*path}",
            axum::routing::any(proxy_peer),
        )
        .route("/mesh/peers/hello", post(hello))
        .route("/mesh/subscriptions", get(list_subscriptions))
        .route(
            "/mesh/subscriptions/{namespace}",
            axum::routing::put(put_subscription),
        )
        .route("/mesh/namespaces/{ns}/propose", post(propose))
        .route(
            "/mesh/namespaces/{ns}/revisions",
            get(get_revisions).post(ingest_revision),
        )
        .route("/mesh/namespaces/{ns}/head", get(get_head))
        .route("/mesh/namespaces/{ns}/resolve", post(resolve_conflict))
        .route("/mesh/sync", post(trigger_sync))
        .route("/mesh/release", get(get_release).put(put_release))
        .route("/mesh/rollout", get(get_rollout))
        .route("/mesh/group", get(get_group))
        .route("/mesh/group/heartbeat", post(post_group_heartbeat))
        .route("/mesh/group/wake", post(post_group_wake))
        .route("/mesh/group/sleep", post(post_group_sleep))
        .route(
            "/mesh/group/wake-node/{node_id}",
            post(post_group_wake_node),
        )
        .route(
            "/mesh/group/sleep-node/{node_id}",
            post(post_group_sleep_node),
        )
        .route("/mesh/group/promote/{node_id}", post(post_group_promote))
        .route("/group/events/{topic}", post(post_group_event))
        .route("/group/pipelines/{slug}/run", post(post_group_pipeline_run))
        .route(
            "/mesh/registry/local",
            get(get_local_registry).post(post_local_registry),
        )
}

fn unauthorized() -> (StatusCode, Json<Value>) {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "error": "unauthorized" })),
    )
}

fn bad_request(msg: &str) -> (StatusCode, Json<Value>) {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": msg })))
}

fn internal(err: &dyn std::fmt::Display) -> (StatusCode, Json<Value>) {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": err.to_string() })),
    )
}

fn require_mesh_token(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(), (StatusCode, Json<Value>)> {
    let Some(expected) = state
        .mesh
        .token
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    else {
        return Ok(());
    };
    let provided = headers
        .get("x-mesh-token")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if provided == expected {
        Ok(())
    } else {
        Err(unauthorized())
    }
}

fn identity_public(
    id: crate::mesh::NodeIdentity,
    group: &crate::mesh::MeshGroupConfig,
) -> IdentityPublic {
    IdentityPublic {
        node_id: id.node_id,
        name: id.name,
        namespace: id.namespace,
        public_key: id.public_key,
        app_version: id.app_version,
        schema_version: id.schema_version,
        mesh_schema_version: mesh::MESH_SCHEMA_VERSION,
        host_group: group.group_id.clone().filter(|s| !s.trim().is_empty()),
        group_priority: group.priority,
    }
}

fn manifest_from_routes(namespace: &str, routes: &EventsConfig) -> ConfigManifest {
    ConfigManifest {
        namespace: namespace.to_string(),
        schema_version: mesh::MESH_SCHEMA_VERSION,
        producers: routes.producers.clone(),
        default_topic: routes.default_topic.clone(),
        topics: routes.topics.clone(),
        activities: routes.activities.clone(),
        pipelines: routes.pipelines.clone(),
        ephemeral_services: routes.ephemeral_services.clone(),
        // A disabled/absent block stays out of the revision so legacy hashes are preserved.
        mdns: routes.mdns.enabled.then(|| routes.mdns.clone()),
    }
}

fn redact_manifest_value(body_json: &str) -> Value {
    match serde_json::from_str::<ConfigManifest>(body_json) {
        Ok(manifest) => {
            let mut v =
                serde_json::to_value(mesh::redact_manifest(manifest)).unwrap_or_else(|_| json!({}));
            mesh::redact_secrets(&mut v);
            v
        }
        Err(_) => json!({ "_invalid_manifest": true }),
    }
}

fn revision_view(row: crate::db::mesh::RevisionRow) -> RevisionView {
    RevisionView {
        revision_id: row.revision_id,
        namespace: row.namespace,
        author_node_id: row.author_node_id,
        prev_hash: row.prev_hash,
        body_hash: row.body_hash,
        manifest: redact_manifest_value(&row.body_json),
        schema_version: row.schema_version,
        app_version: row.app_version,
        signature: row.signature,
        status: row.status,
        created_at: row.created_at,
    }
}

#[derive(Debug, Deserialize)]
pub struct PutSubscriptionRequest {
    pub mode: String,
}

#[derive(Debug, Deserialize)]
pub struct ResolveRequest {
    pub revision_id: String,
    pub action: String,
}

pub(crate) fn manifest_to_events_config(manifest: &ConfigManifest) -> EventsConfig {
    EventsConfig {
        producers: manifest.producers.clone(),
        default_topic: manifest.default_topic.clone(),
        topics: manifest.topics.clone(),
        activities: manifest.activities.clone(),
        pipelines: manifest.pipelines.clone(),
        ephemeral_services: manifest.ephemeral_services.clone(),
        // The transported block is preserved here only so the two apply paths never diverge;
        // `provision::aplicar` ignores it and the owner applies it explicitly (Task 3).
        mdns: manifest.mdns.clone().unwrap_or_default(),
        nginx: Default::default(),
        nerv_sources: Default::default(),
        tray: Default::default(),
    }
}

/// Single owner of the "may this node apply the transported mDNS block?" decision.
///
/// Only the node that authored the revision applies it: a third party allowed to write to the
/// local namespace must never rewrite the published names. The consumer keeps transporting the
/// block in the revision without storing or publishing it.
///
/// This gate is an **operational convention, not a security boundary**. Mesh tokens are shared
/// by every node of the mesh, so `author_node_id` is a self-declared claim and the HMAC only
/// proves that the sender holds the mesh token. A peer that can write a revision (which the
/// token already authorizes) can also claim the local author and have its block applied; no
/// signature-per-node check backs this gate. What it does guarantee is that a legitimate third
/// party writing the namespace does not accidentally overwrite the owner's published names.
///
/// A block with `enabled: false` means "no mDNS desired here", i.e. the same as an absent block:
/// it is transported but never applied. Disabling mDNS is a local action on the owner (config
/// reload), never a remote request, so a disabled block must not withdraw the owner publisher.
pub(crate) fn mdns_block_for_local_author<'a>(
    manifest: &'a ConfigManifest,
    revision_author: &str,
    local_node_id: Option<&str>,
) -> Option<&'a crate::routes::MdnsConfig> {
    let block = manifest.mdns.as_ref()?;
    if !block.enabled {
        return None;
    }
    local_node_id
        .is_some_and(|node_id| node_id == revision_author)
        .then_some(block)
}

fn mode_allows_apply(mode: &str) -> bool {
    mode == "apply"
}

async fn apply_revision_if_allowed(
    state: &AppState,
    namespace: &str,
    revision: &crate::db::mesh::RevisionRow,
) -> Result<bool, String> {
    if !mesh::is_schema_supported(revision.schema_version) {
        warn!(
            namespace = namespace,
            revision_id = %revision.revision_id,
            "mesh apply skipped: schema not supported"
        );
        return Ok(false);
    }

    let subscription = db::mesh::get_subscription(&state.pool, namespace)
        .await
        .map_err(|e| e.to_string())?;
    let mode = subscription
        .as_ref()
        .map(|s| s.mode.as_str())
        .unwrap_or("observe");
    if !mode_allows_apply(mode) {
        info!(
            namespace = namespace,
            revision_id = %revision.revision_id,
            mode = mode,
            "mesh revision stored but not applied (subscription mode does not allow apply)"
        );
        return Ok(false);
    }

    // Safety v1: only apply when namespace matches node's own namespace OR subscription explicitly mode apply.
    // Explicit apply subscription is present here; log namespace context clearly.
    let identity = db::mesh::get_node_identity(&state.pool)
        .await
        .map_err(|e| e.to_string())?;
    let own_namespace = identity.as_ref().map(|n| n.namespace.clone());
    let is_own = own_namespace.as_deref() == Some(namespace);
    if !is_own {
        info!(
            namespace = namespace,
            revision_id = %revision.revision_id,
            own_namespace = ?own_namespace,
            "mesh apply: explicit apply subscription for non-local namespace"
        );
    } else {
        info!(
            namespace = namespace,
            revision_id = %revision.revision_id,
            "mesh apply: applying revision for local namespace"
        );
    }

    let manifest: ConfigManifest = serde_json::from_str(&revision.body_json)
        .map_err(|e| format!("invalid manifest json: {e}"))?;
    if manifest.namespace != namespace {
        return Err("manifest namespace mismatch".to_string());
    }
    // Gate by author (not by namespace): only the node that authored the revision may apply
    // the transported mDNS block. The block of a third party is carried but never published.
    // Convention, not a security boundary: see `mdns_block_for_local_author`.
    let local_mdns = mdns_block_for_local_author(
        &manifest,
        &revision.author_node_id,
        identity.as_ref().map(|n| n.node_id.as_str()),
    );
    if manifest.mdns.as_ref().is_some_and(|b| b.enabled) && local_mdns.is_none() {
        info!(
            namespace = namespace,
            revision_id = %revision.revision_id,
            author = %revision.author_node_id,
            "mesh apply: mdns block transported but not applied (revision authored by another node)"
        );
    }
    let config = manifest_to_events_config(&manifest);
    provision::aplicar(&state.pool, &config, false, false)
        .await
        .map_err(|e| e.to_string())?;
    // Owner-origin apply: after the DB commit and before the caller promotes the head, so a
    // failed apply returns an error, the revision is marked rejected and the previous head
    // stays (the provisioned topology remains, idempotent).
    if let Some(block) = local_mdns {
        if !crate::config_reload::apply_mdns_block(state, block) {
            warn!(
                namespace = namespace,
                revision_id = %revision.revision_id,
                "mesh apply: mdns apply failed; head not promoted"
            );
            return Err("mdns apply failed".to_string());
        }
    }
    info!(
        namespace = namespace,
        revision_id = %revision.revision_id,
        "mesh revision applied"
    );
    Ok(true)
}

fn group_not_enabled() -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "host group not enabled" })),
    )
}

/// Resolve the runtime gate: the wired `AppState` gate when present, else an
/// ephemeral gate seeded from the DB identity + persisted snapshot (used by
/// tests/legacy states that enable the group without wiring a gate). The
/// binary always wires the persistent gate.
async fn resolve_group_gate(
    state: &AppState,
) -> Result<std::sync::Arc<crate::mesh_group::GroupGate>, (StatusCode, Json<Value>)> {
    if let Some(gate) = &state.group_gate {
        return Ok(gate.clone());
    }
    let identity = match db::mesh::get_node_identity(&state.pool).await {
        Ok(Some(id)) => id,
        Ok(None) => {
            return Err((
                StatusCode::NOT_FOUND,
                Json(json!({"error": "mesh identity not found"})),
            ))
        }
        Err(e) => return Err(internal(&e)),
    };
    let persisted = db::mesh::load_group_state(&state.pool)
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    let gate = std::sync::Arc::new(crate::mesh_group::GroupGate::new(
        state.mesh.group.clone(),
        identity.node_id.clone(),
        identity.namespace.clone(),
        persisted,
    ));
    gate.set_self(
        identity.name.clone(),
        state.mesh.public_url.clone().unwrap_or_default(),
    );
    if let Ok(rows) = db::mesh::list_pending(&state.pool).await {
        gate.replace_pending_keys(
            rows.into_iter()
                .map(|r| crate::mesh_group::PendingKey {
                    namespace: r.namespace,
                    revision_id: r.revision_id,
                    owner_node_id: r.owner_node_id,
                    since: Some(r.since),
                })
                .collect(),
        );
    }
    Ok(gate)
}

fn group_discovery_json(gate: &crate::mesh_group::GroupGate, group_id: &str) -> Value {
    let leader = gate.leader().map(|m| {
        json!({
            "node_id": m.node_id,
            "name": m.name,
            "public_url": m.public_url,
        })
    });
    let pending = gate.pending();
    let pending_configs: Vec<Value> = pending
        .iter()
        .map(|p| {
            json!({
                "namespace": p.namespace,
                "revision_id": p.revision_id,
                "owner_node_id": p.owner_node_id,
                "since": p.since,
            })
        })
        .collect();
    json!({
        "group_id": group_id,
        "leader": leader,
        "epoch": gate.epoch(),
        "preferred_leader_id": gate.preferred_leader_id(),
        "members": gate.directory(),
        "self_node_id": gate.node_id(),
        "state": gate.state().as_str(),
        "pending": pending,
        "pending_configs": pending_configs,
        "missed_schedules": gate.missed_schedules(),
    })
}

async fn get_group(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    if !state.mesh.group.enabled() {
        return group_not_enabled();
    }
    let gate = match resolve_group_gate(&state).await {
        Ok(g) => g,
        Err(e) => return e,
    };
    let group_id = state.mesh.group.group_id.clone().unwrap_or_default();
    (StatusCode::OK, Json(group_discovery_json(&gate, &group_id)))
}

async fn post_group_heartbeat(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(hb): Json<crate::mesh_group::Heartbeat>,
) -> (StatusCode, Json<Value>) {
    if !state.mesh.group.enabled() {
        return group_not_enabled();
    }
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let group_id = state.mesh.group.group_id.clone().unwrap_or_default();
    if hb.group_id.trim() != group_id {
        return bad_request("group_id does not match this node's host group");
    }
    if hb.node_id.trim().is_empty() || hb.name.trim().is_empty() || hb.namespace.trim().is_empty() {
        return bad_request("node_id, name and namespace obrigatorios");
    }
    let gate = match resolve_group_gate(&state).await {
        Ok(g) => g,
        Err(e) => return e,
    };
    let pending_in = hb.pending.clone();
    gate.apply_heartbeat(hb);
    // Persist and merge pending owner-ack keys seen in the heartbeat so the
    // leader's status/UI exposes them (gossip) and restarts can recover them.
    for p in &pending_in {
        if let Err(e) = db::mesh::upsert_pending(&state.pool, p).await {
            warn!(error = %e, namespace = %p.namespace, revision_id = %p.revision_id,
                "mesh group: failed to persist pending key from heartbeat");
        }
        gate.upsert_pending_key(p.clone());
    }
    if gate.state() == crate::mesh_group::GroupRuntime::Leader {
        if let Err(e) = db::mesh::save_group_state(&state.pool, &gate.snapshot()).await {
            warn!(error = %e, "mesh group: failed to persist leader snapshot on heartbeat");
        }
    }
    let mut body = group_discovery_json(&gate, &group_id);
    if let Some(map) = body.as_object_mut() {
        map.insert("accepted".to_string(), json!(true));
    }
    (StatusCode::OK, Json(body))
}

async fn post_group_promote(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
) -> (StatusCode, Json<Value>) {
    if !state.mesh.group.enabled() {
        return group_not_enabled();
    }
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let gate = match resolve_group_gate(&state).await {
        Ok(g) => g,
        Err(e) => return e,
    };
    match gate.promote(&node_id) {
        Ok(snap) => {
            persist_gate_snapshot(&state, &gate).await;
            (
                StatusCode::OK,
                Json(json!({
                    "status": "promoted",
                    "target_node_id": node_id,
                    "leader_node_id": snap.leader_node_id,
                    "epoch": snap.epoch,
                    "preferred_leader_id": snap.preferred_leader_id,
                })),
            )
        }
        Err(e) => gate_error_response(&e),
    }
}

fn gate_error_response(err: &crate::mesh_group::GateError) -> (StatusCode, Json<Value>) {
    use crate::mesh_group::GateError;
    match err {
        GateError::StaleEpoch { current } => (
            StatusCode::CONFLICT,
            Json(json!({ "error": "stale_epoch", "epoch": current })),
        ),
        GateError::RunningWork { running } => (
            StatusCode::CONFLICT,
            Json(json!({ "error": "running_work", "running": running })),
        ),
        GateError::LeaderCannotSleep => (
            StatusCode::CONFLICT,
            Json(json!({ "error": "leader_cannot_sleep" })),
        ),
        GateError::NotLeader { state } => (
            StatusCode::CONFLICT,
            Json(json!({ "error": "not_leader", "state": state })),
        ),
        GateError::UnknownMember { node_id } => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "member_not_found", "node_id": node_id })),
        ),
    }
}

async fn persist_gate_snapshot(state: &AppState, gate: &crate::mesh_group::GroupGate) {
    if let Err(e) = db::mesh::save_group_state(&state.pool, &gate.snapshot()).await {
        warn!(error = %e, "mesh group: failed to persist snapshot after transition");
    }
}

async fn post_group_wake(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<crate::mesh_group::WakeRequest>,
) -> (StatusCode, Json<Value>) {
    if !state.mesh.group.enabled() {
        return group_not_enabled();
    }
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let gate = match resolve_group_gate(&state).await {
        Ok(g) => g,
        Err(e) => return e,
    };
    match gate.wake(req) {
        Ok(ack) => {
            persist_gate_snapshot(&state, &gate).await;
            let body = serde_json::to_value(&ack).unwrap_or_else(|_| json!({}));
            (StatusCode::OK, Json(body))
        }
        Err(e) => gate_error_response(&e),
    }
}

#[derive(Debug, Deserialize)]
pub struct SleepRequest {
    pub epoch: u64,
}

async fn post_group_sleep(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<SleepRequest>,
) -> (StatusCode, Json<Value>) {
    if !state.mesh.group.enabled() {
        return group_not_enabled();
    }
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let gate = match resolve_group_gate(&state).await {
        Ok(g) => g,
        Err(e) => return e,
    };
    match gate.sleep(req.epoch) {
        Ok(_) => {
            persist_gate_snapshot(&state, &gate).await;
            (
                StatusCode::OK,
                Json(json!({
                    "status": "idle",
                    "node_id": gate.node_id(),
                    "epoch": gate.epoch(),
                })),
            )
        }
        Err(e) => gate_error_response(&e),
    }
}

#[derive(Debug, Deserialize)]
pub struct WakeNodeRequest {
    #[serde(default)]
    pub reason: crate::mesh_group::WakeReason,
    #[serde(default)]
    pub responsibility: String,
    #[serde(default)]
    pub request_id: String,
}

fn member_not_found(node_id: &str) -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "member_not_found", "node_id": node_id })),
    )
}

fn member_unreachable(node_id: &str, detail: &str) -> (StatusCode, Json<Value>) {
    (
        StatusCode::BAD_GATEWAY,
        Json(json!({
            "error": "member_unreachable",
            "node_id": node_id,
            "detail": detail,
        })),
    )
}

/// Forward a JSON POST to a group member, mapping outcomes: 2xx -> parsed
/// body, 409 -> propagated verbatim (epoch fencing must surface), anything
/// else or a transport error -> 502 member_unreachable.
async fn forward_to_member(
    state: &AppState,
    target: &crate::mesh_group::MemberInfo,
    path: &str,
    body: Value,
) -> Result<Value, (StatusCode, Json<Value>)> {
    let base = target.public_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err(member_unreachable(
            &target.node_id,
            "member has no public_url",
        ));
    }
    let mut req = state.http.post(format!("{base}{path}")).json(&body);
    if let Some(token) = state
        .mesh
        .token
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        req = req.header("x-mesh-token", token);
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => return Err(member_unreachable(&target.node_id, &e.to_string())),
    };
    let status = resp.status();
    let value: Value = resp.json().await.unwrap_or(Value::Null);
    if status.is_success() {
        Ok(value)
    } else if status.as_u16() == 409 {
        Err((StatusCode::CONFLICT, Json(value)))
    } else {
        Err(member_unreachable(
            &target.node_id,
            &format!("member responded {status}"),
        ))
    }
}

async fn post_group_wake_node(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(req): Json<WakeNodeRequest>,
) -> (StatusCode, Json<Value>) {
    if !state.mesh.group.enabled() {
        return group_not_enabled();
    }
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let gate = match resolve_group_gate(&state).await {
        Ok(g) => g,
        Err(e) => return e,
    };
    if gate.state() != crate::mesh_group::GroupRuntime::Leader {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "not_leader",
                "node_id": gate.node_id(),
                "leader_node_id": gate.leader_node_id(),
                "epoch": gate.epoch(),
            })),
        );
    }
    let epoch = gate.epoch();
    let request_id = if req.request_id.trim().is_empty() {
        mesh::generate_node_id()
    } else {
        req.request_id.clone()
    };
    let wake = crate::mesh_group::WakeRequest {
        reason: req.reason,
        responsibility: req.responsibility.clone(),
        request_id,
        epoch,
    };
    if node_id == gate.node_id() {
        return match gate.wake(wake) {
            Ok(ack) => {
                persist_gate_snapshot(&state, &gate).await;
                let body = serde_json::to_value(&ack).unwrap_or_else(|_| json!({}));
                (StatusCode::OK, Json(body))
            }
            Err(e) => gate_error_response(&e),
        };
    }
    let target = match gate.directory().into_iter().find(|m| m.node_id == node_id) {
        Some(m) => m,
        None => return member_not_found(&node_id),
    };
    let body = serde_json::to_value(&wake).unwrap_or_else(|_| json!({}));
    match forward_to_member(&state, &target, "/mesh/group/wake", body).await {
        Ok(v) => (StatusCode::OK, Json(v)),
        Err(e) => e,
    }
}

async fn post_group_sleep_node(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
) -> (StatusCode, Json<Value>) {
    if !state.mesh.group.enabled() {
        return group_not_enabled();
    }
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let gate = match resolve_group_gate(&state).await {
        Ok(g) => g,
        Err(e) => return e,
    };
    if gate.state() != crate::mesh_group::GroupRuntime::Leader {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "not_leader",
                "node_id": gate.node_id(),
                "leader_node_id": gate.leader_node_id(),
                "epoch": gate.epoch(),
            })),
        );
    }
    let epoch = gate.epoch();
    if node_id == gate.node_id() {
        return match gate.sleep(epoch) {
            Ok(_) => {
                persist_gate_snapshot(&state, &gate).await;
                (
                    StatusCode::OK,
                    Json(json!({
                        "status": "idle",
                        "node_id": gate.node_id(),
                        "epoch": gate.epoch(),
                    })),
                )
            }
            Err(e) => gate_error_response(&e),
        };
    }
    let target = match gate.directory().into_iter().find(|m| m.node_id == node_id) {
        Some(m) => m,
        None => return member_not_found(&node_id),
    };
    match forward_to_member(
        &state,
        &target,
        "/mesh/group/sleep",
        json!({ "epoch": epoch }),
    )
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)),
        Err(e) => e,
    }
}

async fn get_identity(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    match db::mesh::get_node_identity(&state.pool).await {
        Ok(Some(id)) => {
            let body = serde_json::to_value(identity_public(id, &state.mesh.group))
                .unwrap_or_else(|_| json!({}));
            (StatusCode::OK, Json(body))
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "mesh identity not found" })),
        ),
        Err(e) => internal(&e),
    }
}

async fn get_status(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let node = match db::mesh::get_node_identity(&state.pool).await {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };
    let peers = match db::mesh::list_peers(&state.pool).await {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };
    let subscriptions = match db::mesh::list_subscriptions(&state.pool).await {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };
    let sync_states = match db::mesh::list_sync_state(&state.pool).await {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };
    let conflicts = match db::mesh::list_conflicts(&state.pool, None).await {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };

    let mut namespaces: Vec<String> = Vec::new();
    if let Some(id) = node.as_ref() {
        namespaces.push(id.namespace.clone());
    }
    for s in &subscriptions {
        if !namespaces.iter().any(|n| n == &s.namespace) {
            namespaces.push(s.namespace.clone());
        }
    }
    for p in &peers {
        if !p.namespace.is_empty() && !namespaces.iter().any(|n| n == &p.namespace) {
            namespaces.push(p.namespace.clone());
        }
    }

    let mut heads: Vec<HeadView> = Vec::new();
    for ns in namespaces {
        match db::mesh::get_namespace_head(&state.pool, &ns).await {
            Ok(Some(rev)) => heads.push(HeadView {
                namespace: ns,
                revision_id: rev.revision_id,
            }),
            Ok(None) => {}
            Err(e) => return internal(&e),
        }
    }

    let conflict_views: Vec<RevisionView> = conflicts.into_iter().map(revision_view).collect();

    let body = json!({
        "node": node.map(|id| identity_public(id, &state.mesh.group)),
        "peers": peers.into_iter().map(PeerView::from).collect::<Vec<_>>(),
        "subscriptions": subscriptions,
        "sync_states": sync_states,
        "heads": heads,
        "conflicts": conflict_views,
        "schema_supported": mesh::MESH_SCHEMA_VERSION,
    });
    (StatusCode::OK, Json(body))
}

async fn list_peers(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    match db::mesh::list_peers(&state.pool).await {
        Ok(peers) => {
            let peers: Vec<PeerView> = peers.into_iter().map(PeerView::from).collect();
            (StatusCode::OK, Json(json!(peers)))
        }
        Err(e) => internal(&e),
    }
}

async fn add_peer(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<AddPeerRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let name = req.name.trim();
    let base_url = req.base_url.trim();
    if name.is_empty() {
        return bad_request("name obrigatorio");
    }
    if base_url.is_empty() {
        return bad_request("base_url obrigatorio");
    }
    let namespace = req
        .namespace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| mesh::default_namespace(name));
    let node_id = mesh::generate_node_id();
    let input = db::mesh::UpsertPeerInput {
        node_id,
        name: name.to_string(),
        namespace,
        base_url: base_url.to_string(),
        public_key: req.public_key.unwrap_or_default(),
        app_version: String::new(),
        schema_version: 0,
    };
    match db::mesh::upsert_peer(&state.pool, &input).await {
        Ok(peer) => {
            let body = serde_json::to_value(PeerView::from(peer)).unwrap_or_else(|_| json!({}));
            (StatusCode::CREATED, Json(body))
        }
        Err(e) => internal(&e),
    }
}

async fn patch_peer(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(req): Json<PatchPeerRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }

    let existing = match db::mesh::get_peer(&state.pool, &node_id).await {
        Ok(Some(p)) => p,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"peer not found"})),
            )
        }
        Err(e) => return internal(&e),
    };

    if let Some(trust) = req.trust.as_deref() {
        let trust = trust.trim();
        if !matches!(trust, "pending" | "trusted" | "blocked") {
            return bad_request("trust invalido");
        }
        if let Err(e) = db::mesh::set_peer_trust(&state.pool, &node_id, trust).await {
            return internal(&e);
        }
    }

    let name = req.name.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let base_url = req
        .base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if name.is_some() || base_url.is_some() {
        let input = db::mesh::UpsertPeerInput {
            node_id: existing.node_id.clone(),
            name: name.unwrap_or(&existing.name).to_string(),
            namespace: existing.namespace.clone(),
            base_url: base_url.unwrap_or(&existing.base_url).to_string(),
            public_key: existing.public_key.clone(),
            app_version: existing.app_version.clone(),
            schema_version: existing.schema_version,
        };
        if let Err(e) = db::mesh::upsert_peer(&state.pool, &input).await {
            return internal(&e);
        }
    }

    match db::mesh::get_peer(&state.pool, &node_id).await {
        Ok(Some(peer)) => {
            let body = serde_json::to_value(PeerView::from(peer)).unwrap_or_else(|_| json!({}));
            (StatusCode::OK, Json(body))
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"peer not found"})),
        ),
        Err(e) => internal(&e),
    }
}

async fn hello(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<HelloRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }

    let node_id = req.node_id.trim();
    let name = req.name.trim();
    let namespace = req.namespace.trim();
    let base_url = req.base_url.trim();
    if node_id.is_empty() || name.is_empty() || namespace.is_empty() || base_url.is_empty() {
        return bad_request("node_id, name, namespace e base_url obrigatorios");
    }

    let input = db::mesh::UpsertPeerInput {
        node_id: node_id.to_string(),
        name: name.to_string(),
        namespace: namespace.to_string(),
        base_url: base_url.to_string(),
        public_key: req.public_key.unwrap_or_default(),
        app_version: req.app_version.unwrap_or_default(),
        schema_version: req.schema_version.unwrap_or(0),
    };

    let peer = match db::mesh::upsert_peer(&state.pool, &input).await {
        Ok(p) => p,
        Err(e) => return internal(&e),
    };
    if let Err(e) = db::mesh::touch_peer_seen(&state.pool, &peer.node_id, None).await {
        return internal(&e);
    }
    let peer = match db::mesh::get_peer(&state.pool, &peer.node_id).await {
        Ok(Some(p)) => p,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"peer not found"})),
            )
        }
        Err(e) => return internal(&e),
    };

    let identity = match db::mesh::get_node_identity(&state.pool).await {
        Ok(Some(id)) => id,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"mesh identity not found"})),
            )
        }
        Err(e) => return internal(&e),
    };

    (
        StatusCode::OK,
        Json(json!({
            "identity": serde_json::to_value(identity_public(identity, &state.mesh.group))
                .unwrap_or_else(|_| json!({})),
            "peer": serde_json::to_value(PeerView::from(peer)).unwrap_or_else(|_| json!({})),
        })),
    )
}

fn parse_optional_json<T: for<'de> Deserialize<'de>>(bytes: &Bytes) -> Result<Option<T>, String> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let text = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
    if text.trim().is_empty() {
        return Ok(None);
    }
    serde_json::from_str(text)
        .map(Some)
        .map_err(|e| e.to_string())
}

async fn list_subscriptions(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    match db::mesh::list_subscriptions(&state.pool).await {
        Ok(rows) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => internal(&e),
    }
}

async fn put_subscription(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(namespace): Path<String>,
    Json(req): Json<PutSubscriptionRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let namespace = namespace.trim().to_string();
    if namespace.is_empty() {
        return bad_request("namespace obrigatorio");
    }
    let mode = req.mode.trim().to_lowercase();
    if !matches!(mode.as_str(), "observe" | "apply") {
        return bad_request("mode invalido (use observe|apply)");
    }
    match db::mesh::upsert_subscription(&state.pool, &namespace, &mode).await {
        Ok(row) => {
            let body = serde_json::to_value(row).unwrap_or_else(|_| json!({}));
            (StatusCode::OK, Json(body))
        }
        Err(e) => internal(&e),
    }
}

async fn propose(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(namespace): Path<String>,
    body: Bytes,
) -> (StatusCode, Json<Value>) {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }

    let req: Option<ProposeRequest> = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(e) => return bad_request(&format!("invalid json: {e}")),
    };

    let namespace = namespace.trim().to_string();
    if namespace.is_empty() {
        return bad_request("namespace obrigatorio");
    }

    let mut manifest = match req.and_then(|r| r.manifest) {
        Some(m) => m,
        None => {
            let Some(routes) = state.routes.read().ok().and_then(|guard| guard.clone()) else {
                return bad_request("manifest ausente e nenhuma config de rotas carregada");
            };
            manifest_from_routes(&namespace, routes.as_ref())
        }
    };
    manifest.namespace = namespace.clone();
    manifest.schema_version = mesh::MESH_SCHEMA_VERSION;

    if let Err(e) = mesh::validate_manifest(&manifest) {
        return bad_request(&format!("invalid manifest topology: {e}"));
    }

    let identity = match db::mesh::get_node_identity(&state.pool).await {
        Ok(Some(id)) => id,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"mesh identity not found"})),
            )
        }
        Err(e) => return internal(&e),
    };

    // Owner-origin apply, in the spec order: validate (above) → provision → apply mDNS → promote
    // the head. The authoring node applies its own enabled block before the head moves, so a
    // failed apply returns an error without publishing a revision this hub did not apply. The
    // provisioned DB stays (idempotent); the revision is not stored, so the previous head keeps
    // the namespace. A transported block with `enabled:false` is treated as absent: topology is
    // provisioned, the publisher is never withdrawn (disabling is a local action on the owner).
    let local_mdns = mdns_block_for_local_author(
        &manifest,
        &identity.node_id,
        Some(identity.node_id.as_str()),
    );
    if manifest.mdns.is_some() {
        if let Err(e) = provision::aplicar(
            &state.pool,
            &manifest_to_events_config(&manifest),
            false,
            false,
        )
        .await
        {
            return internal(&e);
        }
    }
    if let Some(block) = local_mdns {
        if !crate::config_reload::apply_mdns_block(&state, block) {
            warn!(
                namespace = %namespace,
                "mesh propose: mdns apply failed; head not promoted"
            );
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "error": "mdns apply failed",
                    "namespace": namespace,
                    "promoted": false,
                })),
            );
        }
    }

    let head = match db::mesh::get_namespace_head(&state.pool, &namespace).await {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };
    let prev_hash = head
        .as_ref()
        .map(|h| h.body_hash.clone())
        .unwrap_or_default();
    let created_at = mesh::now_rfc3339();
    let body_hash = match mesh::body_hash(&manifest) {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };
    let revision_id = mesh::revision_id_for(
        &body_hash,
        &prev_hash,
        &namespace,
        &identity.node_id,
        &created_at,
    );
    let token = state.mesh.token.clone().unwrap_or_default();
    let signature = mesh::sign_hmac(
        &token,
        &revision_id,
        &body_hash,
        &prev_hash,
        &namespace,
        &identity.node_id,
    );
    let body_json = match mesh::canonical_json(&manifest) {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };

    let new_rev = db::mesh::NewRevision {
        revision_id: revision_id.clone(),
        namespace: namespace.clone(),
        author_node_id: identity.node_id.clone(),
        prev_hash,
        body_hash,
        body_json,
        schema_version: mesh::MESH_SCHEMA_VERSION,
        app_version: identity.app_version.clone(),
        signature,
        status: RevisionStatus::Active.as_str().to_string(),
        created_at: created_at.clone(),
    };

    let row = match db::mesh::insert_revision(&state.pool, &new_rev).await {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };
    if let Err(e) =
        db::mesh::supersede_active_heads(&state.pool, &namespace, &row.revision_id).await
    {
        return internal(&e);
    }
    // Re-read to return current stored row.
    let row = match db::mesh::get_revision(&state.pool, &row.revision_id).await {
        Ok(Some(v)) => v,
        Ok(None) => return internal(&"revision missing after insert"),
        Err(e) => return internal(&e),
    };

    {
        let pool = state.pool.clone();
        let http = state.http.clone();
        let mesh_cfg = state.mesh.clone();
        let rev = row.clone();
        tokio::spawn(async move {
            let summary =
                crate::mesh_sync::fanout_revision(&pool, &http, &mesh_cfg, &rev, None).await;
            info!(
                namespace = %rev.namespace,
                revision_id = %rev.revision_id,
                attempted = summary.attempted,
                sent = summary.sent,
                failed = summary.failed,
                "mesh fanout after propose"
            );
        });
    }

    let body = serde_json::to_value(revision_view(row)).unwrap_or_else(|_| json!({}));
    (StatusCode::CREATED, Json(body))
}

async fn get_head(
    State(state): State<AppState>,
    Path(namespace): Path<String>,
) -> (StatusCode, Json<Value>) {
    match db::mesh::get_namespace_head(&state.pool, &namespace).await {
        Ok(Some(row)) => {
            let body = serde_json::to_value(revision_view(row)).unwrap_or_else(|_| json!({}));
            (StatusCode::OK, Json(body))
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"head not found"})),
        ),
        Err(e) => internal(&e),
    }
}

async fn resolve_conflict(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(namespace): Path<String>,
    Json(req): Json<ResolveRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }

    let namespace = namespace.trim().to_string();
    if namespace.is_empty() {
        return bad_request("namespace obrigatorio");
    }
    let revision_id = req.revision_id.trim();
    if revision_id.is_empty() {
        return bad_request("revision_id obrigatorio");
    }
    let action = req.action.trim().to_lowercase();
    if !matches!(action.as_str(), "accept" | "reject") {
        return bad_request("action invalido (use accept|reject)");
    }

    let revision = match db::mesh::get_revision(&state.pool, revision_id).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"revision not found"})),
            )
        }
        Err(e) => return internal(&e),
    };
    if revision.namespace != namespace {
        return bad_request("revision nao pertence ao namespace");
    }

    if action == "reject" {
        if let Err(e) = db::mesh::mark_revision_status(
            &state.pool,
            revision_id,
            RevisionStatus::Rejected.as_str(),
        )
        .await
        {
            return internal(&e);
        }
        let row = match db::mesh::get_revision(&state.pool, revision_id).await {
            Ok(Some(v)) => v,
            Ok(None) => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({"error":"revision not found"})),
                )
            }
            Err(e) => return internal(&e),
        };
        info!(namespace = %namespace, revision_id = %revision_id, "mesh revision rejected");
        return (
            StatusCode::OK,
            Json(json!({
                "namespace": namespace,
                "revision_id": revision_id,
                "action": "reject",
                "applied": false,
                "revision": serde_json::to_value(revision_view(row)).unwrap_or_else(|_| json!({})),
            })),
        );
    }

    // accept: validate topology before any DB mutation so invalid manifests never become active.
    let manifest: ConfigManifest = match serde_json::from_str(&revision.body_json) {
        Ok(m) => m,
        Err(e) => return bad_request(&format!("invalid manifest json: {e}")),
    };
    if let Err(e) = mesh::validate_manifest(&manifest) {
        return bad_request(&format!("invalid manifest topology: {e}"));
    }

    if let Err(e) =
        db::mesh::mark_revision_status(&state.pool, revision_id, RevisionStatus::Active.as_str())
            .await
    {
        return internal(&e);
    }
    // Same order rule as ingest: an mDNS revision promotes the head only after the apply.
    let carries_mdns = manifest.mdns.is_some();
    if !carries_mdns {
        if let Err(e) = db::mesh::supersede_active_heads(&state.pool, &namespace, revision_id).await
        {
            return internal(&e);
        }
    }
    let row = match db::mesh::get_revision(&state.pool, revision_id).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"revision not found"})),
            )
        }
        Err(e) => return internal(&e),
    };

    let applied = match apply_revision_if_allowed(&state, &namespace, &row).await {
        Ok(v) => v,
        Err(e) => {
            warn!(
                namespace = %namespace,
                revision_id = %revision_id,
                error = %e,
                "mesh conflict resolution accepted but apply failed; marking revision rejected"
            );
            let _ = db::mesh::mark_revision_status(
                &state.pool,
                revision_id,
                RevisionStatus::Rejected.as_str(),
            )
            .await;
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "error": e,
                    "namespace": namespace,
                    "revision_id": revision_id,
                    "action": "accept",
                    "applied": false,
                })),
            );
        }
    };

    if carries_mdns {
        if let Err(e) = db::mesh::supersede_active_heads(&state.pool, &namespace, revision_id).await
        {
            return internal(&e);
        }
    }

    {
        let pool = state.pool.clone();
        let http = state.http.clone();
        let mesh_cfg = state.mesh.clone();
        let rev = row.clone();
        tokio::spawn(async move {
            let summary =
                crate::mesh_sync::fanout_revision(&pool, &http, &mesh_cfg, &rev, None).await;
            info!(
                namespace = %rev.namespace,
                revision_id = %rev.revision_id,
                attempted = summary.attempted,
                sent = summary.sent,
                failed = summary.failed,
                "mesh fanout after resolve accept"
            );
        });
    }

    info!(namespace = %namespace, revision_id = %revision_id, applied = applied, "mesh conflict resolution accepted");
    (
        StatusCode::OK,
        Json(json!({
            "namespace": namespace,
            "revision_id": revision_id,
            "action": "accept",
            "applied": applied,
            "revision": serde_json::to_value(revision_view(row)).unwrap_or_else(|_| json!({})),
        })),
    )
}

async fn get_revisions(
    State(state): State<AppState>,
    Path(namespace): Path<String>,
    Query(q): Query<RevisionsQuery>,
) -> (StatusCode, Json<Value>) {
    let limit = q.limit.unwrap_or(100);
    match db::mesh::list_revisions(&state.pool, &namespace, q.since.as_deref(), limit).await {
        Ok(rows) => {
            let items: Vec<RevisionView> = rows.into_iter().map(revision_view).collect();
            (StatusCode::OK, Json(json!(items)))
        }
        Err(e) => internal(&e),
    }
}

async fn gate_foreign_owner(
    state: &AppState,
    namespace: &str,
) -> Option<crate::mesh_group::MemberInfo> {
    if !state.mesh.group.enabled() {
        return None;
    }
    let gate = resolve_group_gate(state).await.ok()?;
    gate.foreign_owner_for_namespace(namespace)
}

async fn record_pending_owner_ack(
    state: &AppState,
    owner: &crate::mesh_group::MemberInfo,
    row: &db::mesh::RevisionRow,
) {
    let key = crate::mesh_group::PendingKey {
        namespace: row.namespace.clone(),
        revision_id: row.revision_id.clone(),
        owner_node_id: owner.node_id.clone(),
        since: Some(row.created_at.clone()),
    };
    if let Err(e) = db::mesh::upsert_pending(&state.pool, &key).await {
        warn!(
            error = %e, namespace = %row.namespace, revision_id = %row.revision_id,
            "mesh owner-first gate: failed to persist pending key"
        );
    }
    let epoch = if let Ok(gate) = resolve_group_gate(state).await {
        gate.upsert_pending_key(key.clone());
        gate.epoch()
    } else {
        0
    };

    let http = state.http.clone();
    let mesh_cfg = state.mesh.clone();
    let owner = owner.clone();
    let row = row.clone();
    tokio::spawn(async move {
        let base = owner.public_url.trim().trim_end_matches('/');
        if base.is_empty() {
            return;
        }
        // Wake the owner so it can apply its own namespace revision.
        let wake = crate::mesh_group::WakeRequest {
            reason: crate::mesh_group::WakeReason::Config,
            responsibility: format!("config:{}", row.namespace),
            request_id: format!("config:{}:{}", row.namespace, row.revision_id),
            epoch,
        };
        let mut req = http.post(format!("{base}/mesh/group/wake")).json(&wake);
        if let Some(t) = mesh_cfg
            .token
            .as_ref()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            req = req.header("x-mesh-token", t);
        }
        let _ = req.send().await;

        // Push the pending revision to the owner.
        if let Err(e) =
            crate::mesh_sync::push_revision_row_to_base(&http, base, &mesh_cfg.token, &row).await
        {
            warn!(
                error = %e, namespace = %row.namespace, revision_id = %row.revision_id,
                "mesh owner-first gate: failed to push pending revision to owner"
            );
        }
    });
}

async fn ingest_revision(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(namespace): Path<String>,
    Json(req): Json<IngestRevisionRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }

    let namespace_path = namespace.trim().to_string();
    if namespace_path.is_empty() {
        return bad_request("namespace obrigatorio");
    }
    if req.namespace.trim() != namespace_path {
        return bad_request("namespace do body difere do path");
    }

    let token = state.mesh.token.clone().unwrap_or_default();
    let head = match db::mesh::get_namespace_head(&state.pool, &namespace_path).await {
        Ok(v) => v,
        Err(e) => return internal(&e),
    };
    let head_hash = head.as_ref().map(|h| h.body_hash.as_str());
    let known = match db::mesh::get_revision(&state.pool, &req.revision_id).await {
        Ok(v) => v.is_some(),
        Err(e) => return internal(&e),
    };

    let input = RevisionInput {
        revision_id: &req.revision_id,
        namespace: &req.namespace,
        author_node_id: &req.author_node_id,
        prev_hash: &req.prev_hash,
        body_hash: &req.body_hash,
        body_json: &req.body_json,
        schema_version: req.schema_version,
        signature: &req.signature,
    };
    let created_at = req.created_at.clone().unwrap_or_default();
    let classification = mesh::classify_revision(&input, &created_at, &token, head_hash, known);

    // Owner-first gate (group mode): a valid fast-forward for a namespace owned
    // by another group member is stored as pending_owner_ack, not applied, and
    // the owner is woken + receives the revision. Owner=self or no group owner
    // keeps the normal flow.
    let foreign_owner = if matches!(classification, RevisionClassification::AcceptedFastForward) {
        gate_foreign_owner(&state, &namespace_path).await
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
        // Validate topology before any DB mutation so invalid manifests never become active/stored.
        let manifest: ConfigManifest = match serde_json::from_str(&req.body_json) {
            Ok(m) => m,
            Err(e) => return bad_request(&format!("invalid manifest json: {e}")),
        };
        if let Err(e) = mesh::validate_manifest(&manifest) {
            return bad_request(&format!("invalid manifest topology: {e}"));
        }

        let new_rev = db::mesh::NewRevision {
            revision_id: req.revision_id.clone(),
            namespace: req.namespace.clone(),
            author_node_id: req.author_node_id.clone(),
            prev_hash: req.prev_hash.clone(),
            body_hash: req.body_hash.clone(),
            body_json: req.body_json.clone(),
            schema_version: req.schema_version,
            app_version: req.app_version.clone().unwrap_or_default(),
            signature: req.signature.clone(),
            status: status.to_string(),
            created_at: created_at.clone(),
        };
        match db::mesh::insert_revision(&state.pool, &new_rev).await {
            Ok(_) => {
                stored = true;
                if matches!(
                    effective_classification,
                    RevisionClassification::PendingOwnerAck
                ) {
                    let row = match db::mesh::get_revision(&state.pool, &req.revision_id).await {
                        Ok(Some(v)) => v,
                        Ok(None) => return internal(&"revision missing after insert"),
                        Err(e) => return internal(&e),
                    };
                    if let Some(owner) = foreign_owner.as_ref() {
                        record_pending_owner_ack(&state, owner, &row).await;
                    }
                    warn!(
                        namespace = %namespace_path,
                        revision_id = %req.revision_id,
                        owner = ?foreign_owner.as_ref().map(|o| o.node_id.as_str()),
                        "mesh revision gated as pending_owner_ack (owner-first)"
                    );
                } else if matches!(
                    effective_classification,
                    RevisionClassification::AcceptedFastForward
                ) {
                    // Revisions carrying an mDNS block promote the head only after the apply
                    // succeeds, so a failed apply leaves the previous head in place. Revisions
                    // without the block keep the legacy order (promote, then apply).
                    let carries_mdns = manifest.mdns.is_some();
                    if !carries_mdns {
                        if let Err(e) = db::mesh::supersede_active_heads(
                            &state.pool,
                            &namespace_path,
                            &req.revision_id,
                        )
                        .await
                        {
                            return internal(&e);
                        }
                    }
                    let row = match db::mesh::get_revision(&state.pool, &req.revision_id).await {
                        Ok(Some(v)) => v,
                        Ok(None) => return internal(&"revision missing after insert"),
                        Err(e) => return internal(&e),
                    };
                    match apply_revision_if_allowed(&state, &namespace_path, &row).await {
                        Ok(v) => applied = v,
                        Err(e) => {
                            warn!(
                                namespace = %namespace_path,
                                revision_id = %req.revision_id,
                                error = %e,
                                "mesh revision apply failed; marking revision rejected"
                            );
                            let _ = db::mesh::mark_revision_status(
                                &state.pool,
                                &req.revision_id,
                                RevisionStatus::Rejected.as_str(),
                            )
                            .await;
                            return (
                                StatusCode::INTERNAL_SERVER_ERROR,
                                Json(json!({
                                    "error": e,
                                    "classification": effective_classification.as_str(),
                                    "stored": stored,
                                    "applied": false,
                                    "revision_id": req.revision_id,
                                    "namespace": namespace_path,
                                })),
                            );
                        }
                    }
                    if carries_mdns {
                        if let Err(e) = db::mesh::supersede_active_heads(
                            &state.pool,
                            &namespace_path,
                            &req.revision_id,
                        )
                        .await
                        {
                            return internal(&e);
                        }
                    }

                    let pool = state.pool.clone();
                    let http = state.http.clone();
                    let mesh_cfg = state.mesh.clone();
                    let rev = row.clone();
                    let exclude = Some(req.author_node_id.clone());
                    tokio::spawn(async move {
                        let summary = crate::mesh_sync::fanout_revision(
                            &pool,
                            &http,
                            &mesh_cfg,
                            &rev,
                            exclude.as_deref(),
                        )
                        .await;
                        info!(
                            namespace = %rev.namespace,
                            revision_id = %rev.revision_id,
                            attempted = summary.attempted,
                            sent = summary.sent,
                            failed = summary.failed,
                            "mesh fanout after ingest"
                        );
                    });
                } else if matches!(effective_classification, RevisionClassification::Conflict) {
                    warn!(
                        namespace = %namespace_path,
                        revision_id = %req.revision_id,
                        prev_hash = %req.prev_hash,
                        "mesh revision stored as conflict (not applied)"
                    );

                    if let Ok(Some(row)) =
                        db::mesh::get_revision(&state.pool, &req.revision_id).await
                    {
                        let pool = state.pool.clone();
                        let http = state.http.clone();
                        let mesh_cfg = state.mesh.clone();
                        let exclude = Some(req.author_node_id.clone());
                        tokio::spawn(async move {
                            let summary = crate::mesh_sync::fanout_revision(
                                &pool,
                                &http,
                                &mesh_cfg,
                                &row,
                                exclude.as_deref(),
                            )
                            .await;
                            info!(
                                namespace = %row.namespace,
                                revision_id = %row.revision_id,
                                attempted = summary.attempted,
                                sent = summary.sent,
                                failed = summary.failed,
                                "mesh fanout after ingest conflict"
                            );
                        });
                    }
                }
            }
            Err(e) => return internal(&e),
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "classification": effective_classification.as_str(),
            "stored": stored,
            "applied": applied,
            "revision_id": req.revision_id,
            "namespace": namespace_path,
        })),
    )
}

async fn trigger_sync(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let ctx = crate::mesh_sync::SyncContext {
        pool: state.pool.clone(),
        mesh: state.mesh.clone(),
        routes: state.routes.read().ok().and_then(|guard| guard.clone()),
        gate: state.group_gate.clone(),
    };
    let summary = crate::mesh_sync::run_round(&ctx).await;
    let body = serde_json::to_value(&summary).unwrap_or_else(|_| json!({"ok": false}));
    (StatusCode::OK, Json(body))
}

async fn get_local_registry(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let path = crate::mesh_sync::registry_path(&state.mesh);
    let entries = crate::mesh_sync::read_local_registry(&path);
    let body = serde_json::to_value(&entries).unwrap_or_else(|_| json!([]));
    (StatusCode::OK, Json(body))
}

#[derive(Debug, Deserialize)]
pub struct LocalRegistryAddRequest {
    pub name: String,
    pub base_url: Option<String>,
    pub url: Option<String>,
    pub namespace: Option<String>,
    pub node_id: Option<String>,
    pub port: Option<u16>,
}

async fn post_local_registry(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<LocalRegistryAddRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e;
    }
    let name = req.name.trim();
    if name.is_empty() {
        return bad_request("name obrigatorio");
    }
    let base_url = req
        .base_url
        .as_deref()
        .or(req.url.as_deref())
        .unwrap_or("")
        .trim()
        .trim_end_matches('/')
        .to_string();
    if base_url.is_empty() {
        return bad_request("base_url obrigatorio");
    }
    let namespace = req
        .namespace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| mesh::default_namespace(name));
    let node_id = req
        .node_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("manual-{}", mesh::generate_node_id()));
    let port = req.port.unwrap_or_else(|| {
        reqwest::Url::parse(&base_url)
            .ok()
            .and_then(|u| u.port_or_known_default())
            .unwrap_or(0)
    });
    let entry = crate::mesh_sync::LocalRegistryEntry {
        node_id,
        name: name.to_string(),
        namespace,
        base_url,
        pid: 0,
        started_at: mesh::now_rfc3339(),
        port,
    };
    let path = crate::mesh_sync::registry_path(&state.mesh);
    if let Err(e) = crate::mesh_sync::register_local_entry(&path, entry.clone()) {
        return internal(&e);
    }
    let body = serde_json::to_value(entry).unwrap_or_else(|_| json!({}));
    (StatusCode::CREATED, Json(body))
}

fn normalize_proxy_path(tail: &str) -> String {
    let trimmed = tail.trim_start_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", trimmed)
    }
}

fn is_proxy_path_allowed(path: &str) -> bool {
    const ALLOWED: &[&str] = &[
        "/api/health",
        "/health",
        "/topics",
        "/subscribers",
        "/activities",
        "/pipelines",
        "/runs",
        "/mesh/identity",
        "/mesh/status",
    ];
    let p = normalize_proxy_path(path);
    ALLOWED
        .iter()
        .any(|a| p == *a || p.starts_with(&format!("{a}/")) || p.starts_with(&format!("{a}?")))
}

async fn proxy_peer(
    State(state): State<AppState>,
    headers: HeaderMap,
    method: Method,
    OriginalUri(original_uri): OriginalUri,
    Path((node_id, tail)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e.into_response();
    }

    let normalized = normalize_proxy_path(&tail);
    if !is_proxy_path_allowed(&normalized) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "proxy path not allowed"})),
        )
            .into_response();
    }

    let peer = match db::mesh::get_peer(&state.pool, &node_id).await {
        Ok(Some(p)) => p,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error": "peer not found"})),
            )
                .into_response()
        }
        Err(e) => return internal(&e).into_response(),
    };

    let base_url = peer.base_url.trim().trim_end_matches('/').to_string();
    if base_url.is_empty() {
        return bad_request("peer has no base_url").into_response();
    }

    let mut target = format!("{}{}", base_url, normalized);
    if let Some(q) = original_uri.query() {
        if !q.is_empty() {
            target.push('?');
            target.push_str(q);
        }
    }

    let reqwest_method = match reqwest::Method::from_bytes(method.as_str().as_bytes()) {
        Ok(m) => m,
        Err(_) => return bad_request("invalid method").into_response(),
    };
    let mut req = state.http.request(reqwest_method, &target);
    if let Some(token) = state
        .mesh
        .token
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        req = req.header("x-mesh-token", token);
    }

    // Forward content-type if present; avoid forwarding hop-by-hop/host headers.
    if let Some(ct) = headers.get(axum::http::header::CONTENT_TYPE) {
        req = req.header(axum::http::header::CONTENT_TYPE, ct);
    }
    if let Some(accept) = headers.get(axum::http::header::ACCEPT) {
        req = req.header(axum::http::header::ACCEPT, accept);
    }

    if !body.is_empty() && method != Method::GET && method != Method::HEAD {
        req = req.body(body.to_vec());
    }

    let upstream = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": format!("proxy request failed: {e}")})),
            )
                .into_response()
        }
    };

    let status =
        StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let content_type = upstream
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let bytes = match upstream.bytes().await {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": format!("proxy read failed: {e}")})),
            )
                .into_response()
        }
    };

    let mut resp = Response::builder().status(status);
    if let Some(ct) = content_type {
        resp = resp.header(axum::http::header::CONTENT_TYPE, ct);
    }
    resp.body(Body::from(bytes)).unwrap_or_else(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "proxy response build failed",
        )
            .into_response()
    })
}

fn group_electing() -> (StatusCode, Json<Value>) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "error": "group_electing" })),
    )
}

fn header_string(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn request_id_from_headers(headers: &HeaderMap) -> String {
    header_string(headers, "idempotency-key").unwrap_or_else(crate::mesh::generate_node_id)
}

async fn forward_raw_to_leader(
    state: &AppState,
    leader: &crate::mesh_group::MemberInfo,
    method: Method,
    uri: &axum::http::Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let base = leader.public_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return group_electing().into_response();
    }
    let path_q = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or(uri.path());
    let url = format!("{base}{path_q}");
    let mut req = state.http.request(method.clone(), &url);
    for (name, value) in headers.iter() {
        let n = name.as_str();
        if matches!(n, "host" | "content-length" | "connection") {
            continue;
        }
        req = req.header(name, value);
    }
    if method != Method::GET && method != Method::HEAD {
        req = req.body(body.to_vec());
    }
    match req.send().await {
        Ok(upstream) => {
            let status =
                StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut builder = Response::builder().status(status);
            if let Some(ct) = upstream
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
            {
                builder = builder.header(axum::http::header::CONTENT_TYPE, ct);
            }
            if let Some(rid) = upstream
                .headers()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok())
            {
                builder = builder.header("x-request-id", rid);
            }
            let bytes = upstream.bytes().await.unwrap_or_default();
            builder.body(Body::from(bytes)).unwrap_or_else(|_| {
                (StatusCode::BAD_GATEWAY, "proxy response build failed").into_response()
            })
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": "group_proxy_failed", "detail": e.to_string() })),
        )
            .into_response(),
    }
}

fn topics_union(gate: &crate::mesh_group::GroupGate) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for m in gate.directory() {
        for t in &m.responsibilities.topics {
            if !out.iter().any(|x| x == t) {
                out.push(t.clone());
            }
        }
    }
    out.sort();
    out
}

fn owners_for_topic(
    gate: &crate::mesh_group::GroupGate,
    topic: &str,
) -> Vec<crate::mesh_group::MemberInfo> {
    gate.directory()
        .into_iter()
        .filter(|m| m.responsibilities.topics.iter().any(|t| t == topic))
        .collect()
}

fn owners_for_pipeline(
    gate: &crate::mesh_group::GroupGate,
    slug: &str,
) -> Vec<crate::mesh_group::MemberInfo> {
    gate.directory()
        .into_iter()
        .filter(|m| m.responsibilities.pipelines.iter().any(|p| p == slug))
        .collect()
}

async fn wake_remote_member(
    state: &AppState,
    target: &crate::mesh_group::MemberInfo,
    wake: &crate::mesh_group::WakeRequest,
) -> Result<(), String> {
    let base = target.public_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err("member has no public_url".to_string());
    }
    let mut req = state
        .http
        .post(format!("{base}/mesh/group/wake"))
        .json(wake);
    if let Some(token) = state
        .mesh
        .token
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        req = req.header("x-mesh-token", token);
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    if resp.status().is_success() || resp.status().as_u16() == 409 {
        Ok(())
    } else {
        Err(format!("wake rejected: {}", resp.status()))
    }
}

async fn forward_event_to_owner(
    state: &AppState,
    target: &crate::mesh_group::MemberInfo,
    topic: &str,
    headers: &HeaderMap,
    body: &Bytes,
    request_id: &str,
    epoch: u64,
) -> (String, String, String) {
    let base = target.public_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return (
            target.node_id.clone(),
            "error".into(),
            "member has no public_url".into(),
        );
    }
    let url = format!("{base}/events/{topic}");
    let mut req = state.http.post(&url);
    for (name, value) in headers.iter() {
        let n = name.as_str();
        if matches!(n, "host" | "content-length" | "connection") {
            continue;
        }
        if n.eq_ignore_ascii_case("x-mesh-token")
            || n.eq_ignore_ascii_case("x-mesh-group-wake")
            || n.eq_ignore_ascii_case("x-mesh-group-epoch")
        {
            continue;
        }
        req = req.header(name, value);
    }
    if let Some(token) = state
        .mesh
        .token
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        req = req.header("x-mesh-token", token);
    }
    req = req.header("x-mesh-group-wake", request_id);
    req = req.header("x-mesh-group-epoch", epoch.to_string());
    req = req.body(body.to_vec());
    match req.send().await {
        Ok(resp) => {
            let status = resp.status();
            let bytes = resp.bytes().await.unwrap_or_default();
            let detail = String::from_utf8_lossy(&bytes)
                .chars()
                .take(300)
                .collect::<String>();
            if status.is_success() {
                (target.node_id.clone(), "acked".into(), detail)
            } else {
                (
                    target.node_id.clone(),
                    "error".into(),
                    format!("status {}: {}", status.as_u16(), detail),
                )
            }
        }
        Err(e) => (target.node_id.clone(), "error".into(), e.to_string()),
    }
}

async fn accelerate_and_wait_pending_acks(
    state: &AppState,
    gate: &std::sync::Arc<crate::mesh_group::GroupGate>,
    owners: &[crate::mesh_group::MemberInfo],
) -> Result<(), Vec<Value>> {
    let mut pending: Vec<crate::mesh_group::PendingKey> = Vec::new();
    for o in owners {
        for p in gate.pending_for_owner(&o.node_id) {
            pending.push(p);
        }
    }
    if pending.is_empty() {
        if let Ok(rows) = db::mesh::list_pending(&state.pool).await {
            for r in rows {
                if owners.iter().any(|o| o.node_id == r.owner_node_id) {
                    pending.push(crate::mesh_group::PendingKey {
                        namespace: r.namespace,
                        revision_id: r.revision_id,
                        owner_node_id: r.owner_node_id,
                        since: Some(r.since),
                    });
                }
            }
        }
    }
    if pending.is_empty() {
        return Ok(());
    }
    pending.sort_by(|a, b| {
        (&a.namespace, &a.revision_id, &a.owner_node_id).cmp(&(
            &b.namespace,
            &b.revision_id,
            &b.owner_node_id,
        ))
    });
    pending.dedup_by(|a, b| a.namespace == b.namespace && a.revision_id == b.revision_id);

    let http = &state.http;
    for p in &pending {
        if let Ok(Some(row)) = db::mesh::get_revision(&state.pool, &p.revision_id).await {
            let owner = owners
                .iter()
                .find(|o| o.node_id == p.owner_node_id)
                .cloned()
                .or_else(|| {
                    gate.directory()
                        .into_iter()
                        .find(|m| m.node_id == p.owner_node_id)
                });
            if let Some(owner) = owner {
                let base = owner.public_url.trim().trim_end_matches('/');
                if !base.is_empty() {
                    let _ = crate::mesh_sync::push_revision_row_to_base(
                        http,
                        base,
                        &state.mesh.token,
                        &row,
                    )
                    .await;
                    let wake = crate::mesh_group::WakeRequest {
                        reason: crate::mesh_group::WakeReason::Config,
                        responsibility: format!("config:{}", p.namespace),
                        request_id: format!("config:{}:{}", p.namespace, p.revision_id),
                        epoch: gate.epoch(),
                    };
                    let mut req = http.post(format!("{base}/mesh/group/wake")).json(&wake);
                    if let Some(t) = state
                        .mesh
                        .token
                        .as_ref()
                        .map(|s| s.trim())
                        .filter(|s| !s.is_empty())
                    {
                        req = req.header("x-mesh-token", t);
                    }
                    let _ = req.send().await;
                }
            }
        }
    }

    let ctx = crate::mesh_sync::SyncContext {
        pool: state.pool.clone(),
        mesh: state.mesh.clone(),
        routes: state.routes.read().ok().and_then(|guard| guard.clone()),
        gate: Some(gate.clone()),
    };
    for _ in 0..20 {
        crate::mesh_sync::run_pending_finalize_round(&ctx, http).await;
        let mut still = Vec::new();
        for p in &pending {
            let exists = db::mesh::list_pending(&state.pool)
                .await
                .ok()
                .map(|rows| {
                    rows.iter()
                        .any(|r| r.namespace == p.namespace && r.revision_id == p.revision_id)
                })
                .unwrap_or(false);
            if exists {
                still.push(p.clone());
            } else {
                gate.remove_pending_key(&p.namespace, &p.revision_id);
            }
        }
        if still.is_empty() {
            return Ok(());
        }
        pending = still;
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }

    crate::mesh_sync::run_pending_finalize_round(&ctx, http).await;
    let mut still: Vec<Value> = Vec::new();
    if let Ok(rows) = db::mesh::list_pending(&state.pool).await {
        for r in rows {
            if owners.iter().any(|o| o.node_id == r.owner_node_id) {
                gate.upsert_pending_key(crate::mesh_group::PendingKey {
                    namespace: r.namespace.clone(),
                    revision_id: r.revision_id.clone(),
                    owner_node_id: r.owner_node_id.clone(),
                    since: Some(r.since.clone()),
                });
                still.push(json!({
                    "namespace": r.namespace,
                    "revision_id": r.revision_id,
                    "owner_node_id": r.owner_node_id,
                    "since": r.since
                }));
            }
        }
    }
    if still.is_empty() {
        Ok(())
    } else {
        Err(still)
    }
}

async fn post_group_event(
    State(state): State<AppState>,
    Path(topic): Path<String>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: Bytes,
) -> Response {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e.into_response();
    }
    if !state.mesh.group.enabled() {
        return group_not_enabled().into_response();
    }
    let gate = match resolve_group_gate(&state).await {
        Ok(g) => g,
        Err(e) => return e.into_response(),
    };
    if gate.state() != crate::mesh_group::GroupRuntime::Leader {
        if let Some(leader) = gate.leader() {
            if leader.node_id != gate.node_id() {
                return forward_raw_to_leader(&state, &leader, Method::POST, &uri, &headers, body)
                    .await;
            }
        }
        return group_electing().into_response();
    }

    let request_id = request_id_from_headers(&headers);
    let epoch = gate.epoch();
    let owners = owners_for_topic(&gate, &topic);
    if owners.is_empty() {
        return (
            StatusCode::NOT_FOUND,
            [(axum::http::header::HeaderName::from_static("x-request-id"), request_id.clone())],
            Json(json!({ "error": "topic_not_in_group", "topics": topics_union(&gate), "request_id": request_id })),
        )
            .into_response();
    }

    if let Err(pending) = accelerate_and_wait_pending_acks(&state, &gate, &owners).await {
        return (
            StatusCode::CONFLICT,
            [(
                axum::http::header::HeaderName::from_static("x-request-id"),
                request_id.clone(),
            )],
            Json(json!({ "error": "rules_pending", "pending": pending, "request_id": request_id })),
        )
            .into_response();
    }

    let mut results: Vec<Value> = Vec::new();
    let mut acked = 0usize;
    for owner in &owners {
        if owner.node_id == gate.node_id() {
            if let Err(e) = gate.ensure_awake(epoch) {
                results.push(
                    json!({"node_id": owner.node_id, "status":"error", "detail": e.to_string()}),
                );
                continue;
            }
            let (status, Json(val)) = crate::api::ingest_event_local(
                &state,
                &topic,
                &headers,
                body.clone(),
                true,
                Some(&request_id),
            )
            .await;
            if status.is_success() {
                acked += 1;
                results.push(json!({"node_id": owner.node_id, "status":"acked", "detail": val}));
            } else {
                results.push(json!({"node_id": owner.node_id, "status":"error", "detail": val}));
            }
            continue;
        }

        let wake = crate::mesh_group::WakeRequest {
            reason: crate::mesh_group::WakeReason::Ingress,
            responsibility: format!("topic:{topic}"),
            request_id: request_id.clone(),
            epoch,
        };
        let _ = wake_remote_member(&state, owner, &wake).await;
        let (node_id, status, detail) =
            forward_event_to_owner(&state, owner, &topic, &headers, &body, &request_id, epoch)
                .await;
        if status == "acked" {
            acked += 1;
        }
        results.push(json!({"node_id": node_id, "status": status, "detail": detail}));
    }

    let total = owners.len();
    let code = if acked == total {
        StatusCode::OK
    } else if acked > 0 {
        StatusCode::from_u16(207).unwrap()
    } else {
        StatusCode::BAD_GATEWAY
    };
    (
        code,
        [(
            axum::http::header::HeaderName::from_static("x-request-id"),
            request_id.clone(),
        )],
        Json(json!({ "request_id": request_id, "results": results })),
    )
        .into_response()
}

async fn post_group_pipeline_run(
    State(state): State<AppState>,
    Path(slug): Path<String>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: Bytes,
) -> Response {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e.into_response();
    }
    if !state.mesh.group.enabled() {
        return group_not_enabled().into_response();
    }
    let gate = match resolve_group_gate(&state).await {
        Ok(g) => g,
        Err(e) => return e.into_response(),
    };
    if gate.state() != crate::mesh_group::GroupRuntime::Leader {
        if let Some(leader) = gate.leader() {
            if leader.node_id != gate.node_id() {
                return forward_raw_to_leader(&state, &leader, Method::POST, &uri, &headers, body)
                    .await;
            }
        }
        return group_electing().into_response();
    }

    let request_id = request_id_from_headers(&headers);
    let epoch = gate.epoch();
    let owners = owners_for_pipeline(&gate, &slug);
    if owners.is_empty() {
        return (
            StatusCode::NOT_FOUND,
            Json(
                json!({ "error": "pipeline_not_in_group", "slug": slug, "request_id": request_id }),
            ),
        )
            .into_response();
    }
    if owners.len() > 1 {
        let owner_ids: Vec<String> = owners.iter().map(|o| o.node_id.clone()).collect();
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "ambiguous_pipeline", "owners": owner_ids, "request_id": request_id })),
        )
            .into_response();
    }
    let owner = owners.into_iter().next().unwrap();

    let wake = crate::mesh_group::WakeRequest {
        reason: crate::mesh_group::WakeReason::Ingress,
        responsibility: format!("pipeline:{slug}"),
        request_id: request_id.clone(),
        epoch,
    };
    if owner.node_id == gate.node_id() {
        if let Err(e) = gate.ensure_awake(epoch) {
            return (
                StatusCode::CONFLICT,
                [(
                    axum::http::header::HeaderName::from_static("x-request-id"),
                    request_id.clone(),
                )],
                Json(
                    json!({"error":"stale_epoch","detail": e.to_string(),"request_id": request_id}),
                ),
            )
                .into_response();
        }
    } else {
        // Best-effort wake: the forwarded request carries X-Mesh-Group-Epoch
        // and the owner enforces ensure_awake before execution.
        let _ = wake_remote_member(&state, &owner, &wake).await;
    }

    let base = owner.public_url.trim().trim_end_matches('/');
    let target_path = format!("/pipelines/{slug}/run");
    let (status, response_val) = if owner.node_id == gate.node_id() {
        // local: call handler logic by proxying to self via direct service would be complex;
        // easier to forward to own public url if present, else return error.
        // But we can just call the pipeline run endpoint internally via http to localhost? Not known.
        // Fallback: proxy through own public_url.
        if base.is_empty() {
            (
                StatusCode::BAD_GATEWAY,
                json!({"error":"member_unreachable","detail":"self has no public_url"}),
            )
        } else {
            let mut req = state.http.post(format!("{base}{target_path}"));
            for (name, value) in headers.iter() {
                let n = name.as_str();
                if matches!(n, "host" | "content-length" | "connection") {
                    continue;
                }
                if n.eq_ignore_ascii_case("x-mesh-token")
                    || n.eq_ignore_ascii_case("x-mesh-group-wake")
                    || n.eq_ignore_ascii_case("x-mesh-group-epoch")
                {
                    continue;
                }
                req = req.header(name, value);
            }
            if let Some(token) = state
                .mesh
                .token
                .as_ref()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
            {
                req = req.header("x-mesh-token", token);
            }
            req = req.header("x-mesh-group-wake", &request_id);
            req = req.header("x-mesh-group-epoch", epoch.to_string());
            req = req.body(body.to_vec());
            match req.send().await {
                Ok(resp) => {
                    let st = resp.status();
                    let bytes = resp.bytes().await.unwrap_or_default();
                    let val = serde_json::from_slice::<Value>(&bytes).unwrap_or_else(
                        |_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}),
                    );
                    (
                        StatusCode::from_u16(st.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
                        val,
                    )
                }
                Err(e) => (
                    StatusCode::BAD_GATEWAY,
                    json!({"error":"group_proxy_failed","detail": e.to_string()}),
                ),
            }
        }
    } else if base.is_empty() {
        (
            StatusCode::BAD_GATEWAY,
            json!({"error":"member_unreachable","detail":"member has no public_url"}),
        )
    } else {
        let mut req = state.http.post(format!("{base}{target_path}"));
        for (name, value) in headers.iter() {
            let n = name.as_str();
            if matches!(n, "host" | "content-length" | "connection") {
                continue;
            }
            if n.eq_ignore_ascii_case("x-mesh-token")
                || n.eq_ignore_ascii_case("x-mesh-group-wake")
                || n.eq_ignore_ascii_case("x-mesh-group-epoch")
            {
                continue;
            }
            req = req.header(name, value);
        }
        if let Some(token) = state
            .mesh
            .token
            .as_ref()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            req = req.header("x-mesh-token", token);
        }
        req = req.header("x-mesh-group-wake", &request_id);
        req = req.header("x-mesh-group-epoch", epoch.to_string());
        req = req.body(body.to_vec());
        match req.send().await {
            Ok(resp) => {
                let st = resp.status();
                let bytes = resp.bytes().await.unwrap_or_default();
                let val = serde_json::from_slice::<Value>(&bytes).unwrap_or_else(
                    |_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}),
                );
                (
                    StatusCode::from_u16(st.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
                    val,
                )
            }
            Err(e) => (
                StatusCode::BAD_GATEWAY,
                json!({"error":"group_proxy_failed","detail": e.to_string()}),
            ),
        }
    };

    let run_id = response_val
        .get("run_id")
        .or_else(|| response_val.get("id"))
        .and_then(|v| v.as_i64());
    let mut result = json!({"node_id": owner.node_id, "status": status.as_u16()});
    if let Some(id) = run_id {
        result["run_id"] = json!(id);
    } else {
        result["detail"] = response_val;
    }
    let out = json!({
        "request_id": request_id,
        "results": [result]
    });
    (
        status,
        [(
            axum::http::header::HeaderName::from_static("x-request-id"),
            request_id,
        )],
        Json(out),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct PutReleaseBody {
    version: String,
    #[serde(default)]
    image: String,
    #[serde(default)]
    sha256: String,
    #[serde(default)]
    notes: String,
    #[serde(default)]
    url: String,
}

async fn get_release(State(state): State<AppState>) -> Response {
    match db::mesh::get_release(&state.pool).await {
        Ok(r) => (StatusCode::OK, Json(json!(r))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn put_release(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<PutReleaseBody>,
) -> Response {
    if let Err(e) = require_mesh_token(&state, &headers) {
        return e.into_response();
    }
    let node = match db::mesh::get_node_identity(&state.pool).await {
        Ok(Some(n)) => n,
        Ok(None) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({"error":"mesh_not_configured"})),
            )
                .into_response()
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };
    let input = db::mesh::ReleaseInput {
        version: body.version,
        image: body.image,
        sha256: body.sha256,
        notes: body.notes,
        url: body.url,
        published_by: node.node_id.clone(),
        published_at: mesh::now_rfc3339(),
    };
    let row = match db::mesh::put_release(&state.pool, &input).await {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };

    // Fan out to trusted peers (best-effort), mirroring config fanout.
    let peers = db::mesh::list_peers(&state.pool).await.unwrap_or_default();
    let client = state.http.clone();
    let token = state.mesh.token.clone();
    let body_json = serde_json::to_value(&row).unwrap_or_else(|_| json!({}));
    for peer in peers.into_iter().filter(|p| p.trust == "trusted").take(5) {
        let base = peer.base_url.trim_end_matches('/').to_string();
        let client = client.clone();
        let token = token.clone();
        let body_json = body_json.clone();
        tokio::spawn(async move {
            let mut req = client.put(format!("{base}/mesh/release")).json(&body_json);
            if let Some(t) = token.as_ref().map(|s| s.trim()).filter(|s| !s.is_empty()) {
                req = req.header("x-mesh-token", t);
            }
            let _ = req.send().await;
        });
    }

    (StatusCode::OK, Json(json!(row))).into_response()
}

#[derive(Debug, Serialize)]
struct RolloutNodeView {
    node_id: String,
    name: String,
    namespace: String,
    app_version: String,
    schema_version: i64,
    role: String,
    state: String,
    drift: String,
    suggested_step: i64,
    public_url: String,
}

async fn get_rollout(State(state): State<AppState>) -> Response {
    let desired = match db::mesh::get_release(&state.pool).await {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };
    let self_node = db::mesh::get_node_identity(&state.pool)
        .await
        .ok()
        .flatten();
    let peers = db::mesh::list_peers(&state.pool).await.unwrap_or_default();
    let gate = state.group_gate.clone();
    let (group_id, group_role, group_state, leader_id) = if let Some(g) = gate.as_ref() {
        if g.config().enabled() {
            let snap = g.snapshot();
            (
                g.config().group_id.clone(),
                snap.role,
                snap.state,
                snap.leader_node_id,
            )
        } else {
            (
                None,
                "standalone".to_string(),
                "standalone".to_string(),
                None,
            )
        }
    } else {
        (
            None,
            "standalone".to_string(),
            "standalone".to_string(),
            None,
        )
    };

    let desired_version = desired.version.trim().to_string();
    let mut nodes: Vec<RolloutNodeView> = Vec::new();

    if let Some(me) = self_node.as_ref() {
        let drift = if desired_version.is_empty() {
            "no_target".to_string()
        } else if me.app_version == desired_version {
            "ok".to_string()
        } else {
            "drift".to_string()
        };
        let step = rollout_step(&group_role, &group_state);
        nodes.push(RolloutNodeView {
            node_id: me.node_id.clone(),
            name: me.name.clone(),
            namespace: me.namespace.clone(),
            app_version: me.app_version.clone(),
            schema_version: me.schema_version,
            role: group_role.clone(),
            state: group_state.clone(),
            drift,
            suggested_step: step,
            public_url: state.mesh.public_url.clone().unwrap_or_default(),
        });
    }

    // group directory gives us richer state for group members; prefer it
    let dir_members = gate
        .as_ref()
        .filter(|g| g.config().enabled())
        .map(|g| g.directory())
        .unwrap_or_default();
    for p in peers {
        if self_node.as_ref().map(|m| m.node_id.as_str()) == Some(p.node_id.as_str()) {
            continue;
        }
        let drift = if desired_version.is_empty() {
            "no_target".to_string()
        } else if p.app_version == desired_version {
            "ok".to_string()
        } else {
            "drift".to_string()
        };
        let (role, mstate) = dir_members
            .iter()
            .find(|m| m.node_id == p.node_id)
            .map(|m| (m.role.clone(), format!("{:?}", m.state).to_lowercase()))
            .unwrap_or_else(|| ("peer".to_string(), "unknown".to_string()));
        let step = rollout_step(&role, &mstate);
        nodes.push(RolloutNodeView {
            node_id: p.node_id,
            name: p.name,
            namespace: p.namespace,
            app_version: p.app_version,
            schema_version: p.schema_version,
            role,
            state: mstate,
            drift,
            suggested_step: step,
            public_url: p.base_url,
        });
    }

    nodes.sort_by(|a, b| {
        a.suggested_step
            .cmp(&b.suggested_step)
            .then_with(|| a.name.cmp(&b.name))
    });

    let total = nodes.len();
    let drifted = nodes.iter().filter(|n| n.drift == "drift").count();
    let ok = nodes.iter().filter(|n| n.drift == "ok").count();

    (StatusCode::OK, Json(json!({
        "desired": desired,
        "group_id": group_id,
        "leader_node_id": leader_id,
        "summary": { "total": total, "ok": ok, "drifted": drifted },
        "nodes": nodes,
        "note": "Control plane only: publish desired version and track drift. No automatic restart/download."
    }))).into_response()
}

fn rollout_step(role: &str, state: &str) -> i64 {
    // Suggested safe order for a host group: idle members first, active members, leader last.
    match (role, state) {
        ("member", "idle") => 10,
        ("member", "active_temp") | ("member", "waking") => 20,
        ("member", _) => 15,
        ("leader", _) => 90,
        _ => 50,
    }
}
