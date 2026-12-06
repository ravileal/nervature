# Mesh Network — Design Spec

## Goal
Allow multiple event-hub instances to form a mesh: each node keeps its own local config/namespace, can discover and see other nodes, share/sync config manifests safely, and be controlled from one dashboard. Multiple instances can run on the same PC.

## Non-goals
- Replicating events, deliveries, attempts, or queue state across nodes.
- Proof-of-work/block mining. "Bitcoin-like" means signed hash-chained revisions (tamper-evident history), not PoW.
- Arbitrary remote shell execution beyond existing command/subscriber/pipeline mechanisms.

## Decisions (explicit)
- Stack: existing Rust + axum + SQLite + vanilla JS dashboard. No new external service.
- Feature is opt-in: without `--mesh-*` config/flags, behavior is unchanged.
- Consistency model: eventual consistency with signed, hash-chained config revisions per namespace; deterministic conflict marking (no silent overwrite).
- Source of truth: config is a declarative manifest (same shape as existing `--config`: topics/subscribers/activities/pipelines) wrapped with mesh metadata.
- Isolation: namespace boundary. A node applies only its own namespace or namespaces explicitly subscribed as `apply`.

## Concepts
- **Node**: one event-hub process (one port, one db, one identity). Identity persisted in DB: `node_id` (UUID v4), `name`, `namespace`, `public_key`, `private_key` (ed25519), `app_version`, `schema_version`.
- **Namespace**: config scope/owner label. Default namespace = node name/namespace. Local changes create revisions in the local namespace.
- **Peer**: another node with `base_url`, public key, trust state (`pending|trusted|blocked`).
- **Revision**: immutable config manifest revision: `revision_id = sha256(body_hash + prev_hash + namespace + author_node_id + created_at)`, signed by author ed25519 key. `prev_hash` links to previous head of that namespace (hash chain).
- **Subscription**: `(namespace, mode)` where mode is `observe` or `apply`.

## Data model (SQLite, additive migrations)
- `mesh_node` (single row): node_id TEXT PK, name TEXT, namespace TEXT, public_key TEXT, private_key TEXT, app_version TEXT, schema_version INTEGER, created_at TEXT.
- `mesh_peers`: node_id TEXT PK, name TEXT, namespace TEXT, base_url TEXT, public_key TEXT, app_version TEXT, schema_version INTEGER, trust TEXT DEFAULT 'pending', last_seen_at TEXT, last_error TEXT, created_at TEXT, updated_at TEXT.
- `mesh_revisions`: revision_id TEXT PK, namespace TEXT, author_node_id TEXT, prev_hash TEXT, body_hash TEXT, body_json TEXT, schema_version INTEGER, app_version TEXT, signature TEXT, status TEXT ('active'|'superseded'|'conflict'|'rejected'), created_at TEXT.
- `mesh_namespace_subscriptions`: namespace TEXT PK, mode TEXT ('observe'|'apply'), created_at TEXT, updated_at TEXT.
- `mesh_sync_state`: peer_node_id TEXT, namespace TEXT, last_seen_revision_id TEXT, last_sync_at TEXT, status TEXT, detail TEXT, PRIMARY KEY(peer_node_id, namespace).
- `mesh_local_registry` is not DB; for same-PC discovery use a file `~/.config/event-hub/mesh-registry.json` (best-effort).

## Config manifest
```json
{
  "namespace": "lab",
  "schema_version": 1,
  "topics": { ...existing... },
  "producers": { ...existing... },
  "default_topic": "...",
  "activities": [ ...existing... ],
  "pipelines": [ ...existing... ]
}
```
Validation reuses `EventsConfig::validate()` for the topology body. Unknown schema_version above local supported = reject apply (`schema_too_new`).

## Sync protocol (HTTP JSON)
- `GET /mesh/identity` -> node identity (public), version, schema_version, namespaces, heads.
- `POST /mesh/peers/hello` -> mutual hello (body = identity+base_url+pubkey). Registers/updates peer as pending/trusted based on token policy.
- `GET /mesh/peers` / `POST /mesh/peers` / `PATCH /mesh/peers/{node_id}` (trust/block/base_url).
- `GET /mesh/namespaces` -> local heads + subscriptions.
- `GET /mesh/namespaces/{ns}/revisions?since=<rev>&limit=` -> revisions after since.
- `POST /mesh/namespaces/{ns}/revisions` -> submit revision (used by push/sync). Verifies signature+chain+schema.
- `POST /mesh/namespaces/{ns}/propose` -> create signed revision from current local manifest for namespace.
- `POST /mesh/sync` -> trigger anti-entropy round with all trusted peers (pull heads, fetch missing, push local heads).
- `GET /mesh/status` -> full mesh view (peers, heads, sync state, conflicts, compatibility).

Auth: `X-Mesh-Token` header compared to `--mesh-token` (shared secret) for mutating/peer endpoints; identity/head read may be token-gated by config. Missing token when mesh token configured => 401.

## Sync/conflict rules
- Accept revision if: signature verifies with author's known public key, body_hash matches, prev_hash matches current head OR is a known ancestor (duplicate/old -> no-op), schema_version <= supported.
- If prev_hash matches current head -> fast-forward, mark previous active as superseded, store as active. If `apply` mode, apply manifest to local config state.
- If prev_hash diverges from head but both valid (fork) -> store as `conflict`, do not apply; expose in status/UI.
- Apply means: write manifest to a managed config snapshot and run existing reconcile logic (provision topics/subscribers/activities/pipelines) in a namespace-safe way. v1 apply scope: only local namespace auto-applies; subscribed `apply` namespaces apply their manifest as the node's active topology only when explicitly selected as active namespace (to preserve isolation). Default: subscribe as observe.
- Deterministic tie-break for display only; never silent overwrite.

## Version/compatibility
- `schema_version` integer, starts at 1. Supported range constant in code.
- Node exposes `app_version` (CARGO_PKG_VERSION) and `schema_version`.
- If peer schema_version > ours: mark `incompatible`, keep observe-only, never apply.
- Unknown manifest fields: serde deny via validation pass / explicit check for schema_version.

## Same-PC multi-instance
- Different `--port`, `--db`, `--config`, `--mesh-name`, `--mesh-namespace`, `--mesh-token`.
- On start, if mesh enabled, write/update `~/.config/event-hub/mesh-registry.json` entry `{name,node_id,namespace,base_url,pid,started_at}`; remove on clean shutdown best-effort.
- `GET /mesh/registry/local` returns local registry entries (for UI "add local instance").

## UI
Dashboard "Mesh" panel:
- node identity card (name, namespace, id, version, schema).
- peers table (status, trust, version, last seen, sync state) + add peer form.
- namespaces/subscriptions with mode toggle (observe/apply) and head hash.
- revision history + diff view (local vs peer head) + propose/apply buttons.
- conflicts list with accept-local/accept-remote action.
- local registry quick-add.
Remote control: UI calls local node, which proxies to peer `/api/*` endpoints with mesh token (allowlisted endpoints: status, topics, subscribers, activities, pipelines, runs) for view/control.

## Security
- Ed25519 signatures over revision canonical hash.
- `X-Mesh-Token` for control endpoints.
- Peers start `pending`; mutating trust requires local action.
- Secrets in manifests: fields named `secret`/`token`/`password`/`api_key` are redacted in mesh status responses and marked local-only in v1 (kept as-is only within same namespace local file, not pushed cross-namespace). (v1 pragmatic rule; envelope encryption is phase-hardening.)

## Phases
1. Foundation: identity, schema_version, DB tables, mesh config flags, `/mesh/identity` `/mesh/status`.
2. Peers/registry: peer CRUD+hello+trust, local registry file, same-PC ergonomics.
3. Revisions: signed hash-chained revisions, propose/list/get, apply/observe, namespace subscriptions.
4. Sync: anti-entropy push/pull, conflict detection, sync status.
5. UI/control: mesh panel, diff/history/conflicts, remote control proxy.
6. Hardening: secret redaction/envelope, token enforcement tests, docs.

## Acceptance (global)
- Existing tests pass (`cargo test`).
- With no mesh flags, all existing behavior unchanged.
- Mesh identity persists across restart.
- Two local instances can peer, see each other, and sync a namespace revision.
- Conflict is surfaced, not silently overwritten.
- Incompatible schema_version is refused for apply.
