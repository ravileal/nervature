# Mesh Network Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an opt-in mesh mode so multiple event-hub instances can peer, sync signed hash-chained config manifests per namespace, and be viewed/controlled from the dashboard.

**Architecture:** Add a `mesh` module (identity, DB, revision chain, sync, API handlers) plus small hooks in `main.rs`/`api.rs`/dashboard. SQLite stores identity/peers/revisions/subscriptions/sync state. Revisions are canonical JSON manifests hashed with SHA-256 and signed with HMAC-SHA256 using the mesh token (v1 pragmatic: shared-trust token; signatures prove membership + tamper evidence, hash chain proves lineage). Sync is HTTP pull/push anti-entropy. UI adds a Mesh panel.

**Tech Stack:** Rust, axum 0.8, sqlx/sqlite, serde/serde_json, sha2/hmac/hex (already in deps), reqwest (already in deps), chrono, vanilla JS dashboard.

**Spec:** `docs/superpowers/specs/2026-06-06-mesh-network-design.md`

## Global Constraints
- Do not break existing behavior when mesh is not configured (no `--mesh-token` and no `--mesh-name` => mesh disabled, all routes absent/unchanged).
- No new external services; no PoW/mining.
- Reuse existing reconcile/provision path for applying manifests; do not duplicate topic/subscriber/activity/pipeline upsert logic.
- English for code/names/fields/logs/routes.
- Never silently overwrite on conflict; never apply incompatible `schema_version`.
- Secrets (`secret`, password/token-like fields) must not be exposed in mesh status responses (redact).
- Keep handlers small and testable; DB functions in `src/db/mesh.rs`.

## Review Focus
- Mesh disabled mode: existing routes/tests unaffected and mesh routes not required.
- Revision apply safety: incompatible schema_version or bad signature => rejected, DB state unchanged.
- Conflict fork: two heads with same prev_hash => both stored, status conflict, no silent apply.
- Namespace isolation: applying namespace A never mutates namespace B subscription/state; observe mode never applies.
- Same-PC multi-instance: different port/db/node-name/namespace work without collision.

---

### Task 1: Mesh config + identity + DB schema

**Files:**
- Create: `src/mesh.rs`
- Create: `src/db/mesh.rs`
- Modify: `src/db/migration.rs`
- Modify: `src/db/mod.rs`
- Modify: `src/main.rs`
- Modify: `src/lib.rs` (or module exports)
- Test: `src/mesh.rs` (unit tests)

- [ ] **Step 1: Write failing tests** for mesh config defaults, node identity generation/persistence shape, and schema_version constant/support check.
- [ ] **Step 2: Run tests to verify they fail** (`cargo test mesh -- --nocapture`).
- [ ] **Step 3: Implement** `MeshConfig` (name, namespace, token, peers, public_base_url, registry_path, enabled()), `MESH_SCHEMA_VERSION=1`, identity struct, id/slug validation, `is_schema_supported()`. Add CLI args: `--mesh-name`, `--mesh-namespace`, `--mesh-token`, `--mesh-peer` (repeatable), `--mesh-public-url`, `--mesh-registry`.
- [ ] **Step 4: Add DB migration** creating `mesh_node`, `mesh_peers`, `mesh_revisions`, `mesh_namespace_subscriptions`, `mesh_sync_state` tables (idempotent). Add `db/mesh.rs` with `ensure_node_identity`, `get_identity`, `upsert_peer`, `list_peers`, `set_peer_trust`, `get_peer`, subscription CRUD, revision insert/get/list/head, sync state upsert/list.
- [ ] **Step 5: Run tests to verify pass**.
- [ ] **Step 6: Commit**.

### Task 2: Mesh HTTP API (identity/peers/status)

**Files:**
- Create: `src/api_mesh.rs`
- Modify: `src/api.rs` (mount routes)
- Modify: `src/main.rs` (wire MeshConfig/state)
- Test: `src/api_mesh.rs`

- [ ] **Step 1: Write failing tests** for `GET /mesh/identity` (returns node identity/version/schema), `GET /mesh/status` (disabled => 404/not mounted or empty per config; enabled => status), peer CRUD, token auth rejection.
- [ ] **Step 2: Run to see fail**.
- [ ] **Step 3: Implement** handlers: identity, status, list/add/update peers, hello handshake (register/update peer, record last_seen). Token guard middleware/helper for mutating mesh routes. Mount under `/mesh/*` only when enabled.
- [ ] **Step 4: Run tests pass**.
- [ ] **Step 5: Commit**.

### Task 3: Revision model (hash chain + sign/verify + propose)

**Files:**
- Modify: `src/mesh.rs`
- Modify: `src/db/mesh.rs`
- Modify: `src/api_mesh.rs`
- Test: `src/mesh.rs`

- [ ] **Step 1: Write failing tests** for canonical manifest hash, HMAC signature verify, chain validation (accept fast-forward, reject bad prev_hash/signature/schema_too_new, detect fork/conflict).
- [ ] **Step 2: Run to see fail**.
- [ ] **Step 3: Implement** `ConfigManifest` (namespace, schema_version, topics/producers/default_topic/activities/pipelines), `compute_body_hash`, `compute_revision_id`, `sign_revision`/`verify_revision` (HMAC-SHA256 over revision_id+body_hash+prev_hash+namespace+author_node_id+created_at with mesh token), `validate_revision`. Implement propose endpoint: build manifest from current EventsConfig/topics DB? (v1: from loaded config file / request body manifest) sign/store as active head.
- [ ] **Step 4: Run tests pass**.
- [ ] **Step 5: Commit**.

### Task 4: Apply/observe namespaces + conflict handling

**Files:**
- Modify: `src/db/mesh.rs`
- Modify: `src/api_mesh.rs`
- Modify: `src/provision.rs` (or new apply helper)
- Test: `src/api_mesh.rs` / `src/mesh.rs`

- [ ] **Step 1: Write failing tests** for subscription modes (observe stores but does not apply; apply applies), conflict recorded not applied, namespace isolation.
- [ ] **Step 2: Run to see fail**.
- [ ] **Step 3: Implement** revision ingest path: verify -> classify (duplicate/fast-forward/fork/conflict/incompatible) -> store -> maybe apply. Apply = parse manifest into EventsConfig and call provision reconcile for that manifest (only when subscription mode apply and schema supported). Add endpoints: list revisions, get revision, propose, subscribe namespace mode, resolve conflict (accept).
- [ ] **Step 4: Run tests pass**.
- [ ] **Step 5: Commit**.

### Task 5: Sync (anti-entropy pull/push) + local registry

**Files:**
- Create: `src/mesh_sync.rs`
- Modify: `src/api_mesh.rs`
- Modify: `src/main.rs` (background sync task)
- Test: `src/mesh_sync.rs`

- [ ] **Step 1: Write failing tests** for sync decision logic (missing revisions, head comparison, incompatible peer skipped) using mocked peer responses / pure functions.
- [ ] **Step 2: Run to see fail**.
- [ ] **Step 3: Implement** anti-entropy: for each trusted peer fetch identity/head, pull missing revisions per subscribed/offered namespace, push local heads. Local registry file read/write/remove for same-PC discovery; endpoint `/mesh/registry/local`. Background interval task (e.g. 30s) when mesh enabled.
- [ ] **Step 4: Run tests pass**.
- [ ] **Step 5: Commit**.

### Task 6: Dashboard Mesh panel + remote control proxy

**Files:**
- Modify: `src/dashboard.rs` (or `src/web/` assets; wherever dashboard lives)
- Modify: `src/api_mesh.rs` (proxy control endpoint)
- Test: manual/smoke + any existing dashboard tests

- [ ] **Step 1: Identify dashboard structure** (single-file HTML/JS or assets).
- [ ] **Step 2: Add Mesh panel**: identity card, peers table/add/trust, namespaces+subscriptions, revisions/history, conflict banner, sync button, local registry quick-add. JS calls `/mesh/*` endpoints.
- [ ] **Step 3: Add remote control proxy** endpoint `GET/POST /mesh/peers/{node_id}/proxy/<path>` allowlisting read/control paths and forwarding with mesh token; UI uses it to view/control peer.
- [ ] **Step 4: Build/check** (`cargo test`).
- [ ] **Step 5: Commit**.

### Task 7: Hardening, docs, final verification

**Files:**
- Modify: `src/mesh.rs` (redaction)
- Modify: `docs/` or README
- Modify: `TODO.md`
- Test: `src/mesh.rs`

- [ ] **Step 1: Write failing tests** for secret redaction in status/manifests and schema-too-new rejection.
- [ ] **Step 2: Implement redaction + guards**.
- [ ] **Step 3: Run full `cargo test`**.
- [ ] **Step 4: Update TODO/docs**.
- [ ] **Step 5: Commit**.

## Review Focus coverage
- Mesh disabled: Task 2 test.
- Bad signature/schema too new: Task 3 tests.
- Fork conflict no silent apply: Task 4 tests.
- Namespace isolation/observe mode: Task 4 tests.
- Same-PC registry: Task 5 tests.
