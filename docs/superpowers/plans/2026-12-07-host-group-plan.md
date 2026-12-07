# Host Group (leader + idle members) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an opt-in host-group mode to the mesh: one elected leader per host group stays fully active, members idle (execute nothing) until woken by the leader for their own responsibilities, with a single group ingress address and owner-first config ordering.

**Architecture:** New `mesh_group` module owns the runtime state machine (`GroupGate`: electing/idle/waking/active, leader epoch, directory) persisted as a snapshot in SQLite. Claim loops (dispatcher, scheduler, pipeline worker) consult the gate; a background task heartbeats to the leader and runs deadline/schedule checks. The leader aggregates members' responsibility digests, proxies group ingress (`/group/events`, `/group/pipelines/{slug}/run`) by waking owners, and withholds foreign-namespace revisions as `pending_owner_ack` until the owner acks. Everything is off unless `--mesh-host-group` is set.

**Tech Stack:** Rust, axum 0.8, sqlx/SQLite, serde/serde_json, reqwest, tokio; React dashboard (existing Mesh panel). No new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-07-host-group-design.md` (incl. "Builder-check resolutions" — those rulings are part of the spec).

## Global Constraints

- No `--mesh-host-group` ⇒ behavior byte-identical to today; existing tests untouched and green.
- Full exact spec sentences constraining every task: "A node's default subscription mode stays `observe`"; "the leader never applies/executes under a foreign namespace's new revision before the owner's ack"; "epoch fencing rejects stale leaders"; "at-least-once delivery" with owner-side idempotency by request_id.
- English identifiers/routes/fields; DB migrations idempotent (`CREATE TABLE/INDEX IF NOT EXISTS` + additive `add_column` pattern in `src/db/migration.rs`).
- Claim-path gating must be check-and-sleep (poll interval), never busy-loop, and never drop in-flight work: a node with running deliveries/runs does not transition to idle.
- Mesh token auth (`X-Mesh-Token`) required on all mutating group endpoints when a token is configured (existing `require_mesh_token` pattern in `src/api_mesh.rs`).
- Each task happens via subagent + separate reviewer; manager commits with explicit paths after review; no push without explicit user go.

## Review Focus

- Leader dies mid-wake: owner must reject execution under the stale epoch, and the new leader resumes pending ingress without double-ingesting (request_id idempotency).
- Owner unreachable on config push: revision stays `pending_owner_ack` visibly (status/UI), leader never marks it synced or applies it — no silent fallback.
- Boot race: higher-priority node starts late; incumbent steps down at next heartbeat, in-flight work finishes, new wakes use the new epoch only.
- Direct ingress bypass: every write/execute route on an idle member (`/events/{topic}`, `/ingest`, `/stream/{topic}`, `/run`, activity run_now, pipeline approve/reject) is inventoried — nothing executes locally while idle.
- Duplicate wake/replay: same `request_id` delivered twice (fanout retry, leader retry) executes exactly once on the owner.

---

### Task 1: Group foundation — config, identity, election (shadow mode)

**Files:**
- Create: `src/mesh_group.rs`
- Modify: `src/mesh.rs` (MeshConfig + identity public view), `src/main.rs` (CLI flags), `src/db/migration.rs`, `src/db/mesh.rs`, `src/api_mesh.rs`, `src/api.rs` (AppState field), `front/src/api.ts`, `front/src/components/MeshView.tsx`
- Test: `src/mesh_group.rs` (unit), `tests/api_mesh.rs` (group endpoints)

**Interfaces:**
- Consumes: `MeshConfig`/`NodeIdentity` (existing), `db::mesh::{ensure_node_identity,get_node_identity,list_peers}`.
- Produces:
  - `MeshGroupConfig { group_id: Option<String>, priority: i64, idle_timeout_secs: u64 }` in `mesh.rs` (default priority 100, timeout 120), `enabled()` = group_id set.
  - `GroupGate` (in `mesh_group.rs`): `new(cfg: MeshGroupConfig, node_id: String, namespace: String,PersistedGroupState)`, `state() -> GroupRuntime` (`Electing|Leader|Idle|Waking|ActiveTemp` — leader is its own runtime value, always allows execution), `allows_execution() -> bool`, `leader() -> Option<MemberInfo>`, `epoch() -> u64`, `directory() -> Vec<MemberInfo>`, `apply_heartbeat(hb: Heartbeat)`, `settle(now)`, `note_work()`.
  - `MemberInfo { node_id, name, namespace, public_url, priority, role, state, epoch, responsibilities: Responsibilities, last_seen_at }`; `Responsibilities { topics: Vec<String>, activities: Vec<ActivityDigest{slug,next_run_at}>, pipelines: Vec<String> }`.
  - `Heartbeat { node_id, name, namespace, public_url, group_id, priority, epoch, state, responsibilities, pending: Vec<PendingKey> }` (serde).
  - Pure election fn: ` elect_leader(members: &[Candidate]) -> Option<String>` (min by `(priority, node_id)`); `Candidate { node_id, priority }`.
  - DB: `mesh_group_state` + `mesh_group_pending` tables; `load_group_state/save_group_state`, `upsert_pending/list_pending/delete_pending` in `src/db/mesh.rs`.
  - Endpoints: `GET /mesh/group`, `POST /mesh/group/heartbeat`; identity response gains `host_group`, `group_priority` (null/omitted-safe when off).
  - Background: `run_group_background(ctx)` spawned from `main.rs` when group enabled: settle window 10s probing known peers (peers table + registry + `--mesh-peer` urls via `/mesh/identity`), then heartbeat loop 5s to leader; **no execution gating in this task**.

- [ ] **Step 1: Write failing tests** — election purity (priority/node_id tie-break), settle timeout with a fake peer list (pure inputs), heartbeat directory expiry (member older than 15s dropped), `/mesh/group` 404/absent when group off and 200 shape when on.
- [ ] **Step 2: Run to verify fail** — `cargo test --lib mesh_group` (module missing).
- [ ] **Step 3: Implement** config flags (`--mesh-host-group`, `--mesh-group-priority`, `--mesh-group-idle-timeout-secs`), identity fields, DB tables/fns, `GroupGate` state machine + election, heartbeat endpoint + background probe/heartbeat (shadow: `allows_execution()` always true in this task), discovery endpoint, AppState wiring.
- [ ] **Step 4: UI** — Mesh panel "Group" section (read-only): group id, leader, epoch, member rows from `GET /mesh/group`; hidden when group off. Add types/fns in `front/src/api.ts`; rebuild bundle is **Task 4** (skip static rebuild here).
- [ ] **Step 5: Run tests** — `cargo test --lib mesh_group --test api_mesh`; front: `pnpm --prefix front test` for MeshView group rendering (mocked fetch).
- [ ] **Step 6: Commit** (manager, after reviewer).

### Task 2: Idle gates + wake/sleep

**Files:**
- Modify: `src/mesh_group.rs`, `src/destinations/mod.rs` (`DeliveryContext` gains `group: Arc<GroupGate>`), `src/dispatcher.rs`, `src/scheduler.rs`, `src/pipelines.rs` (worker claim), `src/api_mesh.rs` (wake/sleep endpoints), `src/api.rs` + `src/main.rs` (construct/clone gate into contexts)
- Test: `tests/api_mesh.rs` (wake auth/epoch/idempotency), scheduler/dispatcher gate tests in existing harnesses

**Interfaces:**
- Consumes: `GroupGate` from Task 1.
- Produces:
  - `GroupGate::wake(req: WakeRequest) -> Result<WakeAck, GateError>`; `WakeRequest { reason: WakeReason, responsibility: String, request_id: String, epoch: u64 }`; `WakeAck { status: "ready", node_id, state_until: String }`; errors: stale epoch → 409, duplicate request_id → same ack (in-memory idempotency map, TTL 10 min).
  - `GroupGate::allows_execution()`, `note_work()` (resets idle deadline), `try_sleep_if_due(now, running_work: bool)`.
  - Endpoints: `POST /mesh/group/wake` (any node; token), leader-side `POST /mesh/group/wake-node/{node_id}` and `POST /mesh/group/sleep-node/{node_id}` (leader wakes/sleeps by proxying wake / requesting early sleep; sleep honoured only when no running work).
  - Claim gates: dispatcher batch claim, scheduler own-activity firing, pipeline claim — each checks `allows_execution()` per iteration and sleeps its normal poll interval when idle/electing.

- [ ] **Step 1: Write failing tests** — state transitions (idle→wake→active→timeout→idle) on the pure gate with injected clock; stale-epoch wake rejected; duplicate wake idempotent; scheduler does not fire own activity while idle but fires after wake (existing scheduler test harness with gate in idle).
- [ ] **Step 2: Run to verify fail.**
- [ ] **Step 3: Implement** gate transitions + deadline handling in background loop (1s tick calling `try_sleep_if_due` with running-work computed from dispatcher/pipeline claims in flight — pass a simple `Arc<AtomicU64>` running counter incremented by claim loops, or query counts via pool each tick; choose the counter), wake endpoints, claim gates.
- [ ] **Step 4: Run tests** — `cargo test` full (expect only pre-existing `run_api` env failure).
- [ ] **Step 5: Commit** (manager, after reviewer).

### Task 3: Directory ingress + schedule wake

**Files:**
- Modify: `src/mesh_group.rs` (directory aggregation, schedule wake loop), `src/mesh_sync.rs` (background loop hosts the schedule check), `src/api_mesh.rs` (`/group/*` routes), `src/api.rs` (idle direct-call proxy for `/events/{topic}`, `/ingest`, `/stream/{topic}`; wake-then-proxy for run_now/approve/reject; `/run` proxied to leader)
- Test: new `tests/mesh_group.rs` (two real axum instances on ephemeral ports)

**Interfaces:**
- Consumes: Task 2 wake; responsibilities digest from Task 1 heartbeat (now filled: topics = DB topics with ≥1 subscriber, activities = own activities with next_run_at, pipelines = enabled slugs).
- Produces:
  - `POST /group/events/{topic}` (leader): wakes all topic owners (`reason=ingress`, shared request_id), forwards `POST /events/{topic}` with caller headers verbatim + `X-Mesh-Token` + `X-Mesh-Group-Wake: <request_id>`; owner uses caller `Idempotency-Key` or the request_id as `events.idempotency_key`. Response: `200 {request_id, results:[{node_id,status:"acked",detail}]}` all-acked; `207` partial; `502` none acked (results still present). No owner → `404 {error:"topic_not_in_group", topics:[...]}`.
  - `POST /group/pipelines/{slug}/run`: exactly one owner required (else `409 {error:"ambiguous_pipeline", owners:[...]}` or `404`); wakes it, proxies trigger; response `{results:[{node_id, run_id}]}`.
  - Idle direct-call proxy in `api.rs`: if `!allows_execution()` and a leader is known and hop header absent/<3, forward method/path/body/headers to leader base_url + same path, return its response; hop≥3 → `508`.
  - Owner-side internal-ingest trust: forwarded event requests carrying a valid mesh token + `X-Mesh-Group-Wake` skip the per-node HMAC signature check (documented trust boundary).
  - Schedule wake: background check every 1s over directory activities; at `next_run_at-5s` wake owner (`reason=schedule`); retry backoff to `next_run_at+60s`, then record `scheduler_missed` in group status.

- [ ] **Step 1: Write failing tests** — two-instance group: event via leader reaches idle owner's subscriber exactly once (owner was idle, ends active, back to idle after timeout — use short idle timeout in test config); duplicate leader retry with same request_id ingests once; direct call to idle member proxies to leader; schedule wake fires owner's activity without any external call.
- [ ] **Step 2: Run to verify fail.**
- [ ] **Step 3: Implement** directory population, ingress handlers + aggregation, idle proxy middleware/handlers, internal trust check, schedule wake loop.
- [ ] **Step 4: Run tests** — `cargo test --test mesh_group --test api_mesh` + full suite.
- [ ] **Step 5: Commit** (manager, after reviewer).

### Task 4: Owner-first config + failover hardening + UI finish

**Files:**
- Modify: `src/mesh.rs` (`RevisionStatus::PendingOwnerAck`), `src/api_mesh.rs` (ingest gate), `src/mesh_sync.rs` (pull/push gate + pending gossip in heartbeat), `src/mesh_group.rs` (pending tracking/ack flow), `front/src/components/MeshView.tsx` (wake/sleep buttons, pending list), `docs/mesh.md`
- Test: `tests/mesh_group.rs` (config ordering + leader failover)

**Interfaces:**
- Consumes: Tasks 1–3 (directory, wake, pending table).
- Produces:
  - Ingest rule (all group nodes): revision whose namespace owner (directory/identity-known) is a **different** group member → store with status `pending_owner_ack`, upsert `mesh_group_pending`, wake owner (`reason=config`), push revision to owner; on owner ack (its apply response / subsequent head check), mark synced (`delete_pending`, revision becomes its normal active/superseded lifecycle on this node **without** applying foreign config beyond subscription mode). Owner = self → today's flow unchanged.
  - Pending keys gossiped in heartbeat; leader merges peers' pending lists for status/UI.
  - Executions via group ingress for a namespace with pending config: queued behind the wake (leader waits for owner ack up to wake timeout, then `409 rules_pending` — never stale-rule execution).
  - UI: Wake/Sleep buttons per member (leader endpoints from Task 2), pending-config list with age; bundle rebuild (`pnpm --prefix front build` → `static/dashboard.html`).

- [ ] **Step 1: Write failing tests** — revision for idle owner's namespace pushed to leader: leader stores `pending_owner_ack` (not synced), owner acks, then leader marks synced; owner unreachable → pending persists across leader restart (DB) and shows in status; leader kill → next priority elected (epoch+1), stale-epoch wake rejected by member; group event during pending config returns `409 rules_pending` (or succeeds only after ack).
- [ ] **Step 2: Run to verify fail.**
- [ ] **Step 3: Implement** pending gate in ingest/pull paths, owner ack handshake, heartbeat pending gossip, failover-safe epoch persistence (max-seen+1), UI buttons/list + bundle rebuild, `docs/mesh.md` group section (flags, endpoints, same-host example with the real host+anime2 pair).
- [ ] **Step 4: Run tests** — full `cargo test` (only pre-existing `run_api` env failure allowed) + front `test`/`typecheck`/`build`.
- [ ] **Step 5: Commit** (manager, after reviewer). No push without explicit user go.

## Self-Review

- Spec coverage: election/heartbeat (T1), idle gates + wake + timeout (T2), directory/ingress/schedule (T3), owner-first + failover + UI (T4); persistence (T1/T4); route inventory (T2 gates + T3 proxies). Non-goal honored: no cross-host grouping (group id explicit), sync semantics unchanged outside the owner-first gate.
- Review Focus mapping: leader-death mid-wake → T4 failover test; owner unreachable → T4 pending test; boot race/step-down → T1 settle + T4 epoch tests; direct-ingress inventory → T3 route tests; duplicate wake → T2 idempotency + T3 ingest-once tests.
- Type consistency: `GroupGate`, `WakeRequest/Ack`, `MemberInfo`, `Responsibilities`, `Heartbeat` defined once in T1/T2 and consumed unchanged in T3/T4.
