# Ephemeral Services Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add nervature-native ephemeral service management: stop docker containers after inactivity and wake them on access, with access signals from both an HTTP gate (A) and hub usage (B), independent of Sablier.

**Architecture:** New `ephemeral_services` config section reconciled into a DB table. A runtime manager tracks `last_access_at` per service, starts/stops containers via bollard, and exposes state. A per-service axum gate listens on a configured port and reverse-proxies to `target_url` (signal A). Hub paths touch namespace access (signal B). A periodic reaper stops idle services.

**Tech Stack:** Rust, axum 0.8, tokio, sqlx/sqlite, bollard 0.19, reqwest 0.12.

**Spec:** `docs/superpowers/specs/2026-12-07-ephemeral-services-design.md`

## Global Constraints
- Keep mesh/namespace isolation intact; never wake/stop across namespaces by accident.
- No Sablier dependency.
- Config is declarative/reconcilable like topics/activities/pipelines.
- Do not block normal hub boot if a gate port is unavailable; surface error in status/log.
- Container stop/start errors are reported in state, not panics.

## Review Focus
- Gate wakes a stopped container and proxies the request (A) without hanging forever (wake timeout).
- Hub usage (B) resets idle timer and can wake an idle service.
- Reaper stops only services past `idle_after_seconds` and never stops one with recent access.
- Concurrent requests during wake dedupe to one start.
- Invalid config (bad port/name/timeout/empty containers) is rejected by validation.

---

### Task 1: Config model + validation

**Files:**
- Modify: `src/routes.rs`
- Modify: `src/repo_config.rs` (validation only if needed; config is inside EventsConfig)
- Test: `tests/repo_config.rs` (or new test)

- [ ] Add `EphemeralServiceConfig` to `src/routes.rs`:
  - fields: `name:String`, `namespace:String`, `containers:Vec<String>`, `target_url:String`, `gate_port:u16`, `idle_after_seconds:u64`, `wake_timeout_ms:u64`, `health_path:Option<String>`
  - add `#[serde(default)] pub ephemeral_services: Vec<EphemeralServiceConfig>` to `EventsConfig`.
- [ ] Add `slug_valido` reuse for name; validate: name slug, namespace slug, containers non-empty, target_url http/https, gate_port > 0, idle_after_seconds >= 30, wake_timeout_ms >= 1000, unique names, unique gate_port.
- [ ] Add validation in `EventsConfig::validate()` for ephemeral services.
- [ ] Write tests: invalid name/namespace/empty containers/bad url/duplicate name/duplicate port/too-small idle rejected; valid passes.
- [ ] Run targeted tests, commit.

### Task 2: DB migration + CRUD

**Files:**
- Modify: `src/db/migration.rs`
- Create: `src/db/ephemeral.rs`
- Modify: `src/db/mod.rs`
- Test: `tests/ephemeral_db.rs` (new)

- [ ] Migration table `ephemeral_services`:
  `name TEXT PRIMARY KEY, namespace TEXT NOT NULL, config_json TEXT NOT NULL, state TEXT NOT NULL, last_access_at TEXT, last_started_at TEXT, last_stopped_at TEXT, last_error TEXT, updated_at TEXT NOT NULL`
- [ ] CRUD: `upsert_ephemeral_service`, `list_ephemeral_services`, `get_ephemeral_service`, `set_ephemeral_state`, `touch_ephemeral_access(name, at)`, `delete_ephemeral_service` (or mark disabled by reconcile).
- [ ] Tests: upsert/list/get, touch updates last_access_at, state transitions persisted.
- [ ] Run targeted tests, commit.

### Task 3: Provision/reconcile

**Files:**
- Modify: `src/provision.rs`
- Modify: `src/models.rs` (if needed)
- Test: extend `tests/repo_config.rs` or new `tests/ephemeral_provision.rs`

- [ ] Reconcile `ephemeral_services` by name: create missing, update changed config, mark removed as `disabled` (keep row/state history) unless prune behavior is defined (follow existing prune semantics; prefer disable over delete).
- [ ] Add summary counters (`ephemeral_created/updated/disabled`).
- [ ] Test: apply config creates service; reapply unchanged no-op; changed updates; removed disabled.
- [ ] Run tests, commit.

### Task 4: Runtime manager (docker + access + state)

**Files:**
- Create: `src/ephemeral.rs`
- Modify: `src/lib.rs`
- Modify: `Cargo.toml` only if needed (bollard already present)
- Test: `tests/ephemeral_manager.rs`

- [ ] Define `EphemeralState` enum (`idle,running,starting,stopping,error,disabled`).
- [ ] `EphemeralManager` holds db pool, docker (bollard Docker), reqwest client, in-memory map of configs + last_access + inflight wake locks (Mutex/Notify).
- [ ] `touch_access(name)` / `touch_namespace(namespace)`: update last_access_at in memory+DB; if idle/stopped trigger wake.
- [ ] `ensure_running(name)`: dedup concurrent wakes; docker start containers; probe target_url (GET health_path or `/`) until ready or timeout; set state running/error.
- [ ] `sleep(name)`: docker stop containers; set state idle.
- [ ] Docker ops via bollard (`start_container`, `stop_container`); missing container => error state surfaced.
- [ ] Tests use fake/docker-mocked layer where possible; at minimum unit-test state/touch/dedupe logic with injected docker trait.
- [ ] Run tests, commit.

### Task 5: Gate proxy (A) + hub touch (B)

**Files:**
- Modify: `src/ephemeral.rs`
- Modify: `src/api.rs` (or ingest/activity handlers) to call `touch_namespace`
- Modify: `src/main.rs` wiring
- Test: `tests/ephemeral_gate.rs`

- [ ] Gate: for each enabled service spawn axum listener on `gate_port` that proxies all requests to `target_url` using reqwest, preserving method/path/query/headers/body and returning status/headers/body.
- [ ] Before proxying: `touch_access` + `ensure_running`.
- [ ] On wake timeout/error return 503 JSON error.
- [ ] Hub touch (B): call manager.touch_namespace for ingest and for config apply paths (and activity manual run if straightforward). Keep it non-fatal.
- [ ] Test: gate proxies to running target; gate triggers wake path; request during wake waits then proxies; timeout returns 503.
- [ ] Run tests, commit.

### Task 6: Reaper + API endpoints + main wiring

**Files:**
- Modify: `src/ephemeral.rs`
- Modify: `src/api.rs`
- Modify: `src/main.rs`
- Test: `tests/ephemeral_api.rs`

- [ ] Reaper loop every 15s: for each running service with last_access_at older than idle_after_seconds => sleep.
- [ ] Endpoints:
  - `GET /ephemeral/services` list status
  - `POST /ephemeral/services/{name}/wake`
  - `POST /ephemeral/services/{name}/sleep`
- [ ] Wire manager in main (build from config/DB, start gates + reaper).
- [ ] Test: reaper stops expired service, does not stop fresh one; API list/wake/sleep.
- [ ] Run tests, commit.

### Task 7: Verification

- [ ] `cargo fmt --check` (or fmt)
- [ ] `cargo test` (record pass/fail counts; note preexisting `run_api` env failure if still present)
- [ ] `git diff --stat`
- [ ] Update TODO.md statuses.

## Notes
- Proxy is MVP (reqwest forward); hop-by-hop headers filtered.
- Port binding failures are logged and surfaced in service state, not fatal to whole hub.
- Keep gate off by default unless service configured.
