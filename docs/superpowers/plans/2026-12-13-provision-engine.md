# Provision Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the interactive twin shell provisioners with a typed Rust engine in the hub that interprets a declarative media-stack manifest and provisions a run-isolated stack with zero manual naming, ports, or destination input.

**Architecture:** The hub parses and validates a media-stack `provision.yaml` (strict `serde_yaml` structs), resolves the two mandatory plus one optional inputs into a pure plan, prepares a per-run writable workspace from the immutable SHA-keyed clone, and executes a closed catalog of builtin actions. Compose operations run through a typed sibling docker-cli container created via the existing `bollard` dependency; no free shell is ever read from YAML. The current shell provisioners stay as fallback until the AniDeck profile reaches parity in a real zero-config run.

**Tech Stack:** Rust, `serde_yaml` 0.9 (already a dependency), `bollard` 0.19 (already a dependency), `tokio`, Docker Engine API over the unix socket, sibling `docker:27-cli` container for `docker compose` argv.

**Spec:** `docs/superpowers/specs/2026-12-13-provision-engine-design.md`

## Global Constraints

- YAML contains declarations only: no shell strings, no arbitrary commands, no secret values. Unknown fields, unknown actions, and out-of-catalog steps must fail validation before any side effect.
- User-facing inputs are exactly: `MEDIA_DIR` (required, default `$cwd`), product (required, default `anideck`, values `anideck|plex|jellyfin`, never `headless`), `LAN_DOMAIN` (optional, empty disables), and `plex_claim` only when product is `plex`. Ports, project name, and stack destination are never user inputs.
- The stack name is always the resolved `project_name`: `media-stack-<run_id>` for isolated runs; the production environment may supply its own value. No logic compares against a literal stack name.
- Single owner per decision: project naming, port allocation, typed paths, and destination policy live in canonical engine functions; CLI, YAML, and actions only consume them.
- State behavior is tested before/during/after per transition with positive and negative assertions, including forbidden transitions rejected explicitly.
- Secrets come only from hub environment or a prompted secret input; they are redacted in plans, events, summaries, and argv. Never commit a secret value.
- Do not remove images `hub-executor:trace-95538a3` or `hub-executor:local`; do not touch `/opt/stacks/anime2` outside an explicitly selected production environment.
- Executors commit with explicit paths only (never `git add -A`), run `cargo clean` in their worktree at the end, and never push, merge, publish, or deploy. Rollout is the manager's gated step after review.

## Review Focus

- Old explicit port inputs must be gone from the schema: a plan built from a legacy manifest with fixed ports must show engine-allocated distinct free ports — pinned by the Task 5 manifest test plus Task 3 allocator tests.
- Same-SHA rerun after a failure must not see the previous run's `.env`, failure summary, network, or containers — pinned by Task 2 workspace tests asserting absence after preparation.
- A local plan must refuse a production destination, and a production plan must require its named environment — pinned by Task 2 policy tests (forbidden transition).
- Sibling compose containers must receive only translated host paths, never a container path as a bind source — pinned by Task 3 fake-bollard capture assertions.
- A secret must not appear in the resolved plan snapshot, progress events, or failure summary — pinned by Task 1 redaction tests and Task 4 summary tests.

---

### Task 1: `ProvisionSpec` parser, validation, and input resolution

**Files:**
- Create: `src/provision_spec.rs`
- Modify: `src/lib.rs` (module declaration only)
- Test: `tests/provision_spec.rs`

**Interfaces:**
- Consumes: `serde_yaml::from_str`, existing `#[serde(deny_unknown_fields)]` pattern from `src/repo_config.rs`.
- Produces:
  - `pub enum Product { Anideck, Plex, Jellyfin }` with `#[serde(rename_all = "snake_case")]`, `Default` = `Anideck`.
  - `pub struct ProvisionSpec { schema: String, inputs: SpecInputs, profiles: BTreeMap<Product, Profile>, execution: ExecutionPolicy, environments: BTreeMap<String, EnvironmentSpec>, stages: Vec<StageDecl> }` deriving `Deserialize` with `#[serde(deny_unknown_fields)]` on every nested struct.
  - `ProvisionSpec::parse(text: &str) -> anyhow::Result<Self>` and `ProvisionSpec::validate(&self) -> anyhow::Result<()>`.
  - `pub struct ResolvedInputs { media_dir: PathBuf, product: Product, lan_domain: Option<String>, plex_claim: Option<SecretValue> }`; `SecretValue`'s `Debug` prints only `[redacted]`.
  - `resolve_inputs(spec: &ProvisionSpec, provided: &BTreeMap<String, String>, cwd: &Path) -> anyhow::Result<ResolvedInputs>`: `MEDIA_DIR` defaults to `cwd`; product defaults to `anideck`; empty `LAN_DOMAIN` becomes `None`; `plex_claim` is required only when product is `plex` and must be absent from any serialized plan.

- [ ] **Step 1: write failing tests**

In `tests/provision_spec.rs`, cover: valid minimal YAML parses; unknown top-level field and unknown action name fail; `headless` as product value fails; missing `plex_claim` fails only for `plex`; empty `LAN_DOMAIN` resolves to `None`; resolved plan snapshot never contains the secret substring.

- [ ] **Step 2: run tests and confirm RED**

Run: `/home/ravi/.cargo/bin/cargo test --test provision_spec`
Expected: FAIL to compile — module and types do not exist.

- [ ] **Step 3: implement `src/provision_spec.rs`**

Add the exact types and functions above. Keep validation semantic (profile exists for chosen product, action in catalog, timeouts positive, environment names unique). No filesystem, network, or process execution in this module.

- [ ] **Step 4: run tests and confirm GREEN**

Run: `/home/ravi/.cargo/bin/cargo test --test provision_spec`
Expected: PASS, all cases.

- [ ] **Step 5: commit**

`git add src/provision_spec.rs src/lib.rs tests/provision_spec.rs`
Message: `feat(provision): parse and validate the declarative ProvisionSpec`.

### Task 2: per-run workspace isolation and typed paths

**Files:**
- Create: `src/run_workspace.rs`
- Modify: `src/executor_bootstrap.rs` (add copy-out API; existing cache behavior unchanged)
- Test: `tests/run_workspace.rs`

**Interfaces:**
- Consumes: immutable SHA-keyed bootstrap clone from `ensure_executor_scripts`.
- Produces:
  - `pub fn local_project_name(run_id: i64) -> String` returning `format!("media-stack-{run_id}")`.
  - `pub fn project_name_for(env: Option<&EnvironmentSpec>, run_id: i64) -> String`: environment value when set, else `local_project_name`.
  - `pub struct RunWorkspace { pub host_root: PathBuf, pub container_root: PathBuf, pub project_name: String }`.
  - `RunWorkspace::prepare(source_root: &Path, base_dir: &Path, run_id: i64, project_name: &str) -> anyhow::Result<Self>`: copies the source tree to `base_dir/runs/<project_name>` (empty destination required; existing non-empty destination is an error), sets `container_root` to `/work`, and never writes into `source_root`.
  - `pub enum PathKind { Host, Container, RunRoot }` and `translate_for_bind(p: &Path, ws: &RunWorkspace) -> anyhow::Result<PathBuf>` which rejects container-only paths.
  - `assert_destination_allowed(target: &Path, environment: Option<&str>) -> anyhow::Result<()>`: production path `/opt/stacks/anime2` is allowed only when the selected environment supplies its `stack_dir`; local runs always target the run root.

- [ ] **Step 1: write failing tests**

Cover: same-SHA second workspace contains no `.env`/failure file from the first (negative assertion); `project_name_for(None, 7) == "media-stack-7"`; environment value wins when set; `translate_for_bind` rejects `/work/executor/scripts` as a host bind source; local destination policy rejects the production path and production environment accepts only its own `stack_dir`.

- [ ] **Step 2: run tests and confirm RED**

Run: `/home/ravi/.cargo/bin/cargo test --test run_workspace`
Expected: FAIL to compile.

- [ ] **Step 3: implement workspace preparation and policy**

Copy with `std::fs` recursive copy (no shell), create `runs/<project_name>`, and write nothing outside it. Keep `ensure_executor_scripts` cache semantics untouched except exposing `source_root` reuse.

- [ ] **Step 4: run tests and confirm GREEN**

Run: `/home/ravi/.cargo/bin/cargo test --test run_workspace`
Expected: PASS.

- [ ] **Step 5: commit**

`git add src/run_workspace.rs src/executor_bootstrap.rs tests/run_workspace.rs src/lib.rs`
Message: `feat(provision): isolate each run in its own writable workspace`.

### Task 3: Docker adapter — port allocation and compose lifecycle

**Files:**
- Create: `src/docker_adapter.rs`
- Test: `tests/docker_adapter.rs` (pure allocation + fake transport)

**Interfaces:**
- Consumes: `bollard` 0.19 already in `Cargo.toml`; sibling image `docker:27-cli` (the image the restart helper already uses).
- Produces:
  - `pub struct PortAllocator { taken: BTreeSet<u16> }` with `allocate(&mut self, preferred: u16) -> anyhow::Result<u16>`: returns `preferred` when free and not taken, else the next higher free port `< 65535`, erroring when exhausted; allocated ports are inserted into `taken` so http/alt are always distinct.
  - `pub fn host_port_free(port: u16) -> bool` via `TcpListener::bind(("0.0.0.0", port))` probe.
  - `pub trait ComposeTransport: Send + Sync { fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput>; }` where `ComposeRequest { workspace_host: PathBuf, project_name: String, files: Vec<PathBuf>, args: Vec<String>, env: BTreeMap<String,String> }` — argv only, never a shell string.
  - `DockerComposeTransport` implementing the trait by creating a sibling container through bollard: bind `workspace_host:/work`, mount `/var/run/docker.sock`, working dir `/work`, command `docker compose -p <project> -f … <args>`; only host-translated binds are accepted (Task 2 `translate_for_bind`).

- [ ] **Step 1: write failing tests**

Allocator: preferred free → preferred; preferred taken → next free; two allocations never equal; exhaustion errors. Transport: with a fake recording transport behind the trait, assert the sibling spec binds only the workspace host path and contains no `/work` bind source and no shell.

- [ ] **Step 2: run tests and confirm RED**

Run: `/home/ravi/.cargo/bin/cargo test --test docker_adapter`
Expected: FAIL to compile.

- [ ] **Step 3: implement allocator and transport**

Probe with `TcpListener`, allocate distinct ports, build the sibling spec with bollard types. No `Command::new("sh")` anywhere in this module.

- [ ] **Step 4: run tests and confirm GREEN**

Run: `/home/ravi/.cargo/bin/cargo test --test docker_adapter`
Expected: PASS.

- [ ] **Step 5: commit**

`git add src/docker_adapter.rs tests/docker_adapter.rs src/lib.rs`
Message: `feat(provision): allocate ports and drive compose through a typed adapter`.

### Task 4: builtin action dispatch, progress, and failure summary

**Files:**
- Create: `src/provision_engine.rs`
- Modify: `src/pipelines.rs`, `src/destinations/command.rs` (dispatch seam only)
- Test: `tests/provision_engine.rs`

**Interfaces:**
- Consumes: Tasks 1–3 types.
- Produces:
  - `pub enum BuiltinAction { ProvisionStack, SyncStack, VerifyStack }` parsed from stage `action` names; unknown names already rejected by Task 1 validation.
  - `pub struct FailureSummary { run_id: i64, section: String, action: String, project_name: String, http_port: u16, alt_port: u16, tail: String }` serialized to `<run_root>/.provision-failure.json`; `tail` is the last 40 lines of stage output, redacted.
  - `execute_builtin(action: BuiltinAction, ctx: &BuiltinCtx) -> anyhow::Result<ActionOutcome>` emitting `PROGRESS n/total label` lines through the existing live-output sink, one section per spec stage.
  - Dispatch: in `destinations/command.rs`, when a stage declares a builtin `action`, call `execute_builtin` instead of spawning the external command; otherwise keep current behavior byte-for-byte.

- [ ] **Step 1: write failing tests**

With fake transport/workspace: `ProvisionStack` emits ordered `PROGRESS 1/N … N/N` and writes a summary file on injected failure containing section/action/project/ports and a redacted tail; unknown action at dispatch errors before any transport call; a non-builtin stage still takes the legacy path.

- [ ] **Step 2: run tests and confirm RED**

Run: `/home/ravi/.cargo/bin/cargo test --test provision_engine`
Expected: FAIL (no module/dispatch).

- [ ] **Step 3: implement engine skeleton and dispatch seam**

Engine skeleton runs section scaffolding (preflight → plan → act → verify hooks) with the three actions as typed stubs calling Tasks 2–3; real AniDeck semantics arrive in Task 6. Wire dispatch behind the stage `action` field with legacy fallback untouched.

- [ ] **Step 4: run tests and confirm GREEN**

Run: `/home/ravi/.cargo/bin/cargo test --test provision_engine && /home/ravi/.cargo/bin/cargo test --lib pipelines`
Expected: PASS, legacy pipeline tests unchanged.

- [ ] **Step 5: commit**

`git add src/provision_engine.rs src/pipelines.rs src/destinations/command.rs tests/provision_engine.rs src/lib.rs`
Message: `feat(provision): dispatch builtin actions with progress and failure summaries`.

### Task 5: media-stack manifest — `provision.yaml` and slim `nerv.json`

**Files:**
- Create (media-stack): `provision.yaml`
- Modify (media-stack): `nerv.json`
- Test (media-stack): `scripts/tests/provision-yaml.test.sh`

**Interfaces:**
- Consumes: `ProvisionSpec` schema from Task 1 and builtin action names from Task 4.
- Produces: `provision.yaml` declaring exactly the design example — inputs `media_dir` (default `$cwd`), `product` (`anideck|plex|jellyfin`, default `anideck`), `lan_domain` (optional), `plex_claim` secret-only; profiles; execution policy (per-run isolation, `project_name: media-stack-{run_id}`, port preferences 80/32560 with next-free fallback, teardown); environments (`local`, `anime2` with its production `project_name` value and stack dir); stages `provision`/`sync-stack`/`verify` as builtin actions with timeouts.
- `nerv.json` keeps only pipeline identity, `executor_source`, the three inputs, and stage declarations referencing builtin actions; `NGINX_HTTP_PORT`, `NGINX_ALT_PORT`, `NAME_PREFIX`, `COMPOSE_PROJECT_NAME`, and `STACK_DIR` are removed as user inputs.

- [ ] **Step 1: write failing contract test**

`scripts/tests/provision-yaml.test.sh` loads `provision.yaml` with `python3 -c` + `yaml.safe_load`, asserts the input set is exactly the four above, product options exclude `headless`, no secret value is present, the five removed inputs are absent from `nerv.json`, and every stage action is in the Task 4 catalog.

- [ ] **Step 2: run test and confirm RED**

Run: `bash scripts/tests/provision-yaml.test.sh`
Expected: FAIL — `provision.yaml` missing / legacy inputs still present.

- [ ] **Step 3: write `provision.yaml` and slim `nerv.json`**

Author both files exactly as specced. Production environment entries carry values only (`project_name`, stack dir); no logic literals move into the manifest.

- [ ] **Step 4: run test and confirm GREEN**

Run: `bash scripts/tests/provision-yaml.test.sh && python3 -m json.tool nerv.json >/dev/null`
Expected: PASS.

- [ ] **Step 5: commit (media-stack worktree)**

`git add provision.yaml nerv.json scripts/tests/provision-yaml.test.sh`
Message: `feat(setup): declare the zero-config provision manifest`.

### Task 6: AniDeck MVP builtin semantics

**Files:**
- Modify (nervature): `src/provision_engine.rs`, `src/provision.rs` (reuse existing render `Summary`)
- Modify (media-stack): templates/fileset only where the builtin needs typed inputs (no new shell logic)
- Test: `tests/provision_engine.rs` (extend), media-stack contract suite for the AniDeck profile

**Interfaces:**
- Consumes: Tasks 1–5.
- Produces: `ProvisionStack` for profile `anideck` only — nested AniDeck checkout from the run workspace cache, structured `.env` generation (no heredoc; optional values omitted or defaulted, never unbound), VPN default `warp` when no `.conf` is provided, transmission whitelist derived without assuming optional binaries, compose fileset for the profile, chosen ports written to the run `.env`; `SyncStack` writes only inside the run root for `local`; `VerifyStack` reads ports/project from the generated `.env` and checks health endpoints. `plex`/`jellyfin` profiles validate and plan but refuse execution with a named “profile not yet migrated” error until their own follow-up tasks.

- [ ] **Step 1: write failing tests**

Fake-transport tests per transition: before (no `.env` in fresh workspace, no containers), during (`PROGRESS` sections emitted while transport is pending, `.env` present with allocated ports), after (health verified, summary absent on success); negative: missing optional registry vars do not fail env generation; `plex` execution is refused explicitly; local sync cannot target the production path.

- [ ] **Step 2: run tests and confirm RED**

Run: `/home/ravi/.cargo/bin/cargo test --test provision_engine`
Expected: FAIL — AniDeck semantics are stubs.

- [ ] **Step 3: implement AniDeck builtin semantics**

Port behavior from the shell provisioner section by section using typed adapters (workspace, allocator, transport, structured env writer in `provision_engine.rs`). Keep every removed shell behavior either ported or behind an explicit named error; do not silently drop a section.

- [ ] **Step 4: run tests and confirm GREEN**

Run: `/home/ravi/.cargo/bin/cargo test --test provision_engine && /home/ravi/.cargo/bin/cargo test --test provision_spec --test run_workspace --test docker_adapter`
Expected: PASS.

- [ ] **Step 5: commit both repos (separate commits, explicit paths)**

nervature: `git add src/provision_engine.rs src/provision.rs tests/provision_engine.rs` — `feat(provision): run the AniDeck profile zero-config in the engine`.
media-stack: `git add <touched template paths>` — `feat(setup): typed inputs for the engine AniDeck profile`.

### Task 7: parity gates, rollout, and shell retirement plan

**Files:**
- Modify: `TODO.md` (both repos), docs under `docs/superpowers/` (both repos)
- Test: mapping table in each repo's plan/report artifacts

**Interfaces:**
- Consumes: Tasks 1–6 outputs and the existing 44 shell suites (`executor/tests/*.test.sh`, `scripts/tests/*.test.sh`).
- Produces: a parity table mapping every provision-related shell suite to its Rust replacement or explicit keep-shell rationale; a gated rollout checklist (publish nervature image through the `event-hub` pipeline, update hub bootstrap ref, flip `local` environment to builtin dispatch, real zero-config run, teardown, read-only production-environment check); a follow-up task list for `plex` and `jellyfin` profiles and for deleting the twin shell provisioners only after parity.

- [ ] **Step 1: write the parity table and rollout checklist as failing placeholders**

In each report artifact, list the 15 provision/sync/verify shell suites with target test names; the table itself is the deliverable checked by the reviewer.

- [ ] **Step 2: run the full focused suites**

Run: nervature `/home/ravi/.cargo/bin/cargo test --test provision_spec --test run_workspace --test docker_adapter --test provision_engine`; media-stack `bash scripts/tests/provision-yaml.test.sh` plus the still-green shell suites for non-migrated profiles.
Expected: PASS with counts recorded in the report.

- [ ] **Step 3: execute one real zero-config AniDeck run on the local hub**

Trigger the setup pipeline with only base inputs, capture before/during/after (allocated project/ports, `PROGRESS` sections, health), run teardown, and verify the production environment hash snapshot is unchanged. Record run id and digest in the report. This step is manager-gated; executors stop before it.

- [ ] **Step 4: publish and flip behind the environment flag**

Publish the hub image through the gated `event-hub` pipeline, point the local environment at builtin dispatch, keep shell fallback one release, then retire per the parity table in follow-up tasks.

- [ ] **Step 5: commit docs and TODO updates (explicit paths, no deploy by executor)**

nervature: `git add TODO.md docs/superpowers/plans/2026-12-13-provision-engine.md` — `docs(provision): record parity gates and rollout checklist`.
media-stack: `git add TODO.md` — `docs(setup): record provision engine parity and rollout`.
