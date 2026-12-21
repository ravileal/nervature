# Complete Tracing (Gateway Capture Phase 2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make one user-visible flow produce ONE trace in the hub span store — ingress (nginx) → app leg → hub event → executor task — by capturing east-west HTTP control-plane legs in the hub gateway and propagating `traceparent` through the owned apps.

**Architecture:** Keep the B gateway (TPROXY in hub) and widen capture from VIP-addressed legs to **real-IP legs**: route-init injects `/32` routes to each peer's real IP in every target netns, nft TPROXYs `daddr=<peerIP> tcp dport=<control-port>` to the hub listener, and the relay forwards identity-style (`original_dst == backend`) emitting the same `gateway.hop` span. Correlation comes from propagation: owned apps (tracker, translator) forward the incoming `traceparent` on outbound calls; nginx already passes headers through (to be measured in Task 0). Media/P2P ports are explicitly out of capture scope.

**Tech Stack:** Rust hub (`src/gateway.rs`), nftables/iproute2 in container netns, Node (tracker) + Python (translator) propagation, Docker Compose stacks, existing span store read API (`/trace/<id>/spans|wide`).

**Spec:** `docs/superpowers/specs/2026-12-10-hub-gateway-design.md` (option B); predecessor plan `docs/superpowers/plans/2026-12-11-hub-tproxy-integration.md` (Tasks 1–6, B live in anime2 since 2026-12-11)

## Approaches considered

- **A — VIP convention (rejected):** rewrite every app env URL to VIP IPs (`http://10.99.0.103:8481`). Breaks Host-based nginx vhosts, hurts readability/debugging, and every future call site must remember VIPs. Capture-by-real-IP (chosen) needs zero addressing changes.
- **B — Total capture (rejected):** default-route all media_net traffic through the hub. Puts streaming/P2P media through the hub relay (perf/SPOF) and reopens the connected-/16 override problem at full-traffic scale. Control-plane ports only (chosen) keeps media direct.
- **C — Capture-by-real-IP + propagation (chosen):** as in Architecture above.

## Global Constraints

- No host changes; `NET_ADMIN` only on hub, route-inits, and executor containers (spawn opt-in, Task 3).
- Capture scope is an explicit allowlist of TCP control ports per peer IP (initially: hub 8095, tracker 8481, translator 8080, transmission RPC 9091, nginx 80). **Never** 51413 (P2P), never media/streaming ports, never a default route.
- TPROXY rules remain `ip daddr` scoped with `ct state invalid counter drop` before `tproxy`; no fwmark.
- Span emission rules unchanged from B: only with valid traceparent by default; root synthesis when absent is a Task 0 decision recorded before any code (if adopted: synthesized trace id + attribute `gateway.synthesized_root=true`, sampled by existing `--otel-sample`).
- Propagation is additive headers only (`traceparent`); no payload/body/token logging anywhere; existing app behavior unchanged when no traceparent arrives and synthesis is off.
- Existing VIP capture (option B, live) keeps working unchanged — real-IP capture is additive config, separately flag-gated, separately rollback-able.
- Executor containers are ephemeral: route injection must happen at spawn (entrypoint), never via sidecar.
- Explicit-path commits; no push/merge/deploy without operator authorization per stage.

## Review Focus

- **App outbound call without propagation**: leg captured but unlinked (new/no trace id) — must be visible as its own root in `/wide`, never silently merged into another trace.
- **Capture port creep**: a port added to the allowlist that carries media/streaming would route bulk bytes through the hub relay — allowlist changes require the Task 0 inventory entry naming the call site.
- **Hub down blast radius grows**: captured east-west legs blackhole when hub is down (only allowlisted ports; direct/media unaffected) — runbook must state this and rollback must restore direct paths.
- **Executor spawn without NET_ADMIN**: entrypoint route injection fails → executor legs bypass capture (degraded, not broken) — must log `setup warn` and continue the task.
- **Duplicate capture**: a leg addressed to a VIP that also matches a real-IP rule must produce exactly one span — pinned by the E2E span-uniqueness assert.

## File Structure

- Create: `spec/23-complete-tracing-inventory.md` — Task 0 audit matrix (call sites, propagation points, nginx header behavior, executor spawn opts) + recorded decisions (root synthesis on/off, final capture allowlist).
- Modify: `src/gateway.rs` — capture-by-real-IP mode: new config list, nft render per `(ip, port)` identity rules, relay identity map, span attribute `gateway.capture="real_ip"` (keep `gateway.vip` for VIP mode).
- Modify: `src/main.rs` — flag `--gateway-capture` (JSON list of `{"ip","port"}`; empty = off).
- Modify: `gateway/route-init.sh` — accept `PEER_ROUTES` (`<ip>=<hub_ip>` pairs, same grammar as `ROUTES`) injected alongside own-VIP route; idempotent re-add.
- Modify: `gateway/rollout/docker-compose.hub.yml` template + `gateway/rollout/README.md` — peer-route env per route-init, capture allowlist documented.
- Modify (tracker repo): propagation middleware + outbound fetch header injection (exact files from Task 0 inventory).
- Modify (translator): outbound urllib calls propagate header (exact call sites from Task 0).
- Modify: `docker/hub-executor-ingest.py` entrypoint — best-effort peer-route injection from `GATEWAY_PEER_ROUTES` env when `NET_ADMIN` present; warn-not-die.
- Modify: hub executor spawn options (where `docker run` args are built) — opt-in `cap_add: NET_ADMIN` + route env, gated by the same capture flag.
- Create: `tests/gateway_capture.sh` — synthetic multi-hop E2E (nginx-like ingress → app A → app B → hub event → executor analogue), asserting one trace id across ≥3 spans in `/wide`.

## Interfaces

- Consumes: B gateway (`GatewayConfig`, `render_nftables`, `serve`, span worker), `SpanStore::insert_batch`, route-init grammar (`ROUTES <vip>=<hub_ip>`).
- Produces: `CaptureRule { ip: Ipv4Addr, port: u16 }`, `GatewayConfig::parse_capture(json: &str) -> Result<Vec<CaptureRule>, String>` (same `GATEWAY_TARGETS invalido:`-style error prefix, here `GATEWAY_CAPTURE invalido: `), relay identity resolution `resolve_capture(cfg, orig) -> Option<CaptureRule>` (exact `(ip, port)` match only), span attributes for captured legs: `gateway.capture="real_ip"`, `gateway.backend="<ip>:<port>"`, `original_dst="<ip>:<port>"` (no `gateway.vip` key in this mode).

---

### Task 0: Inventory + decisions (read-only)

**Files:** Create: `spec/23-complete-tracing-inventory.md`

- [ ] **Step 1: Inventory call sites**

Enumerate every east-west HTTP call in the anime2 stack (compose env URLs: `HUB_URL`, `TRANSMISSION_URL`, `SONARR_URL`, `PLAYER_INTERNAL_URL`, nginx upstreams) with caller → callee:port → purpose (control vs media), classifying each as capture-in-scope or explicitly out (media/P2P with reason).

- [ ] **Step 2: Audit propagation points**

For tracker (Node) and translator (Python): where inbound requests are handled and where outbound calls are made; confirm nginx header pass-through with one measured curl (traceparent in via VIP, echoed/observed at the app) using the B gateway logs as evidence.

- [ ] **Step 3: Record decisions**

In the inventory doc: (a) root synthesis on/off + sampling, (b) final capture allowlist table, (c) executor spawn changes needed (file:line where docker-run opts are built). No code in this task.

- [ ] **Step 4: Commit**

```bash
git add spec/23-complete-tracing-inventory.md
git commit -m "docs(gateway): inventory call sites for complete tracing"
```

### Task 1: Hub capture-by-real-IP mode

**Files:**
- Modify: `src/gateway.rs`, `src/main.rs`, `Cargo.toml` (only if a new dep is truly needed)
- Test: unit tests in `src/gateway.rs`, `tests/gateway_flags.rs` additions

**Interfaces:** Produces `CaptureRule`, `parse_capture`, identity `resolve_capture`; consumes Task 0 allowlist verbatim.

- [ ] **Step 1: Write failing tests**

```rust
#[test]
fn capture_parse_rejeita_ip_ou_porta_invalida_e_duplicado() {
    assert!(GatewayConfig::parse_capture(r#"[{"ip":"999.0.0.1","port":80}]"#, ).is_err());
    assert!(GatewayConfig::parse_capture(r#"[{"ip":"172.23.0.2","port":0}]"#).is_err());
    assert!(GatewayConfig::parse_capture(r#"[{"ip":"172.23.0.2","port":80},{"ip":"172.23.0.2","port":80}]"#).is_err());
}
#[test]
fn capture_render_tproxy_por_ip_real_sem_fwmark() {
    let cfg = cfg_with_capture();
    let nft = render_nftables(&cfg);
    assert!(nft.contains("ip daddr 172.23.0.9 tcp dport 8481 counter tproxy to :18081"));
    assert!(!nft.contains("mark"));
}
```

- [ ] **Step 2: Run to verify RED** — Run: `cargo test gateway:: --quiet` — Expected: FAIL, symbols absent.

- [ ] **Step 3: Implement**

Render additionally, per capture rule: drop-invalid for `daddr=<ip>` in prerouting is unnecessary when VIP rules already cover the table — keep exactly one drop-invalid per distinct dst IP (VIPs and capture IPs deduped), tproxy per `(ip, port)`, relay_output DNAT identity is a no-op — instead rely on the relay connecting to `original_dst` directly (map = identity, no DNAT needed for captured legs; document why in code). Relay: if `original` matches a capture rule → backend = original, span attrs `gateway.capture="real_ip"`; VIP map unchanged and checked first (duplicate-capture guard). Boot: `--gateway-capture` empty = capture off (log line parity), parse fail-fast like targets.

- [ ] **Step 4: Run to verify GREEN** — Run: `cargo test gateway:: --quiet && cargo test --test gateway_flags --quiet` — Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/gateway.rs src/main.rs tests/gateway_flags.rs Cargo.toml Cargo.lock
git commit -m "feat(gateway): capture east-west legs by real IP"
```

### Task 2: Peer routes in route-init + executor spawn injection

**Files:**
- Modify: `gateway/route-init.sh`, `gateway/rollout/docker-compose.hub.yml`, `gateway/rollout/README.md`, `docker/hub-executor-ingest.py`
- Modify: hub executor spawn site (exact file:line from Task 0 inventory)
- Test: `tests/gateway_capture.sh` route asserts (Task 4 shares the script; write route asserts here, multi-hop asserts in Task 4)

- [ ] **Step 1: Write failing tests**

Route-init unit shell test: `PEER_ROUTES="172.23.0.9=172.23.0.2 172.23.0.6=172.23.0.2"` with a stubbed `ip` on PATH → asserts two `ip route add .../32 via ...` calls and the legacy own-VIP route still added; malformed peer entry rejected (`ROUTE reject`, rc=1) before any `ip` call.

- [ ] **Step 2: Run to verify RED** — Run: `bash tests/gateway_peers.sh` (new small harness or inline in Task 4 script — implementer picks the existing-isolated-lane pattern) — Expected: FAIL, `PEER_ROUTES` ignored.

- [ ] **Step 3: Implement**

`route-init.sh`: parse `PEER_ROUTES` with the same validation as `ROUTES`, add each `/32 via hub` (tolerate `File exists` on re-run). Template: every route-init gets `PEER_ROUTES` = all allowlisted peer IPs (from Task 0) → hub. Executor entrypoint: if `GATEWAY_PEER_ROUTES` set and `ip` available, best-effort add routes, log `setup warn` on failure, never fail the task. Hub spawn: when capture enabled, add `NET_ADMIN` cap + `GATEWAY_PEER_ROUTES` env to executor containers.

- [ ] **Step 4: Run to verify GREEN** — Expected: PASS incl. malformed-input negative.

- [ ] **Step 5: Commit**

```bash
git add gateway/route-init.sh gateway/rollout/docker-compose.hub.yml gateway/rollout/README.md docker/hub-executor-ingest.py <spawn-site from Task 0>
git commit -m "feat(gateway): inject peer routes into targets and executors"
```

### Task 3: App propagation (tracker + translator)

**Files:** exact paths from Task 0 inventory (tracker middleware/outbound fetch; translator urllib call sites)

- [ ] **Step 1: Write failing tests**

Tracker: fake downstream server asserting received `traceparent` equals the inbound one on (a) hub event POST, (b) transmission RPC call. Translator: stubbed `urlopen` asserting header present on hub webhook + sonarr calls. Both: no inbound traceparent → no header injected (unless Task 0 synthesis decision says otherwise for app-originated roots).

- [ ] **Step 2: Run to verify RED** — Expected: FAIL, header absent today.

- [ ] **Step 3: Implement minimal propagation**

Tracker: store inbound traceparent in request context (framework-native mechanism named in inventory), inject into outbound fetch headers. Translator: thread the header value through the existing call helpers. No behavior change without the header.

- [ ] **Step 4: Run to verify GREEN + app suites** — Expected: new tests PASS; each app's existing suite green.

- [ ] **Step 5: Commits (one per repo)**

```bash
git add <tracker paths> && git commit -m "feat(trace): propagate traceparent on outbound calls"
git add <translator paths> && git commit -m "feat(trace): propagate traceparent on outbound calls"
```

### Task 4: Multi-hop E2E proof (synthetic, isolated lane)

**Files:** Create/extend: `tests/gateway_capture.sh`

- [ ] **Step 1: Run against pre-Task-1 binary to record RED** — Expected: multi-hop trace fragments (span_count < 3 or split trace ids).

- [ ] **Step 2: Scenario**

Lane `gw-c-*`: ingress app (nginx-like or python proxy) → app A (propagation stub modelled on Task 3) → app B (stub) → hub event ingest → executor analogue posting a child span. One inbound `traceparent` at ingress; assert `/trace/<id>/wide`: `span_count >= 3`, phases populated, single trace id, each span's parent chain consistent, exactly one `gateway.hop` per captured leg, media-port negative (51413-style listener receives direct connection, zero spans).

- [ ] **Step 3: Run GREEN twice** — Expected: `RESULT PASS=<n> FAIL=0` EXIT=0 ×2, lane removed.

- [ ] **Step 4: Commit**

```bash
git add tests/gateway_capture.sh
git commit -m "test(gateway): prove multi-hop trace completeness in isolation"
```

### Task 5: Anime2 rollout (staged, operator-authorized per stage)

**Files (production):** `/opt/stacks/anime2/docker-compose.hub.yml` (capture flag + peer env), tracker/translator image rebuilds per their repos' release process.

- [ ] **Step 1: Stage 1 — capture on, propagation off**

Enable `--gateway-capture` + peer routes in anime2; measure: captured legs appear as fragments (expected), direct health unchanged, no latency regression on control ports (p99 rule), hub CPU under real stack load recorded. Rollback: flag off + route-init re-run.

- [ ] **Step 2: Stage 2 — propagation on (tracker, then translator)**

Deploy rebuilt apps one at a time; after each, the multi-hop proof on the real stack: ingress traceparent → `/wide` shows the joined chain; abort on drift (StartedAt changed by external actor mid-stage).

- [ ] **Step 3: Stage 3 — executor legs**

Enable spawn cap/env; one real hub task with propagated traceparent shows executor span in the same wide view.

- [ ] **Step 4: Report + runbook**

Per-stage numbers in channel/`status.md`; README B-mode section gains the capture allowlist, blast-radius note (hub down = captured legs down), and the single-service-recreate caveat (re-run route-init).

---

## Sequencing notes

- Task 0 gates everything (allowlist + synthesis decisions are operator-visible in the inventory doc).
- Tasks 1–2 are hub-side and testable without touching apps; Task 3 is per-app independent; Task 4 proves the composition in isolation before any production stage.
- The B gateway (VIP mode) remains the fallback at every stage: capture is additive config, rollback per stage is flag-off + route removal.


## Task 1b (decisão ii do operador) — hub self-span no `/ingest`

A captura TPROXY não captura o próprio hub; a leg `app -> hub` ficaria invisível
sob a opção (a). A decisão (ii) adiciona um span do hub, sem loopback HTTP:

- `src/hub_trace.rs`: `parse_traceparent_header` valida W3C (`00`, trace 32 hex
  minúsculo, parent 16 hex minúsculo, flags 2 hex); inválido/ausente = sem span e
  sem erro. `record` enfileira em fila limitada (2048) com worker e drop contado
  (`note_span_dropped`), best-effort.
- Span: `name=hub.ingest`, `service=nervature-hub`, `parent_span_id` do header,
  atributos `original_dst=172.23.0.2:8095`, `http.method`, `http.route` e
  `http.status_code`. Inserção direta no `SpanStore`.
- O handler `/ingest` chama `record` ao final, com o status real; a resposta nunca
  depende do span (fail-open).
- Teste `tests/hub_ingest_span.rs`: POST com `traceparent` grava exatamente 1 span
  `hub.ingest` com a leg `.2:8095`; sem header ou inválido grava 0; status 202 e
  corpo inalterados. Suíte completa verde.


## Task 1c (opção a do operador) — span do hub nos POSTs de trabalho

O `/health` do tracker não serve de prova: poll frequente não vira span. A leg
`app -> hub` dos POSTs de trabalho ganha span, com o mesmo contrato do `/ingest`:

- `hub_span_layer` em `src/api.rs`: só `POST`; `traceparent` W3C válido vira
  `hub.ingest` (`service=nervature-hub`, `original_dst=172.23.0.2:8095`,
  `http.method`, `http.route`, `http.status_code` reais). GETs, inclusive
  `/health` e listagens, não geram span. Fail-open.
- Rotas: `POST /run` e o router de `/activities` (`create`, `run`, `pause`,
  `resume`). Nós que fazem proxy para o líder não gravam, para não duplicar.
- Fila limitada (2048) e drop contado como no T2; cada mensagem carrega o
  `SpanStore` de origem, o que isola bancos diferentes em testes paralelos.
- Teste em `tests/hub_ingest_span.rs`: `/run` 503 grava 1 span `/run`; create 201
  e `run/pause/resume` 404 gravam 1 span com a rota e o status reais; `GET
  /health` e `GET /activities` com header não gravam; header inválido não grava;
  respostas inalteradas. Suíte completa verde.
