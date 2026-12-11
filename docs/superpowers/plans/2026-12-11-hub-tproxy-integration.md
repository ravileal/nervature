# Hub TPROXY Integration (Option B) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move the transparent L4 gateway from the Python sidecar (option A, live in anime2) into the Rust hub binary, so the hub itself is the TPROXY gateway emitting `gateway.hop` spans directly into its span store.

**Architecture:** New self-contained module `src/gateway.rs`: parse `GATEWAY_TARGETS` JSON (same contract/validation as the Python proxy), render nftables from an embedded template, apply `ip rule iif eth0`/local route/nft via `Command` (warn-not-die per command), run a TPROXY `TcpListener` (`IP_TRANSPARENT`, `SO_ORIGINAL_DST`) relaying raw TCP to the mapped backend, extract W3C `traceparent` from the header head only, and enqueue spans on a bounded channel drained by one worker into `SpanStore::insert_batch` (direct DB rows, no loopback HTTP). Boot wiring mirrors the existing E4 proxy task in `main.rs`; empty `--gateway-targets` = feature off, hub behavior unchanged.

**Tech Stack:** Rust (tokio, sqlx, tracing), `socket2` + `libc` for transparent-socket options, nftables/iproute2 binaries at runtime, Docker Compose isolated lanes for E2E, existing shell suites (`tests/hub_gateway*.sh`, `tests/rollback_anime2.sh`).

**Spec:** `docs/superpowers/specs/2026-12-10-hub-gateway-design.md` (option B chosen there; A was the intermediate step, live in anime2 since 2026-12-10)

## Global Constraints

- No host changes: no sysctl/iptables/nftables/gateway edits on the host; all network state inside container netns (`NET_ADMIN` only on hub + route-init sidecars).
- Routes are `/32` via hub (`172.23.0.2` in anime2), never a default route; TPROXY scoped by `ip daddr`, `ct state invalid counter drop` before `tproxy`, **never fwmark** (fwmark diverted replies and broke connections, measured).
- Span only with a valid incoming `traceparent` (32 lower-hex trace id); header accumulation capped at 64 KiB, overflow skips the span and never affects traffic.
- Relay is a raw byte copy: no header injection/removal, no payload logging, token never in log/URL — error lines mirror Python parity (`span post error=… trace_id=…`, `setup warn cmd=… error=…`).
- Unmapped `(vip, dport)` fails closed (`error=unmapped_target`); fallback to the single configured target only when `SO_ORIGINAL_DST` is unavailable AND exactly 1 target exists (legacy parity with the Python proxy).
- Bounded span queue (2048) + single worker; drops counted via existing `spanstore::note_span_dropped()`. Relay never blocks on span posting (the Python pile-up incident is the regression this prevents).
- Feature default OFF: empty `--gateway-targets` leaves hub boot/behavior byte-identical; E4 HTTP proxy (`src/proxy.rs`, `src/proxy_server.rs`) is untouched — this is a separate L4 feature.
- Rollout/rollback in anime2 only under operator authorization; plex and host hub 8097 stay out of scope for this plan's rollout task.
- Explicit-path commits only (`git add <paths>`, never `git add -A`); no push without explicit authorization.

## Review Focus

- **Client without `traceparent`**: traffic relays normally, zero spans, no error — pinned by the relay unit test and the E2E negative assert.
- **Oversized header without `\r\n\r\n`**: span skipped (`header-too-large`), connection unaffected — pinned by unit test on the head-accumulation logic.
- **Unmapped destination**: relay closes the connection and logs `unmapped_target`; no fallback when targets > 1 — pinned by unit test on the map resolver.
- **Gateway process down**: `/32`-routed VIPs blackhole until hub restart or rollback — documented in the runbook task; E2E asserts the pre-restart state honestly instead of hiding it.
- **Connection burst**: relay concurrency must return to baseline afterwards (threads/tasks), and queue overflow drops spans with counter increments, never unbounded growth — pinned by the E2E burst check mirroring the Python incident.

## File Structure

- Create: `src/gateway.rs` — config parse/validation, nft render (embedded template), network setup, TPROXY listener + relay, span worker. Single responsibility: L4 transparent gateway. Pure helpers (`parse_original_dst`, `extract_traceparent`, target resolution) are unit-testable without sockets.
- Modify: `Cargo.toml` — add `socket2 = "0.5"` and `libc = "0.2"` direct dependencies.
- Modify: `src/main.rs` — CLI flags `--gateway-targets` / `--gateway-listen-port`, boot block spawning the gateway task next to the E4 proxy block (`main.rs:772-830` pattern), shutdown via existing `encerrar_tx` channel.
- Modify: `src/lib.rs` — register `pub mod gateway;` beside `proxy`/`proxy_server`.
- Create: `tests/gateway_flags.rs` — binary flag contract (empty = off boot log line; invalid JSON = fail-fast exit naming `GATEWAY_TARGETS invalido`).
- Create: `tests/gateway_tproxy.sh` — isolated E2E lane (`gw-b-*`, subnet fallback `172.35/172.36` style) running the Rust hub image built from the repo root `Dockerfile`, 2 backends (8481/9091) behind 1 VIP, ANTES/DURANTE/DEPOIS with negatives.
- Modify: `gateway/rollback.sh` — mode auto-detection: sidecar mode (current) vs hub mode (restore flags/cap from timestamped backup, recreate hub only, per-target `--only` regenerates targets without the entry and restarts hub).
- Modify: `gateway/rollout/README.md` — B-mode runbook section (swap procedure, gates, reboot recovery via full-stack `up`, manual route-init re-run after single-service recreations).
- Modify (rollout task, production): `/opt/stacks/anime2/docker-compose.hub.yml` — remove sidecar `gateway` service, add `cap_add: NET_ADMIN` + gateway flags to `hub`; route-init services unchanged.

## Interfaces

- Consumes (existing): `SpanStore::new(pool)`, `SpanStore::insert_batch(Vec<SpanRow>)`, `SpanRow` fields (10, order of contract in `spanstore.rs`), `spanstore::note_span_dropped()`, boot/shutdown pattern of the E4 proxy block in `main.rs`.
- Produces (this plan): `gateway::GatewayConfig { targets: Vec<GatewayTarget>, listen_port: u16 }`, `GatewayConfig::parse(json: &str, listen_port: u16) -> Result<Self, String>` (error prefix `GATEWAY_TARGETS invalido: ` parity with Python F1 parser), `gateway::render_nftables(&GatewayConfig) -> String`, `gateway::parse_original_dst(&[u8]) -> Option<(Ipv4Addr, u16)>`, `gateway::extract_traceparent(head: &[u8]) -> Option<(String, String)>`, `gateway::serve(config: GatewayConfig, store: SpanStore, shutdown: watch::Receiver<bool>) -> anyhow::Result<()>` (name the exact channel type by mirroring the proxy block's `encerrar_tx` at implementation time), span rows with `service="nervature-hub-gateway"`, `name="gateway.hop"`, attributes `gateway.hub`, `gateway.vip`, `gateway.backend`, `original_dst` (byte-parity with Python `post_span`).

---

### Task 1: Gateway config parse + nft render (pure, unit-tested)

**Files:**
- Create: `src/gateway.rs` (config + render sections only)
- Modify: `src/lib.rs`, `Cargo.toml`
- Test: unit tests inside `src/gateway.rs` (`#[cfg(test)]`)

**Interfaces:**
- Produces: `GatewayTarget { vip: String, dport: u16, backend_host: String, backend_port: u16 }`, `GatewayConfig::parse`, `render_nftables`.

- [ ] **Step 1: Write failing tests**

```rust
#[test]
fn parse_rejeita_json_invalido_e_item_incompleto() {
    assert!(GatewayConfig::parse("not-json", 18081).unwrap_err().starts_with("GATEWAY_TARGETS invalido: "));
    assert!(GatewayConfig::parse(r#"{"targets":[]}"#, 18081).unwrap_err().contains("lista vazia"));
    assert!(GatewayConfig::parse(r#"[{"vip":"10.99.0.100","dport":70000,"backend_host":"172.23.0.9","backend_port":8481}]"#, 18081).is_err());
    assert!(GatewayConfig::parse(r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.9","backend_port":8481},{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.3","backend_port":80}]"#, 18081).is_err()); // par duplicado
}
#[test]
fn render_gera_tproxy_por_vip_e_dnat_por_item() {
    let cfg = GatewayConfig::parse(r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.9","backend_port":8481},{"vip":"10.99.0.100","dport":9091,"backend_host":"172.23.0.7","backend_port":9091}]"#, 18081).unwrap();
    let nft = render_nftables(&cfg);
    assert!(nft.contains("ip daddr 10.99.0.100 tcp dport 8481 counter tproxy to :18081"));
    assert!(nft.contains("dnat to 172.23.0.9:8481"));
    assert!(nft.contains("ct state invalid counter drop"));
}
```

Accept the exact Python-parity validation set (invalid JSON, empty list, incomplete item, port outside 1..=65535, duplicate `(vip, dport)` pair); list-shaped JSON only (the rollout document `{project, targets}` is NOT accepted here — same behavior as F1 parser).

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test gateway:: --quiet`
Expected: FAIL — module/function not defined.

- [ ] **Step 3: Implement parse + render**

Embedded template constant mirroring `gateway/nftables.conf` semantics (markers `@@GATEWAY_PREROUTING@@`/`@@GATEWAY_RELAY_OUTPUT@@` expansion per target: drop-invalid per VIP in prerouting, tproxy per `(vip, dport)`, one DNAT per item in relay_output chain; table `hub_gateway`, chain policy accept). Validation mirrors Python `hub-proxy.py` parse exactly, including error strings.

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test gateway:: --quiet`
Expected: PASS (all new unit tests).

- [ ] **Step 5: Commit**

```bash
git add src/gateway.rs src/lib.rs Cargo.toml
git commit -m "feat(gateway): parse GATEWAY_TARGETS and render nftables in hub"
```

### Task 2: TPROXY relay + span worker (pure helpers + async relay)

**Files:**
- Modify: `src/gateway.rs` (helpers, relay loop, worker)
- Test: unit tests in `src/gateway.rs`; socket-level relay test inside the same module using a loopback `TcpListener` pair (no Docker needed)

**Interfaces:**
- Consumes: Task 1 config/render; `SpanStore`, `SpanRow`, `note_span_dropped`.
- Produces: `serve(...)` task entry; helpers `parse_original_dst`, `extract_traceparent`, target resolution `resolve(cfg, orig: Option<(Ipv4Addr,u16)>) -> Option<GatewayTarget>` (None = fail-closed unmapped, except legacy single-target fallback when `orig` is None).

- [ ] **Step 1: Write failing tests**

```rust
#[test]
fn original_dst_desempacota_sockaddr_in() {
    // bytes of sockaddr_in for 10.99.0.101:8080 (port big-endian na rede)
    let raw = [2,0, 0x1F,0x90, 10,99,0,101, 0,0,0,0,0,0,0,0];
    assert_eq!(parse_original_dst(&raw), Some((Ipv4Addr::new(10,99,0,101), 8080)));
    assert_eq!(parse_original_dst(&raw[..8]), None);
}
#[test]
fn traceparent_extraido_do_head_sem_alterar_bytes() {
    let head = b"POST /health HTTP/1.1\r\nHost: x\r\nTraceParent: 00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01\r\n\r\n";
    assert_eq!(extract_traceparent(head), Some(("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(), "bbbbbbbbbbbbbbbb".into())));
    assert_eq!(extract_traceparent(b"GET / HTTP/1.1\r\n\r\n"), None);
}
#[test]
fn resolve_falha_fechado_em_destino_nao_mapeado() {
    let cfg = two_target_config();
    assert_eq!(resolve(&cfg, Some((Ipv4Addr::new(10,99,0,100), 7000))), None);
    assert_eq!(resolve(&cfg, None), None);
}
```

Plus one async loopback relay test: spawn `serve` on an ephemeral transparent-capable listener is NOT possible without privileges in unit tests — instead factor the per-connection relay as `relay_conn(client, backend_stream, orig, cfg, span_tx)` operating on generic `AsyncRead + AsyncWrite` halves, and test it over `tokio::io::duplex` pairs: payload SHA intact both directions, one span row enqueued with correct `original_dst`/`gateway.backend`, no span without traceparent, oversized head (>65536 without `\r\n\r\n`) skips span but forwards bytes.

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test gateway:: --quiet`
Expected: FAIL — helpers not defined.

- [ ] **Step 3: Implement helpers + relay + worker**

- `parse_original_dst`: unpack `sockaddr_in` (`family: u16le, port: u16be, addr: [u8;4]`) — mirror Python `struct.unpack("=HH4s8x")` + `inet_ntoa`/`ntohs`.
- Listener: `socket2::Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))`, `set_reuse_address`, `set_ip_transparent(true)` if available in socket2 0.5 else `libc::setsockopt(IPPROTO_IP, IP_TRANSPARENT)` on the raw fd, `bind(0.0.0.0:listen_port)`, `listen(128)`, convert to `tokio::net::TcpListener`.
- Per connection: `getsockopt(SOL_IP, SO_ORIGINAL_DST)` via `libc` on `AsRawFd`; resolve target (fail-closed `unmapped_target` log, close); `TcpStream::connect(backend)`; bidirectional copy (`tokio::io::copy_bidirectional` with a head-tapping wrapper on the client→backend direction that accumulates only until `\r\n\r\n`/64 KiB for traceparent extraction, bytes forwarded unmodified).
- Span enqueue: bounded `tokio::sync::mpsc(2048)` `try_send`; on `Full` → `note_span_dropped()` + one `span drop reason=queue_full` log line (parity). Worker: drain loop building `Vec<SpanRow>` batches (up to 64 or short flush tick), `insert_batch`, on error log `span post error={e} trace_id={id}` per row (no token anywhere — direct DB).
- `setup_network`: `Command::new("/sbin/ip") rule add iif eth0 to {vip}/32 lookup 100` and `route add local {vip}/32 dev lo table 100` per VIP, write rendered nft to `/tmp/hub-gateway-nftables.conf` and `Command::new("/usr/sbin/nft").arg("-f")`; every failure logs `setup warn cmd=<argv0> error=<kind>` and continues (Python parity — listener still binds).

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test gateway:: --quiet`
Expected: PASS (helpers + duplex relay test).

- [ ] **Step 5: Commit**

```bash
git add src/gateway.rs Cargo.toml
git commit -m "feat(gateway): TPROXY relay with bounded span worker in hub"
```

### Task 3: Boot wiring + flag contract

**Files:**
- Modify: `src/main.rs` (flags after `--proxy-config` at line ~145; spawn block after the E4 proxy block ~line 830)
- Create: `tests/gateway_flags.rs`

**Interfaces:**
- Consumes: Task 2 `serve`, `SpanStore` instance already built for the API/OTel path (reuse the same pool/store; if the store is constructed inside the OTel block, hoist/share it — do not open a second pool).
- Produces: CLI `--gateway-targets <JSON>` (default `""` = off), `--gateway-listen-port <u16>` (default `18081`).

- [ ] **Step 1: Write failing test**

```rust
// tests/gateway_flags.rs — binary-level, mirroring tests/agent_chat_binary_flags.rs patterns
#[test]
fn gateway_flags_padrao_desligado_e_json_invalido_falha_rapido() {
    // boot sem --gateway-targets: log contem "gateway TPROXY desligado"
    // boot com --gateway-targets "not-json": exit != 0 antes de abrir listener, stderr nomeia GATEWAY_TARGETS invalido
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test --test gateway_flags --quiet`
Expected: FAIL — unknown argument / missing log line.

- [ ] **Step 3: Implement wiring**

Empty targets → `info!("gateway TPROXY desligado (sem --gateway-targets)")`, no task. Non-empty → `GatewayConfig::parse(...)?` fail-fast at boot (same `?` propagation style as `ProxyConfig::carregar`), `setup_network` (warn-not-die), spawn `serve` with the existing shutdown channel, log `gateway TPROXY ouvindo listen=… vips=… targets=N tproxy=1` (READY parity substring `READY hub proxy` NOT required in Rust logs; E2E greps the Rust line).

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test --test gateway_flags --quiet && cargo test --quiet 2>&1 | tail -3`
Expected: PASS; full suite still green (609+ baseline + new tests).

- [ ] **Step 5: Commit**

```bash
git add src/main.rs tests/gateway_flags.rs
git commit -m "feat(gateway): wire --gateway-targets boot flag into hub"
```

### Task 4: Isolated E2E with the Rust hub (lane gw-b-*)

**Files:**
- Create: `tests/gateway_tproxy.sh` (bash, modeled on `tests/hub_gateway_multi.sh` structure/assertion style)
- Test: the script itself

**Interfaces:**
- Consumes: repo root `Dockerfile` image (`nervature:local` build), hub flags from Task 3, span read API (`GET /trace/<id>/spans`, `x-mesh-token` header).
- Produces: measured evidence the Rust gateway replaces the Python one functionally.

- [ ] **Step 1: Write the failing E2E**

Scenario (all inside lane `gw-b-test`/`gw-b-net`, subnet probe+fallback like existing suites, never anime2): Rust hub container (`NET_ADMIN`, `--gateway-targets` with 2 items: VIP `10.99.0.100:8481→172.30.0.4:8481`, `:9091→172.30.0.5:9091`, mesh token env, sqlite in tmpfs), 2 python targets, client with route-init sidecar (`/32 via hub`). Asserts ANTES (direct 200, no span/counter), DURANTE (relay mapped per pair, payload sha256 intact, 2 spans with `original_dst`+`gateway.backend` read back from the hub's own `/trace/<id>/spans`), negatives (unlisted dport 7000 not intercepted, no-route timeout, no-NET_ADMIN nft table absent), burst check (200 requests; hub thread count from `/proc/<pid>/status` returns to baseline ±2), cleanup trap removes containers/network.

- [ ] **Step 2: Run it to verify it fails on the sidecar-era tree**

Run: `bash tests/gateway_tproxy.sh`
Expected: FAIL on current develop before Tasks 1–3 (hub binary lacks the flag — this step is run before Task 1 in TDD order; if executing sequentially, record the RED output first).

- [ ] **Step 3: Run it to verify it passes after Tasks 1–3**

Run: `bash tests/gateway_tproxy.sh`
Expected: `RESULT PASS=<n> FAIL=0`, EXIT=0, twice consecutively.

- [ ] **Step 4: Commit**

```bash
git add tests/gateway_tproxy.sh
git commit -m "test(gateway): isolated E2E for hub TPROXY integration"
```

### Task 5: Rollback adaptation for hub mode

**Files:**
- Modify: `gateway/rollback.sh` (mode auto-detect), `gateway/rollout/README.md` (B-mode section)
- Test: extend `tests/rollback_anime2.sh` with a hub-mode phase (guarded by its own env flag following the `RUN_TARGET_ROLLBACK` pattern)

**Interfaces:**
- Consumes: timestamped backups created by rollout (compose + marker), Task 4 lane pattern.

- [ ] **Step 1: Write failing tests first**

Synthetic lane asserts: hub-mode global rollback restores backup compose+flags, hub healthy, all `/32` routes gone (targets recreated), no gateway residue in hub netns, direct health back; hub-mode `--only <alvo>` regenerates targets without the entry, restarts hub (only when set changes), other targets keep routing+spans; fail-closed on missing/unreadable backup (no `ROLLBACK_OK`).

- [ ] **Step 2: Run to verify RED**

Run: `bash tests/rollback_anime2.sh` (hub-mode env on)
Expected: FAIL — rollback.sh knows only sidecar mode.

- [ ] **Step 3: Implement mode detection + hub-mode paths**

Detect mode by marker field written by the (new) rollout (`mode: hub|sidecar`, default sidecar for old markers). Hub-mode global: restore timestamped compose backup (flags+cap_add), recreate hub only, remove route-init containers, recreate targets (routes die with netns), verify health/direct/no-residue. Hub-mode `--only`: rewrite `--gateway-targets` in the live stack compose without the target, recreate hub, remove that route-init, verify remaining targets.

- [ ] **Step 4: Run to verify GREEN (both modes, regression)**

Run: `bash tests/rollback_anime2.sh` and the F9 per-target invocation
Expected: sidecar suite still green (111-assert baseline), hub-mode phase green.

- [ ] **Step 5: Commit**

```bash
git add gateway/rollback.sh gateway/rollout/README.md tests/rollback_anime2.sh
git commit -m "feat(gateway): hub-mode rollback with per-target support"
```

### Task 6: Anime2 rollout swap A → B (operator-authorized execution step)

**Files:** (production, executed only when the operator says go)
- Backup: `/opt/stacks/anime2/docker-compose.hub.yml.bak-<ts>`, `.env` backup if touched
- Modify: `/opt/stacks/anime2/docker-compose.hub.yml` — `hub` gains `cap_add: [NET_ADMIN]` and command flags `--gateway-targets '<current JSON>' --gateway-listen-port 18081`; remove the sidecar `gateway` service block; route-init services unchanged.

- [ ] **Step 1: Dry-run + backup**

Reuse the rollout dry-run discipline from A: render plan, record hashes/modes, confirm originals untouched.

- [ ] **Step 2: Apply hub-only swap**

Recreate `hub` only (`--no-deps --force-recreate hub` by service name in the fileset). Gateway sidecar container removed after hub READY (never both owning the listener: stop sidecar first, then recreate hub).

- [ ] **Step 3: Gates (each measured, stop at first red)**

1. Hub healthy + gateway READY log line with 4 targets.
2. Per target: VIP health 200 (nginx `/`, translator `/health`, transmission `/transmission/web/`, tracker `/health`), direct health 200.
3. Span: traceparent request via each VIP → `GET /trace/<id>/spans` shows `gateway.hop` with correct `original_dst`/`gateway.backend` (4/4 legs).
4. Synthetic ingest parity: right token 202, wrong token 401.
5. Regression legs: applying each target did not break previous ones (span still appearing).
6. p99 per request vs direct (200 samples): within direct +0.5 ms rule (operator ruling from A rollout).
Any red gate → hub-mode rollback (Task 5) executed immediately, report the trigger with numbers.

- [ ] **Step 4: Report**

Channel + `status.md` (if an orchestrated run is active) or the gateway rollout README addendum: hashes, backups, per-target gate numbers, residual caveat (single-service recreations outside full-stack `up` still need route-init re-run — same as A).

- [ ] **Step 5: Commit (repo-side docs only)**

```bash
git add gateway/rollout/README.md
git commit -m "docs(gateway): record hub-mode rollout in anime2"
```

---

## Sequencing notes

- Tasks 1–3 are code-only and independently reviewable; Task 4 is the functional gate; Task 5 extends rollback before any production swap; Task 6 is execution-only-after-authorization.
- The Python sidecar (`gateway/hub-proxy.py`, sidecar services) stays in the tree as the A-mode implementation and rollback fallback until Task 6 proves B in anime2; deleting it is a separate follow-up decision, not part of this plan.
- Objective after B: evaluate retiring route-init sidecars via default-route-through-hub only if a future design proves the connected-/16 override problem solved — explicitly out of scope here.
