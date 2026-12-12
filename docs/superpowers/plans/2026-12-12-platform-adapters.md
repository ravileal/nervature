# Platform Adapters Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Extract Linux-only mechanisms (gateway TPROXY setup/listener/original-dst, docker-socket default) behind a `NetworkAdapter` trait with compile-time platform selection, plus a macOS implementation, without changing Linux behavior.

**Architecture:** New `src/platform.rs` defines `NetworkAdapter` + per-OS modules (`platform_linux`, `platform_macos`, `platform_fake` for tests) selected by `cfg(target_os)` type alias. `gateway::serve` depends only on the trait; Linux implementation is the current code moved verbatim; macOS implementation degrades the gateway to warned no-op. mDNS keeps its existing `Backend` trait (already adapter-shaped); only the Bonjour A-record gap is in scope.

**Tech Stack:** Rust (tokio, socket2, libc), existing test suites, GitHub Actions `macos-14` job in a later task.

**Spec:** `docs/superpowers/specs/2026-12-12-platform-adapters-design.md`

## Global Constraints

- No behavior change on Linux: same logs, same span attributes, same test counts (baseline measured at task start, recorded in the report).
- warn-not-die preserved: adapter setup failures log and the hub still boots (current `setup warn` parity).
- No new dependencies unless a task states one; no CDN/network fetch at build beyond crates already locked.
- Shell scripts (`gateway/route-init.sh`, executor entrypoint) are in-container Linux tooling — do NOT abstract them here.
- Explicit-path commits; no push/merge without operator ok.
- Reviewer: one pass per task (diff + targeted tests + prints where UI is touched); no full-suite duplication.

## Review Focus

- **Trait leakage**: platform types (`nft` argv shapes, raw fds) leaking into `serve`/relay code — the trait surface must stay `Ipv4Addr`/`u16`/`TcpListener` only.
- **Duplicate capture guard**: VIP-vs-capture precedence (VIP first) must survive the refactor byte-for-byte in span attributes.
- **macOS silent capture**: selecting the Mac adapter must never pretend capture works — exactly one clear warn at boot, gateway degraded.
- **Fake adapter fidelity**: tests against Fake must exercise the same resolve/relay paths as Linux, not a parallel fake logic.

---

### Task 1: Extract `NetworkAdapter` trait + Linux implementation (no behavior change)

**Files:**
- Create: `src/platform.rs` (trait + module wiring), `src/platform_linux.rs`
- Modify: `src/gateway.rs` (call adapter instead of inline socket/nft code), `src/lib.rs`
- Test: existing `gateway::` unit tests must pass unchanged

**Interfaces:**
- Produces: `platform::NetworkAdapter` (methods exactly as in spec), `platform::PlatformAdapter` type alias (cfg-selected), `gateway::serve` taking the adapter (generic or `Arc<dyn NetworkAdapter>` — implementer's pick, stated in report).

- [ ] **Step 1: Baseline**

Record `cargo test --quiet 2>&1 | grep "^test result"` totals on the current tree (expect the flake in `nrv_chat_wait` documented, everything else green).

- [ ] **Step 2: Move code**

Move `setup_network` body, listener creation (socket2/libc transparent bind), and `original_dst` getsockopt from `gateway.rs` into `platform_linux::LinuxAdapter` implementing the trait with identical commands, log lines (`setup warn cmd=…`), and error tolerance. `gateway.rs` keeps: config parse, nft render (portable string), relay loop, span worker.

- [ ] **Step 3: Verify**

Run: `cargo test --lib gateway:: --quiet && cargo test --test gateway_flags --quiet`
Expected: same pass counts as baseline gateway subset; full suite spot-check `--lib` green.

- [ ] **Step 4: Commit**

```bash
git add src/platform.rs src/platform_linux.rs src/gateway.rs src/lib.rs
git commit -m "refactor(gateway): extract NetworkAdapter trait with Linux impl"
```

### Task 2: Fake adapter + gateway tests without privileges

**Files:**
- Create: `src/platform_fake.rs`
- Modify: `src/platform.rs` (cfg alias for `test` builds)
- Test: `src/gateway.rs` unit tests switched to Fake where they needed sockets

- [ ] **Step 1: Implement Fake**

`FakeAdapter`: `setup_tproxy` records calls (no syscalls), `tproxy_listener` binds a plain loopback listener, `original_dst` returns a test-configured fixed value (interior mutability or constructor param — implementer's choice, stated in report), `default_docker_socket` returns the Linux path.

- [ ] **Step 2: Rewire tests**

Gateway unit tests that construct listeners/original-dst expectations use Fake; assertions unchanged in meaning (same spans, same resolution). Any test that only passed because of real sockopts gets an explicit Fake-based equivalent or is marked `#[ignore]` with a reason comment naming the Linux-only path.

- [ ] **Step 3: Verify**

Run: `cargo test --lib gateway:: --quiet`
Expected: green without root/NET_ADMIN (run the binary as-is; no sudo involved anywhere).

- [ ] **Step 4: Commit**

```bash
git add src/platform_fake.rs src/platform.rs src/gateway.rs
git commit -m "test(gateway): fake platform adapter for unprivileged tests"
```

### Task 3: macOS adapter (degraded gateway) + docker-socket default

**Files:**
- Create: `src/platform_macos.rs`
- Modify: `src/platform.rs` (cfg alias), `src/main.rs` (docker-socket default from adapter)

**Interfaces:** Same trait; `default_docker_socket()` feeds the `--docker-socket` flag default (flag still overridable, explicit value wins on every platform).

- [ ] **Step 1: Implement Mac adapter**

`setup_tproxy`: log one `warn` (gateway capture unavailable on macOS; hub continues), return Ok. `tproxy_listener`: plain `TcpListener` bind (no transparent opt — it would fail on Darwin; do not attempt it). `original_dst`: always `None`. `default_docker_socket`: `"/var/run/docker.sock"`.

- [ ] **Step 2: Wire the socket default**

`--docker-socket` default becomes `PlatformAdapter::default_docker_socket()` expressed as a const fn/pin at the clap definition (Linux keeps today's literal default — verify by `--help` output diff on Linux: must be unchanged).

- [ ] **Step 3: Verify**

Run: `cargo test --quiet --lib` (host is Linux; macOS module compiles only under cfg — at minimum `cargo check` with the cfg forced for the module via a test-only instantiation if the toolchain allows). Record honestly what was and was not compiled in the report.
Expected: Linux suite green; macOS module at least syntax-checked by construction (no cfg-gated dead references to Linux-only items).

- [ ] **Step 4: Commit**

```bash
git add src/platform_macos.rs src/platform.rs src/main.rs
git commit -m "feat(platform): macOS adapter with degraded gateway"
```

### Task 4: CI gate for aarch64-apple-darwin

**Files:**
- Modify: `.github/workflows/ci.local.yml` (add a `macos-14` job: `cargo test --lib` subset that is portable — exclude Docker/netns suites by test name filter documented in the job; full `cargo build --release` for `nervature`, `nrv`, `nerv-mcp` binaries)

- [ ] **Step 1: Add job**

`runs-on: macos-14`, steps: checkout, toolchain (stable, target aarch64-apple-darwin is native there), `cargo test --lib --quiet` (document any suite excluded and why), `cargo build --release` + upload-artifact of the three binaries with sha256 names. No signing/notarization in this task (separate decision; unsigned + xattr note goes in the job summary).

- [ ] **Step 2: Verify locally**

YAML parses (`python3 -c yaml.safe_load`), job graph sane (no cycles), and the same test filter passes on Linux.

- [ ] **Step 3: Commit**

```bash
git add .github/workflows/ci.local.yml
git commit -m "ci: gate portable suite and binaries on macos-14 (arm64)"
```

### Task 5: Bonjour A-record publishing (optional, only if Task 0-style check says it's needed by a consumer)

**Files:**
- Modify: `src/mdns.rs` (Bonjour A-record path behind `mdns-bonjour`)
- Test: existing mdns tests + a new fake-backend A-record assertion

- [ ] **Step 1: Decide from evidence**

Check who consumes A records from the hub's mdns announcements (SRV-only consumers are fine). If a consumer needs A, implement `DNSServiceAddRecord` FFI behind the existing feature flag, mirroring the Avahi `AddressBackend` contract (publish on announce, withdraw on shutdown, warn-not-die). If no consumer needs it, close this task as documented-not-needed with the evidence quoted.

- [ ] **Step 2: Implement or close out** accordingly; run mdns tests.

- [ ] **Step 3: Commit**

```bash
git add src/mdns.rs tests/
git commit -m "feat(mdns): publish A records via Bonjour FFI" # or docs-only close-out commit
```

---

## Sequencing notes

- Tasks 1–3 are the refactor core and land as one reviewable stack; Task 4 (CI) can land independently after Task 3; Task 5 is evidence-gated.
- Linux behavior is the invariant at every step: any log-line or span-attribute change is a stop-and-report, not a judgment call.
