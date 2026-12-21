# Platform adapters (Linux/macOS) — design

## Intent

Extract every Linux-only mechanism from the hub behind a small
platform-adapter interface, with a macOS implementation of the same
interface, selected at build time by `cfg(target_os)`. The shared core
(gateway relay logic, span emission, pipelines, chat, MCP) stays
platform-independent and calls only the adapter trait.

Precedent already in the codebase: `src/mdns.rs` models its backends
behind a `Backend` trait + `BackendKind` enum with
`#[cfg(feature = "mdns-avahi")]` / `mdns-bonjour` selection. This design
generalizes that pattern to the remaining platform touches.

## Current Linux-only touches (measured in code)

| Touch | Where | Linux mechanism |
|---|---|---|
| TPROXY listener | `src/gateway.rs` (`serve`, socket2/libc) | `IP_TRANSPARENT` setsockopt |
| Original destination | `src/gateway.rs` (`original_dst`) | `SO_ORIGINAL_DST` getsockopt, sockaddr_in unpack |
| Firewall/policy setup | `src/gateway.rs` (`setup_network`) | `ip rule`/`ip route` + `nft -f` via `Command` |
| Interface derivation | `gateway/route-init.sh`, executor entrypoint | `ip route get` parsing (shell, in-container) |
| Docker socket default | `src/main.rs` (`--docker-socket` default) | `/var/run/docker.sock` literal |
| mDNS A records | `src/mdns.rs` (`AddressBackend`) | `avahi-publish -a -R` subprocess |

Everything else (tokio, sqlx/sqlite, reqwest+rustls, tracing) is
already portable.

## The adapter interface

One trait, owned by a new `src/platform.rs`, implemented per target OS:

```rust
pub trait NetworkAdapter {
    /// Apply gateway firewall/policy state for the given targets.
    /// Linux: ip rules + local routes + nft table. macOS: no-op + warn.
    fn setup_tproxy(&self, targets: &[GatewayTarget], capture: &[CaptureRule]) -> Result<(), String>;
    /// Bind the transparent listener. Linux: IP_TRANSPARENT socket.
    /// macOS: plain listener (gateway capture unavailable; warn once).
    fn tproxy_listener(&self, port: u16) -> Result<TcpListener, String>;
    /// Original destination of an accepted transparent connection.
    /// Linux: SO_ORIGINAL_DST. macOS: None (no capture).
    fn original_dst(&self, stream: &TcpStream) -> Option<(Ipv4Addr, u16)>;
    /// Default docker socket path for this OS.
    fn default_docker_socket(&self) -> &'static str;
}
```

Selection is compile-time, mirroring the mdns feature style:

```rust
#[cfg(target_os = "linux")]
pub type PlatformAdapter = platform_linux::LinuxAdapter;
#[cfg(target_os = "macos")]
pub type PlatformAdapter = platform_macos::MacAdapter;
#[cfg(any(not(any(target_os = "linux", target_os = "macos")), test))]
pub type PlatformAdapter = platform_fake::FakeAdapter; // unit tests
```

`gateway::serve` becomes generic over the adapter (or takes
`Arc<dyn NetworkAdapter>`); relay/span logic does not change.
`setup_tproxy` failures stay warn-not-die (parity with today's
`setup warn`), so a Mac build boots the full hub with the gateway
degraded instead of failing.

## macOS adapter behavior

- **Gateway:** no TPROXY (macOS has no equivalent without root PF
  rules, which are out of scope). Listener is a plain TCP listener;
  `original_dst` returns `None`, so relay falls back exactly like the
  existing single-target/no-destination path, and the gateway logs one
  `warn` that capture is unavailable on this platform. VIP-routed
  traffic is not expected to arrive on a native Mac hub — the
  supported Mac topology for gateway capture remains hub-in-Linux-
  container (Docker Desktop VM).
- **mDNS:** keep the existing `Backend` trait; add A-record publishing
  for Bonjour via `DNSServiceAddRecord` FFI behind the same
  `mdns-bonjour` feature (SRV publishing via `dns-sd` already works
  symmetrically to Avahi). If FFI proves disproportionate, ship
  SRV-only on macOS and document it — discovery by service type still
  works.
- **Docker socket:** default `/var/run/docker.sock` (Docker Desktop
  symlink) on macOS; Colima users override with the existing flag.

## Explicit non-goals

- `gateway/route-init.sh` and executor entrypoint route injection are
  **shell scripts that run inside Linux containers** — they are not
  host-platform code and are not abstracted. The adapter interface
  covers in-binary platform touches only.
- No PF (packet filter) implementation for macOS gateway capture.
- No behavior change on Linux: extraction is refactor-only, gated by
  the existing gateway test suites staying green.

## Acceptance criteria

- `cargo test` green on Linux with the Linux adapter (no test count
  regression vs the pre-refactor baseline).
- Cross-check build for `aarch64-apple-darwin` succeeds
  (`cargo check --target aarch64-apple-darwin` in CI or locally with
  the SDK present; if the SDK is unavailable in the execution
  environment, the macOS adapter must at least compile-gate behind
  `cfg(target_os = "macos")` so it cannot rot silently — document the
  limitation in the PR/report).
- Gateway unit tests (parse/render/resolve/relay duplex) run against
  the Fake adapter without `NET_ADMIN` or root.
- Hub boots on Linux with identical logs (`gateway TPROXY ouvindo`)
  before/after the extraction.

## Task 5 evidence (Bonjour A records) — closed as not-needed, 2026-12-12

Checked who consumes the hub's mDNS announcements in code:

- **No in-code consumer resolves the announced A records.** Zero
  `avahi-resolve`/`dns-sd -B`/`getaddrinfo` of `.local` names under `src/`
  (only the rollout runbook uses `avahi-resolve` for ops validation).
  `GET /mdns/address` (`src/api.rs:619`) returns the configured book IP via
  `address_of` (`src/mdns.rs:707`); it never queries the network.
- **No in-code consumer browses the SRV announcements either.** Both SRV
  paths are publish-only (`src/mdns.rs:305` avahi `-s _http._tcp`,
  `src/mdns.rs:309` `dns-sd -R _http._tcp`). External DNS-SD clients resolve
  the SRV target through the OS mDNS responder (on macOS the host's own
  `.local` A record is provided by the system daemon), so **SRV-only
  suffices for the legacy discovery path**.
- The managed A names (`src/main.rs:333`, `announce_addresses` at
  `src/mdns.rs:640`) are consumed by external LAN clients by design. On a
  native macOS hub that path still hardcodes `avahi-publish`
  (`AddressBackend`), so it fails warn-not-die there — a pre-existing gap,
  not an FFI trigger: with no in-code A consumer and no darwin target/SDK
  in the dev environment to compile or test `DNSServiceAddRecord` FFI, the
  FFI stays unimplemented. Revisit only if a native-Mac managed-mdns
  topology becomes supported.
