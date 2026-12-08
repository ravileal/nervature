# Mesh mode (opt-in)

Mesh lets multiple nervature instances peer and sync signed, hash-chained config manifests per namespace.

## Flags

- `--mesh-name <name>`: node name (enables mesh when set)
- `--mesh-namespace <ns>`: local namespace (defaults to slugified node name)
- `--mesh-token <token>`: shared mesh token (HMAC auth/signature and mutating-endpoint auth)
- `--mesh-peer <base_url>`: peer base URL (repeatable)
- `--mesh-public-url <url>`: this node's public base URL
- `--mesh-registry <path>`: local registry file path (same-PC discovery)

Mesh is enabled only when `--mesh-name` or `--mesh-token` is provided.

## Same PC example

```bash
# node A
nervature --port 8095 --db ./a.db --mesh-name node-a --mesh-namespace lab-a --mesh-token secret --mesh-public-url http://127.0.0.1:8095

# node B
nervature --port 8096 --db ./b.db --mesh-name node-b --mesh-namespace lab-b --mesh-token secret --mesh-public-url http://127.0.0.1:8096 --mesh-peer http://127.0.0.1:8095
```

## API (when mesh enabled)

- `GET /mesh/identity` — local node identity (public fields only)
- `GET /mesh/status` — node, peers, subscriptions, sync states, heads, conflicts
- `GET /mesh/peers` — list peers
- `POST /mesh/peers` — add peer (`name`, `base_url`, optional `namespace`, `public_key`)
- `PATCH /mesh/peers/{node_id}` — update peer (`name`, `base_url`, `trust`)
- `POST /mesh/peers/hello` — peer hello/handshake
- `ANY /mesh/peers/{node_id}/proxy/{*path}` — forward control request to peer (allowlisted paths only)
- `GET /mesh/subscriptions` — list subscriptions
- `PUT /mesh/subscriptions/{namespace}` — set subscription mode (`observe`|`apply`)
- `POST /mesh/namespaces/{ns}/propose` — create/sign/store a local revision
- `GET /mesh/namespaces/{ns}/revisions` — list revisions (`since`, `limit`)
- `POST /mesh/namespaces/{ns}/revisions` — ingest a peer revision
- `GET /mesh/namespaces/{ns}/head` — current active head
- `POST /mesh/namespaces/{ns}/resolve` — resolve conflict (`revision_id`, `action=accept|reject`)
- `POST /mesh/sync` — trigger sync round
- `GET /mesh/registry/local` — read local registry entries
- `POST /mesh/registry/local` — add local registry entry (`name`, `base_url`/`url`, optional `namespace`)

## Notes

- Mutating endpoints require `X-Mesh-Token` when a token is configured.
- Proxy forwards `X-Mesh-Token` to the selected peer when configured and only allows safe path prefixes: `/topics`, `/subscribers`, `/activities`, `/pipelines`, `/runs`, `/health`, `/api/health`, `/mesh/identity`, `/mesh/status`, `/api/`.
- Manifest responses redact subscriber `secret` values and secret-like keys (`secret`, `token`, `password`, `api_key`) recursively.
- Dashboard mesh controls include an optional Mesh token input (stored in browser localStorage) sent as `X-Mesh-Token` on mutating mesh requests.

## Host groups (leader + idle members)

Opt-in mode for several nervature instances on the same host (e.g. a host instance and an `anime2` container). One elected leader stays fully active; other members idle (no claim/execute) until woken by the leader. No `--mesh-host-group` means behavior is unchanged.

### Flags

- `--mesh-host-group <id>`: enable host-group mode for this node (same id = same group).
- `--mesh-group-priority <int>`: election priority, lower wins (default `100`).
- `--mesh-group-idle-timeout-secs <u64>`: idle timeout before a woken member sleeps again (default `120`).

### Endpoints

- `GET /mesh/group` — group discovery/status (leader, epoch, members, `pending_configs`).
- `POST /mesh/group/heartbeat` — member heartbeat to the leader (token-gated when configured).
- `POST /mesh/group/wake` — wake a node for the current epoch (`reason`, `responsibility`, `request_id`, `epoch`).
- `POST /mesh/group/wake-node/{node_id}` — leader-side manual wake (dashboard).
- `POST /mesh/group/sleep-node/{node_id}` — leader-side manual sleep (refused while work is running).
- `POST /group/events/{topic}` — group ingress: leader wakes topic owners and forwards the event.
- `POST /group/pipelines/{slug}/run` — group ingress: leader wakes the single pipeline owner and forwards the run.

Mutating group endpoints require `X-Mesh-Token` when a mesh token is configured.

### Owner-first config ordering

When a mesh revision for a namespace owned by **another** group member arrives (ingest or sync pull), the receiving node stores it as `pending_owner_ack` (it is **not** applied and does **not** become the namespace head) and wakes/pushes the revision to the owner. The owner applies it through its normal local ingest. Other nodes finalize the pending copy only after confirming the owner has the revision active, then promote it through the normal local apply cycle (only if the local subscription allows apply). Namespaces with no group owner, or owned by the node itself, keep the normal flow.

While a topic owner has a pending config, group ingress (`/group/events`) accelerates wake+push and waits up to 5s for the owner ack; if it is still pending the request fails with `409 {"error":"rules_pending", ...}` (never executed under stale rules).

### Same-host example (host + anime2)

```bash
# host (leader-capable, lower priority wins)
nervature --port 8080 --mesh-name host --mesh-namespace host \
  --mesh-token secret --mesh-public-url http://127.0.0.1:8080 \
  --mesh-host-group lab --mesh-group-priority 10

# anime2 (same group, idles when not needed)
nervature --port 8081 --mesh-name anime2 --mesh-namespace anime2 \
  --mesh-token secret --mesh-public-url http://127.0.0.1:8081 \
  --mesh-peer http://127.0.0.1:8080 \
  --mesh-host-group lab --mesh-group-priority 100
```

Clients send events to the leader (`/group/events/{topic}`); the leader wakes the owning member and proxies the request. Direct calls to an idle member's ingress routes are proxied to the leader.
