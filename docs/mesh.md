# Mesh mode (opt-in)

Mesh lets multiple event-hub instances peer and sync signed, hash-chained config manifests per namespace.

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
event-hub --port 8095 --db ./a.db --mesh-name node-a --mesh-namespace lab-a --mesh-token secret --mesh-public-url http://127.0.0.1:8095

# node B
event-hub --port 8096 --db ./b.db --mesh-name node-b --mesh-namespace lab-b --mesh-token secret --mesh-public-url http://127.0.0.1:8096 --mesh-peer http://127.0.0.1:8095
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
