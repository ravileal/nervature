# Ephemeral Services (event-hub) — Design

## Intent
Allow event-hub to manage ephemeral docker services that sleep when unused and wake on access, independent of Sablier.

## Access signals (both)
- **A (HTTP):** user HTTP request arrives at an event-hub gate port for the service. The gate records access, wakes the container if needed, proxies the request to `target_url`, and returns the response.
- **B (hub usage):** hub activity in the service namespace (ingest, activity/pipeline triggers, config apply) records access and resets the idle timer; if idle it wakes the container.

## Idle action
- Stop the target docker container(s) (`docker stop`). Wake = `docker start` + readiness probe (`GET target_url`/health) until `wake_timeout_ms`.

## Config (`ephemeral_services` in routes config / repo-config)
```json
{
  "ephemeral_services": [
    {
      "name": "couple-finance",
      "namespace": "couple-finance",
      "containers": ["couple-finance-api-core-1"],
      "target_url": "http://127.0.0.1:3000",
      "gate_port": 9301,
      "idle_after_seconds": 900,
      "wake_timeout_ms": 60000
    }
  ]
}
```
- `name` slug (`[a-z0-9][a-z0-9-]{0,63}`), unique.
- `containers`: one or more docker container names/ids to stop/start together.
- `gate_port`: dedicated listen port per service (no path/host rewriting).
- `idle_after_seconds` >= 30, `wake_timeout_ms` >= 1000.

## Runtime
- DB table `ephemeral_services` stores config + state (`running|starting|idle|stopping|error`), `last_access_at`, timestamps, last_error.
- Reconciled on config load/apply (add/update; removed services are marked disabled/stopped-managing, not deleted destructively).
- **Gate (A):** axum server per service on `gate_port`; on request -> touch access, ensure running (start + probe), proxy request/response.
- **Hub touch (B):** shared `touch_namespace_access(namespace)` called from ingest/activity-run/config-apply paths; wakes idle services in that namespace.
- **Reaper:** background loop (every 15s) stops services whose `last_access_at` is older than `idle_after_seconds` and that are not in-flight.

## API
- `GET /ephemeral/services` — list status.
- `POST /ephemeral/services/{name}/wake` — manual wake.
- `POST /ephemeral/services/{name}/sleep` — manual stop.

## Safety/limits
- No Sablier dependency.
- Docker errors surface in status/last_error; reaper retries next tick.
- Gate returns 503 with clear error when wake fails/times out.
- In-flight wake is deduped (single start in progress).

## Out of scope (MVP)
- Auto-create containers / compose up.
- Host-based routing / TLS termination.
- Usage metering beyond last_access_at.
