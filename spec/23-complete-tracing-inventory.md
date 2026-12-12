# Complete tracing phase 2 — inventory (Task 0)

Read-only inventory for `docs/superpowers/plans/2026-12-11-complete-tracing.md`.
Sources: `/opt/stacks/anime2` (live stack), `/home/ravi/projects/anime-tracker/apps/api`
(tracker), `/opt/stacks/anime2/translator` (translator service source shipped with the
stack), `src/destinations/command.rs` (executor spawn). Measured at 2026-12-11 after the
B swap (hub `T` = 15:44:06Z).

## 1. Decisions (operator rulings)

- **Root synthesis: OFF by default.** No new trace is created for requests that arrive
  without `traceparent`; synthesis may be enabled later only with an inventory
  justification and an explicit operator GO at the rollout stage.
- **Capture allowlist (initial)** — destination IP:port, caller-agnostic:

| service | IP:port | role in capture |
|---|---|---|
| hub | 172.23.0.2:8095 | callee (events/runs/stream/ingest) |
| anime-tracker | 172.23.0.9:8481 | callee (API + events) |
| translator | 172.23.0.6:8080 | callee (/cues, ingest) |
| transmission | 172.23.0.8:9091 | callee (RPC) |
| nginx | 172.23.0.3:80 | callee (ingress vhosts) |

- **Out of scope (media/P2P or not in the allowlist):** BitTorrent peer traffic
  (51413/media), AniList external HTTPS, Sonarr 8989, Jellyfin 8096, Plex 32400,
  Seerr 5055, qBittorrent 8081, player 8080. Reason: media plane or third-party control
  not covered by the operator allowlist; revisit per service later.

## 2. East-west HTTP call sites

Caller -> callee:port -> purpose -> class -> capture now.

| caller | callee:port | purpose | class | capture |
|---|---|---|---|---|
| anime-tracker | hub:8095 | `GET /health`, `POST /activities/<slug>/<action>`, `POST /run`, SSE `GET /stream`, `POST /ingest` | control | in (hub callee) |
| anime-tracker | transmission:9091 | Transmission RPC (add/list/remove) | control | in (transmission callee) |
| anime-tracker | translator:8080 | `POST /cues` (subtitle translation request) | control/media-adjacent | in (translator callee) |
| anime-tracker | player:8080 | player API (`PLAYER_INTERNAL_URL`) | control | out (player not allowlisted) |
| anime-tracker | AniList (HTTPS external) | metadata/airing | control external | out |
| translator | hub:8095 | `POST /ingest?origem=translator` (translation status) | control | in (hub callee) |
| translator | sonarr:8989 | `GET /api/v3/series` (tvdb lookup) | control | out (sonarr not allowlisted) |
| hub executor | tracker:8481 | anime gate before `transmission-add` (`ANIME_API_URL`) | control | in (tracker callee) |
| hub executor | transmission:9091 / sonarr:8989 / jellyfin:8096 / plex:32400 | subscriber commands (add/refresh) | control | transmission in; others out |
| nginx | tracker:8481, hub:8095, hub:9381, transmission:9091, player:8080, sonarr:8989, plex:32400, seerr:5055, qbittorrent:8081 | ingress vhost proxy_pass | control | only hub/tracker/transmission/translator targets in; others out |
| player | transmission:9091, translator:8080 | playback + subtitles | control/media | in by destination (8091/8080 are allowlisted callees) |
| transmission | peers 51413 | BitTorrent media plane | media/P2P | out |
| sonarr/jellyfin/plex | (any) | callees only | control/media | out unless they become allowlisted |

## 3. Propagation points

### Tracker (Node/NestJS)

- Inbound: `apps/api/src/main.ts:24-40` (`NestFactory.create`, global pipes, `app.listen`);
  no middleware/interceptor reads or stores `traceparent` today (`grep traceparent` = 0
  hits in `apps/api/src`). Controllers receive requests directly, e.g.
  `queue/grab.controller.ts:18` (`@Post()`) and `queue/queue.controller.ts:19` (`@Get()`).
  **Task 3 needs an inbound hook** (middleware/interceptor) to keep the incoming
  `traceparent` in request context.
- Outbound call sites (all build `fetch` options without trace headers today):
  - `common/hub-activity.client.ts:32` (hub activities)
  - `common/hub-command.client.ts:47` (hub `/run`)
  - `health.controller.ts:48` (hub `/health`)
  - `queue/queue.events.ts:155` (hub events; `POST /activities/<slug>/run`)
  - `queue/queue.stream.service.ts:247` (hub SSE `/stream`)
  - `queue/transmission.rpc.ts:89` (transmission RPC)
  - `series/series.translation.ts:53` (translator `/cues`)
  - `player/player.client.ts:194` (player API)
  - `metadata/client.transport.ts:175` (AniList, out)

### Translator (Python stdlib HTTP server)

- Inbound: `app.py:500` (`class Handler(BaseHTTPRequestHandler)`),
  `app.py:597` (`do_GET`), `app.py:608` (`do_POST`). It logs the request line
  (`app.py:618-619`) but does not read `traceparent`.
- Outbound: Sonarr `app.py:165-166` (`urllib.request` with `X-Api-Key`), hub
  `app.py:233-237` (`POST /ingest?origem=...`, JSON body).
- **Task 3 needs** to read `traceparent` in the handler and forward it on the hub post
  (and Sonarr call if that leg is later allowlisted).

### nginx pass-through (measured)

`nginx/nginx.conf` proxies with `proxy_pass` and only sets `Host`, `X-Real-IP`,
`X-Forwarded-For`, `X-Forwarded-Proto`, `Upgrade`, `Connection` (`nginx.conf:29-36`,
`51-56`, ...); there is **no** header filter or `proxy_set_header` that removes
`traceparent`, so client headers pass through by default.

Measured: `gate3_span.sh` sent one GET with `traceparent` per VIP from inside each target
netns. All 4 legs returned 200 and produced `gateway.hop` with the right
`original_dst`/`gateway.backend` (log `/tmp/opencode/gw-b-f31-gate3.log`), including
`.100:80` nginx -> tracker. The app-side echo is not available today (tracker/translator
do not log headers), so code-level propagation stays as Task 3 work; the measurement
proves ingress + nginx forward + hub capture, not the header at the tracker handler.

## 4. Executor spawn (`docker run` equivalent)

- `src/destinations/command.rs:326-341` — `executor_host_config`: network mode, mounts,
  limits; **no cap_add** today.
- `src/destinations/command.rs:355-362` — `Config` body: image, `cmd`, `env`, labels;
  this is where opt-in `NET_ADMIN` + peer/capture env must be injected when capture is
  enabled (Task 2).
- `src/destinations/command.rs:171-186` — `env_do_executor`: builds the forwarded env
  list (global `--executor-env` + subscriber env).
- Executor entrypoint that will need the peer-route setup: `docker/hub-executor-ingest.py`
  (6401 B, current).

## 5. Open points carried to later tasks

- Tracker and translator do not propagate context today; capture will record the hub hop
  but the app legs stay disconnected until Task 3.
- `tracker -> player`, `tracker -> AniList`, `translator -> sonarr`, and media/P2P remain
  out of the initial allowlist by decision.
- No root synthesis: requests without `traceparent` produce no gateway capture.
