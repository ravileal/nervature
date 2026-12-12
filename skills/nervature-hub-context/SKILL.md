---
name: nervature-hub-context
description: Operational context of the Nervature Hub orchestration channel — the manager, executor, operator and watcher roles, nrv chat announce/send/wait with a cursor, and token handling via variable — plus how the hub's pipelines, deploys, traces, config sync and gated docker actions work. Use when coordinating agents on a hub run channel or operating the hub through the nerv-mcp tools.
---

# nervature-hub-context

Factual operating context for agent runs coordinated over the Nervature Hub
chat channel. This skill carries no secret: the token is always supplied by
the operator's environment/variable and is never written here.

## Roles on a run channel

One channel per run; every participant identity is `<role>-<run>`:

- `manager-<run>` — divides the work, dispatches one agreed front
  ("frente") per executor, receives each executor's contract/result, and
  dispatches a separate read-only reviewer per front. The manager does not
  decide alone: every front is a proposal.
- `executor-<run>` — receives exactly one front from the manager,
  implements only that front, and returns the contract: branch/worktree,
  files touched, verification commands run, measured results. An executor
  writes only to the manager, never directly to the operator or a peer.
- `operator-<run>` — the human owner of the objective. The operator reads
  the channel, gives the goal and the final ok; no push and no merge into
  the default branch happens without the operator's final ok.
- `watcher-<run>` — reminds everyone, on the channel, to record important
  updates in the run `status.md` and to announce them on the channel.

Presence is announced on the channel as `[presenca] <name> conectado` /
`[presenca] <name> saindo`.

## Communication: only `nrv chat`

The three subcommands are `announce`, `send` and `wait`. Nothing else is
invented, and no other channel (shared files, stdout, external tools)
replaces them between agents.

```bash
TOK=$(cat <operator-provisioned-token-file>)
nrv chat announce <run> --name executor-<run> --token "$TOK" --base-url http://127.0.0.1:8097
```

- The first `announce` creates the channel; never try to list channels.
  Keep the id returned by `announce` as the initial cursor.
- `nrv chat wait` is a one-shot call that ends by itself — never open a
  background listener and never leave a persistent listener process:

  ```bash
  nrv chat wait --name executor-<run> --since <largest-processed-id> <run> \
    --timeout 600 --allow-empty --token "$TOK" --base-url http://127.0.0.1:8097
  ```

  Dedupe by `(channel, id)`, discard the echo of your own messages, and
  advance the cursor to the largest processed id — including echoes.
  A front arrives addressed by name in the text:
  `para executor-<run>: ...`.
- `nrv chat send` writes with the recipient named in the text:

  ```bash
  nrv chat send <run> --name executor-<run> --token "$TOK" \
    --text "para manager-<run>: <contract and measured result>" \
    --base-url http://127.0.0.1:8097
  ```

- An executor reads the operator's messages but does not reply to them
  directly; reports go to the manager, whose synthesis reaches the operator.

## Token handling

- Always `--token "$TOK"`: the value comes from the environment/file the
  operator provisioned, loaded into the variable at call time.
- The token value is never in a URL, never in a log, never in a state file
  and never in a checked-in skill, resource or test — the variable
  reference in the command line is the whole surface.

## Shared run state

- Progress is recorded in the run `status.md` with date/time, each agent
  documenting only its own section (never overwriting a peer's section),
  and relevant updates are announced on the channel.
- Bans that apply to every role: no editing another agent's files, no
  touching other projects' profiles/listeners, no killing processes that
  do not belong to this run, no invented `nrv` subcommands, no push and
  no merge into the default branch (`develop` in this repo) without the
  operator's final ok.

## Two different hub surfaces

The chat above talks to the `nrv` hub (port 8097 in the local run setup).
That is not the HTTP API the nerv-mcp server queries (`NERV_MCP_HUB_URL`,
default `http://127.0.0.1:8095` in P1) — do not mix the ports or the auth
surfaces when wiring skills served over MCP.

## Pipelines and deploys

- Read first, always: `pipelines.list` / `pipelines.get` (hub
  `GET /pipelines`, `GET /pipelines/{slug}`, runs at
  `GET /pipelines/{slug}/runs`, one run at `GET /pipeline-runs/{id}`).
- A pipeline run flows trigger → stages (checkout, gates, build per the
  pipeline config) → approval gate → deployable → deploy command applying
  the stack compose. Gated runs can sit awaiting
  `pipeline.approve` / `pipeline.reject`
  (`POST /pipeline-runs/{id}/approve|reject`).
- Write actions are gated tools (see Safety): `pipeline.trigger` and
  `pipeline.deploy` both post to `POST /pipelines/{slug}/run` — deploys
  are pipelines in this hub; there is no separate deploy endpoint.

## Configuration and scripts

- A repo declares its own namespace scope in a versioned
  `.event-hub.yml` (fallbacks: `.event-hub/config.yml`, `.event-hub.json`);
  the hub syncs topics/activities from it. Secrets never live in that
  file — they stay in the hub environment.
- Gated config tools: `config.plan` (always dry-run:
  `POST /config/plan`), `config.apply` (`POST /config/apply`, optional
  prune), `config.rollback` (`POST /config/rollback`), and
  `config.sync_github` (`POST /config/sync/github`, webhook payload
  shape). Plan before you apply, on the same namespace.
- Executor commands are activities: named scripts run by the hub in
  disposable executor containers on the stack network. Which env vars
  reach them is explicit (per-flag `--executor-env` names on the hub) —
  nothing leaks by default. Changing a script means changing the
  executor image/stack scripts, not the hub config alone.

## Docker through the hub

- MCP clients never get a raw Docker socket or a shell. Docker work goes
  through the hub: `executor.run` (gated) posts `POST /run` with a bare
  command name — never a shell string — executed in a disposable
  container on the stack network.
- `docker.nginx_apply` (gated, `POST /nginx/apply`) is the only HTTP
  surface that reaches a container recreate, and only in the nginx
  plugin host-docker mode.
- Stack deploys are pipeline deploys: the deploy command runs the
  stack's compose fileset (`COMPOSE_FILE` order matters — last file
  wins on conflicts). Single-service recreates outside that flow are
  drift: measure `StartedAt` before/after and abort on unexpected
  change.

## Traces, spans and the flame view

- Per-trace reads (mesh-token auth): `GET /trace/{trace_id}/spans` (raw
  span rows) and `GET /trace/{trace_id}/wide` (summary with per-phase
  totals). Aggregated read: `GET /trace/flame?window=30s|15m|1h|6h|24h|7d`
  (default `1h`, invalid → `400 invalid_window`) or `?limit=N`
  (recent traces, cap 100); scan is bounded (5000 spans) and the tree
  is `all → service → name → route` with summed `value_ns` and counts.
  Route precedence: `http.route`, then `route`, then `original_dst`,
  else `(sem rota)`.
- Span kinds you will see: `gateway.hop` (transparent gateway legs —
  VIP mode has `gateway.vip`; real-IP capture mode has
  `gateway.capture=real_ip` and identity `original_dst`/`backend`),
  `hub.ingest` (the hub's own span when a request with a valid
  `traceparent` hits `/ingest`, `POST /run` or `/activities*`),
  `nervature.executor.task` (executor entrypoint child span).
- Correlation is opt-in by header: legs only join one trace when the
  caller propagates a W3C `traceparent`. No header → traffic still
  flows, no span. Root synthesis is off by default; sampling follows
  the hub `--otel-sample` (default 1% in the anime2 stack).
- The hub being down means captured VIP legs blackhole until restart
  or rollback — direct (non-VIP) traffic to the same services keeps
  working. Rollback is flag-off plus route removal, or the global
  path from the timestamped backup.

## Safety rules for MCP actions

- Read tools (`skills.*`, `pipelines.*` reads, traces/flame, health)
  are safe to call freely. Write actions are gated: they only appear
  in `tools/list` when `NERV_MCP_ENABLE_WRITE_ACTIONS=1` is set in the
  server process, and every call still needs `confirm=true`;
  `dry_run=true` only plans (zero HTTP sent). Without the env, execute
  refuses with `write_actions_disabled` and sends nothing.
- Prefer `dry_run=true` first, then the real call with the exact plan
  the dry run returned. Never put the token in tool arguments, logs
  or files — the server reads it from its own environment.
- Deploys and recreates are production mutations: snapshot hashes and
  `StartedAt` before, measure after, and abort on drift instead of
  pushing through.
