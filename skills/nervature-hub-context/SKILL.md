---
name: nervature-hub-context
description: Use cases for operating the Nervature Hub — diagnose and trigger pipelines, deploy and roll back services, read traces, change config, run one-off commands, coordinate agent runs. Use when you need to get something done through the hub; each case states goal, steps and expected proof, and the execution surface (MCP tool, nrv CLI, hub HTTP API or repo config) is left open unless the case requires a specific one.
---

# nervature-hub-context

Use-case playbook for the Nervature Hub. Cases are written by outcome,
not by surface: pick whichever surface you have (MCP tools, `nrv` CLI,
hub HTTP API, versioned repo config) unless a case says otherwise.
Invariants for every case: the mesh token comes from your environment
(`--token "$TOK"` style), never in a URL, never in a log, never in
arguments; plan (dry-run) before applying; no push or merge into the
default branch and no production mutation without the operator's
final ok; abort on drift (a container `StartedAt` changing under you)
instead of pushing through.

## Case: a pipeline run stalled, failed or never ran

1. Locate the run for the pipeline slug and read its stage/step history
   and the error of the failed step.
2. Check whether the trigger ever arrived (poll schedule vs manual
   trigger) and whether upstream stages produced their artifact
   (deployable digest for capture, source artifact for gated builds).
3. Name the failing stage with evidence (log line, HTTP status, missing
   artifact) before touching anything.
Proof: one named root cause tied to a stage and a timestamp.
Abort: do not re-trigger blindly — a re-run of a stage with side
effects (deploy) needs the operator's ok.

## Case: run a pipeline now instead of waiting for the poll

1. Resolve the pipeline slug and its current input shape (read the
   pipeline first).
2. Trigger with the intended input; keep the returned run id.
3. Follow the run to completion or to its approval gate.
Proof: run reaches a terminal state (or waits on approve) with steps
recorded. Prefer the gated trigger tool/route over ad-hoc deploys.

## Case: deploy a new version of a service

1. Build/publish the image first and record its digest.
2. Run the deploy pipeline (gated mode when the repo declares gates:
   checkout → gates → build → approve → deployable → deploy).
3. Apply through the stack's compose fileset so dependent services
   and route-inits recreate together; never recreate a hub-adjacent
   container by hand mid-flow.
4. Verify: service healthy, its health/VIP endpoints answer, recent
   traces show the new version serving.
Proof: digest running + health green + one traced request through the
new version. Rollback: redeploy the previous digest (or restore the
timestamped compose backup and recreate only the affected service).
Shipping a service version goes through its hub pipeline — load skill
`hub-pipeline-deploy` for the pipeline trigger, gates, publish opt-in
and proof checklist; os bans globais de deploy e exceções vivem em
`/home/ravi/AGENTS.md` (`## Deploy e publicação (ban global)`).

## Case: roll back a bad deploy

1. Identify the previous known-good digest/config from the run history.
2. Restore that config/image (timestamped backup beats memory), 
   recreate only the affected service.
3. Re-verify health and one traced request.
Proof: previous digest running, health green. If the cookbook files
(config, env) changed, restore both — partial restores are how split
states happen.

## Case: smooth-deploy the hub itself

Deploying a new hub binary/image (the hub that runs the pipelines) is
NOT the generic service case above: use `hub-deploy.sh`
(`executor/scripts/hub-deploy.sh` in media-server-stack; live copies in
`/opt/stacks/anime2/executor/scripts/` and
`/opt/stacks/plex/executor/scripts/`).

1. Build the image (record digest/expected identity — containers
   REQUIRE `EXPECT_IMAGE`) or the host binary (record its sha256), then:
   `hub-deploy.sh gate <host|plex|anime2>` →
   `hub-deploy.sh snapshot <instance>` →
   `hub-deploy.sh apply <instance>`.
2. Gate is fail-closed on exact `/status` counts (`pipelines` /
   `activity_runs` objects): exit 10 = work running, defer and retry —
   never force past a running pipeline/activity (a running pipeline
   interrupted by a swap does not resume). Exit 11 = drift
   (container/binary fingerprint diverged) — stop and report, never
   apply over unexplained drift.
3. After-gate: `/ready` 200 AND identity match (image-id or binary
   sha) — a bare `/ready` never passes alone. Red after-gate rolls
   back automatically (previous reference + sha256-checked snapshot):
   exit 12 = rolled back clean, exit 13 = rollback failed, manual
   recovery from the snapshot in `<data>/backups/manual-*` (host:
   `~/.local/state/nervature/backups/`).
4. Fleet: `hub-deploy.sh fleet <desired-version>` prechecks every node
   before publishing, then applies members first and the leader last.
   A mid-fleet abort leaves already-swapped nodes swapped (documented;
   no automatic compensation).
5. Surfaces: the host gate works from the host; container gates need
   the executor network (DNS names `hub`/`anime2-hub` only resolve
   there) — from the host, prove the same facts by container IP
   (`/ready`, `/status` counts). Stop ceilings are already live
   (90s: compose `stop_grace_period`, unit `TimeoutStopSec` in
   `[Service]` — `TimeoutStopUSec` is ignored by systemd 262).
Proof: gate exit 0 → apply exit 0 → `/ready` 200 + counts present +
boot log with no stuck/orphaned recoveries + one traced request or
route probe through the new version. Runbook and evidence:
`docs/superpowers/specs/2026-12-14-hub-smooth-deploy-design.md` and
the HD sections of both repos' `TODO.md`.

## Case: read one request end to end (trace)

1. Get the trace id (from the run/event you are debugging, or inject
   one and make the request yourself through the ingress).
2. Open the wide view: phase totals, span count, status.
3. Read legs in start order: ingress hop → app legs → hub ingest →
   executor task. A leg with ~0 duration is a point marker, not a
   missing span.
4. For "where does time go across many requests", use the aggregated
   flame instead of single traces: group by service/operation/route
   over a window and look at the widest branches first.
Proof: every expected leg present with correct backend/route
attributes; a missing leg names the boundary that dropped propagation
(app not forwarding `traceparent`, or a hop not captured by design).

## Case: hot spot hunt across recent traffic

1. Pull the aggregated flame for a window that contains representative
   load (not an idle hour).
2. Click the widest branches: which service+operation+route owns the
   time, and is it user traffic or probes/polls?
3. Drill into one concrete trace from that branch to confirm.
Proof: named hot branch with total ms + count, and one example trace
id that exhibits it.

## Case: change stack configuration safely

1. Export/plan first: produce the config diff without applying
   (plan/dry-run semantics), including prune effects if any.
2. Apply to exactly one namespace; record the backup hash before.
3. Verify: config status sane, affected service healthy, one traced
   request through the changed path.
Rollback is the config rollback tool/route or restoring the backup —
decide which before applying, not after.

## Case: run a one-off command in a service container

1. Name the bare command (never a shell string) and its intent.
2. Run it through the hub executor surface; the command executes in a
   disposable container on the stack network, so it can reach sibling
   services by name.
3. Read back exit code and output; treat stderr `setup warn` lines as
   non-fatal notes unless the command itself failed.
Proof: exit code recorded. This case requires the executor surface —
there is no equivalent raw-docker shortcut by design.

## Case: add or change an automation script/activity

1. Put the script where the executor image/stack scripts live; a hub
   config alone cannot invent code.
2. Declare the activity (slug, trigger topic/schedule, env it needs —
   env passthrough is explicit per-flag on the hub).
3. Sync the config (plan → apply), then prove with one real event or a
   manual run through the surface the case provides.
Proof: activity listed, one execution recorded with the expected
output. Secrets stay in hub env, never in the script or config file.

## Case: coordinate a multi-agent run over the hub channel

Identities are `<role>-<run>`: manager-, executor-, operator-,
watcher- (the watcher reminds everyone to record progress).

1. Announce presence (`[presenca] <name> conectado`); keep the first id
   as your cursor.
2. Wait with `--since <largest-processed-id> --allow-empty`; dedupe by
   `(channel, id)`, discard your own echoes, advance the cursor past
   echoes too. Never leave a background listener.
3. Address fronts by name in the message text
   (`para executor-<run>: ...`); executors reply to the manager only.
4. Record progress in the run `status.md` (own section only) and
   announce relevant updates on the channel.
This case has exactly one surface: `nrv chat announce|send|wait` —
the channel is WS-only by design (no MCP/HTTP/SSE substitute).

## Case: check hub and stack health before acting

1. Health first: hub liveness, then each target's direct health inside
   its own network namespace (its loopback health route).
2. Drift snapshot: `StartedAt`/restart counts of hub and targets,
   config hashes, route presence for gateway VIPs.
3. Only then mutate, and re-measure the same snapshot after.
Proof: a dated baseline you can diff against; any unexplained change
during your window means stop and re-baseline.
