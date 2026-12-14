---
name: hub-pipeline-deploy
description: Use when deploying, shipping, releasing, or putting a new version of a service live on a stack ("deploya", "coloca no ar", "sobe a nova versão", publish a new image) — the deploy path is a hub pipeline run, never hand-run docker compose/build. Also use when a deploy failed mid-way or someone proposes manual compose/build/rollback shortcuts.
---

# Hub Pipeline Deploy

Deploying a service version is triggering its pipeline run to green.
A finished deploy has this shape, in order: a run whose input pins the
exact commit → every stage `succeeded` with exit 0 → the deploy stage
reports the service **recreated** on the artifact digest → the running
container's image digest equals that artifact digest (and differs from
the before-snapshot) → the service answers 200 through the ingress.
Any missing piece means the deploy has not happened yet, whatever the
run page says.

## Find the pipeline first

1. List pipelines on the target hub: MCP `pipelines.list` /
   `GET /pipelines` on that hub. Pick the slug whose stages end in a
   deploy step for your service (e.g. `anideck`:
   capture → checkout → gates → build → deploy).
2. Repo-manifest pipelines (declared in the repo's `nerv.json`):
   `nrv pipeline run` applies the manifest to the hub and triggers —
   use it from the repo root, it validates declared inputs first.
3. Direct trigger needs the mesh token as header only
   (`x-mesh-token`), never in argv/URL/log:
   `POST /pipelines/{slug}/run` with header `x-mesh-token`, or the MCP
   gated actions `pipeline.trigger` / `pipeline.deploy`
   (`confirm=true`), `pipeline.approve` / `pipeline.reject` for gated
   approval waits. From the executor network, `docker exec <hub> curl`
   to `http://127.0.0.1:8095/...` is the same route with the hub's
   local trust.

## Trigger shape

- **Pin the commit.** Gated mode with the exact commit
  (`{"mode":"gated","ref":"develop","commit":"<sha>"}` or the
  manifest's declared inputs). A remote/latest capture is a different
  artifact — it never proves your commit is live.
- **Follow an existing run.** If a pre-push hook or poll already
  queued a run for the same commit, follow that run_id instead of
  stacking a second trigger.
- **Approval waits are operator gates.** A run paused at a waiting
  step deploys only after `pipeline.approve` with the operator's ok.
  Waiting is the system working, not a jam to bypass.

## What the stages mean

- **capture** — resolve the source: registry digest (remote) or local
  build context. Capture of `latest` proves nothing about a commit.
- **checkout** — materialize the pinned commit/tree.
- **gates** — tests/lints defined by the repo. Red gate = stop:
  nothing was deployed, the old version still serves. Fix the cause
  in the repo, push, retrigger. Never edit a gate to pass, never skip
  to the deploy stage.
- **build** — local image + internal digest artifact. The artifact
  digest is the identity the deploy proof checks.
- **publish (opt-in only)** — `PIPELINE_PUBLISH=1` plus a registry
  token in the hub environment (`GHCR_TOKEN` /
  `PIPELINE_PUBLISH_TOKEN`, never in the repo) pushes the image and
  the artifact points at the remote digest. Default is off: no token
  = warn and keep the artifact local; push failure with a token
  present fails the stage. Publish is never required for deploy.
- **deploy** — syncs the stack fileset from the repo and recreates
  only the affected service behind its health gate; a red health gate
  rolls back to the previous image automatically. `deploy: unchanged`
  means the old container stayed — sold as a new deploy, it is a lie
  the proof checklist below catches.

## Proof (all four, or it did not deploy)

1. Run: `input.commit == <your sha>`, all stages `succeeded`
   (exit 0), deploy output says `recreated`, not `unchanged`.
2. Identity: `docker inspect <service>` image digest == artifact
   digest from the run, != before-snapshot digest, container healthy.
3. HTTP through the ingress (not only container loopback): health
   endpoint 200 with the service's real payload.
4. One traced request or route probe through the new version when
   traces are available. (A static `version` field may not be
   stamped by gated builds — the chain run→digest→container is the
   proof, not a version string.)

Before mutating anything, snapshot the before-state (running digest,
`StartedAt`, restarts, config hashes) and check drift: a container
recreated by someone else mid-flow means re-baseline and report,
never force through.

## Failure handling

- **Red in capture/checkout/gates/build:** production untouched.
  Name the stage and cause from the step output, fix in the repo,
  retrigger with a fresh operator ok. No blind retry loops.
- **Red in deploy:** the deploy stage's own health gate rolls back
  to the previous image. Confirm the digest is back to the
  before-snapshot and re-prove health; then debug from the run.
- **Manual rollback is the last resort**, only when the stage's
  rollback already failed: recreate only the affected service,
  pinned to the before-digest, with the stack's full fileset
  (e.g. `ANIME_IMAGE=<before_ref> docker compose … up -d --no-deps
  <service>` from the stack dir), restore any network aliases the
  inspect shows missing, and repeat the full proof against the old
  digest. Never `down -v`, never delete data volumes.

## Bans (no nuance clauses)

- No hand `docker build/pull/run`, `docker compose up`, binary `cp`,
  or live compose/`.env` edits to ship a service. Change the repo
  template; the pipeline syncs it. (`nrv nginx apply` exists for
  nginx config — same principle: template → apply, never hand-edit
  the live conf.)
- No pruning `hub-executor:trace-95538a3` or `hub-executor:local` —
  the gated capture spawns executors by those tags.
- No GitHub Actions as a deploy/publish path (workflows are disabled
  deliberately; CI/deploy is the hub pipeline or manual-by-this-skill).
- No token in argv, URL, log, or artifact.

## Conditional exceptions (observable predicate → own path)

- **The hub itself is the thing being deployed** → the
  "smooth-deploy the hub itself" case in skill
  `nervature-hub-context` (`hub-deploy.sh`), never this pipeline's
  restart stage and never a hand recreate.
- **No pipeline exists for the service** (proven by
  `pipelines.list` on the target hub) → report the absence and ask
  the operator before any manual step; a by-hand bootstrap needs the
  same snapshot, gates, and proof, done explicitly.
- **First bootstrap of a stack** → `setup-apply` pipeline
  (provision → sync-stack → verify), not hand-run compose chains.
