# Host Group (leader + idle members) — Design

- **Status:** approved by the user (chat design, 2026-12-07).
- **Scope:** opt-in mode on top of the existing mesh. One node per host
  group stays fully active as coordinator (leader); the others idle and
  only execute when woken for their own responsibilities. External
  callers talk to the group (leader), not to a specific member.

## Why

Several hubs often run on one host (e.g. the bare-metal host instance and
the anime2 container). Today every node polls/executes independently.
The user wants: know the group, run execution from a single active node,
idle the rest, abstract the member address away, wake members on demand,
and let them sleep again after an idle timeout. Hard rule from the user:
the active node may **execute** on behalf of others, but must never
**receive other nodes' rules/config primarily (before the owners)** —
config only becomes effective after the owner node received, validated
and applied it.

## Non-goals

- Changing mesh sync semantics outside the group (namespaces, revision
  chain, subscriptions stay as-is; this adds ordering + wake on top).
- Cross-host groups (group = same physical host; members on other hosts
  are regular mesh peers).
- Stopping processes: idle is a runtime gate mode, processes stay up and
  keep answering the control plane.

## Concepts

- **Host group:** explicit config `--mesh-host-group <id>`. Not
  auto-detected from machine-id (containers don't share a trustworthy
  one). Nodes with the same group id on the same host form the group.
- **Leader (coordinator):** the single always-active node. Elected by
  `(group_priority ASC, node_id ASC)`; lower priority number wins.
  `--mesh-group-priority <int>` (default 100).
- **Member states:** `idle` (gated: executes nothing of its own),
  `waking`→`active` (temporary, after a wake), back to `idle` after
  `--mesh-group-idle-timeout-secs` (default 120) without accepted work.
  The leader itself is permanently `active` (it still exposes its state).
- **Responsibilities directory:** each member publishes, in its group
  heartbeat, a digest of what it owns: namespace, topics with
  subscribers, activities (slug + next_run_at), enabled pipelines.
  The leader aggregates it with a TTL (3× heartbeat interval).

## Election and liveness

- Heartbeat: `POST /mesh/group/heartbeat` every 5s to the leader
  (members) — payload: identity fields + responsibilities digest +
  current state + state deadline. The leader heartbeats itself by
  refreshing its own lease row.
- Lease: 15s without heartbeat = member considered dead for directory
  purposes (removed from directory; its DB-persisted responsibilities
  simply don't execute until it returns).
- Leader loss: when a member's leader lease expires, the next
  `(priority, node_id)` alive member wins a new **epoch** (incremented,
  fencing token). Stale-epoch wake/execute requests are rejected.
- Boot: node starts in `electing`; it announces candidacy, learns the
  current leader (or becomes it), then settles: leader → `active`,
  member → `idle`. A restarted ex-leader does not reclaim leadership
  from a healthy leader beyond priority rules: election always recomputes
  from the live member set — if the best-priority node is alive, it is
  leader; a lower-priority incumbent steps down at the next heartbeat
  round (its members are notified of the new epoch).
- No leader reachable and node is not the best-priority alive member:
  stay `idle` (fail-safe: nothing executes twice).

## Idle gates (what "does not execute" means)

While `idle`, a member must not:

- claim deliveries (dispatcher loop skips claiming),
- fire its own scheduled activities (scheduler tick skips own activities),
- claim pipeline runs (pipeline worker skips claiming).

While `idle` it still serves: `/mesh/identity`, `/mesh/status`,
`/mesh/group/*` control plane, and read-only mesh revision storage
(ingest of a revision for its own namespace wakes it — see below).
External primary ingress on an idle member (`POST /events/{topic}`,
pipeline triggers) is transparently proxied to the leader (see
"Group ingress"); direct execution never happens while idle.

Implementation hook (shared): a `GroupGate` in app state —
`Arc<Mutex<GroupState>>` consulted by dispatcher/scheduler/pipeline
worker claim paths and by the wake/heartbeat endpoints. Claim paths
check `state == Active` (leader always Active). Transitions:

- `idle --wake(accepted)--> active` (deadline = now + idle_timeout)
- `active --accepted work--> active` (deadline reset)
- `active --deadline passed && no running work--> idle`
- any state `--leader epoch advanced (self is member)--> idle` (unless a
  wake for the current epoch is in flight)
- `electing --> active|idle` per election outcome

"Running work" guard: a node with in-flight deliveries/runs/steps does
not drop to idle mid-flight; deadline only applies when the queues it
would claim are the only pending work (checked at each tick).

## Wake protocol

`POST /mesh/group/wake` (mesh token required), body:
`{reason: "ingress"|"schedule"|"config"|"manual", responsibility: string, request_id: string, epoch: u64}`.

- `epoch` must equal the node's current leader epoch, else
  `409 stale_epoch`.
- Idempotent by `request_id`: a duplicate wake for an in-flight/completed
  request_id returns the same ready response without re-triggering work.
- Accepted wake: state → `active`, deadline reset; response
  `{status: "ready", node_id, state_until}`.
- Wake is also implied (no explicit call needed) when the node itself
  receives a mesh revision for its own namespace while idle: it flips to
  `active`, applies it, and the normal idle deadline takes over.

## Group ingress (address abstraction)

- Discovery: `GET /mesh/group` on **any** node returns
  `{group_id, leader: {node_id, name, public_url}, epoch, members: [...]}`.
  Clients use the leader URL as the group's address.
- `POST /group/events/{topic}` (leader only): leader looks up topic
  owners in the directory, wakes each owner (`reason=ingress`), then
  forwards the event (`POST /events/{topic}` with internal wake header
  `X-Mesh-Group-Wake: <request_id>`). Owner ingests locally with its own
  DB/rules and acks; leader aggregates acks into the caller response.
  No owner found → `404` listing known topics? No: `404 topic_not_in_group`
  with the directory topics in the body (same spirit as topic_not_found).
- Pipeline trigger alias: `POST /group/pipelines/{slug}/run` — slug is
  unique per node but may exist on several nodes; the leader wakes the
  node whose directory advertises that pipeline (if multiple, `409`
  listing owners; detail later). MVP: exactly-one-owner required.
- Direct call to an idle member's `/events/{topic}` or trigger
  endpoints: transparent proxy to the leader with hop counter header
  (`X-Mesh-Group-Hops`, max 3 → `508`); response is the leader's.
  Reads (`GET /status`, `/topics`, ...) on an idle member are served
  locally as today (stale reads are the caller's choice via discovery).

## Scheduled wake

The leader's directory holds each activity's `next_run_at`. At
`next_run_at - 5s` the leader sends wake (`reason=schedule`) to the
owner; the owner's scheduler then fires it normally and publishes the
fresh `next_run_at` in the next heartbeat. If the owner is unreachable,
the leader retries with backoff until `next_run_at + 60s`, then records
`scheduler_missed` in group status (visible failure, no silent skip —
the activity's own slot semantics in the hub DB remain the truth once
the owner wakes).

## Config ordering (owner-first rule)

Mesh sync already replicates revisions per namespace. In group mode add:

1. A revision for namespace **X** arriving at the leader (fanout or
   anti-entropy pull) when X's owner is an idle member: leader stores it
   as `pending_owner_ack` (does **not** mark its sync_state for X as
   synced, does **not** apply it — it never applies foreign namespaces
   beyond its subscription mode anyway).
2. Leader wakes the owner (`reason=config`) and pushes the revision.
3. Owner validates (signature/hash-chain/schema via existing classify),
   applies per its own subscription (its own namespace is local-apply),
   and acks with the revision_id.
4. Only then does the leader mark X synced and allow executions that
   depend on the new rules. Executions arriving earlier are either
   queued behind the wake (preferred) or rejected `409 rules_pending`
   if the owner cannot be woken (never executed under stale rules
   silently when the caller asked for the group).
5. Owner unreachable: pending stays, retry backoff; group status shows
   `pending_config: [{namespace, revision_id, since}]`.

The owner's own propose path is unchanged (it is the leader of its
namespace by definition — waking itself is a no-op state flip).

## Config surface

CLI (all opt-in; absent group id = feature off, behavior unchanged):

- `--mesh-host-group <id>` — enables group mode when set.
- `--mesh-group-priority <int>` — default 100, lower wins election.
- `--mesh-group-idle-timeout-secs <u64>` — default 120.

Identity/status additions: `host_group`, `group_priority` in identity
public view; `GET /mesh/group` (discovery + our own state);
`POST /mesh/group/wake`; `POST /mesh/group/heartbeat` (members→leader);
`POST /group/events/{topic}`; `POST /group/pipelines/{slug}/run`;
`POST /mesh/group/wake-node/{node_id}` (leader-side manual wake used by
UI); `POST /mesh/group/sleep-node/{node_id}` (manual early sleep,
respects running-work guard).

## Persistence

- In-memory `GroupState` is authoritative at runtime.
- New table `mesh_group_state` (single row): `node_id`, `group_id`,
  `role`, `leader_node_id`, `epoch`, `state`, `idle_deadline`,
  `updated_at` — snapshot for restart consistency/debug. Responsibilities
  directory is **not** persisted (rebuilt from heartbeats, TTL 15s).
- Migration follows the existing idempotent pattern.

## UI

Mesh panel gains a **Group** section: group id, leader (name/url, epoch),
member table (name, namespace, state badge active/idle/waking, priority,
responsibility counts, last wake reason/time, idle-in countdown),
pending-config list, and per-member Wake/Sleep buttons (via leader).
When group mode is off, the section is absent (panel unchanged).

## Failure modes (explicit)

| Case | Behavior |
|---|---|
| Leader dies | Lease expiry → next priority wins new epoch; directory rebuilt by heartbeats; members stay idle until woken/new leader schedules them |
| Member dies | Lease expiry → removed from directory; its responsibilities stop being routed; pending config for its namespace stays pending+visible |
| Wake to dead member | Leader retries w/ backoff (cap ~30s for ingress), then `503 member_unreachable` — never executes on stale rules as fallback |
| Stale leader (partition) | Epoch fencing rejects its wakes/executions; same-host partition is not expected (heartbeats are LAN-local) |
| Duplicate wake (same request_id) | Same response, work runs once (owner-side idempotency record in memory, TTL ≥ 10 min) |
| Clock/timeout issues | Idle deadline uses monotonic instants in memory; persisted snapshot is informational only |

## Phases (each ends independently testable; tests measure
## before/during/after for every transition)

1. **Foundation + election (shadow):** config flags, identity fields,
   heartbeat/leader election/epoch, `/mesh/group` discovery, DB
   snapshot, UI group section (read-only). No gating yet — all nodes
   still execute. Proof: two same-group instances elect exactly one
   leader; killing it elects the next with epoch+1.
2. **Idle gates + wake:** `GroupGate` in dispatcher/scheduler/pipeline
   claim paths; wake endpoint + manual wake/sleep; idle timeout.
   Proof: member idle executes nothing (delivery/activity/run stay
   pending), wake makes it execute, then it sleeps again.
3. **Directory + ingress + schedule wake:** responsibilities in
   heartbeat, leader directory, `/group/events/{topic}` +
   `/group/pipelines/{slug}/run`, transparent proxy from idle members,
   leader wakes owner at activity due time. Proof E2E: event to group
   executes on the owning member; scheduled activity owned by idle
   member fires via leader wake.
4. **Owner-first config + failover hardening:** pending-owner-ack flow
   in mesh ingest paths (fanout + anti-entropy pull), wake-on-config,
   epoch fencing tests, leader-kill drill, docs.

## Builder-check resolutions (2026-12-07)

Settled during the builder check; these refine the sections above.

1. **Owner-first scope:** every group node enforces the gate for
   namespaces owned by a group member (known via directory/peers), not
   only the leader — otherwise direct origin→member pulls would bypass
   it. Namespaces with no group owner follow normal mesh subscription
   semantics. The leader additionally aggregates pending state for UI.
2. **"Owner" definitions:** config owner of namespace X = member(s)
   whose identity namespace == X (normally one; duplicates are a visible
   misconfiguration and ack is required from all of them). Topic owners
   = members advertising that topic with ≥1 subscriber; a group event
   wakes **all** of them (each ingests its own copy, as direct calls
   would). Heartbeat digest publishes the node's whole DB topic set
   (own + applied-foreign subscribers are indistinguishable in the DB,
   which is correct for routing).
3. **Election bootstrap:** live set = mesh peers table + local registry
   entries + `--mesh-peer` URLs, probed via `/mesh/identity` during a
   10s settle window (constant, not config in v1). `electing` executes
   nothing. A better-priority node appearing later takes over at the
   next heartbeat (epoch bump; in-flight work finishes, new wakes use
   the new epoch).
4. **Epoch/pending durability:** epoch = per-node persisted max seen
   (`mesh_group_state`), new leader uses `max(seen) + 1`. Pending
   config is persisted (`mesh_group_pending`) **and** the revision body
   is stored locally with status `pending_owner_ack`, so a new leader
   can forward it to the owner without the origin. Pending keys are
   also gossiped in heartbeat digests for reconstruction.
5. **Group ingress contract:** responses are aggregated —
   `200` all acked; `207` partial (`{request_id, results:[{node_id,
   status, detail}]}`); `502/503` none acked. At-least-once delivery.
   The leader-generated `request_id` becomes the owner's ingest
   idempotency key when the caller sent none (existing
   `events.idempotency_key`); caller `X-Signature`/`Idempotency-Key`
   headers are forwarded verbatim. Leader→owner internal calls carry
   the mesh token + wake header and are trusted: the owner skips its
   per-node HMAC check for them (the leader is the group's trust
   boundary, same model as existing mesh proxy). Pipeline group calls
   return `{results:[{node_id, run_id}]}` — run ids are per-node.
6. **Idle route inventory:** claim gates (dispatcher/scheduler/
   pipeline worker) plus: `POST /events/{topic}`, `/ingest`,
   `/stream/{topic}` on an idle member → transparent proxy to leader;
   pipeline approve/reject and activity run_now on an idle member →
   leader wakes the owner (`reason=manual`) then proxies the exact
   endpoint; sync `POST /run` on an idle member → proxied to the
   leader and executed there (it has no single owner). Reads are
   served locally. Nothing executes on the idle node itself.

## Acceptance (global)

- No `--mesh-host-group` ⇒ behavior byte-identical to today (existing
  tests untouched/green).
- Two instances with the same group on one host: exactly one leader;
  members execute nothing while idle; wake works for ingress, schedule
  and config reasons; idle resumes after timeout.
- Leader never applies/executes under a foreign namespace's new revision
  before the owner's ack; pending state is visible in status/UI.
- UI shows group state; manual wake/sleep work from the dashboard.
- `cargo test` green except the known environmental
  `run_api` failure (pre-existing, unrelated).
