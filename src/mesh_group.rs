//! Host-group runtime: election, settle window, heartbeat directory with
//! TTL, and (Task 2) the idle gate — wake/sleep transitions with an
//! in-flight work counter consulted by the claim loops.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::warn;

use crate::mesh::MeshGroupConfig;

pub const SETTLE_WINDOW: Duration = Duration::from_secs(10);
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
pub const DIRECTORY_TTL: Duration = Duration::from_secs(15);
/// How long a wake `request_id` stays idempotent (duplicate wakes return the
/// same ack instead of re-triggering work).
pub const WAKE_IDEMPOTENCY_TTL: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum GroupRuntime {
    #[default]
    Electing,
    Leader,
    Idle,
    Waking,
    ActiveTemp,
}

impl GroupRuntime {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Electing => "electing",
            Self::Leader => "leader",
            Self::Idle => "idle",
            Self::Waking => "waking",
            Self::ActiveTemp => "active_temp",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "electing" => Some(Self::Electing),
            "leader" => Some(Self::Leader),
            "idle" => Some(Self::Idle),
            "waking" => Some(Self::Waking),
            "active_temp" => Some(Self::ActiveTemp),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ActivityDigest {
    pub slug: String,
    #[serde(default)]
    pub next_run_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct Responsibilities {
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub activities: Vec<ActivityDigest>,
    #[serde(default)]
    pub pipelines: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Candidate {
    pub node_id: String,
    pub priority: i64,
}

/// Pure election: lowest `(priority, node_id)` wins; empty set elects nobody.
pub fn elect_leader(members: &[Candidate]) -> Option<String> {
    members
        .iter()
        .min_by(|a, b| {
            a.priority
                .cmp(&b.priority)
                .then_with(|| a.node_id.cmp(&b.node_id))
        })
        .map(|c| c.node_id.clone())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemberInfo {
    pub node_id: String,
    pub name: String,
    pub namespace: String,
    pub public_url: String,
    pub priority: i64,
    pub role: String,
    pub state: String,
    pub epoch: u64,
    #[serde(default)]
    pub responsibilities: Responsibilities,
    pub last_seen_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingKey {
    pub namespace: String,
    pub revision_id: String,
    #[serde(default)]
    pub owner_node_id: String,
    #[serde(default)]
    pub since: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MissedSchedule {
    pub node_id: String,
    pub slug: String,
    pub next_run_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Heartbeat {
    pub node_id: String,
    pub name: String,
    pub namespace: String,
    pub public_url: String,
    pub group_id: String,
    pub priority: i64,
    pub epoch: u64,
    #[serde(default)]
    pub state: GroupRuntime,
    #[serde(default)]
    pub responsibilities: Responsibilities,
    #[serde(default)]
    pub pending: Vec<PendingKey>,
    #[serde(default)]
    pub preferred_leader_id: Option<String>,
}

/// Single-row persisted snapshot (`mesh_group_state`). Informational at
/// runtime (monotonic instants are authoritative in memory); carries the
/// persisted epoch (per-node max seen, fencing token source).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedGroupState {
    pub node_id: String,
    pub group_id: String,
    pub role: String,
    pub leader_node_id: Option<String>,
    #[serde(default)]
    pub preferred_leader_id: Option<String>,
    pub epoch: u64,
    pub state: String,
    pub idle_deadline: Option<String>,
    pub updated_at: String,
}

#[derive(Debug, Clone)]
struct MemberEntry {
    info: MemberInfo,
    last_seen: Instant,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WakeReason {
    Ingress,
    Schedule,
    Config,
    #[default]
    Manual,
}

impl WakeReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ingress => "ingress",
            Self::Schedule => "schedule",
            Self::Config => "config",
            Self::Manual => "manual",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "ingress" => Some(Self::Ingress),
            "schedule" => Some(Self::Schedule),
            "config" => Some(Self::Config),
            "manual" => Some(Self::Manual),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WakeRequest {
    #[serde(default)]
    pub reason: WakeReason,
    #[serde(default)]
    pub responsibility: String,
    #[serde(default)]
    pub request_id: String,
    pub epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WakeAck {
    pub status: String,
    pub node_id: String,
    pub state_until: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateError {
    /// Wake/sleep carried an epoch other than the gate's current leader epoch.
    StaleEpoch { current: u64 },
    /// Manual sleep refused: work is in flight on this node.
    RunningWork { running: u64 },
    /// The leader is permanently active and never sleeps.
    LeaderCannotSleep,
    /// Only the current leader may perform this action.
    NotLeader { state: String },
    /// Target node is not a known live group member.
    UnknownMember { node_id: String },
}

impl std::fmt::Display for GateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StaleEpoch { current } => write!(f, "stale_epoch (current={current})"),
            Self::RunningWork { running } => write!(f, "running_work ({running} in flight)"),
            Self::LeaderCannotSleep => write!(f, "leader_cannot_sleep"),
            Self::NotLeader { state } => write!(f, "not_leader (state={state})"),
            Self::UnknownMember { node_id } => write!(f, "unknown_member ({node_id})"),
        }
    }
}

impl std::error::Error for GateError {}

#[derive(Debug, Clone)]
struct WakeRecord {
    ack: WakeAck,
    seen_at: Instant,
}

/// RAII handle for one unit of claimed work: drops decrement the gate's
/// in-flight counter, so a panicking claim loop cannot wedge the gate awake.
#[derive(Debug)]
pub struct WorkGuard {
    counter: Arc<AtomicU64>,
}

impl Drop for WorkGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

fn wall_deadline(now: Instant, deadline: Instant) -> String {
    let remaining = deadline.saturating_duration_since(now);
    (chrono::Utc::now() + chrono::Duration::from_std(remaining).unwrap_or_default()).to_rfc3339()
}

#[derive(Debug)]
struct GroupInner {
    node_id: String,
    name: String,
    namespace: String,
    public_url: String,
    runtime: GroupRuntime,
    epoch: u64,
    leader_node_id: Option<String>,
    /// Explicit handover target. Wins election while alive; cleared on fallback.
    preferred_leader_id: Option<String>,
    members: BTreeMap<String, MemberEntry>,
    pending: BTreeMap<(String, String), PendingKey>,
    wakes: BTreeMap<String, WakeRecord>,
    missed_schedules: Vec<MissedSchedule>,
    /// Anti-spam: (node, slug, next_run_at) -> last wake attempt.
    schedule_wake_marks: BTreeMap<(String, String, String), Instant>,
    self_responsibilities: Responsibilities,
    started_at: Instant,
    idle_deadline: Option<Instant>,
    last_work_at: Option<Instant>,
}

impl GroupInner {
    fn prune_expired(&mut self, now: Instant) {
        let ttl = DIRECTORY_TTL;
        self.members
            .retain(|_, e| now.duration_since(e.last_seen) <= ttl);
    }

    fn prune_wakes(&mut self, now: Instant) {
        let ttl = WAKE_IDEMPOTENCY_TTL;
        self.wakes
            .retain(|_, r| now.duration_since(r.seen_at) <= ttl);
    }

    /// ActiveTemp past its deadline with nothing running falls back to Idle.
    /// Returns true when this call performed the transition.
    fn try_sleep(&mut self, now: Instant, running: u64) -> bool {
        if self.runtime != GroupRuntime::ActiveTemp || running > 0 {
            return false;
        }
        match self.idle_deadline {
            Some(deadline) if now >= deadline => {
                self.runtime = GroupRuntime::Idle;
                self.idle_deadline = None;
                true
            }
            _ => false,
        }
    }

    fn max_seen_epoch(&self) -> u64 {
        self.members
            .values()
            .map(|e| e.info.epoch)
            .max()
            .unwrap_or(0)
            .max(self.epoch)
    }

    fn self_candidate(&self, cfg: &MeshGroupConfig) -> Candidate {
        Candidate {
            node_id: self.node_id.clone(),
            priority: cfg.priority,
        }
    }

    fn candidates(&self, cfg: &MeshGroupConfig) -> Vec<Candidate> {
        let mut out = vec![self.self_candidate(cfg)];
        for e in self.members.values() {
            out.push(Candidate {
                node_id: e.info.node_id.clone(),
                priority: e.info.priority,
            });
        }
        out
    }

    /// Recompute leadership from the live set (self + unexpired members).
    fn reevaluate(&mut self, cfg: &MeshGroupConfig) {
        let candidates = self.candidates(cfg);
        let winner = if let Some(pref) = self.preferred_leader_id.as_ref() {
            if candidates.iter().any(|c| &c.node_id == pref) {
                Some(pref.clone())
            } else {
                elect_leader(&candidates)
            }
        } else {
            elect_leader(&candidates)
        };
        match winner {
            Some(id) if id == self.node_id => {
                if self.runtime != GroupRuntime::Leader {
                    // New leader: epoch = max(persisted/seen) + 1 (fencing token).
                    self.epoch = self.max_seen_epoch() + 1;
                }
                self.runtime = GroupRuntime::Leader;
                self.leader_node_id = Some(self.node_id.clone());
                self.idle_deadline = None;
            }
            Some(id) => {
                if self.runtime == GroupRuntime::Leader {
                    // Incumbent steps down when a better candidate appears.
                    self.idle_deadline = None;
                }
                self.leader_node_id = Some(id.clone());
                if let Some(e) = self.members.get(&id) {
                    self.epoch = self.epoch.max(e.info.epoch);
                }
                if !matches!(
                    self.runtime,
                    GroupRuntime::Waking | GroupRuntime::ActiveTemp
                ) {
                    self.runtime = GroupRuntime::Idle;
                }
            }
            None => {
                self.runtime = GroupRuntime::Electing;
                self.leader_node_id = None;
            }
        }
    }

    fn self_info(&self, cfg: &MeshGroupConfig) -> MemberInfo {
        MemberInfo {
            node_id: self.node_id.clone(),
            name: if self.name.is_empty() {
                self.node_id.clone()
            } else {
                self.name.clone()
            },
            namespace: self.namespace.clone(),
            public_url: self.public_url.clone(),
            priority: cfg.priority,
            role: if self.runtime == GroupRuntime::Leader {
                "leader".into()
            } else {
                "member".into()
            },
            state: self.runtime.as_str().into(),
            epoch: self.epoch,
            responsibilities: self.self_responsibilities.clone(),
            last_seen_at: crate::mesh::now_rfc3339(),
        }
    }
}

/// Runtime gate for one node. Claim loops consult `allows_execution()`:
/// the leader and a woken member (`ActiveTemp`) execute; `Electing` and
/// `Idle` members claim nothing.
pub struct GroupGate {
    cfg: MeshGroupConfig,
    inner: Mutex<GroupInner>,
    running: Arc<AtomicU64>,
}

impl GroupGate {
    pub fn new(
        cfg: MeshGroupConfig,
        node_id: String,
        namespace: String,
        persisted: PersistedGroupState,
    ) -> Self {
        let runtime = if cfg.enabled() {
            GroupRuntime::Electing
        } else {
            GroupRuntime::Leader
        };
        let leader_node_id = if !persisted.node_id.is_empty() && persisted.node_id == node_id {
            persisted.leader_node_id.clone()
        } else {
            None
        };
        let preferred_leader_id = if !persisted.node_id.is_empty() && persisted.node_id == node_id {
            persisted.preferred_leader_id.clone()
        } else {
            None
        };
        Self {
            cfg,
            inner: Mutex::new(GroupInner {
                node_id: node_id.clone(),
                name: String::new(),
                namespace,
                public_url: String::new(),
                runtime,
                epoch: persisted.epoch,
                leader_node_id,
                preferred_leader_id,
                members: BTreeMap::new(),
                pending: BTreeMap::new(),
                wakes: BTreeMap::new(),
                missed_schedules: Vec::new(),
                schedule_wake_marks: BTreeMap::new(),
                self_responsibilities: Responsibilities::default(),
                started_at: Instant::now(),
                idle_deadline: None,
                last_work_at: None,
            }),
            running: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Re-anchor the settle window. The background calls this on its first
    /// tick so a slow boot (gate built in `main` before the listener) does
    /// not expire the window before peers were ever probed.
    pub fn begin_settle(&self, now: Instant) {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        g.started_at = now;
    }

    pub fn config(&self) -> &MeshGroupConfig {
        &self.cfg
    }

    pub fn set_self(&self, name: String, public_url: String) {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        if !name.trim().is_empty() {
            g.name = name;
        }
        if !public_url.trim().is_empty() {
            g.public_url = public_url.trim_end_matches('/').to_string();
        }
    }

    pub fn set_self_responsibilities(&self, r: Responsibilities) {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        g.self_responsibilities = r;
    }

    pub fn node_id(&self) -> String {
        self.inner
            .lock()
            .expect("group gate mutex poisoned")
            .node_id
            .clone()
    }

    pub fn state(&self) -> GroupRuntime {
        self.state_at(Instant::now())
    }

    pub fn state_at(&self, _now: Instant) -> GroupRuntime {
        self.inner
            .lock()
            .expect("group gate mutex poisoned")
            .runtime
    }

    pub fn is_leader(&self) -> bool {
        self.state() == GroupRuntime::Leader
    }

    /// True only for the leader and a woken member (`ActiveTemp`).
    /// `Electing`/`Idle` claim nothing; `Waking` is transient and also gated.
    pub fn allows_execution(&self) -> bool {
        self.allows_execution_at(Instant::now())
    }

    pub fn allows_execution_at(&self, _now: Instant) -> bool {
        let g = self.inner.lock().expect("group gate mutex poisoned");
        matches!(g.runtime, GroupRuntime::Leader | GroupRuntime::ActiveTemp)
    }

    /// Units of claimed work currently in flight on this node.
    pub fn running_work(&self) -> u64 {
        self.running.load(Ordering::SeqCst)
    }

    pub fn work_started(&self) {
        self.running.fetch_add(1, Ordering::SeqCst);
    }

    pub fn work_finished(&self) {
        self.running.fetch_sub(1, Ordering::SeqCst);
    }

    /// Mark one unit of claimed work in flight until the guard drops.
    pub fn track_work(&self) -> WorkGuard {
        self.work_started();
        WorkGuard {
            counter: self.running.clone(),
        }
    }

    /// Atomically admit one unit of work: under the same lock that guards
    /// state transitions, verify execution is allowed and increment the
    /// in-flight counter. Returns `None` when gated (electing/idle) — the
    /// caller must claim nothing. Because the increment happens under the
    /// lock, `try_sleep`/`sleep_at` (which read the counter under the lock)
    /// can never transition to `Idle` between the check and the increment:
    /// either the work registers first and blocks sleep, or the sleep lands
    /// first and this returns `None`. Does not touch the idle deadline —
    /// callers that accept real work follow with `note_work()`.
    pub fn begin_work(&self) -> Option<WorkGuard> {
        let g = self.inner.lock().expect("group gate mutex poisoned");
        if !matches!(g.runtime, GroupRuntime::Leader | GroupRuntime::ActiveTemp) {
            return None;
        }
        self.running.fetch_add(1, Ordering::SeqCst);
        Some(WorkGuard {
            counter: self.running.clone(),
        })
    }

    pub fn epoch(&self) -> u64 {
        self.inner.lock().expect("group gate mutex poisoned").epoch
    }

    pub fn leader(&self) -> Option<MemberInfo> {
        self.leader_at(Instant::now())
    }

    pub fn leader_at(&self, now: Instant) -> Option<MemberInfo> {
        self.directory_at(now)
            .into_iter()
            .find(|m| Some(&m.node_id) == self.leader_node_id_ref().as_ref())
    }

    fn leader_node_id_ref(&self) -> Option<String> {
        self.inner
            .lock()
            .expect("group gate mutex poisoned")
            .leader_node_id
            .clone()
    }

    pub fn leader_node_id(&self) -> Option<String> {
        self.leader_node_id_ref()
    }

    pub fn directory(&self) -> Vec<MemberInfo> {
        self.directory_at(Instant::now())
    }

    pub fn directory_at(&self, now: Instant) -> Vec<MemberInfo> {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        g.prune_expired(now);
        let leader_id = g.leader_node_id.clone();
        let mut out: Vec<MemberInfo> = Vec::with_capacity(g.members.len() + 1);
        out.push(g.self_info(&self.cfg));
        for e in g.members.values() {
            let mut info = e.info.clone();
            info.role = if Some(&info.node_id) == leader_id.as_ref() {
                "leader".into()
            } else {
                "member".into()
            };
            out.push(info);
        }
        out.sort_by(|a, b| {
            a.priority
                .cmp(&b.priority)
                .then_with(|| a.node_id.cmp(&b.node_id))
        });
        out
    }

    pub fn pending(&self) -> Vec<PendingKey> {
        self.inner
            .lock()
            .expect("group gate mutex poisoned")
            .pending
            .values()
            .cloned()
            .collect()
    }

    /// Returns the group member (other than self) that owns `namespace`
    /// (identity.namespace == ns), or `None` when the owner is self or no
    /// group member owns it. Used by the owner-first config gate.
    pub fn foreign_owner_for_namespace(&self, namespace: &str) -> Option<MemberInfo> {
        let ns = namespace.trim();
        if ns.is_empty() {
            return None;
        }
        let self_id = self.node_id();
        self.directory()
            .into_iter()
            .find(|m| m.namespace == ns && m.node_id != self_id)
    }

    /// Pending owner-ack keys for a given owner node.
    pub fn pending_for_owner(&self, owner_node_id: &str) -> Vec<PendingKey> {
        self.pending()
            .into_iter()
            .filter(|p| p.owner_node_id == owner_node_id)
            .collect()
    }

    pub fn upsert_pending_key(&self, key: PendingKey) {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        g.pending
            .insert((key.namespace.clone(), key.revision_id.clone()), key);
    }

    pub fn remove_pending_key(&self, namespace: &str, revision_id: &str) -> bool {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        g.pending
            .remove(&(namespace.to_string(), revision_id.to_string()))
            .is_some()
    }

    pub fn replace_pending_keys(&self, keys: Vec<PendingKey>) {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        g.pending.clear();
        for k in keys {
            g.pending.insert((k.namespace.clone(), k.revision_id.clone()), k);
        }
    }

    pub fn missed_schedules(&self) -> Vec<MissedSchedule> {
        self.inner
            .lock()
            .expect("group gate mutex poisoned")
            .missed_schedules
            .clone()
    }

    pub fn set_missed_schedules(&self, items: Vec<MissedSchedule>) {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        g.missed_schedules = items;
    }

    /// Returns `true` when a schedule wake should be attempted now for this
    /// (node, slug, next_run_at) key. Records the attempt to enforce a 5s
    /// anti-spam window.
    pub fn note_schedule_wake_attempt(
        &self,
        node: &str,
        slug: &str,
        next_run_at: &str,
        now: Instant,
    ) -> bool {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        let key = (node.to_string(), slug.to_string(), next_run_at.to_string());
        if let Some(last) = g.schedule_wake_marks.get(&key) {
            if now.duration_since(*last) < Duration::from_secs(5) {
                return false;
            }
        }
        g.schedule_wake_marks.insert(key, now);
        // keep the map bounded: drop entries older than 10 minutes
        g.schedule_wake_marks
            .retain(|_, t| now.duration_since(*t) < Duration::from_secs(600));
        true
    }

    pub fn apply_heartbeat(&self, hb: Heartbeat) {
        self.apply_heartbeat_at(hb, Instant::now());
    }

    pub fn apply_heartbeat_at(&self, hb: Heartbeat, now: Instant) {
        if self.cfg.enabled() {
            let mine = self.cfg.group_id.as_deref().unwrap_or("");
            if !hb.group_id.is_empty() && hb.group_id != mine {
                return;
            }
        }
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        if hb.node_id == g.node_id {
            if !hb.name.trim().is_empty() {
                g.name = hb.name.clone();
            }
            if !hb.namespace.trim().is_empty() {
                g.namespace = hb.namespace.clone();
            }
            if !hb.public_url.trim().is_empty() {
                g.public_url = hb.public_url.trim_end_matches('/').to_string();
            }
            if hb.state == GroupRuntime::Leader {
                g.epoch = g.epoch.max(hb.epoch);
            }
            return;
        }
        let info = MemberInfo {
            node_id: hb.node_id.clone(),
            name: hb.name.clone(),
            namespace: hb.namespace.clone(),
            public_url: hb.public_url.trim_end_matches('/').to_string(),
            priority: hb.priority,
            role: "member".into(),
            state: hb.state.as_str().into(),
            epoch: hb.epoch,
            responsibilities: hb.responsibilities.clone(),
            last_seen_at: crate::mesh::now_rfc3339(),
        };
        if let Some(pref) = hb.preferred_leader_id.clone().filter(|s| !s.trim().is_empty()) {
            let from_leader = hb.state == GroupRuntime::Leader || Some(&hb.node_id) == g.leader_node_id.as_ref();
            if from_leader {
                g.preferred_leader_id = Some(pref);
            }
        }
        g.members.insert(
            hb.node_id.clone(),
            MemberEntry {
                info,
                last_seen: now,
            },
        );
        for p in &hb.pending {
            g.pending
                .insert((p.namespace.clone(), p.revision_id.clone()), p.clone());
        }
        if hb.state == GroupRuntime::Leader {
            g.leader_node_id = Some(hb.node_id.clone());
            g.epoch = g.epoch.max(hb.epoch);
        }
        g.prune_expired(now);
        // Settled gates re-evaluate on every heartbeat round (leader loss and
        // late better-priority candidates take effect at the next round).
        if g.runtime != GroupRuntime::Electing {
            g.reevaluate(&self.cfg);
        }
    }

    /// Merge a leader discovery snapshot (POST heartbeat response) into the
    /// local directory. Members are stamped seen at `now`.
    pub fn apply_discovery_at(
        &self,
        members: Vec<MemberInfo>,
        leader_node_id: Option<String>,
        epoch: u64,
        now: Instant,
    ) {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        for m in members {
            if m.node_id == g.node_id {
                continue;
            }
            g.members.insert(
                m.node_id.clone(),
                MemberEntry {
                    info: m,
                    last_seen: now,
                },
            );
        }
        if let Some(id) = leader_node_id {
            g.leader_node_id = Some(id);
        }
        g.epoch = g.epoch.max(epoch);
        g.prune_expired(now);
        if g.runtime != GroupRuntime::Electing {
            g.reevaluate(&self.cfg);
        }
    }

    pub fn settle(&self, now: Instant) {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        let settle_window = Duration::from_secs(self.cfg.settle_secs.max(1));
        if g.runtime == GroupRuntime::Electing && now.duration_since(g.started_at) < settle_window {
            return;
        }
        g.prune_expired(now);
        g.reevaluate(&self.cfg);
    }

    pub fn note_work(&self) {
        self.note_work_at(Instant::now());
    }

    pub fn note_work_at(&self, now: Instant) {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        g.last_work_at = Some(now);
        if g.runtime == GroupRuntime::ActiveTemp {
            g.idle_deadline = Some(now + Duration::from_secs(self.cfg.idle_timeout_secs));
        }
    }

    pub fn wake(&self, req: WakeRequest) -> Result<WakeAck, GateError> {
        self.wake_at(req, Instant::now())
    }

    /// Accept a wake for the current epoch: the member becomes `ActiveTemp`
    /// until `now + idle_timeout` (the leader stays `Leader`). A duplicate
    /// `request_id` (within [`WAKE_IDEMPOTENCY_TTL`]) returns the stored ack
    /// verbatim without re-triggering anything. Epoch fencing is checked
    /// first, so a replayed wake under a stale epoch is still rejected.
    pub fn wake_at(&self, req: WakeRequest, now: Instant) -> Result<WakeAck, GateError> {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        if req.epoch != g.epoch {
            return Err(GateError::StaleEpoch { current: g.epoch });
        }
        g.prune_wakes(now);
        if !req.request_id.is_empty() {
            if let Some(rec) = g.wakes.get(&req.request_id) {
                return Ok(rec.ack.clone());
            }
        }
        let deadline = now + Duration::from_secs(self.cfg.idle_timeout_secs);
        if g.runtime != GroupRuntime::Leader {
            g.runtime = GroupRuntime::ActiveTemp;
            g.idle_deadline = Some(deadline);
        }
        let ack = WakeAck {
            status: "ready".into(),
            node_id: g.node_id.clone(),
            state_until: wall_deadline(now, deadline),
        };
        if !req.request_id.is_empty() {
            g.wakes.insert(
                req.request_id.clone(),
                WakeRecord {
                    ack: ack.clone(),
                    seen_at: now,
                },
            );
        }
        Ok(ack)
    }

    /// Ensure this node is awake for `epoch` (idempotent). Unlike `wake_at` it
    /// carries no request_id and never returns a cached ack: it is the local
    /// "I must be active now" guard used before owner-side ingest of a forwarded
    /// group wake and by local self-wake paths (manual/run-now/approve/reject).
    pub fn ensure_awake(&self, epoch: u64) -> Result<(), GateError> {
        self.ensure_awake_at(epoch, Instant::now())
    }

    pub fn ensure_awake_at(&self, epoch: u64, now: Instant) -> Result<(), GateError> {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        if epoch != g.epoch {
            return Err(GateError::StaleEpoch { current: g.epoch });
        }
        if g.runtime != GroupRuntime::Leader {
            g.runtime = GroupRuntime::ActiveTemp;
            g.idle_deadline = Some(now + Duration::from_secs(self.cfg.idle_timeout_secs));
        }
        Ok(())
    }

    pub fn sleep(&self, epoch: u64) -> Result<bool, GateError> {
        self.sleep_at(epoch, Instant::now())
    }

    /// Manual early sleep. Returns true when this call transitioned
    /// `ActiveTemp -> Idle`; sleeping an already-idle member is an
    /// idempotent `Ok(false)`. Refused while work is running, and the
    /// leader never sleeps.
    pub fn sleep_at(&self, epoch: u64, _now: Instant) -> Result<bool, GateError> {
        // Read the counter under the lock: a concurrent `begin_work` either
        // registered before this read (sleep refused) or sees `Idle` after.
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        if epoch != g.epoch {
            return Err(GateError::StaleEpoch { current: g.epoch });
        }
        if g.runtime == GroupRuntime::Leader {
            return Err(GateError::LeaderCannotSleep);
        }
        let running = self.running.load(Ordering::SeqCst);
        if running > 0 {
            return Err(GateError::RunningWork { running });
        }
        if g.runtime == GroupRuntime::ActiveTemp {
            g.runtime = GroupRuntime::Idle;
            g.idle_deadline = None;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Transfer leadership to `target_node_id` (blue/green cutover helper).
    /// The target must be this node or a known live group member. Re-evaluates
    /// election with the preferred leader set; the preferred node wins while it
    /// is alive, otherwise normal priority election applies.
    pub fn promote(&self, target_node_id: &str) -> Result<PersistedGroupState, GateError> {
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        if g.runtime != GroupRuntime::Leader {
            return Err(GateError::NotLeader { state: g.runtime.as_str().into() });
        }
        let target = target_node_id.trim();
        if target.is_empty() {
            return Err(GateError::UnknownMember { node_id: target.to_string() });
        }
        let known = target == g.node_id || g.members.contains_key(target);
        if !known {
            return Err(GateError::UnknownMember { node_id: target.to_string() });
        }
        g.preferred_leader_id = Some(target.to_string());
        g.reevaluate(&self.cfg);
        // If we stepped down, ensure we land in Idle (not ActiveTemp stale).
        if g.runtime != GroupRuntime::Leader && g.runtime != GroupRuntime::ActiveTemp {
            g.runtime = GroupRuntime::Idle;
            g.idle_deadline = None;
        }
        drop(g);
        Ok(self.snapshot())
    }

    pub fn preferred_leader_id(&self) -> Option<String> {
        self.inner.lock().expect("group gate mutex poisoned").preferred_leader_id.clone()
    }

    pub fn try_sleep(&self) -> bool {
        self.try_sleep_at(Instant::now())
    }

    /// Deadline-based sleep using the internal in-flight counter.
    /// Returns true when this call transitioned to `Idle`.
    pub fn try_sleep_at(&self, now: Instant) -> bool {
        self.try_sleep_if_due(now, self.running_work() > 0)
    }

    pub fn try_sleep_if_due(&self, now: Instant, running_work: bool) -> bool {
        // Read the counter under the lock (see `sleep_at`): no `begin_work`
        // increment can slip between this check and the transition.
        let mut g = self.inner.lock().expect("group gate mutex poisoned");
        let running = if running_work {
            1
        } else {
            self.running.load(Ordering::SeqCst)
        };
        g.try_sleep(now, running)
    }

    pub fn snapshot(&self) -> PersistedGroupState {
        let g = self.inner.lock().expect("group gate mutex poisoned");
        PersistedGroupState {
            node_id: g.node_id.clone(),
            group_id: self.cfg.group_id.clone().unwrap_or_default(),
            role: if g.runtime == GroupRuntime::Leader {
                "leader".into()
            } else {
                "member".into()
            },
            leader_node_id: g.leader_node_id.clone(),
            preferred_leader_id: g.preferred_leader_id.clone(),
            epoch: g.epoch,
            state: g.runtime.as_str().into(),
            idle_deadline: g.idle_deadline.map(|d| {
                let remaining = d.saturating_duration_since(Instant::now());
                (chrono::Utc::now() + chrono::Duration::from_std(remaining).unwrap_or_default())
                    .to_rfc3339()
            }),
            updated_at: crate::mesh::now_rfc3339(),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Background: settle-window probe, then a 1s tick loop (idle-deadline checks
// every tick, heartbeat to the leader every HEARTBEAT_INTERVAL). Persists a
// snapshot whenever the gate transitions or the heartbeat round runs.
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
pub struct GroupBackgroundContext {
    pub pool: sqlx::SqlitePool,
    pub mesh: crate::mesh::MeshConfig,
    pub gate: std::sync::Arc<GroupGate>,
    pub http: reqwest::Client,
    pub self_public_url: String,
    pub shutdown: tokio::sync::watch::Receiver<bool>,
}

#[derive(Debug, Deserialize)]
struct PeerGroupIdentity {
    node_id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    host_group: Option<String>,
    #[serde(default)]
    group_priority: Option<i64>,
}

fn auth_value(token: &Option<String>) -> Option<String> {
    token
        .as_ref()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

pub async fn compute_responsibilities(pool: &sqlx::SqlitePool) -> Responsibilities {
    let topics: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT t.name \
         FROM topics t INNER JOIN subscribers s ON s.topic_id = t.id \
         ORDER BY t.name",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();

    let activity_rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT slug, next_run_at FROM activities WHERE status = 'active' ORDER BY slug",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();

    let pipelines: Vec<String> =
        sqlx::query_scalar("SELECT slug FROM pipelines WHERE enabled = 1 ORDER BY slug")
            .fetch_all(pool)
            .await
            .unwrap_or_default();

    Responsibilities {
        topics,
        activities: activity_rows
            .into_iter()
            .map(|(slug, next_run_at)| ActivityDigest { slug, next_run_at })
            .collect(),
        pipelines,
    }
}

async fn probe_urls(ctx: &GroupBackgroundContext) -> Vec<String> {
    let mut urls: Vec<String> = Vec::new();
    let mut push = |raw: &str| {
        let u = raw.trim().trim_end_matches('/').to_string();
        if !u.is_empty() && u != ctx.self_public_url.trim_end_matches('/') && !urls.contains(&u) {
            urls.push(u);
        }
    };
    if let Ok(peers) = crate::db::mesh::list_peers(&ctx.pool).await {
        for p in &peers {
            push(&p.base_url);
        }
    }
    let registry = crate::mesh_sync::registry_path(&ctx.mesh);
    for e in crate::mesh_sync::read_local_registry(&registry) {
        push(&e.base_url);
    }
    for u in &ctx.mesh.peers {
        push(u);
    }
    urls
}

async fn probe_peer_identity(
    http: &reqwest::Client,
    base_url: &str,
    token: &Option<String>,
) -> Option<PeerGroupIdentity> {
    let mut req = http.get(format!("{base_url}/mesh/identity"));
    if let Some(t) = auth_value(token) {
        req = req.header("x-mesh-token", t);
    }
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.json::<PeerGroupIdentity>().await.ok()
}

async fn persist_snapshot(ctx: &GroupBackgroundContext) {
    let snap = ctx.gate.snapshot();
    if let Err(e) = crate::db::mesh::save_group_state(&ctx.pool, &snap).await {
        warn!(error = %e, "mesh group: failed to persist snapshot");
    }
}

async fn post_member_wake(
    ctx: &GroupBackgroundContext,
    target: &MemberInfo,
    req: &WakeRequest,
) -> Result<(), String> {
    let base = target.public_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err("member has no public_url".to_string());
    }
    let mut http_req = ctx
        .http
        .post(format!("{base}/mesh/group/wake"))
        .json(req);
    if let Some(t) = auth_value(&ctx.mesh.token) {
        http_req = http_req.header("x-mesh-token", t);
    }
    let resp = http_req.send().await.map_err(|e| e.to_string())?;
    if resp.status().is_success() || resp.status().as_u16() == 409 {
        // 409 stale_epoch is surfaced by caller context; treat as delivered response.
        Ok(())
    } else {
        Err(format!("member responded {}", resp.status()))
    }
}

async fn run_schedule_wakes(ctx: &GroupBackgroundContext) {
    if ctx.gate.state() != GroupRuntime::Leader {
        return;
    }
    let now_chrono = chrono::Utc::now();
    let now_inst = Instant::now();
    let epoch = ctx.gate.epoch();
    let mut missed: Vec<MissedSchedule> = Vec::new();

    for member in ctx.gate.directory() {
        for act in &member.responsibilities.activities {
            let Some(next_run_at) = act.next_run_at.as_deref() else {
                continue;
            };
            let Ok(next) = chrono::DateTime::parse_from_rfc3339(next_run_at) else {
                continue;
            };
            let next_utc = next.with_timezone(&chrono::Utc);
            let secs_until = (next_utc - now_chrono).num_seconds();
            if secs_until > 5 {
                continue;
            }
            let secs_after = (now_chrono - next_utc).num_seconds();
            if secs_after > 60 {
                missed.push(MissedSchedule {
                    node_id: member.node_id.clone(),
                    slug: act.slug.clone(),
                    next_run_at: next_run_at.to_string(),
                });
                continue;
            }
            // due window: [next_run_at-5s, next_run_at+60s]
            if !ctx.gate.note_schedule_wake_attempt(
                &member.node_id,
                &act.slug,
                next_run_at,
                now_inst,
            ) {
                continue;
            }
            let request_id = format!(
                "sched:{}:{}:{}:{}",
                member.node_id,
                act.slug,
                next_run_at,
                now_chrono.timestamp_millis()
            );
            let wake = WakeRequest {
                reason: WakeReason::Schedule,
                responsibility: format!("activity:{}", act.slug),
                request_id,
                epoch,
            };
            if member.node_id == ctx.gate.node_id() {
                let _ = ctx.gate.wake(wake);
            } else {
                if member.public_url.trim().is_empty() {
                    continue;
                }
                match post_member_wake(ctx, &member, &wake).await {
                    Ok(()) => {}
                    Err(e) => {
                        warn!(
                            error = %e,
                            node = %member.node_id,
                            slug = %act.slug,
                            "mesh group: schedule wake failed"
                        );
                    }
                }
            }
        }
    }

    ctx.gate.set_missed_schedules(missed);
}

pub async fn run_group_background(ctx: GroupBackgroundContext) {
    let cfg = ctx.gate.config().clone();
    let Some(group_id) = cfg.group_id.clone().filter(|s| !s.trim().is_empty()) else {
        return;
    };
    let self_node_id = ctx.gate.node_id();
    let heartbeat_secs = cfg.heartbeat_secs.max(1);

    // Re-anchor the settle window at the first background tick: the gate was
    // built in main() before the listener existed, and a slow boot must not
    // expire the window before peers were ever probed.
    ctx.gate.begin_settle(Instant::now());

    // Settle window: probe known peers via /mesh/identity until settle window
    // elapses (gate.started_at is the clock source), then settle.
    loop {
        let mut shutdown = ctx.shutdown.clone();
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() { return; }
            }
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
        for url in probe_urls(&ctx).await {
            if let Some(id) = probe_peer_identity(&ctx.http, &url, &ctx.mesh.token).await {
                if id.host_group.as_deref() == Some(group_id.as_str()) && id.node_id != self_node_id
                {
                    ctx.gate.apply_heartbeat(Heartbeat {
                        node_id: id.node_id,
                        name: id.name,
                        namespace: id.namespace,
                        public_url: url.clone(),
                        group_id: group_id.clone(),
                        priority: id
                            .group_priority
                            .unwrap_or(crate::mesh::DEFAULT_GROUP_PRIORITY),
                        epoch: 0,
                        state: GroupRuntime::Electing,
                        responsibilities: Responsibilities::default(),
                        pending: vec![],
                        preferred_leader_id: None,
                    });
                }
            }
        }
        ctx.gate.settle(Instant::now());
        if ctx.gate.state() != GroupRuntime::Electing {
            break;
        }
    }
    persist_snapshot(&ctx).await;

    // Tick loop (1s): idle-deadline checks every tick; schedule wakes run
    // every tick on the leader; heartbeat round every heartbeat_secs ticks.
    let mut ticks: u64 = 0;
    loop {
        let mut shutdown = ctx.shutdown.clone();
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() { return; }
            }
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
        if ctx.gate.try_sleep_at(Instant::now()) {
            persist_snapshot(&ctx).await;
        }
        ticks += 1;

        let is_leader = ctx.gate.state() == GroupRuntime::Leader;
        if is_leader {
            run_schedule_wakes(&ctx).await;
        }

        if ticks % heartbeat_secs != 0 {
            continue;
        }

        // Refresh self responsibilities (real DB digest) on every heartbeat round.
        let resp = compute_responsibilities(&ctx.pool).await;
        ctx.gate.set_self_responsibilities(resp.clone());

        ctx.gate.settle(Instant::now());
        if ctx.gate.state() == GroupRuntime::Leader {
            persist_snapshot(&ctx).await;
            continue;
        }
        let Some(leader) = ctx.gate.leader() else {
            continue;
        };
        if leader.node_id == self_node_id || leader.public_url.trim().is_empty() {
            continue;
        }
        let mut hb = Heartbeat {
            node_id: self_node_id.clone(),
            name: String::new(),
            namespace: String::new(),
            public_url: ctx.self_public_url.clone(),
            group_id: group_id.clone(),
            priority: cfg.priority,
            epoch: ctx.gate.epoch(),
            state: ctx.gate.state(),
            responsibilities: resp,
            pending: ctx.gate.pending(),
            preferred_leader_id: ctx.gate.preferred_leader_id(),
        };
        // Fill identity fields from the gate's own directory entry.
        if let Some(me) = ctx
            .gate
            .directory()
            .into_iter()
            .find(|m| m.node_id == self_node_id)
        {
            if !me.name.is_empty() {
                hb.name = me.name;
            }
            if !me.namespace.is_empty() {
                hb.namespace = me.namespace;
            }
        }
        let mut req = ctx
            .http
            .post(format!(
                "{}/mesh/group/heartbeat",
                leader.public_url.trim_end_matches('/')
            ))
            .json(&hb);
        if let Some(t) = auth_value(&ctx.mesh.token) {
            req = req.header("x-mesh-token", t);
        }
        match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(v) = resp.json::<serde_json::Value>().await {
                    let epoch = v.get("epoch").and_then(|e| e.as_u64()).unwrap_or(0);
                    let leader_id = v
                        .get("leader")
                        .and_then(|l| l.get("node_id"))
                        .and_then(|n| n.as_str())
                        .map(ToOwned::to_owned);
                    let members: Vec<MemberInfo> = v
                        .get("members")
                        .and_then(|m| serde_json::from_value(m.clone()).ok())
                        .unwrap_or_default();
                    ctx.gate
                        .apply_discovery_at(members, leader_id, epoch, Instant::now());
                }
            }
            Ok(resp) => {
                warn!(status = %resp.status(), leader = %leader.node_id, "mesh group: heartbeat rejected");
            }
            Err(e) => {
                warn!(error = %e, leader = %leader.node_id, "mesh group: heartbeat failed");
            }
        }
        persist_snapshot(&ctx).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn cfg(priority: i64) -> MeshGroupConfig {
        MeshGroupConfig {
            group_id: Some("host-1".into()),
            priority,
            idle_timeout_secs: 120,
            settle_secs: 10,
            heartbeat_secs: 5,
        }
    }

    fn hb(node_id: &str, priority: i64, epoch: u64, state: GroupRuntime) -> Heartbeat {
        Heartbeat {
            node_id: node_id.into(),
            name: format!("name-{node_id}"),
            namespace: format!("ns-{node_id}"),
            public_url: format!("http://127.0.0.1/{node_id}"),
            group_id: "host-1".into(),
            priority,
            epoch,
            state,
            responsibilities: Responsibilities::default(),
            pending: vec![],
            preferred_leader_id: None,
        }
    }

    fn cand(node_id: &str, priority: i64) -> Candidate {
        Candidate {
            node_id: node_id.into(),
            priority,
        }
    }

    #[test]
    fn elect_leader_picks_lowest_priority_then_node_id() {
        // ANTES: no candidates -> no leader.
        assert_eq!(elect_leader(&[]), None);
        // Single candidate wins.
        assert_eq!(elect_leader(&[cand("only", 50)]), Some("only".to_string()));
        // Priority dominates node_id order.
        assert_eq!(
            elect_leader(&[cand("aaa", 200), cand("zzz", 10)]),
            Some("zzz".to_string())
        );
        // Tie on priority -> node_id ASC.
        assert_eq!(
            elect_leader(&[
                cand("node-b", 100),
                cand("node-a", 100),
                cand("node-c", 100)
            ]),
            Some("node-a".to_string())
        );
        // Input order does not matter (deterministic).
        assert_eq!(
            elect_leader(&[
                cand("node-c", 100),
                cand("node-a", 100),
                cand("node-b", 100)
            ]),
            Some("node-a".to_string())
        );
    }

    fn wake_req(request_id: &str, epoch: u64) -> WakeRequest {
        WakeRequest {
            reason: WakeReason::Manual,
            responsibility: "topic:movies".into(),
            request_id: request_id.into(),
            epoch,
        }
    }

    /// Gate settled as an idle member under leader "peer-best" (epoch 3).
    fn idle_member_gate() -> (GroupGate, Instant) {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(200),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        gate.apply_heartbeat_at(hb("peer-best", 10, 3, GroupRuntime::Leader), t0);
        let t11 = t0 + Duration::from_secs(11);
        gate.settle(t11);
        assert_eq!(gate.state_at(t11), GroupRuntime::Idle);
        (gate, t11)
    }

    #[test]
    fn gate_starts_electing_and_blocks_execution_until_settled() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(100),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        // ANTES: electing, nobody known, zero epoch — execution gated.
        assert_eq!(gate.state_at(t0), GroupRuntime::Electing);
        assert_eq!(gate.epoch(), 0);
        assert!(gate.leader_at(t0).is_none());
        assert!(!gate.allows_execution_at(t0));

        gate.apply_heartbeat_at(hb("peer-best", 10, 3, GroupRuntime::Leader), t0);
        gate.settle(t0 + Duration::from_secs(11));
        // DEPOIS: settled as member (idle) — still gated, leader/epoch learned.
        let t11 = t0 + Duration::from_secs(11);
        assert_eq!(gate.state_at(t11), GroupRuntime::Idle);
        assert!(!gate.allows_execution_at(t11));
        assert_eq!(gate.leader_at(t11).unwrap().node_id, "peer-best");
        assert_eq!(gate.epoch(), 3);
    }

    #[test]
    fn settle_stays_electing_before_window_then_self_best_becomes_leader() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(10),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        gate.apply_heartbeat_at(hb("peer-worse", 200, 0, GroupRuntime::Electing), t0);

        // DURANTE: before the 10s settle window ends it must remain Electing.
        let t9 = t0 + Duration::from_secs(9);
        gate.settle(t9);
        assert_eq!(gate.state_at(t9), GroupRuntime::Electing);
        assert!(gate.leader_at(t9).is_none());

        // DEPOIS: window elapsed, self is best priority -> Leader with a fresh epoch (max seen + 1).
        let t11 = t0 + Duration::from_secs(11);
        gate.settle(t11);
        assert_eq!(gate.state_at(t11), GroupRuntime::Leader);
        let leader = gate.leader_at(t11).expect("self leader");
        assert_eq!(leader.node_id, "self");
        assert_eq!(leader.role, "leader");
        assert_eq!(gate.epoch(), 1);
        assert!(gate.allows_execution_at(t11));
    }

    #[test]
    fn settle_tie_breaks_by_node_id() {
        let t0 = Instant::now();
        // Self "zzz" ties on priority with "aaa": peer wins by node_id.
        let gate = GroupGate::new(
            cfg(100),
            "zzz".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        gate.apply_heartbeat_at(hb("aaa", 100, 0, GroupRuntime::Electing), t0);
        let t11 = t0 + Duration::from_secs(11);
        gate.settle(t11);
        assert_eq!(gate.state_at(t11), GroupRuntime::Idle);
        assert_eq!(gate.leader_at(t11).unwrap().node_id, "aaa");
    }

    #[test]
    fn directory_expires_members_older_than_ttl() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(100),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        gate.apply_heartbeat_at(hb("peer-1", 50, 0, GroupRuntime::Electing), t0);

        // DURANTE: within the 15s TTL the member is present (positive) and self present.
        let at14 = gate.directory_at(t0 + Duration::from_secs(14));
        let ids14: Vec<&str> = at14.iter().map(|m| m.node_id.as_str()).collect();
        assert!(
            ids14.contains(&"peer-1"),
            "member within TTL must be listed: {ids14:?}"
        );
        assert!(ids14.contains(&"self"));

        // DEPOIS: past TTL the member is gone (negative), self remains.
        let at16 = gate.directory_at(t0 + Duration::from_secs(16));
        let ids16: Vec<&str> = at16.iter().map(|m| m.node_id.as_str()).collect();
        assert!(
            !ids16.contains(&"peer-1"),
            "expired member must be dropped: {ids16:?}"
        );
        assert!(ids16.contains(&"self"), "self is always listed: {ids16:?}");
    }

    #[test]
    fn leader_loss_reelects_next_priority() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(300),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        gate.apply_heartbeat_at(hb("leader-1", 10, 5, GroupRuntime::Leader), t0);
        gate.apply_heartbeat_at(hb("next-2", 100, 0, GroupRuntime::Electing), t0);
        let t11 = t0 + Duration::from_secs(11);
        gate.settle(t11);
        assert_eq!(gate.leader_at(t11).unwrap().node_id, "leader-1");
        assert_eq!(gate.state_at(t11), GroupRuntime::Idle);

        // leader-1 goes silent; next-2 keeps heartbeating.
        let t20 = t0 + Duration::from_secs(20);
        gate.apply_heartbeat_at(hb("next-2", 100, 0, GroupRuntime::Electing), t20);
        let t21 = t0 + Duration::from_secs(21);
        gate.settle(t21);
        // DEPOIS: leader-1 expired (>15s) -> next-2 is the new leader, self stays idle.
        assert_eq!(gate.leader_at(t21).unwrap().node_id, "next-2");
        assert_eq!(gate.state_at(t21), GroupRuntime::Idle);
        let ids: Vec<String> = gate
            .directory_at(t21)
            .into_iter()
            .map(|m| m.node_id)
            .collect();
        assert!(
            !ids.iter().any(|i| i == "leader-1"),
            "dead leader must leave directory: {ids:?}"
        );
    }

    #[test]
    fn better_priority_peer_steps_incumbent_leader_down() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(200),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        let t11 = t0 + Duration::from_secs(11);
        gate.settle(t11);
        assert_eq!(gate.state_at(t11), GroupRuntime::Leader);

        // A better-priority node appears (late boot): next heartbeat round steps self down.
        let t12 = t0 + Duration::from_secs(12);
        gate.apply_heartbeat_at(hb("late-better", 10, 0, GroupRuntime::Electing), t12);
        assert_eq!(gate.state_at(t12), GroupRuntime::Idle);
        assert_eq!(gate.leader_at(t12).unwrap().node_id, "late-better");
        assert!(
            !gate.allows_execution_at(t12),
            "stepped-down incumbent is an idle member: execution gated"
        );
    }

    #[test]
    fn foreign_group_heartbeat_is_ignored_and_pending_is_merged() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(100),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );

        let mut foreign = hb("alien", 1, 9, GroupRuntime::Leader);
        foreign.group_id = "other-host".into();
        gate.apply_heartbeat_at(foreign, t0);
        let dir = gate.directory_at(t0);
        assert!(
            dir.iter().all(|m| m.node_id != "alien"),
            "foreign-group member must not enter the directory"
        );
        assert_eq!(gate.epoch(), 0, "foreign epoch must not be adopted");

        let mut mine = hb("peer-1", 50, 0, GroupRuntime::Electing);
        mine.pending = vec![PendingKey {
            namespace: "ns-peer-1".into(),
            revision_id: "rev-9".into(),
            owner_node_id: "peer-1".into(),
            since: Some("2026-12-07T00:00:00Z".into()),
        }];
        gate.apply_heartbeat_at(mine, t0);
        let pending = gate.pending();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].namespace, "ns-peer-1");
        assert_eq!(pending[0].revision_id, "rev-9");
        assert_eq!(pending[0].owner_node_id, "peer-1");
    }

    #[test]
    fn responsibilities_round_trip_through_heartbeat() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(100),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        let mut m = hb("peer-1", 50, 0, GroupRuntime::Electing);
        m.responsibilities = Responsibilities {
            topics: vec!["movies".into(), "anime".into()],
            activities: vec![ActivityDigest {
                slug: "tick".into(),
                next_run_at: Some("2026-12-07T01:00:00Z".into()),
            }],
            pipelines: vec!["pipe-a".into()],
        };
        gate.apply_heartbeat_at(m.clone(), t0);
        let dir = gate.directory_at(t0);
        let peer = dir
            .iter()
            .find(|x| x.node_id == "peer-1")
            .expect("peer in directory");
        assert_eq!(peer.responsibilities.topics.len(), 2);
        assert_eq!(peer.responsibilities.activities[0].slug, "tick");
        assert_eq!(peer.responsibilities.pipelines, vec!["pipe-a".to_string()]);

        // Heartbeat itself is serde-shaped for the wire.
        let json = serde_json::to_value(&m).expect("heartbeat json");
        assert_eq!(json["group_id"], "host-1");
        assert_eq!(json["state"], "electing");
        let back: Heartbeat = serde_json::from_value(json).expect("heartbeat round-trip");
        assert_eq!(back, m);
    }

    #[test]
    fn note_work_on_electing_does_not_open_gate() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(100),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        gate.note_work_at(t0);
        assert!(!gate.allows_execution_at(t0));
        assert_eq!(gate.state_at(t0), GroupRuntime::Electing);
    }

    #[test]
    fn begin_settle_reanchors_the_window() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(10),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        // Slow boot: background re-anchors at its first tick (t0+100s here).
        gate.begin_settle(t0 + Duration::from_secs(100));
        let t105 = t0 + Duration::from_secs(105);
        gate.settle(t105);
        assert_eq!(
            gate.state_at(t105),
            GroupRuntime::Electing,
            "5s after re-anchor the window must still be open"
        );
        let t111 = t0 + Duration::from_secs(111);
        gate.settle(t111);
        assert_eq!(gate.state_at(t111), GroupRuntime::Leader);
    }

    #[test]
    fn wake_moves_idle_to_active_temp_until_deadline() {
        let (gate, t11) = idle_member_gate();
        // ANTES: idle, gated.
        assert!(!gate.allows_execution_at(t11));

        let ack = gate
            .wake_at(wake_req("req-1", 3), t11)
            .expect("wake accepted");
        assert_eq!(ack.status, "ready");
        assert_eq!(ack.node_id, "self");
        assert!(!ack.state_until.is_empty());

        // DURANTE: active temp, allowed, still active just before the deadline.
        assert_eq!(gate.state_at(t11), GroupRuntime::ActiveTemp);
        assert!(gate.allows_execution_at(t11));
        let before_deadline = t11 + Duration::from_secs(119);
        assert!(!gate.try_sleep_at(before_deadline), "deadline not due yet");
        assert_eq!(gate.state_at(before_deadline), GroupRuntime::ActiveTemp);
    }

    #[test]
    fn duplicate_wake_returns_same_ack_without_retriggering() {
        let (gate, t11) = idle_member_gate();
        let ack1 = gate.wake_at(wake_req("req-1", 3), t11).expect("first wake");
        // Sleep again after the deadline.
        let t_sleep = t11 + Duration::from_secs(121);
        assert!(gate.try_sleep_at(t_sleep));
        assert_eq!(gate.state_at(t_sleep), GroupRuntime::Idle);

        // DURANTE/DEPOIS duplicate: same ack verbatim, still idle (no re-wake).
        let t_dup = t11 + Duration::from_secs(122);
        let ack2 = gate
            .wake_at(wake_req("req-1", 3), t_dup)
            .expect("duplicate wake");
        assert_eq!(ack2, ack1);
        assert_eq!(gate.state_at(t_dup), GroupRuntime::Idle);
        assert!(!gate.allows_execution_at(t_dup));
    }

    #[test]
    fn wake_record_pruned_after_ten_minutes() {
        let (gate, t11) = idle_member_gate();
        gate.wake_at(wake_req("req-1", 3), t11).expect("wake");
        let t_sleep = t11 + Duration::from_secs(121);
        assert!(gate.try_sleep_at(t_sleep));
        // After the 10 min idempotency TTL the same request_id wakes again.
        let t_later = t11 + Duration::from_secs(700);
        gate.wake_at(wake_req("req-1", 3), t_later)
            .expect("wake after prune");
        assert_eq!(gate.state_at(t_later), GroupRuntime::ActiveTemp);
    }

    #[test]
    fn stale_epoch_wake_and_sleep_are_rejected() {
        let (gate, t11) = idle_member_gate();
        // ANTES: idle at epoch 3.
        let err = gate
            .wake_at(wake_req("req-x", 2), t11)
            .expect_err("old epoch");
        assert_eq!(err, GateError::StaleEpoch { current: 3 });
        let err = gate
            .wake_at(wake_req("req-y", 99), t11)
            .expect_err("future epoch");
        assert_eq!(err, GateError::StaleEpoch { current: 3 });
        // DEPOIS: nothing changed (negative: no state change, no ack recorded).
        assert_eq!(gate.state_at(t11), GroupRuntime::Idle);
        assert!(!gate.allows_execution_at(t11));

        let err = gate.sleep_at(2, t11).expect_err("stale sleep");
        assert_eq!(err, GateError::StaleEpoch { current: 3 });
    }

    #[test]
    fn note_work_extends_the_deadline() {
        let (gate, t11) = idle_member_gate();
        gate.wake_at(wake_req("req-1", 3), t11).expect("wake");
        // Work at +100s pushes the deadline to +220s.
        gate.note_work_at(t11 + Duration::from_secs(100));
        let t121 = t11 + Duration::from_secs(121);
        assert!(!gate.try_sleep_at(t121), "extended deadline must hold");
        assert_eq!(gate.state_at(t121), GroupRuntime::ActiveTemp);
        let t221 = t11 + Duration::from_secs(221);
        assert!(
            gate.try_sleep_at(t221),
            "extended deadline eventually expires"
        );
        assert_eq!(gate.state_at(t221), GroupRuntime::Idle);
    }

    #[test]
    fn running_work_blocks_sleep_until_drained() {
        let (gate, t11) = idle_member_gate();
        gate.wake_at(wake_req("req-1", 3), t11).expect("wake");
        let guard = gate.track_work();
        assert_eq!(gate.running_work(), 1);

        let t_due = t11 + Duration::from_secs(121);
        assert!(!gate.try_sleep_at(t_due), "running work must block sleep");
        assert_eq!(gate.state_at(t_due), GroupRuntime::ActiveTemp);

        drop(guard);
        assert_eq!(gate.running_work(), 0);
        assert!(gate.try_sleep_at(t_due), "drained: sleep now allowed");
        assert_eq!(gate.state_at(t_due), GroupRuntime::Idle);
    }

    #[test]
    fn leader_never_sleeps_and_wake_on_leader_is_ready() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(10),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        let t11 = t0 + Duration::from_secs(11);
        gate.settle(t11);
        assert_eq!(gate.state_at(t11), GroupRuntime::Leader);
        let epoch = gate.epoch();

        assert!(!gate.try_sleep_at(t11 + Duration::from_secs(10_000)));
        assert_eq!(gate.state_at(t11), GroupRuntime::Leader);
        assert_eq!(
            gate.sleep_at(epoch, t11)
                .expect_err("leader sleep rejected"),
            GateError::LeaderCannotSleep
        );

        let ack = gate
            .wake_at(wake_req("req-leader", epoch), t11)
            .expect("leader wake");
        assert_eq!(ack.status, "ready");
        assert_eq!(gate.state_at(t11), GroupRuntime::Leader);
        assert!(gate.allows_execution_at(t11));
    }

    #[test]
    fn manual_sleep_transitions_and_running_work_rejected() {
        let (gate, t11) = idle_member_gate();
        // Already idle: idempotent no-op success.
        assert_eq!(gate.sleep_at(3, t11), Ok(false));
        assert_eq!(gate.state_at(t11), GroupRuntime::Idle);

        gate.wake_at(wake_req("req-1", 3), t11).expect("wake");
        let guard = gate.track_work();
        let err = gate
            .sleep_at(3, t11)
            .expect_err("running work blocks manual sleep");
        assert_eq!(err, GateError::RunningWork { running: 1 });
        assert_eq!(gate.state_at(t11), GroupRuntime::ActiveTemp);

        drop(guard);
        assert_eq!(gate.sleep_at(3, t11), Ok(true));
        assert_eq!(gate.state_at(t11), GroupRuntime::Idle);
        assert!(!gate.allows_execution_at(t11));
    }

    #[test]
    fn config_defaults_and_enabled() {
        let d = MeshGroupConfig::default();
        assert_eq!(d.group_id, None);
        assert_eq!(d.priority, 100);
        assert_eq!(d.idle_timeout_secs, 120);
        assert!(!d.enabled());
        assert!(cfg(5).enabled());
        assert!(!MeshGroupConfig {
            group_id: Some("   ".into()),
            ..Default::default()
        }
        .enabled());
    }

    #[tokio::test]
    async fn db_group_state_and_pending_round_trip() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("test.db");
        let pool = crate::db::init(path.to_str().unwrap())
            .await
            .expect("init db");

        // ANTES: nothing persisted.
        assert!(crate::db::mesh::load_group_state(&pool)
            .await
            .expect("load empty")
            .is_none());
        assert!(crate::db::mesh::list_pending(&pool)
            .await
            .expect("pending empty")
            .is_empty());

        let state = PersistedGroupState {
            node_id: "self".into(),
            group_id: "host-1".into(),
            role: "leader".into(),
            leader_node_id: Some("self".into()),
            preferred_leader_id: None,
            epoch: 7,
            state: "leader".into(),
            idle_deadline: None,
            updated_at: "2026-12-07T00:00:00Z".into(),
        };
        crate::db::mesh::save_group_state(&pool, &state)
            .await
            .expect("save");
        // Idempotent re-save (migration + upsert pattern).
        crate::db::mesh::save_group_state(&pool, &state)
            .await
            .expect("save again");
        let loaded = crate::db::mesh::load_group_state(&pool)
            .await
            .expect("load")
            .expect("row present");
        assert_eq!(loaded, state);

        let key = PendingKey {
            namespace: "ns-peer-1".into(),
            revision_id: "rev-9".into(),
            owner_node_id: "peer-1".into(),
            since: Some("2026-12-07T00:00:00Z".into()),
        };
        crate::db::mesh::upsert_pending(&pool, &key)
            .await
            .expect("upsert pending");
        crate::db::mesh::upsert_pending(&pool, &key)
            .await
            .expect("upsert pending again");
        let rows = crate::db::mesh::list_pending(&pool)
            .await
            .expect("list pending");
        assert_eq!(
            rows.len(),
            1,
            "same (namespace, revision_id) must stay one row"
        );
        assert_eq!(rows[0].namespace, "ns-peer-1");
        assert_eq!(rows[0].revision_id, "rev-9");
        assert_eq!(rows[0].owner_node_id, "peer-1");

        assert!(crate::db::mesh::delete_pending(&pool, "ns-peer-1", "rev-9")
            .await
            .expect("delete pending"));
        assert!(
            !crate::db::mesh::delete_pending(&pool, "ns-peer-1", "rev-9")
                .await
                .expect("delete again")
        );
        assert!(crate::db::mesh::list_pending(&pool)
            .await
            .expect("list after delete")
            .is_empty());
    }
}
