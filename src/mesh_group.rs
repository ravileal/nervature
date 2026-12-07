//! Host-group foundation (Task 1, shadow mode): election, settle window,
//! heartbeat directory with TTL. Execution gating is Task 2 —
//! `allows_execution()` always returns true here.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tracing::warn;

use crate::mesh::MeshGroupConfig;

pub const SETTLE_WINDOW: Duration = Duration::from_secs(10);
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
pub const DIRECTORY_TTL: Duration = Duration::from_secs(15);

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

#[derive(Debug)]
struct GroupInner {
    node_id: String,
    name: String,
    namespace: String,
    public_url: String,
    runtime: GroupRuntime,
    epoch: u64,
    leader_node_id: Option<String>,
    members: BTreeMap<String, MemberEntry>,
    pending: BTreeMap<(String, String), PendingKey>,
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
        let winner = elect_leader(&self.candidates(cfg));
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
            responsibilities: Responsibilities::default(),
            last_seen_at: crate::mesh::now_rfc3339(),
        }
    }
}

/// Runtime gate for one node. In Task 1 this is shadow-only:
/// `allows_execution()` always returns true; real claim gating lands in Task 2.
pub struct GroupGate {
    cfg: MeshGroupConfig,
    inner: Mutex<GroupInner>,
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
                members: BTreeMap::new(),
                pending: BTreeMap::new(),
                started_at: Instant::now(),
                idle_deadline: None,
                last_work_at: None,
            }),
        }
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

    /// Task 1 (shadow): always true. Task 2 replaces this with real gating.
    pub fn allows_execution(&self) -> bool {
        true
    }

    pub fn allows_execution_at(&self, _now: Instant) -> bool {
        true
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
        if g.runtime == GroupRuntime::Electing && now.duration_since(g.started_at) < SETTLE_WINDOW {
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
// Background: settle-window probe, then 5s heartbeat loop to the leader.
// Shadow only in Task 1 — persists snapshots and maintains the directory,
// never gates execution.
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

pub async fn run_group_background(ctx: GroupBackgroundContext) {
    let cfg = ctx.gate.config().clone();
    let Some(group_id) = cfg.group_id.clone().filter(|s| !s.trim().is_empty()) else {
        return;
    };
    let self_node_id = ctx.gate.node_id();

    // Settle window: probe known peers via /mesh/identity until SETTLE_WINDOW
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

    // Heartbeat loop (5s): leader refreshes its persisted snapshot; members
    // heartbeat to the leader and merge the discovery in the response.
    loop {
        let mut shutdown = ctx.shutdown.clone();
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() { return; }
            }
            _ = tokio::time::sleep(HEARTBEAT_INTERVAL) => {}
        }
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
        let hb = Heartbeat {
            node_id: self_node_id.clone(),
            name: String::new(),
            namespace: String::new(),
            public_url: ctx.self_public_url.clone(),
            group_id: group_id.clone(),
            priority: cfg.priority,
            epoch: ctx.gate.epoch(),
            state: ctx.gate.state(),
            responsibilities: Responsibilities::default(),
            pending: ctx.gate.pending(),
        };
        // Fill identity fields from the gate's own directory entry.
        let mut hb = hb;
        if let Some(me) = ctx
            .gate
            .directory()
            .into_iter()
            .find(|m| m.node_id == self_node_id)
        {
            hb.name = me.name;
            hb.namespace = me.namespace;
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

    #[test]
    fn gate_starts_electing_and_shadow_allows_execution_in_every_state() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(100),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        // ANTES: electing, nobody known, zero epoch.
        assert_eq!(gate.state_at(t0), GroupRuntime::Electing);
        assert_eq!(gate.epoch(), 0);
        assert!(gate.leader_at(t0).is_none());
        // DURANTE (shadow): even while electing, execution is allowed in Task 1.
        assert!(gate.allows_execution_at(t0));

        gate.apply_heartbeat_at(hb("peer-best", 10, 3, GroupRuntime::Leader), t0);
        gate.settle(t0 + Duration::from_secs(11));
        // DEPOIS: settled as member (idle), leader learned, epoch adopted — still allowed (shadow).
        let t11 = t0 + Duration::from_secs(11);
        assert_eq!(gate.state_at(t11), GroupRuntime::Idle);
        assert!(gate.allows_execution_at(t11));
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
            gate.allows_execution_at(t12),
            "shadow: step-down must not gate in Task 1"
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
    fn note_work_is_noop_for_gating_in_shadow_mode() {
        let t0 = Instant::now();
        let gate = GroupGate::new(
            cfg(100),
            "self".into(),
            "ns-self".into(),
            PersistedGroupState::default(),
        );
        gate.note_work_at(t0);
        assert!(gate.allows_execution_at(t0));
        assert_eq!(gate.state_at(t0), GroupRuntime::Electing);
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
