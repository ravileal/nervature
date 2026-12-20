use chrono::Utc;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

use crate::routes::{ActivityConfig, EventsConfig, PipelineConfig, Producer, TopicConfig};

pub const MESH_SCHEMA_VERSION: i64 = 1;

pub fn is_schema_supported(v: i64) -> bool {
    v == MESH_SCHEMA_VERSION
}

pub const DEFAULT_GROUP_PRIORITY: i64 = 100;
pub const DEFAULT_GROUP_IDLE_TIMEOUT_SECS: u64 = 120;
pub const DEFAULT_GROUP_SETTLE_SECS: u64 = 10;
pub const DEFAULT_GROUP_HEARTBEAT_SECS: u64 = 5;

fn default_group_priority() -> i64 {
    DEFAULT_GROUP_PRIORITY
}

fn default_group_idle_timeout_secs() -> u64 {
    DEFAULT_GROUP_IDLE_TIMEOUT_SECS
}

fn default_group_settle_secs() -> u64 {
    DEFAULT_GROUP_SETTLE_SECS
}

fn default_group_heartbeat_secs() -> u64 {
    DEFAULT_GROUP_HEARTBEAT_SECS
}

/// Opt-in host-group mode (leader + idle members on one host).
///
/// Enabled only when `group_id` is set via `--mesh-host-group`; without it,
/// behavior is byte-identical to a plain mesh node.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MeshGroupConfig {
    #[serde(default)]
    pub group_id: Option<String>,
    #[serde(default = "default_group_priority")]
    pub priority: i64,
    #[serde(default = "default_group_idle_timeout_secs")]
    pub idle_timeout_secs: u64,
    /// Seconds to wait probing peers before the first election settles.
    /// Not a CLI flag (defaults 10); tests override to keep runs fast.
    #[serde(default = "default_group_settle_secs")]
    pub settle_secs: u64,
    /// Leader/member heartbeat cadence in seconds (default 5). Not a CLI flag.
    #[serde(default = "default_group_heartbeat_secs")]
    pub heartbeat_secs: u64,
}

impl Default for MeshGroupConfig {
    fn default() -> Self {
        Self {
            group_id: None,
            priority: DEFAULT_GROUP_PRIORITY,
            idle_timeout_secs: DEFAULT_GROUP_IDLE_TIMEOUT_SECS,
            settle_secs: DEFAULT_GROUP_SETTLE_SECS,
            heartbeat_secs: DEFAULT_GROUP_HEARTBEAT_SECS,
        }
    }
}

impl MeshGroupConfig {
    pub fn enabled(&self) -> bool {
        has_value(&self.group_id)
    }
}

/// Mesh configuration derived from CLI flags / env.
///
/// Conservative enablement: mesh is considered enabled only when an explicit
/// `--mesh-name` or `--mesh-token` is provided. A bare namespace/peer/public_url
/// without identity material is not enough to turn mesh on.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MeshConfig {
    pub name: Option<String>,
    pub namespace: Option<String>,
    pub token: Option<String>,
    pub peers: Vec<String>,
    pub public_url: Option<String>,
    pub registry_path: Option<String>,
    #[serde(default)]
    pub group: MeshGroupConfig,
}

impl MeshConfig {
    pub fn enabled(&self) -> bool {
        has_value(&self.name) || has_value(&self.token)
    }
}

fn has_value(v: &Option<String>) -> bool {
    matches!(v, Some(s) if !s.trim().is_empty())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeIdentity {
    pub node_id: String,
    pub name: String,
    pub namespace: String,
    pub public_key: String,
    pub private_key: String,
    pub app_version: String,
    pub schema_version: i64,
    pub created_at: String,
}

pub fn generate_node_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

pub fn generate_placeholder_secret() -> String {
    // Placeholder until real keypair support lands. Two UUIDs give 256 bits of randomness.
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

pub fn now_rfc3339() -> String {
    Utc::now().to_rfc3339()
}

/// Slugify a node name into a default namespace.
/// Rules: lowercase ASCII, non-alphanumeric runs become '-', trim leading/trailing '-'.
/// Empty input falls back to "default".
pub fn default_namespace(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut last_dash = false;
    for ch in name.chars() {
        let lc = ch.to_ascii_lowercase();
        if lc.is_ascii_alphanumeric() {
            out.push(lc);
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    let trimmed = out.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "default".to_string()
    } else {
        trimmed
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigManifest {
    pub namespace: String,
    pub schema_version: i64,
    #[serde(default)]
    pub producers: BTreeMap<String, Producer>,
    #[serde(default)]
    pub default_topic: Option<String>,
    #[serde(default)]
    pub topics: BTreeMap<String, TopicConfig>,
    #[serde(default)]
    pub activities: Vec<ActivityConfig>,
    /// Declarative pipelines. Optional and skipped when empty so manifests
    /// written before this field existed keep the same canonical hash.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pipelines: Vec<PipelineConfig>,
    /// Ephemeral services. Optional and skipped when empty for manifest hash stability.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ephemeral_services: Vec<crate::routes::EphemeralServiceConfig>,
    /// mDNS publisher block owned by the originating node. Skipped when absent so revisions
    /// published before this field existed keep their canonical hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mdns: Option<crate::routes::MdnsConfig>,
}

pub fn canonical_json(value: &impl Serialize) -> Result<String, serde_json::Error> {
    let normalized = serde_json::to_value(value)?;
    serde_json::to_string(&normalized)
}

/// Validate mesh manifest topology using the same rules as route provisioning.
/// Rejects unknown topic references from producers/default_topic/activities.
pub fn validate_manifest(manifest: &ConfigManifest) -> Result<(), String> {
    // Validate the transported block before any mutation; a disabled block is inert.
    if let Some(mdns) = manifest.mdns.as_ref() {
        mdns.validate()?;
    }

    let config = EventsConfig {
        producers: manifest.producers.clone(),
        default_topic: manifest.default_topic.clone(),
        topics: manifest.topics.clone(),
        activities: manifest.activities.clone(),
        pipelines: manifest.pipelines.clone(),
        ephemeral_services: manifest.ephemeral_services.clone(),
        // mDNS is validated explicitly above; the mesh manifest carries no nginx block.
        mdns: Default::default(),
        nginx: Default::default(),
        nerv_sources: Default::default(),
        tray: Default::default(),
    };

    // EventsConfig::validate() skips reference checks when topics is empty.
    // For mesh manifests we must still reject refs that point to missing topics.
    if config.topics.is_empty() {
        let mut faltando: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for producer in config.producers.values() {
            for topics in producer.routes.values() {
                for topic in topics {
                    faltando.insert(topic.clone());
                }
            }
        }
        for activity in &config.activities {
            if let Some(topic) = activity
                .topic
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                faltando.insert(topic.to_string());
            }
        }
        if let Some(default) = config
            .default_topic
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            faltando.insert(default.to_string());
        }
        if faltando.is_empty() {
            return Ok(());
        }
        return Err(format!(
            "topics citados in the routes but ausentes of secao `topics`: {}",
            faltando.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }

    config.validate()
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

pub fn body_hash(manifest: &ConfigManifest) -> Result<String, serde_json::Error> {
    let canonical = canonical_json(manifest)?;
    Ok(sha256_hex(canonical.as_bytes()))
}

pub fn revision_id_for(
    body_hash: &str,
    prev_hash: &str,
    namespace: &str,
    author_node_id: &str,
    created_at: &str,
) -> String {
    let material = format!(
        "{}\n{}\n{}\n{}\n{}",
        body_hash, prev_hash, namespace, author_node_id, created_at
    );
    sha256_hex(material.as_bytes())
}

fn hmac_message(
    revision_id: &str,
    body_hash: &str,
    prev_hash: &str,
    namespace: &str,
    author_node_id: &str,
) -> String {
    format!(
        "{}\n{}\n{}\n{}\n{}",
        revision_id, body_hash, prev_hash, namespace, author_node_id
    )
}

pub fn sign_hmac(
    token: &str,
    revision_id: &str,
    body_hash: &str,
    prev_hash: &str,
    namespace: &str,
    author_node_id: &str,
) -> String {
    type HmacSha256 = Hmac<Sha256>;
    let mut mac =
        HmacSha256::new_from_slice(token.as_bytes()).expect("HMAC accepts keys of any size");
    mac.update(
        hmac_message(revision_id, body_hash, prev_hash, namespace, author_node_id).as_bytes(),
    );
    hex::encode(mac.finalize().into_bytes())
}

pub fn verify_hmac(
    token: &str,
    revision_id: &str,
    body_hash: &str,
    prev_hash: &str,
    namespace: &str,
    author_node_id: &str,
    signature: &str,
) -> bool {
    let expected = sign_hmac(
        token,
        revision_id,
        body_hash,
        prev_hash,
        namespace,
        author_node_id,
    );
    // Constant-time-ish compare via hmac verify on bytes to avoid trivial timing leaks.
    type HmacSha256 = Hmac<Sha256>;
    let Ok(mut mac) = HmacSha256::new_from_slice(token.as_bytes()) else {
        return false;
    };
    mac.update(
        hmac_message(revision_id, body_hash, prev_hash, namespace, author_node_id).as_bytes(),
    );
    let Ok(sig_bytes) = hex::decode(signature) else {
        return false;
    };
    mac.verify_slice(&sig_bytes).is_ok() && !expected.is_empty()
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RevisionStatus {
    Active,
    Superseded,
    Conflict,
    Rejected,
    PendingOwnerAck,
}

impl RevisionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Superseded => "superseded",
            Self::Conflict => "conflict",
            Self::Rejected => "rejected",
            Self::PendingOwnerAck => "pending_owner_ack",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "active" => Some(Self::Active),
            "superseded" => Some(Self::Superseded),
            "conflict" => Some(Self::Conflict),
            "rejected" => Some(Self::Rejected),
            "pending_owner_ack" => Some(Self::PendingOwnerAck),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RevisionClassification {
    AcceptedFastForward,
    Duplicate,
    Conflict,
    SchemaTooNew,
    BadSignature,
    BadHash,
    PendingOwnerAck,
}

impl RevisionClassification {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AcceptedFastForward => "accepted_fast_forward",
            Self::Duplicate => "duplicate",
            Self::Conflict => "conflict",
            Self::SchemaTooNew => "schema_too_new",
            Self::BadSignature => "bad_signature",
            Self::BadHash => "bad_hash",
            Self::PendingOwnerAck => "pending_owner_ack",
        }
    }
}

#[derive(Debug, Clone)]
pub struct RevisionInput<'a> {
    pub revision_id: &'a str,
    pub namespace: &'a str,
    pub author_node_id: &'a str,
    pub prev_hash: &'a str,
    pub body_hash: &'a str,
    pub body_json: &'a str,
    pub schema_version: i64,
    pub signature: &'a str,
}

/// Classify a revision against local state.
///
/// - `current_head_body_hash`: body_hash of the current active head for the namespace, or None.
/// - `known_revision_ids`: whether this revision_id already exists locally.
/// Classify a revision against local state.
///
/// Validates schema, body hash, revision_id (when created_at is provided context via
/// the revision being checked), signature, duplicate and chain position.
pub fn classify_revision(
    input: &RevisionInput<'_>,
    created_at: &str,
    token: &str,
    current_head_body_hash: Option<&str>,
    known_revision_id: bool,
) -> RevisionClassification {
    if !is_schema_supported(input.schema_version) {
        return RevisionClassification::SchemaTooNew;
    }

    let parsed_manifest: Result<ConfigManifest, _> = serde_json::from_str(input.body_json);
    let Ok(manifest) = parsed_manifest else {
        return RevisionClassification::BadHash;
    };
    let Ok(expected_body_hash) = body_hash(&manifest) else {
        return RevisionClassification::BadHash;
    };
    if expected_body_hash != input.body_hash {
        return RevisionClassification::BadHash;
    }

    let expected_revision_id = revision_id_for(
        input.body_hash,
        input.prev_hash,
        input.namespace,
        input.author_node_id,
        created_at,
    );
    if expected_revision_id != input.revision_id {
        return RevisionClassification::BadHash;
    }

    if !verify_hmac(
        token,
        input.revision_id,
        input.body_hash,
        input.prev_hash,
        input.namespace,
        input.author_node_id,
        input.signature,
    ) {
        return RevisionClassification::BadSignature;
    }

    if known_revision_id {
        return RevisionClassification::Duplicate;
    }

    match current_head_body_hash {
        None if input.prev_hash.is_empty() => RevisionClassification::AcceptedFastForward,
        Some(head) if input.prev_hash == head => RevisionClassification::AcceptedFastForward,
        None => RevisionClassification::Conflict,
        Some(_) => RevisionClassification::Conflict,
    }
}

pub fn redact_manifest(mut manifest: ConfigManifest) -> ConfigManifest {
    for topic in manifest.topics.values_mut() {
        for sub in &mut topic.subscribers {
            if sub.secret.is_some() {
                sub.secret = Some("***".to_string());
            }
        }
    }
    manifest
}

fn is_secret_key(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "secret" | "token" | "password" | "api_key"
    )
}

/// Recursively redact secret-like keys in a JSON value.
/// Keys matched (case-insensitive): secret, token, password, api_key.
pub fn redact_secrets(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            let keys: Vec<String> = map.keys().cloned().collect();
            for k in keys {
                if is_secret_key(&k) {
                    if let Some(v) = map.get_mut(&k) {
                        if !v.is_null() {
                            *v = serde_json::Value::String("***".to_string());
                        }
                    }
                } else if let Some(v) = map.get_mut(&k) {
                    redact_secrets(v);
                }
            }
        }
        serde_json::Value::Array(arr) => {
            for v in arr.iter_mut() {
                redact_secrets(v);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_support_only_v1() {
        assert!(is_schema_supported(MESH_SCHEMA_VERSION));
        assert!(is_schema_supported(1));
        assert!(!is_schema_supported(0));
        assert!(!is_schema_supported(2));
    }

    #[test]
    fn enabled_when_name_set() {
        let cfg = MeshConfig {
            name: Some("node-a".into()),
            ..Default::default()
        };
        assert!(cfg.enabled());
    }

    #[test]
    fn enabled_when_token_set() {
        let cfg = MeshConfig {
            token: Some("secret".into()),
            ..Default::default()
        };
        assert!(cfg.enabled());
    }

    #[test]
    fn disabled_when_empty_or_only_namespace() {
        assert!(!MeshConfig::default().enabled());
        let cfg = MeshConfig {
            namespace: Some("lab".into()),
            peers: vec!["http://peer".into()],
            public_url: Some("http://me".into()),
            registry_path: Some("/tmp/reg.json".into()),
            ..Default::default()
        };
        assert!(!cfg.enabled(), "peers/namespace alone must not enable mesh");
    }

    #[test]
    fn disabled_when_blank_strings() {
        let cfg = MeshConfig {
            name: Some("   ".into()),
            token: Some("".into()),
            ..Default::default()
        };
        assert!(!cfg.enabled());
    }

    #[test]
    fn default_namespace_slugifies() {
        assert_eq!(default_namespace("Node A"), "node-a");
        assert_eq!(default_namespace("  My_Home.Lab!! "), "my-home-lab");
        assert_eq!(default_namespace(""), "default");
        assert_eq!(default_namespace("***"), "default");
        assert_eq!(default_namespace("já"), "j");
    }

    #[test]
    fn generate_node_id_non_empty_and_uniqueish() {
        let a = generate_node_id();
        let b = generate_node_id();
        assert!(!a.is_empty());
        assert!(!b.is_empty());
        assert_ne!(a, b);
        assert!(a.len() >= 32);
    }

    fn sample_manifest() -> ConfigManifest {
        let mut topics = BTreeMap::new();
        topics.insert(
            "t1".to_string(),
            TopicConfig {
                description: Some("demo".into()),
                subscribers: vec![crate::routes::SubscriberConfig {
                    name: "sub".into(),
                    kind: "webhook".into(),
                    url: Some("http://example.test".into()),
                    command: None,
                    secret: Some("topsecret".into()),
                    max_attempts: None,
                    backoff_ms: None,
                    timeout_ms: None,
                    output_kind: None,
                    output_topic: None,
                    outputs: None,
                    docker: false,
                    env: Vec::new(),
                    data_dir: Some("/srv/mesh-data".into()),
                }],
            },
        );
        ConfigManifest {
            namespace: "lab".into(),
            schema_version: MESH_SCHEMA_VERSION,
            producers: BTreeMap::new(),
            default_topic: Some("t1".into()),
            topics,
            activities: vec![],
            pipelines: Vec::new(),
            ephemeral_services: Vec::new(),
            mdns: None,
        }
    }

    #[test]
    fn body_hash_is_deterministic() {
        let m = sample_manifest();
        let h1 = body_hash(&m).expect("hash");
        let h2 = body_hash(&m).expect("hash");
        assert_eq!(h1, h2);
        assert_eq!(h1.len(), 64);
        assert!(h1.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn manifest_pipelines_survive_roundtrip_and_validate() {
        // Regression: manifests used to drop `pipelines`, so a run_pipeline
        // activity always failed validate_manifest ("pipeline not declared").
        let mut m = sample_manifest();
        m.pipelines.push(crate::routes::PipelineConfig {
            default_environment: None,
            slug: "pipe1".into(),
            name: "Pipe".into(),
            description: None,
            stages: vec![crate::routes::StageConfig {
                name: "s1".into(),
                command: Some("echo".into()),
                action: None,
                timeout_ms: None,
                docker: false,
                env: Vec::new(),
                outputs: Vec::new(),
                max_attempts: None,
                backoff_ms: None,
                depends_on: Vec::new(),
                manual: false,
                data_dir: None,
                when: std::collections::BTreeMap::new(),
                deploy: false,
            }],
            environments: std::collections::BTreeMap::new(),
            inputs: Vec::new(),
            executor_source: None,
            service: None,
            stack: None,
            locks: Vec::new(),
            depends_on: Vec::new(),
        });
        m.activities.push(crate::routes::ActivityConfig {
            slug: "tick".into(),
            name: "Tick".into(),
            topic: None,
            schedule: crate::models::ActivitySchedule {
                kind: "interval".into(),
                interval_minutes: Some(10),
                interval_seconds: None,
                at_time: None,
                weekday: None,
                day_of_month: None,
                once_at: None,
            },
            description: None,
            action: Some("run_pipeline".into()),
            pipeline: Some("pipe1".into()),
            payload: None,
            headers: None,
            tags: None,
            pauses: None,
            starts_at: None,
            ends_at: None,
            max_runs: None,
        });
        assert!(validate_manifest(&m).is_ok());
        let json = canonical_json(&m).expect("canonical");
        assert!(json.contains("\"pipelines\""));
        let back: ConfigManifest = serde_json::from_str(&json).expect("roundtrip");
        assert_eq!(back.pipelines.len(), 1);
        assert_eq!(back.pipelines[0].slug, "pipe1");
    }

    #[test]
    fn body_hash_changes_when_manifest_changes() {
        let mut m = sample_manifest();
        let h1 = body_hash(&m).expect("hash");
        m.default_topic = Some("other".into());
        let h2 = body_hash(&m).expect("hash");
        assert_ne!(h1, h2);
    }

    #[test]
    fn sign_and_verify_hmac_ok_and_bad() {
        let token = "mesh-secret";
        let revision_id = "rev-1";
        let body = "bodyhash";
        let prev = "prevhash";
        let ns = "lab";
        let author = "node-a";
        let sig = sign_hmac(token, revision_id, body, prev, ns, author);
        assert!(verify_hmac(
            token,
            revision_id,
            body,
            prev,
            ns,
            author,
            &sig
        ));
        assert!(!verify_hmac(
            "wrong",
            revision_id,
            body,
            prev,
            ns,
            author,
            &sig
        ));
        assert!(!verify_hmac(
            token,
            revision_id,
            "tampered",
            prev,
            ns,
            author,
            &sig
        ));
        assert!(!verify_hmac(
            token,
            revision_id,
            body,
            prev,
            ns,
            author,
            "deadbeef"
        ));
    }

    fn make_input(
        manifest: &ConfigManifest,
        created_at: &str,
    ) -> (RevisionInput<'static>, String, String, String) {
        let body_json = canonical_json(manifest).expect("json");
        let bh = body_hash(manifest).expect("hash");
        let prev = "prev-body-hash";
        let ns = manifest.namespace.clone();
        let author = "node-a".to_string();
        let rid = revision_id_for(&bh, prev, &ns, &author, created_at);
        let token = "secret";
        let sig = sign_hmac(token, &rid, &bh, prev, &ns, &author);
        // Leak small strings for test convenience (test-only).
        let rid = Box::leak(rid.into_boxed_str());
        let ns = Box::leak(ns.into_boxed_str());
        let author = Box::leak(author.into_boxed_str());
        let bh = Box::leak(bh.into_boxed_str());
        let body_json = Box::leak(body_json.into_boxed_str());
        let prev = Box::leak(prev.to_string().into_boxed_str());
        let sig = Box::leak(sig.into_boxed_str());
        let input = RevisionInput {
            revision_id: rid,
            namespace: ns,
            author_node_id: author,
            prev_hash: prev,
            body_hash: bh,
            body_json,
            schema_version: MESH_SCHEMA_VERSION,
            signature: sig,
        };
        (
            input,
            "secret".to_string(),
            created_at.to_string(),
            prev.to_string(),
        )
    }

    #[test]
    fn classify_fast_forward_duplicate_conflict_schema_bad_signature_bad_hash() {
        let manifest = sample_manifest();
        let created_at = "2026-06-06T12:00:00Z";
        let (input, token, created_at_s, prev) = make_input(&manifest, created_at);

        // fast-forward: prev matches current head
        let c = classify_revision(&input, &created_at_s, &token, Some(&prev), false);
        assert_eq!(c, RevisionClassification::AcceptedFastForward);

        // duplicate
        let c = classify_revision(&input, &created_at_s, &token, Some(&prev), true);
        assert_eq!(c, RevisionClassification::Duplicate);

        // conflict: prev does not match head
        let c = classify_revision(&input, &created_at_s, &token, Some("other-head"), false);
        assert_eq!(c, RevisionClassification::Conflict);

        // schema too new
        let mut bad = input.clone();
        bad.schema_version = MESH_SCHEMA_VERSION + 1;
        let c = classify_revision(&bad, &created_at_s, &token, Some(&prev), false);
        assert_eq!(c, RevisionClassification::SchemaTooNew);

        // bad signature
        let c = classify_revision(&input, &created_at_s, "wrong-token", Some(&prev), false);
        assert_eq!(c, RevisionClassification::BadSignature);

        // bad hash (body_hash mismatch)
        let mut bad_hash = input.clone();
        bad_hash.body_hash = "00deadbeef";
        let c = classify_revision(&bad_hash, &created_at_s, &token, Some(&prev), false);
        assert_eq!(c, RevisionClassification::BadHash);
    }

    #[test]
    fn redact_manifest_masks_secrets() {
        let m = sample_manifest();
        let redacted = redact_manifest(m);
        let sub = &redacted.topics.get("t1").unwrap().subscribers[0];
        assert_eq!(sub.secret.as_deref(), Some("***"));
    }

    #[test]
    fn redact_secrets_recursively_masks_sensitive_keys() {
        let mut v = serde_json::json!({
            "name": "ok",
            "secret": "s1",
            "token": "t1",
            "password": "p1",
            "api_key": "k1",
            "nested": {
                "authorization_token": "keep-name? no",
                "token": "nested-token",
                "list": [
                    {"password": "p2", "safe": "yes"},
                    "plain"
                ]
            },
            "null_secret": null
        });
        redact_secrets(&mut v);
        assert_eq!(v["secret"], "***");
        assert_eq!(v["token"], "***");
        assert_eq!(v["password"], "***");
        assert_eq!(v["api_key"], "***");
        assert_eq!(v["name"], "ok");
        assert_eq!(v["nested"]["token"], "***");
        assert_eq!(v["nested"]["list"][0]["password"], "***");
        assert_eq!(v["nested"]["list"][0]["safe"], "yes");
        assert_eq!(v["nested"]["list"][1], "plain");
        // null stays null (no secret value to leak)
        assert!(v["null_secret"].is_null());
        // key not in the spec list should not be masked
        assert_eq!(v["nested"]["authorization_token"], "keep-name? no");
    }
}
