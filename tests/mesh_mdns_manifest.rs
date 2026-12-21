//! Task 1 (mesh mDNS replication): schema and validation of `ConfigManifest.mdns`.
//!
//! Canonical bytes are pinned to the pre-`mdns` schema: a revision body written before the field
//! existed must keep the exact same serialization and hash, otherwise peers would reject old
//! revisions as `BadHash` after the rollout.

use nervature::mesh::{self, ConfigManifest};
use nervature::routes::MdnsConfig;

/// Canonical body produced by the base commit (68aee38), before `mdns` existed.
const LEGACY_BODY: &str = r#"{"activities":[],"default_topic":null,"namespace":"lab","producers":{},"schema_version":1,"topics":{}}"#;

/// sha256 of `LEGACY_BODY`, measured on the base commit.
const LEGACY_BODY_HASH: &str = "b8b45c310a46de276e0f89e794e12844891c6e470708caceb4ecb607078d4415";

fn legacy_manifest() -> ConfigManifest {
    serde_json::from_str(LEGACY_BODY).expect("legacy manifest body parses")
}

fn valid_mdns() -> MdnsConfig {
    MdnsConfig {
        enabled: true,
        names: vec!["hub".into()],
        services: Vec::new(),
        template: None,
        domain: "lab.local".into(),
        address: "192.0.2.10".into(),
        refresh_secs: 15,
    }
}

#[test]
fn manifest_without_mdns_keeps_legacy_bytes_and_hash() {
    let manifest = legacy_manifest();
    assert!(
        manifest.mdns.is_none(),
        "absent block must deserialize as None"
    );

    let canonical = mesh::canonical_json(&manifest).expect("canonical json");
    assert_eq!(
        canonical, LEGACY_BODY,
        "serialization changed: an old revision would hash differently"
    );
    assert!(
        !canonical.contains("\"mdns\""),
        "absent block must never be serialized"
    );
    assert_eq!(
        mesh::body_hash(&manifest).expect("body hash"),
        LEGACY_BODY_HASH,
        "hash of a revision without mdns must stay identical to the base schema"
    );
}

#[test]
fn manifest_with_mdns_serializes_roundtrips_and_changes_body() {
    let mut manifest = legacy_manifest();
    manifest.mdns = Some(valid_mdns());

    let canonical = mesh::canonical_json(&manifest).expect("canonical json");
    assert!(
        canonical.contains("\"mdns\":{"),
        "present block must be serialized: {canonical}"
    );
    assert!(canonical.contains("\"enabled\":true"));
    assert!(canonical.contains("\"names\":[\"hub\"]"));

    let back: ConfigManifest = serde_json::from_str(&canonical).expect("roundtrip");
    assert_eq!(
        back.mdns,
        Some(valid_mdns()),
        "block must survive roundtrip"
    );
    assert_eq!(back.namespace, "lab");
    assert_ne!(
        mesh::body_hash(&manifest).expect("body hash"),
        LEGACY_BODY_HASH,
        "a revision carrying mdns must not collide with the legacy body"
    );
}

#[test]
fn manifest_with_disabled_mdns_block_stays_serializable() {
    // `Some(disabled)` is inert but explicit: it must not be dropped and must validate.
    let mut manifest = legacy_manifest();
    manifest.mdns = Some(MdnsConfig::default());

    let canonical = mesh::canonical_json(&manifest).expect("canonical json");
    assert!(canonical.contains("\"mdns\":{"), "explicit block is kept");
    mesh::validate_manifest(&manifest).expect("disabled block is inert");
}

#[test]
fn validate_rejects_invalid_mdns_block() {
    let mut manifest = legacy_manifest();
    let mut bad = valid_mdns();
    bad.address = "not-an-ip".into();
    manifest.mdns = Some(bad);

    let err = mesh::validate_manifest(&manifest).expect_err("invalid block must be rejected");
    assert!(
        err.contains("mdns"),
        "error must name the mdns section: {err}"
    );
    assert!(
        err.contains("address"),
        "error must name the offending field: {err}"
    );
}

#[test]
fn validate_accepts_absent_and_valid_mdns_blocks() {
    // Negative control: the new field must not reject manifests that omit it.
    let absent = legacy_manifest();
    mesh::validate_manifest(&absent).expect("absent block is valid");

    let mut valid = legacy_manifest();
    valid.mdns = Some(valid_mdns());
    mesh::validate_manifest(&valid).expect("valid enabled block is valid");
}
