//! Versioned `mdns` block of `.event-hub.json`/`.yml`: parse, defaults, propagation to
//! `EventsConfig` and validation. A file written before the block existed must stay valid.

use nervature::repo_config;
use nervature::routes::{EventsConfig, MdnsConfig};

const VALID_BLOCK: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "mdns": {
    "enabled": true,
    "names": ["plex", "sonarr", "dt-ab"],
    "domain": "ravipc-cachy.local",
    "address": "192.168.1.12",
    "refresh_secs": 30
  }
}"#;

fn mdns_only(block: &str) -> repo_config::RepoConfigFile {
    let json = format!(r#"{{"version":1,"namespace":"a","mdns":{block}}}"#);
    repo_config::parse(&json).expect("config should parse")
}

fn validation_error(block: &str) -> String {
    let cfg = mdns_only(block);
    repo_config::validate(&cfg, "a")
        .expect_err("config should be rejected")
        .to_string()
}

#[test]
fn legacy_config_without_mdns_stays_valid() {
    let json = r#"{
      "version": 1,
      "namespace": "anime2",
      "topics": { "anime.downloaded": { "subscribers": [] } }
    }"#;
    let cfg = repo_config::parse(json).expect("legacy config must parse");
    repo_config::validate(&cfg, "anime2").expect("legacy config must validate");

    let events = repo_config::to_events_config(&cfg);
    assert!(!events.mdns.enabled, "absent block must be disabled");
    assert!(events.mdns.names.is_empty());
    assert_eq!(events.mdns.refresh_secs, 15, "default watchdog is 15s");
}

#[test]
fn mdns_block_parses_and_reaches_events_config() {
    let cfg = repo_config::parse(VALID_BLOCK).expect("block must parse");

    assert!(cfg.mdns.enabled);
    assert_eq!(cfg.mdns.names, vec!["plex", "sonarr", "dt-ab"]);
    assert_eq!(cfg.mdns.domain, "ravipc-cachy.local");
    assert_eq!(cfg.mdns.address, "192.168.1.12");
    assert_eq!(cfg.mdns.refresh_secs, 30);

    repo_config::validate(&cfg, "anime2").expect("valid block must validate");
    let events = repo_config::to_events_config(&cfg);
    assert_eq!(events.mdns, cfg.mdns, "block must be propagated verbatim");
    assert!(events.mdns.enabled);
    assert_eq!(events.mdns.names.len(), 3);
    assert!(events.mdns.names.iter().all(|n| n != "dt-ab-mdns"));
}

#[test]
fn mdns_block_fills_defaults() {
    let cfg = mdns_only(r#"{"enabled":false}"#);
    assert!(!cfg.mdns.enabled);
    assert!(cfg.mdns.names.is_empty());
    assert_eq!(cfg.mdns.domain, "");
    assert_eq!(cfg.mdns.address, "");
    assert_eq!(cfg.mdns.refresh_secs, 15);
    repo_config::validate(&cfg, "a").expect("disabled block must not block boot");
}

#[test]
fn mdns_default_values_match_the_struct_default() {
    let default = MdnsConfig::default();
    assert!(!default.enabled);
    assert_eq!(default.refresh_secs, 15);
    assert!(default.validate().is_ok());
}

#[test]
fn enabled_block_without_names_is_rejected() {
    let err = validation_error(
        r#"{"enabled":true,"names":[],"domain":"ravipc-cachy.local","address":"192.168.1.12"}"#,
    );
    assert!(err.contains("mdns"), "message: {err}");
    assert!(err.contains("names"), "message: {err}");
}

#[test]
fn enabled_block_with_empty_domain_is_rejected() {
    let err = validation_error(
        r#"{"enabled":true,"names":["plex"],"domain":"   ","address":"192.168.1.12"}"#,
    );
    assert!(err.contains("mdns"), "message: {err}");
    assert!(err.contains("domain"), "message: {err}");
}

#[test]
fn enabled_block_with_invalid_address_is_rejected() {
    for address in ["not-an-ip", "192.168.1.300", "::1", ""] {
        let block = format!(
            r#"{{"enabled":true,"names":["plex"],"domain":"ravipc-cachy.local","address":"{address}"}}"#
        );
        let err = validation_error(&block);
        assert!(err.contains("mdns"), "address {address:?}: {err}");
        assert!(err.contains("address"), "address {address:?}: {err}");
    }
}

#[test]
fn enabled_block_with_out_of_range_refresh_is_rejected() {
    for refresh in [0, 3601] {
        let block = format!(
            r#"{{"enabled":true,"names":["plex"],"domain":"ravipc-cachy.local","address":"192.168.1.12","refresh_secs":{refresh}}}"#
        );
        let err = validation_error(&block);
        assert!(err.contains("refresh_secs"), "refresh {refresh}: {err}");
    }
}

#[test]
fn enabled_block_accepts_refresh_bounds() {
    for refresh in [1, 3600] {
        let block = format!(
            r#"{{"enabled":true,"names":["plex"],"domain":"ravipc-cachy.local","address":"192.168.1.12","refresh_secs":{refresh}}}"#
        );
        repo_config::validate(&mdns_only(&block), "a").expect("bounds must be valid");
    }
}

#[test]
fn invalid_names_are_rejected() {
    let long = "a".repeat(64);
    for name in ["Plex", "with space", "", "émédia", long.as_str()] {
        let block = format!(
            r#"{{"enabled":true,"names":["{name}"],"domain":"ravipc-cachy.local","address":"192.168.1.12"}}"#
        );
        let err = validation_error(&block);
        assert!(err.contains("name"), "name {name:?}: {err}");
    }
}

#[test]
fn name_with_dots_dashes_and_underscores_is_accepted() {
    let block = r#"{"enabled":true,"names":["dt-ab.mdns","anime_2"],"domain":"ravipc-cachy.local","address":"192.168.1.12"}"#;
    repo_config::validate(&mdns_only(block), "a").expect("valid names must pass");
}

#[test]
fn disabled_block_with_placeholder_values_does_not_block_boot() {
    // Legacy/off blocks are inert: the legacy flags keep owning mDNS, so a leftover
    // placeholder must not abort the boot.
    let block = r#"{"enabled":false,"names":[],"domain":"","address":"","refresh_secs":0}"#;
    let cfg = mdns_only(block);
    repo_config::validate(&cfg, "a").expect("inactive block must be ignored");
    assert!(!repo_config::to_events_config(&cfg).mdns.enabled);
}

#[test]
fn events_config_validate_also_checks_the_mdns_block() {
    let mut events: EventsConfig =
        serde_json::from_str(r#"{"producers":{},"default_topic":"x"}"#).expect("config");
    assert!(events.mdns.validate().is_ok(), "absent block is inert");

    events.mdns = MdnsConfig {
        enabled: true,
        names: vec!["plex".into()],
        services: Vec::new(),
        template: None,
        domain: "ravipc-cachy.local".into(),
        address: "192.168.1.12".into(),
        refresh_secs: 15,
    };
    assert!(
        events.validate().is_ok(),
        "valid block must pass the boot check"
    );

    events.mdns.address = "nope".into();
    let err = events
        .validate()
        .expect_err("bad block must fail the boot check");
    assert!(err.contains("mdns"), "message: {err}");
}

#[test]
fn unknown_field_in_mdns_block_is_rejected() {
    // The block has no secret-carrying field and is strict about its keys: a key smuggled into
    // the block (`token`) is refused at parse, so `scan_for_secrets` never sees a literal.
    let block = r#"{"enabled":true,"names":["plex"],"domain":"ravipc-cachy.local","address":"192.168.1.12","token":"literal-secret"}"#;
    let json = format!(r#"{{"version":1,"namespace":"a","mdns":{block}}}"#);
    let err = repo_config::parse(&json).expect_err("unknown field must be rejected");
    assert!(
        err.to_string().contains("unknown") || err.to_string().contains("token"),
        "message: {err}"
    );
}

#[test]
fn yaml_block_parses_too() {
    let yaml = "version: 1\nnamespace: a\nmdns:\n  enabled: true\n  names:\n    - plex\n  domain: ravipc-cachy.local\n  address: 192.168.1.12\n";
    let cfg = repo_config::parse(yaml).expect("yaml block must parse");
    repo_config::validate(&cfg, "a").expect("yaml block must validate");
    assert_eq!(cfg.mdns.names, vec!["plex"]);
    assert_eq!(cfg.mdns.refresh_secs, 15);
}
