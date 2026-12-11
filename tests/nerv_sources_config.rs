//! Versioned `nerv_sources` allowlist block (Task 1): parse, defaults, duplicate detection,
//! HTTPS-only domains, repo shape and propagation to `EventsConfig`.
//!
//! A file written before the block existed must stay valid; an incomplete or duplicated block must
//! never be silently accepted. Every case asserts both what must exist (positive) and what must
//! not (negative), per AGENTS-DEVELOPMENT.

use nervature::repo_config;
use nervature::routes::EventsConfig;

const VALID_BLOCK: &str = r#"{
  "allowed": [
    { "domain": "https://github.com", "repos": ["ravileal/nervature"] }
  ]
}"#;

/// Builds a minimal config with an optional `nerv_sources` block.
fn config_with(block: Option<&str>) -> String {
    match block {
        Some(b) => format!(r#"{{"version":1,"namespace":"a","nerv_sources":{b}}}"#),
        None => r#"{"version":1,"namespace":"a","topics":{}}"#.to_string(),
    }
}

fn parse_ok(block: Option<&str>) -> repo_config::RepoConfigFile {
    let json = config_with(block);
    repo_config::parse(&json).expect("config should parse")
}

fn validation_error(block: &str) -> String {
    let cfg = parse_ok(Some(block));
    repo_config::validate(&cfg, "a")
        .expect_err("config should be rejected")
        .to_string()
}

#[test]
fn legacy_config_without_nerv_sources_stays_valid() {
    let cfg = parse_ok(None);
    repo_config::validate(&cfg, "a").expect("legacy config must validate");

    // Positive: the default block exists and is empty (nothing allowed yet).
    assert!(
        cfg.nerv_sources.allowed.is_empty(),
        "absent block must default to an empty allowlist"
    );
    // Negative: no rule sneaks in by default.
    assert_eq!(cfg.nerv_sources.allowed.len(), 0);

    let events = repo_config::to_events_config(&cfg);
    assert!(events.nerv_sources.allowed.is_empty());
}

#[test]
fn valid_https_block_parses_and_propagates() {
    let cfg = parse_ok(Some(VALID_BLOCK));
    repo_config::validate(&cfg, "a").expect("valid allowlist must validate");

    // Positive: exactly one rule with the declared domain and repo.
    assert_eq!(cfg.nerv_sources.allowed.len(), 1);
    let rule = &cfg.nerv_sources.allowed[0];
    assert_eq!(rule.domain, "https://github.com");
    assert_eq!(rule.repos, vec!["ravileal/nervature".to_string()]);

    // Negative: nothing beyond what was declared.
    assert_eq!(cfg.nerv_sources.allowed.len(), 1, "no extra rules");
    assert_ne!(rule.domain, "http://github.com");

    // Propagation: the same block reaches `EventsConfig` (single source of validation).
    let events = repo_config::to_events_config(&cfg);
    assert_eq!(events.nerv_sources.allowed.len(), 1);
    assert_eq!(events.nerv_sources.allowed[0].domain, rule.domain);
    assert_eq!(events.nerv_sources.allowed[0].repos, rule.repos);
}

#[test]
fn empty_allowed_list_is_valid_and_inert() {
    let cfg = parse_ok(Some(r#"{"allowed":[]}"#));
    repo_config::validate(&cfg, "a").expect("empty allowlist is inert, not an error");

    assert!(cfg.nerv_sources.allowed.is_empty());
    let events = repo_config::to_events_config(&cfg);
    assert!(events.nerv_sources.allowed.is_empty());
}

#[test]
fn domain_without_https_is_rejected() {
    // Plain host and http:// are both refused; only https:// is allowed.
    let err = validation_error(r#"{"allowed":[{"domain":"github.com","repos":["a/b"]}]}"#);
    assert!(
        err.contains("https://"),
        "error must name the https rule: {err}"
    );
    assert!(
        err.contains("github.com"),
        "error must name the offending domain: {err}"
    );

    let err = validation_error(r#"{"allowed":[{"domain":"http://github.com","repos":["a/b"]}]}"#);
    assert!(err.contains("https://"), "http:// must be refused: {err}");

    // Negative control: the same block with https is accepted.
    let cfg = parse_ok(Some(
        r#"{"allowed":[{"domain":"https://github.com","repos":["a/b"]}]}"#,
    ));
    repo_config::validate(&cfg, "a").expect("https domain must stay valid");
}

#[test]
fn domain_without_host_or_with_whitespace_is_rejected() {
    let err = validation_error(r#"{"allowed":[{"domain":"https://","repos":["a/b"]}]}"#);
    assert!(err.contains("domain"), "empty host must be refused: {err}");

    let err = validation_error(r#"{"allowed":[{"domain":"https://git hub.com","repos":["a/b"]}]}"#);
    assert!(err.contains("domain"), "whitespace must be refused: {err}");
}

#[test]
fn empty_repos_is_rejected() {
    let err = validation_error(r#"{"allowed":[{"domain":"https://github.com","repos":[]}]}"#);
    assert!(
        err.contains("repos"),
        "error must name the repos field: {err}"
    );
    assert!(
        err.contains("github.com"),
        "error must name the offending rule: {err}"
    );
}

#[test]
fn repo_without_owner_slash_is_rejected() {
    let err =
        validation_error(r#"{"allowed":[{"domain":"https://github.com","repos":["nervature"]}]}"#);
    assert!(
        err.contains("owner/repo"),
        "repo must be owner/repo shaped: {err}"
    );
}

#[test]
fn duplicate_domain_is_rejected() {
    let err = validation_error(
        r#"{"allowed":[
            {"domain":"https://github.com","repos":["a/b"]},
            {"domain":"https://github.com","repos":["c/d"]}
        ]}"#,
    );
    assert!(
        err.contains("duplicate"),
        "duplicate domain must fail: {err}"
    );
    assert!(err.contains("https://github.com"), "{err}");

    // Negative control: two distinct domains are accepted.
    let cfg = parse_ok(Some(
        r#"{"allowed":[
            {"domain":"https://github.com","repos":["a/b"]},
            {"domain":"https://raw.githubusercontent.com","repos":["c/d"]}
        ]}"#,
    ));
    repo_config::validate(&cfg, "a").expect("distinct domains must be valid");
}

#[test]
fn duplicate_repo_in_same_rule_is_rejected() {
    let err =
        validation_error(r#"{"allowed":[{"domain":"https://github.com","repos":["a/b","a/b"]}]}"#);
    assert!(err.contains("duplicate"), "duplicate repo must fail: {err}");
    assert!(err.contains("a/b"), "{err}");
}

#[test]
fn unknown_field_inside_block_fails_closed() {
    let json = config_with(Some(
        r#"{"allowed":[{"domain":"https://github.com","repos":["a/b"],"extra":1}]}"#,
    ));
    let err = repo_config::parse(&json)
        .expect_err("unknown field inside a rule must not parse")
        .to_string();
    assert!(
        err.contains("unknown field"),
        "deny_unknown_fields must hold: {err}"
    );

    let json = config_with(Some(r#"{"allowed":[],"script":"rm -rf /"}"#));
    let err = repo_config::parse(&json)
        .expect_err("unknown field at block level must not parse")
        .to_string();
    assert!(err.contains("unknown field"), "{err}");
}

#[test]
fn secret_scan_still_covers_serialization_with_block_present() {
    // A literal secret next to a valid allowlist must still be refused: adding the block must not
    // create a path that bypasses `scan_for_secrets`.
    let json = r#"{
      "version": 1,
      "namespace": "a",
      "nerv_sources": {"allowed":[{"domain":"https://github.com","repos":["a/b"]}]},
      "topics": {"t": {"subscribers":[{"name":"s","kind":"webhook","url":"http://x","secret":"Bearer literal secret value"}]}}
    }"#;
    let cfg = repo_config::parse(json).expect("shape is syntactically valid");
    let err = repo_config::validate(&cfg, "a")
        .expect_err("inline secret must be refused")
        .to_string();
    assert!(err.contains("secret"), "secret scan must still fire: {err}");

    // Negative control: a plain reference name (no spaces, short) is accepted.
    let json = r#"{
      "version": 1,
      "namespace": "a",
      "nerv_sources": {"allowed":[{"domain":"https://github.com","repos":["a/b"]}]},
      "topics": {"t": {"subscribers":[{"name":"s","kind":"webhook","url":"http://x","secret":"HOOK_SECRET"}]}}
    }"#;
    let cfg = repo_config::parse(json).expect("shape is syntactically valid");
    repo_config::validate(&cfg, "a").expect("reference name must stay valid");
}

#[test]
fn events_config_field_is_propagated_from_the_same_type() {
    // Compile-time + runtime check that `EventsConfig` carries the same typed block.
    let block: nervature::routes::NervSourcesConfig =
        serde_json::from_str(VALID_BLOCK).expect("block parses standalone");
    let events = EventsConfig {
        nerv_sources: block.clone(),
        ..Default::default()
    };
    assert_eq!(events.nerv_sources, block);
    assert_eq!(
        events.nerv_sources.allowed[0].repos,
        vec!["ravileal/nervature".to_string()]
    );
}
