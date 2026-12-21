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

    // Positive: the section is ABSENT (`None`), not a present-but-empty block.
    assert!(
        cfg.nerv_sources.is_none(),
        "absent block must stay None (no allowlist declared)"
    );

    let events = repo_config::to_events_config(&cfg);
    assert!(
        events.nerv_sources.is_none(),
        "absence must propagate to EventsConfig"
    );
    // Negative: absent is not the present-empty case (which denies); the canonical
    // gate accepts a well-formed source as NoAllowlist, never as Listed.
    assert_eq!(
        nervature::routes::nerv_source_access(
            cfg.nerv_sources.as_ref(),
            "https://github.com/ravileal/nervature"
        ),
        nervature::routes::NervSourceAccess::NoAllowlist
    );
}

#[test]
fn valid_https_block_parses_and_propagates() {
    let cfg = parse_ok(Some(VALID_BLOCK));
    repo_config::validate(&cfg, "a").expect("valid allowlist must validate");

    // Positive: exactly one rule with the declared domain and repo.
    assert_eq!(cfg.nerv_sources.as_ref().unwrap().allowed.len(), 1);
    let rule = &cfg.nerv_sources.as_ref().unwrap().allowed[0];
    assert_eq!(rule.domain, "https://github.com");
    assert_eq!(rule.repos, vec!["ravileal/nervature".to_string()]);

    // Negative: the allowlist trusts exactly the declared pair, never anything else.
    assert!(cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com/ravileal/nervature"));
    assert!(
        !cfg.nerv_sources
            .as_ref()
            .unwrap()
            .allows("https://github.com/outro/repo"),
        "repo outside the list must not be allowed"
    );
    assert!(
        !cfg.nerv_sources
            .as_ref()
            .unwrap()
            .allows("https://evil.example/ravileal/nervature"),
        "host outside the list must not be allowed"
    );

    // Propagation: the same block reaches `EventsConfig` (single source of validation).
    let events = repo_config::to_events_config(&cfg);
    assert_eq!(events.nerv_sources.as_ref().unwrap().allowed.len(), 1);
    assert_eq!(
        events.nerv_sources.as_ref().unwrap().allowed[0].domain,
        rule.domain
    );
    assert_eq!(
        events.nerv_sources.as_ref().unwrap().allowed[0].repos,
        rule.repos
    );
}

#[test]
fn empty_allowed_list_is_valid_and_inert() {
    let cfg = parse_ok(Some(r#"{"allowed":[]}"#));
    repo_config::validate(&cfg, "a").expect("empty allowlist is inert, not an error");

    assert!(cfg.nerv_sources.as_ref().unwrap().allowed.is_empty());
    let events = repo_config::to_events_config(&cfg);
    assert!(events.nerv_sources.as_ref().unwrap().allowed.is_empty());

    // Negative: an empty allowlist trusts nothing, not even a well-formed URL.
    assert!(
        !cfg.nerv_sources
            .as_ref()
            .unwrap()
            .allows("https://github.com/ravileal/nervature"),
        "empty allowlist must reject every URL"
    );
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
    // Compile-time + runtime check that `EventsConfig` carries the same typed block and that the
    // decision travels with it: the declared pair passes, everything else fails.
    let block: nervature::routes::NervSourcesConfig =
        serde_json::from_str(VALID_BLOCK).expect("block parses standalone");
    let events = EventsConfig {
        nerv_sources: Some(block.clone()),
        ..Default::default()
    };
    assert_eq!(events.nerv_sources, Some(block.clone()));
    assert!(events
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com/ravileal/nervature"));
    assert!(
        !events
            .nerv_sources
            .as_ref()
            .unwrap()
            .allows("https://github.com/ravileal/outro"),
        "propagated block must keep rejecting undeclared repos"
    );
}

#[test]
fn empty_repo_entry_is_rejected() {
    let err = validation_error(r#"{"allowed":[{"domain":"https://github.com","repos":[""]}]}"#);
    assert!(
        err.contains("owner/repo"),
        "empty repo entry must fail with the shape rule: {err}"
    );

    // Negative control: a real owner/repo entry stays valid.
    let cfg = parse_ok(Some(
        r#"{"allowed":[{"domain":"https://github.com","repos":["a/b"]}]}"#,
    ));
    repo_config::validate(&cfg, "a").expect("valid entry must pass");
}

#[test]
fn host_case_fold_collides_as_duplicate() {
    let err = validation_error(
        r#"{"allowed":[
            {"domain":"https://github.com","repos":["a/b"]},
            {"domain":"https://GitHub.com","repos":["c/d"]}
        ]}"#,
    );
    assert!(
        err.contains("duplicate"),
        "host differing only by case must be a duplicate: {err}"
    );

    // Negative control: a genuinely different host is not a duplicate.
    let cfg = parse_ok(Some(
        r#"{"allowed":[
            {"domain":"https://github.com","repos":["a/b"]},
            {"domain":"https://gitlab.com","repos":["a/b"]}
        ]}"#,
    ));
    repo_config::validate(&cfg, "a").expect("distinct hosts must stay valid");
}

#[test]
fn default_port_443_is_equivalent_to_no_port() {
    // Duplicate detection normalizes the default port away.
    let err = validation_error(
        r#"{"allowed":[
            {"domain":"https://github.com","repos":["a/b"]},
            {"domain":"https://github.com:443","repos":["c/d"]}
        ]}"#,
    );
    assert!(
        err.contains("duplicate"),
        "default port must normalize to no port: {err}"
    );

    let cfg = parse_ok(Some(
        r#"{"allowed":[{"domain":"https://github.com","repos":["ravileal/nervature"]}]}"#,
    ));
    repo_config::validate(&cfg, "a").expect("host-only rule must validate");

    // `allows` accepts the same host with :443 and with case-folded host.
    assert!(cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com:443/ravileal/nervature"));
    assert!(cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://GitHub.COM/ravileal/nervature"));
}

#[test]
fn allows_requires_https_listed_host_and_listed_repo() {
    let cfg = parse_ok(Some(VALID_BLOCK));
    repo_config::validate(&cfg, "a").expect("valid allowlist must validate");

    // Positive: any path/ref under the declared repo is trusted.
    assert!(cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com/ravileal/nervature/blob/main/nerv.json"));
    // Repo case-fold is insensitive (GitHub semantics).
    assert!(cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com/RAVILEAL/Nervature"));

    // Negative: scheme, host, repo and shape are each required.
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("http://github.com/ravileal/nervature"));
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("ftp://github.com/ravileal/nervature"));
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://gitlab.com/ravileal/nervature"));
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com/ravileal/outro"));
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com/ravileal"));
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com"));
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://user@github.com/ravileal/nervature"));
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com:8443/ravileal/nervature"));
}

#[test]
fn invalid_port_in_rule_fails_validation() {
    // A rule must be a bare HTTPS origin; a non-default port is a config error, never inert.
    for domain in [
        "https://github.com:8443",
        "https://github.com:abc",
        "https://github.com:",
    ] {
        let err = validation_error(&format!(
            r#"{{"allowed":[{{"domain":"{domain}","repos":["a/b"]}}]}}"#
        ));
        assert!(
            err.contains("port"),
            "domain {domain:?} must fail naming the port: {err}"
        );
    }

    // Positive control: the default 443 (and no port) stay valid.
    let cfg = parse_ok(Some(
        r#"{"allowed":[
            {"domain":"https://github.com","repos":["a/b"]},
            {"domain":"https://gitlab.com:443","repos":["a/b"]}
        ]}"#,
    ));
    repo_config::validate(&cfg, "a").expect("default port must stay valid");
}

#[test]
fn git_suffix_is_stripped_exactly_once() {
    let cfg = parse_ok(Some(VALID_BLOCK));
    repo_config::validate(&cfg, "a").expect("valid allowlist must validate");

    // Positive: one `.git` suffix is ignored for matching.
    assert!(cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com/ravileal/nervature.git"));
    // Negative: only ONE suffix is stripped; a doubled suffix is a different repo.
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com/ravileal/nervature.git.git"));
}

#[test]
fn domain_wide_url_without_owner_repo_is_rejected() {
    // Operator decision: the allowlist keeps the `owner/repo` shape. A raw URL that is only
    // `https://host/nerv.json` (no owner/repo segments) never matches, even if the host is listed.
    let cfg = parse_ok(Some(
        r#"{"allowed":[{"domain":"https://cdn.example.com","repos":["a/b"]}]}"#,
    ));
    repo_config::validate(&cfg, "a").expect("valid allowlist must validate");

    assert!(
        !cfg.nerv_sources
            .as_ref()
            .unwrap()
            .allows("https://cdn.example.com/nerv.json"),
        "domain-wide raw URL must be rejected without owner/repo"
    );
    assert!(!cfg
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://cdn.example.com/"));

    // Positive: a raw GitHub URL with the owner/repo segments is accepted.
    let github = parse_ok(Some(VALID_BLOCK));
    assert!(github
        .nerv_sources
        .as_ref()
        .unwrap()
        .allows("https://github.com/ravileal/nervature/raw/main/nerv.json"));
}

#[test]
fn absent_vs_present_empty_vs_present_without_repo_decision() {
    use nervature::routes::{nerv_source_access, NervSourceAccess};
    let url = "https://github.com/ravileal/nervature";

    // Absent (None): accepted as NoAllowlist — the authenticated-operator case.
    assert_eq!(nerv_source_access(None, url), NervSourceAccess::NoAllowlist);

    // Present-but-empty: denied, exactly like a list that omits the repo.
    let empty = parse_ok(Some(r#"{"allowed":[]}"#));
    assert!(
        empty.nerv_sources.is_some(),
        "present empty section stays Some"
    );
    assert_eq!(
        nerv_source_access(empty.nerv_sources.as_ref(), url),
        NervSourceAccess::Denied
    );

    // Present with the repo listed: Listed; same section, another repo: Denied.
    let listed = parse_ok(Some(VALID_BLOCK));
    assert_eq!(
        nerv_source_access(listed.nerv_sources.as_ref(), url),
        NervSourceAccess::Listed
    );
    assert_eq!(
        nerv_source_access(listed.nerv_sources.as_ref(), "https://github.com/evil/repo"),
        NervSourceAccess::Denied
    );
}
