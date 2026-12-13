//! Task 1 contract: strict `ProvisionSpec` parsing, semantic validation and
//! input resolution. Written in the no-compile round — executed only after
//! the operator releases CPU (see `.superpowers/sdd/provision-foundation/report.md`).

use std::collections::BTreeMap;
use std::path::PathBuf;

use nervature::provision_spec::{resolve_inputs, Product, ProvisionSpec};

const VALID_YAML: &str = r#"schema: provision/v1
inputs:
  media_dir:
    required: true
    default: "$cwd"
  product:
    required: true
    default: anideck
    options: [anideck, plex, jellyfin]
  lan_domain:
    required: false
  plex_claim:
    required: false
    secret: true
profiles:
  anideck:
    compose_files: [docker-compose.yml]
    services: [nginx]
  plex:
    compose_files: [docker-compose.yml]
  jellyfin:
    compose_files: [docker-compose.yml]
execution:
  isolation: per-run
  project_name: "media-stack-{run_id}"
  http_port_preference: 80
  alt_port_preference: 32560
  teardown: true
environments:
  local: {}
  anime2:
    project_name: anime2
    stack_dir: /opt/stacks/anime2
stages:
  - name: provision
    action: provision
    timeout_ms: 1800000
  - name: sync-stack
    action: sync-stack
    timeout_ms: 600000
  - name: verify
    action: verify
    timeout_ms: 300000
"#;

fn provided(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

fn cwd() -> PathBuf {
    PathBuf::from("/home/tester/media")
}

#[test]
fn valid_minimal_yaml_parses_and_validates() {
    let spec = ProvisionSpec::parse(VALID_YAML).expect("valid fixture must parse");
    // Positive: every declared section survived the strict parse.
    assert_eq!(spec.schema, "provision/v1");
    assert_eq!(spec.profiles.len(), 3);
    assert!(spec.profiles.contains_key(&Product::Anideck));
    assert!(spec.profiles.contains_key(&Product::Plex));
    assert!(spec.profiles.contains_key(&Product::Jellyfin));
    assert_eq!(spec.stages.len(), 3);
    assert_eq!(spec.environments.len(), 2);
    // Execution preferences are policy values, never user inputs.
    assert_eq!(spec.execution.http_port_preference, Some(80));
    assert_eq!(spec.execution.alt_port_preference, Some(32560));
    assert_eq!(spec.execution.isolation.as_deref(), Some("per-run"));
}

#[test]
fn unknown_top_level_field_fails() {
    let yaml = format!("{VALID_YAML}bogus_top: 1\n");
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(err.contains("bogus_top"), "error must name the field: {err}");
}

#[test]
fn unknown_nested_field_fails() {
    let yaml = VALID_YAML.replace(
        "  teardown: true\n",
        "  teardown: true\n  bogus_field: 1\n",
    );
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(err.contains("bogus_field"), "error must name the field: {err}");
}

#[test]
fn unknown_action_name_fails() {
    let yaml = VALID_YAML.replace("action: provision\n", "action: destroy-everything\n");
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(
        err.contains("destroy-everything"),
        "error must name the unknown action: {err}"
    );
}

#[test]
fn headless_as_profile_key_fails_parse() {
    let yaml = VALID_YAML.replace("  plex:\n", "  headless:\n");
    assert!(ProvisionSpec::parse(&yaml).is_err());
}

#[test]
fn headless_as_product_option_fails_validation() {
    let yaml = VALID_YAML.replace(
        "options: [anideck, plex, jellyfin]",
        "options: [anideck, plex, jellyfin, headless]",
    );
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(err.contains("headless"), "error must name headless: {err}");
}

#[test]
fn headless_as_provided_product_fails_resolution() {
    let spec = ProvisionSpec::parse(VALID_YAML).unwrap();
    let err = resolve_inputs(&spec, &provided(&[("product", "headless")]), &cwd())
        .unwrap_err()
        .to_string();
    assert!(err.contains("headless"), "error must name headless: {err}");
}

#[test]
fn missing_plex_claim_fails_only_for_plex() {
    let spec = ProvisionSpec::parse(VALID_YAML).unwrap();

    // Forbidden transition: plex without its mandatory secret is rejected.
    let err = resolve_inputs(&spec, &provided(&[("product", "plex")]), &cwd())
        .unwrap_err()
        .to_string();
    assert!(err.contains("plex_claim"), "error must name plex_claim: {err}");

    // The same absence is fine for every other product.
    let anideck = resolve_inputs(&spec, &provided(&[("product", "anideck")]), &cwd()).unwrap();
    assert_eq!(anideck.product, Product::Anideck);
    assert!(anideck.plex_claim.is_none());

    let jellyfin = resolve_inputs(&spec, &provided(&[("product", "jellyfin")]), &cwd()).unwrap();
    assert_eq!(jellyfin.product, Product::Jellyfin);
    assert!(jellyfin.plex_claim.is_none());
}

#[test]
fn plex_claim_for_non_plex_product_is_rejected() {
    let spec = ProvisionSpec::parse(VALID_YAML).unwrap();
    let err = resolve_inputs(
        &spec,
        &provided(&[("product", "anideck"), ("plex_claim", "some-claim")]),
        &cwd(),
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("plex_claim"), "error must name plex_claim: {err}");
}

#[test]
fn empty_lan_domain_resolves_to_none() {
    let spec = ProvisionSpec::parse(VALID_YAML).unwrap();

    let empty = resolve_inputs(&spec, &provided(&[("LAN_DOMAIN", "")]), &cwd()).unwrap();
    assert_eq!(empty.lan_domain, None);

    let blank = resolve_inputs(&spec, &provided(&[("LAN_DOMAIN", "   ")]), &cwd()).unwrap();
    assert_eq!(blank.lan_domain, None);

    let absent = resolve_inputs(&spec, &provided(&[]), &cwd()).unwrap();
    assert_eq!(absent.lan_domain, None);

    let set = resolve_inputs(&spec, &provided(&[("LAN_DOMAIN", "home.lan")]), &cwd()).unwrap();
    assert_eq!(set.lan_domain.as_deref(), Some("home.lan"));
}

#[test]
fn media_dir_and_product_default_to_cwd_and_anideck() {
    let spec = ProvisionSpec::parse(VALID_YAML).unwrap();
    let resolved = resolve_inputs(&spec, &provided(&[]), &cwd()).unwrap();
    assert_eq!(resolved.media_dir, cwd());
    assert_eq!(resolved.product, Product::Anideck);
    assert_eq!(resolved.product.as_str(), "anideck");
}

#[test]
fn provided_media_dir_and_product_win_over_defaults() {
    let spec = ProvisionSpec::parse(VALID_YAML).unwrap();
    let resolved = resolve_inputs(
        &spec,
        &provided(&[("MEDIA_DIR", "/data/media"), ("product", "jellyfin")]),
        &cwd(),
    )
    .unwrap();
    assert_eq!(resolved.media_dir, PathBuf::from("/data/media"));
    assert_eq!(resolved.product, Product::Jellyfin);
}

#[test]
fn secret_never_appears_in_serialized_plan_or_debug() {
    let spec = ProvisionSpec::parse(VALID_YAML).unwrap();
    let secret = "claim-value-must-never-leak";
    let resolved = resolve_inputs(
        &spec,
        &provided(&[("product", "plex"), ("plex_claim", secret)]),
        &cwd(),
    )
    .unwrap();

    // Debug of the secret itself prints only the redaction marker.
    let secret_debug = format!("{:?}", resolved.plex_claim.as_ref().unwrap());
    assert_eq!(secret_debug, "[redacted]");
    assert!(!secret_debug.contains(secret));

    // The serialized plan snapshot redacts the secret (positive + negative).
    let snapshot = serde_json::to_string(&resolved).expect("plan must serialize");
    assert!(!snapshot.contains(secret), "snapshot leaked the secret: {snapshot}");
    assert!(snapshot.contains("[redacted]"), "snapshot must redact: {snapshot}");

    // Whole-struct Debug must not leak either.
    let whole = format!("{resolved:?}");
    assert!(!whole.contains(secret), "Debug leaked the secret: {whole}");
}

#[test]
fn profile_for_chosen_product_must_exist() {
    let yaml = VALID_YAML.replace("  jellyfin:\n    compose_files: [docker-compose.yml]\n", "");
    let spec = ProvisionSpec::parse(&yaml).expect("default profile exists, spec is valid");
    let err = resolve_inputs(&spec, &provided(&[("product", "jellyfin")]), &cwd())
        .unwrap_err()
        .to_string();
    assert!(err.contains("jellyfin"), "error must name the product: {err}");
    // Before/after: the same spec still resolves its declared default.
    let ok = resolve_inputs(&spec, &provided(&[]), &cwd()).unwrap();
    assert_eq!(ok.product, Product::Anideck);
}

#[test]
fn zero_timeout_and_duplicate_stage_names_fail_validation() {
    let zero = VALID_YAML.replace("timeout_ms: 1800000", "timeout_ms: 0");
    let err = ProvisionSpec::parse(&zero).unwrap_err().to_string();
    assert!(err.contains("timeout"), "error must name timeout: {err}");

    let duplicate = format!("{VALID_YAML}  - name: provision\n    action: verify\n    timeout_ms: 1000\n");
    let err = ProvisionSpec::parse(&duplicate).unwrap_err().to_string();
    assert!(err.contains("duplicate"), "error must name duplication: {err}");
}

#[test]
fn non_per_run_isolation_fails_validation() {
    let yaml = VALID_YAML.replace("isolation: per-run", "isolation: shared");
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(err.contains("per-run"), "error must name per-run: {err}");
}
