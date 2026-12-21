//! Task 1 contract: strict `ProvisionSpec` parsing, semantic validation and
//! input resolution. The fixture below is the canonical media-stack
//! `provision.yaml` shape (sibling front, approved), copied faithfully so
//! the test compiles without depending on that worktree. Written in the
//! no-compile round — executed only after the operator releases CPU
//! (see `.superpowers/sdd/provision-foundation/report.md`).

use std::collections::BTreeMap;
use std::path::PathBuf;

use nervature::provision_spec::{resolve_inputs, Product, ProvisionSpec};

const VALID_YAML: &str = r#"schema: provision/v1
inputs:
  media_dir:
    type: text
    required: true
    default: $cwd
  product:
    type: select
    required: true
    default: anideck
    options:
      - anideck
      - plex
      - jellyfin
  lan_domain:
    type: text
    required: false
  plex_claim:
    type: secret
    required: false
    when: product=plex
profiles:
  anideck:
    media_server: anideck
    anime: true
    # Published app image: the engine pulls it, it never builds the app.
    image: ghcr.io/ravileal/anideck-api:latest
  plex:
    media_server: plex
    anime: false
    requires_secret: plex_claim
  jellyfin:
    media_server: jellyfin
    anime: false
execution:
  isolation: per-run
  project_name: media-stack-{run_id}
  ports:
    http:
      preferred: 80
      fallback: next-free
    alt:
      preferred: 32560
      fallback: next-free
  teardown:
    enabled: true
    scope: per-run
environments:
  local:
    stack_dir: null
    project_name: null
  anime2:
    stack_dir: /opt/stacks/anime2
    project_name: anime2
stages:
  - name: provision
    action: provision_stack
    timeout_ms: 1800000
  - name: sync-stack
    action: sync_stack
    timeout_ms: 900000
  - name: verify
    action: verify_stack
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
fn approved_manifest_shape_parses_exactly() {
    let spec = ProvisionSpec::parse(VALID_YAML).expect("canonical manifest must parse");
    // Positive: every canonical section survived the strict parse.
    assert_eq!(spec.schema, "provision/v1");
    assert_eq!(spec.profiles.len(), 3);
    assert!(spec.profiles.contains_key(&Product::Anideck));
    assert!(spec.profiles.contains_key(&Product::Plex));
    assert!(spec.profiles.contains_key(&Product::Jellyfin));
    assert_eq!(spec.stages.len(), 3);
    assert_eq!(spec.environments.len(), 2);
    // Inputs carry the canonical type/when declarations.
    assert_eq!(spec.inputs.media_dir.input_type, "text");
    assert_eq!(spec.inputs.product.input_type, "select");
    assert_eq!(spec.inputs.product.options.len(), 3);
    assert_eq!(spec.inputs.plex_claim.input_type, "secret");
    assert!(spec.inputs.plex_claim.is_secret());
    assert_eq!(spec.inputs.plex_claim.when.as_deref(), Some("product=plex"));
    // Profiles carry media_server/anime/requires_secret.
    let anideck = &spec.profiles[&Product::Anideck];
    assert_eq!(anideck.media_server.as_deref(), Some("anideck"));
    assert!(anideck.anime);
    assert_eq!(anideck.requires_secret, None);
    assert_eq!(
        anideck.image.as_deref(),
        Some("ghcr.io/ravileal/anideck-api:latest")
    );
    let plex = &spec.profiles[&Product::Plex];
    assert_eq!(plex.media_server.as_deref(), Some("plex"));
    assert!(!plex.anime);
    assert_eq!(plex.requires_secret.as_deref(), Some("plex_claim"));
    assert_eq!(plex.image, None, "plex runs images from its compose files");
    // Execution carries nested ports and the teardown object.
    assert_eq!(spec.execution.ports.http.preferred, Some(80));
    assert_eq!(
        spec.execution.ports.http.fallback.as_deref(),
        Some("next-free")
    );
    assert_eq!(spec.execution.ports.alt.preferred, Some(32560));
    assert_eq!(spec.execution.isolation.as_deref(), Some("per-run"));
    assert!(spec.execution.teardown.enabled);
    assert_eq!(spec.execution.teardown.scope.as_deref(), Some("per-run"));
    // Stages use the canonical builtin action names, in order.
    let actions: Vec<&str> = spec
        .stages
        .iter()
        .map(|stage| stage.action.as_str())
        .collect();
    assert_eq!(actions, ["provision_stack", "sync_stack", "verify_stack"]);
    // Environments: local declares nulls, anime2 its production values.
    assert_eq!(spec.environments["local"].stack_dir, None);
    assert_eq!(spec.environments["local"].project_name, None);
    assert_eq!(
        spec.environments["anime2"].stack_dir,
        Some(PathBuf::from("/opt/stacks/anime2"))
    );
}

#[test]
fn wrong_schema_fails_exact_match() {
    let v2 = VALID_YAML.replace("schema: provision/v1", "schema: provision/v2");
    let err = ProvisionSpec::parse(&v2).unwrap_err().to_string();
    assert!(
        err.contains("provision/v1"),
        "error must name the expected schema: {err}"
    );

    let blank = VALID_YAML.replace("schema: provision/v1", "schema: ''");
    let err = ProvisionSpec::parse(&blank).unwrap_err().to_string();
    assert!(
        err.contains("provision/v1"),
        "error must name the expected schema: {err}"
    );
}

#[test]
fn unknown_input_type_and_bad_port_fallback_fail() {
    let bad_type = VALID_YAML.replace(
        "    type: text\n    required: true\n    default: $cwd\n",
        "    type: number\n    required: true\n    default: $cwd\n",
    );
    let err = ProvisionSpec::parse(&bad_type).unwrap_err().to_string();
    assert!(err.contains("number"), "error must name the type: {err}");

    let bad_fallback = VALID_YAML.replace("fallback: next-free", "fallback: random");
    let err = ProvisionSpec::parse(&bad_fallback).unwrap_err().to_string();
    assert!(
        err.contains("next-free"),
        "error must name next-free: {err}"
    );
}

#[test]
fn profile_image_is_optional_but_must_be_a_trimmed_registry_reference() {
    // Optional: a manifest without `image` still parses (no profile is
    // forced to declare it; the anime profile refuses at execution).
    let without = VALID_YAML.replace("    image: ghcr.io/ravileal/anideck-api:latest\n", "");
    let spec = ProvisionSpec::parse(&without).expect("image is optional");
    assert_eq!(spec.profiles[&Product::Anideck].image, None);

    // Blank, padded and whitespace-bearing values fail before any run.
    for bad in ["''", "'  '", "' ghcr.io/x:1 '", "'ghcr.io/x 1:latest'"] {
        let yaml = VALID_YAML.replace(
            "image: ghcr.io/ravileal/anideck-api:latest",
            &format!("image: {bad}"),
        );
        let err = ProvisionSpec::parse(&yaml)
            .expect_err(&format!("image {bad} must be refused"))
            .to_string();
        assert!(
            err.contains("image"),
            "error must name the image field for {bad}: {err}"
        );
    }
}

#[test]
fn execution_stack_dir_template_parses_and_requires_project_name() {
    let templated = VALID_YAML.replace(
        "  project_name: media-stack-{run_id}\n",
        "  project_name: media-stack-{uuid8}\n  stack_dir: \"{media_dir}/media-stack-{uuid8}\"\n",
    );
    let spec = ProvisionSpec::parse(&templated).expect("stack_dir template parses");
    assert_eq!(
        spec.execution.project_name.as_deref(),
        Some("media-stack-{uuid8}")
    );
    assert_eq!(
        spec.execution.stack_dir.as_deref(),
        Some("{media_dir}/media-stack-{uuid8}")
    );

    // Blank stack_dir fails by name.
    let blank = VALID_YAML.replace(
        "  project_name: media-stack-{run_id}\n",
        "  project_name: media-stack-{uuid8}\n  stack_dir: \"  \"\n",
    );
    let err = ProvisionSpec::parse(&blank).unwrap_err().to_string();
    assert!(err.contains("stack_dir"), "error must name stack_dir: {err}");

    // A destination template without a project identity fails closed.
    let without_project = VALID_YAML.replace(
        "  project_name: media-stack-{run_id}\n",
        "  stack_dir: \"{media_dir}/media-stack-{uuid8}\"\n",
    );
    let err = ProvisionSpec::parse(&without_project)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("project_name"),
        "error must name project_name: {err}"
    );

    // The real media-stack manifest (no environments, template destination)
    // parses whenever the sibling checkout is present.
    let sibling = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../media-stack/provision.yaml");
    if sibling.is_file() {
        let text = std::fs::read_to_string(&sibling).unwrap();
        let spec = ProvisionSpec::parse(&text).expect("media-stack provision.yaml parses");
        assert!(spec.environments.is_empty(), "no environments declared");
        assert_eq!(
            spec.execution.project_name.as_deref(),
            Some("media-stack-{uuid8}")
        );
        assert_eq!(
            spec.execution.stack_dir.as_deref(),
            Some("{media_dir}/media-stack-{uuid8}")
        );
    }
}

#[test]
fn unknown_requires_secret_fails_validation() {
    let yaml = VALID_YAML.replace("requires_secret: plex_claim", "requires_secret: nope_claim");
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(
        err.contains("nope_claim"),
        "error must name the secret: {err}"
    );
}

#[test]
fn unknown_top_level_field_fails() {
    let yaml = format!("{VALID_YAML}bogus_top: 1\n");
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(
        err.contains("bogus_top"),
        "error must name the field: {err}"
    );
}

#[test]
fn unknown_nested_field_fails() {
    let yaml = VALID_YAML.replace(
        "    scope: per-run\n",
        "    scope: per-run\n    bogus_field: 1\n",
    );
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(
        err.contains("bogus_field"),
        "error must name the field: {err}"
    );
}

#[test]
fn unknown_action_name_fails() {
    let yaml = VALID_YAML.replace("action: provision_stack\n", "action: destroy-everything\n");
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
    let yaml = VALID_YAML.replace("      - jellyfin\n", "      - jellyfin\n      - headless\n");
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
    assert!(
        err.contains("plex_claim"),
        "error must name plex_claim: {err}"
    );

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
    assert!(
        err.contains("plex_claim"),
        "error must name plex_claim: {err}"
    );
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
    assert!(
        !snapshot.contains(secret),
        "snapshot leaked the secret: {snapshot}"
    );
    assert!(
        snapshot.contains("[redacted]"),
        "snapshot must redact: {snapshot}"
    );

    // Whole-struct Debug must not leak either.
    let whole = format!("{resolved:?}");
    assert!(!whole.contains(secret), "Debug leaked the secret: {whole}");
}

#[test]
fn profile_for_chosen_product_must_exist() {
    let yaml = VALID_YAML.replace(
        "  jellyfin:\n    media_server: jellyfin\n    anime: false\n",
        "",
    );
    let spec = ProvisionSpec::parse(&yaml).expect("default profile exists, spec is valid");
    let err = resolve_inputs(&spec, &provided(&[("product", "jellyfin")]), &cwd())
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("jellyfin"),
        "error must name the product: {err}"
    );
    // Before/after: the same spec still resolves its declared default.
    let ok = resolve_inputs(&spec, &provided(&[]), &cwd()).unwrap();
    assert_eq!(ok.product, Product::Anideck);
}

#[test]
fn zero_timeout_and_duplicate_stage_names_fail_validation() {
    let zero = VALID_YAML.replace("timeout_ms: 1800000", "timeout_ms: 0");
    let err = ProvisionSpec::parse(&zero).unwrap_err().to_string();
    assert!(err.contains("timeout"), "error must name timeout: {err}");

    let duplicate = format!(
        "{VALID_YAML}  - name: provision\n    action: verify_stack\n    timeout_ms: 1000\n"
    );
    let err = ProvisionSpec::parse(&duplicate).unwrap_err().to_string();
    assert!(
        err.contains("duplicate"),
        "error must name duplication: {err}"
    );
}

#[test]
fn non_per_run_isolation_fails_validation() {
    let yaml = VALID_YAML.replace("isolation: per-run", "isolation: shared");
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(err.contains("per-run"), "error must name per-run: {err}");
}

// ---------------------------------------------------------------------------
// Per-profile execution data (compose_files / stack_flavor / nginx_base)
// ---------------------------------------------------------------------------

/// The canonical shape plus the per-profile execution triple the sibling
/// media-stack manifest declares for the profiles it runs.
fn manifest_with_execution_data() -> String {
    let mut yaml = VALID_YAML.to_string();
    yaml = yaml.replace(
        "  anideck:\n    media_server: anideck\n    anime: true\n",
        "  anideck:\n    media_server: anideck\n    anime: true\n    compose_files:\n      - docker-compose.yml\n      - docker-compose.headless.yml\n      - docker-compose.hub.yml\n      - docker-compose.anime.yml\n    stack_flavor: headless\n    nginx_base: nginx/nginx.conf\n",
    );
    yaml = yaml.replace(
        "  plex:\n    media_server: plex\n    anime: false\n    requires_secret: plex_claim\n",
        "  plex:\n    media_server: plex\n    anime: false\n    requires_secret: plex_claim\n    compose_files:\n      - docker-compose.yml\n      - docker-compose.plex.yml\n    stack_flavor: plex\n    nginx_base: nginx/nginx.conf\n",
    );
    yaml = yaml.replace(
        "  jellyfin:\n    media_server: jellyfin\n    anime: false\n",
        "  jellyfin:\n    media_server: jellyfin\n    anime: false\n    compose_files:\n      - docker-compose.yml\n      - docker-compose.jellyfin.yml\n    stack_flavor: jellyfin\n    nginx_base: nginx/nginx.conf.jellyfin\n",
    );
    yaml
}

#[test]
fn profile_execution_fields_parse_in_declared_order() {
    let spec = ProvisionSpec::parse(&manifest_with_execution_data()).expect("must parse");
    let plex = &spec.profiles[&Product::Plex];
    assert_eq!(
        plex.compose_files,
        [
            PathBuf::from("docker-compose.yml"),
            PathBuf::from("docker-compose.plex.yml"),
        ],
        "the base list keeps the manifest order"
    );
    assert_eq!(plex.stack_flavor.as_deref(), Some("plex"));
    assert_eq!(plex.nginx_base.as_deref(), Some("nginx/nginx.conf"));
    let jellyfin = &spec.profiles[&Product::Jellyfin];
    assert_eq!(jellyfin.stack_flavor.as_deref(), Some("jellyfin"));
    assert_eq!(
        jellyfin.nginx_base.as_deref(),
        Some("nginx/nginx.conf.jellyfin")
    );
    // AniDeck keeps its declared values too (the engine does not override
    // a declared base).
    let anideck = &spec.profiles[&Product::Anideck];
    assert_eq!(anideck.compose_files.len(), 4);
    assert_eq!(anideck.stack_flavor.as_deref(), Some("headless"));

    // Positive/negative: the canonical manifest without the new fields
    // still parses, with the fields absent (the engine's fallback case).
    let legacy = ProvisionSpec::parse(VALID_YAML).unwrap();
    let plex = &legacy.profiles[&Product::Plex];
    assert!(plex.compose_files.is_empty());
    assert_eq!(plex.stack_flavor, None);
    assert_eq!(plex.nginx_base, None);
}

#[test]
fn unknown_profile_execution_field_fails() {
    let yaml = VALID_YAML.replace(
        "  plex:\n    media_server: plex\n",
        "  plex:\n    media_server: plex\n    nginx_bass: nginx/nginx.conf\n",
    );
    let err = ProvisionSpec::parse(&yaml).unwrap_err().to_string();
    assert!(
        err.contains("nginx_bass"),
        "a typo in a profile field must be named: {err}"
    );
}

#[test]
fn malformed_profile_execution_paths_fail_validation() {
    let absolute = manifest_with_execution_data().replace(
        "      - docker-compose.plex.yml\n",
        "      - /etc/passwd\n",
    );
    let err = ProvisionSpec::parse(&absolute).unwrap_err().to_string();
    assert!(
        err.contains("compose_files") && err.contains("relative"),
        "absolute compose files must be refused: {err}"
    );

    let traversal = manifest_with_execution_data().replace(
        "    nginx_base: nginx/nginx.conf.jellyfin\n",
        "    nginx_base: ../outside.conf\n",
    );
    let err = ProvisionSpec::parse(&traversal).unwrap_err().to_string();
    assert!(
        err.contains("nginx_base") && err.contains("run root"),
        "a traversal nginx base must be refused: {err}"
    );

    let blank_flavor = manifest_with_execution_data().replace(
        "    stack_flavor: jellyfin\n",
        "    stack_flavor: '  '\n",
    );
    let err = ProvisionSpec::parse(&blank_flavor).unwrap_err().to_string();
    assert!(
        err.contains("stack_flavor"),
        "a blank flavor must be refused: {err}"
    );
}

#[test]
fn pipeline_input_product_wins_over_the_generic_keys_in_resolution() {
    let spec = ProvisionSpec::parse(VALID_YAML).unwrap();
    let resolved = resolve_inputs(
        &spec,
        &provided(&[
            ("EVENT_HUB_INPUT_PRODUCT", "plex"),
            ("PRODUCT", "anideck"),
            ("product", "anideck"),
            ("PLEX_CLAIM", "claim"),
        ]),
        &cwd(),
    )
    .unwrap();
    assert_eq!(
        resolved.product,
        Product::Plex,
        "the pipeline input form owns the product, matching the engine gate"
    );
    assert_eq!(
        resolved.plex_claim.as_ref().map(|secret| secret.expose()),
        Some("claim")
    );

    // Negative: an uppercase PRODUCT alone still resolves (compatibility).
    let upper = resolve_inputs(&spec, &provided(&[("PRODUCT", "jellyfin")]), &cwd()).unwrap();
    assert_eq!(upper.product, Product::Jellyfin);
}
