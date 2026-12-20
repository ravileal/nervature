//! Task 1 of the CI/CD queue: backward-compatible pipeline config fields + dependency validation.

use nervature::pipeline_queue::{
    normalize_locks, validate_dependency_graph, validate_pipeline_dependencies,
};
use nervature::routes::{PipelineConfig, StageConfig};
use serde_json::{json, Value};

const LEGACY_PIPELINE: &str = r#"{
  "slug": "anideck-release",
  "name": "AniDeck release",
  "description": "Build and deploy",
  "stages": [
    {
      "name": "build",
      "command": "pipeline-build",
      "timeout_ms": 600000,
      "docker": true,
      "env": ["DEPLOY_SERVICE"],
      "outputs": [{"kind": "event", "topic": "pipeline.deployable"}],
      "max_attempts": 2,
      "backoff_ms": 500,
      "depends_on": [],
      "manual": false
    },
    {
      "name": "deploy",
      "command": "pipeline-deploy"
    }
  ],
  "environments": {"gated": {"A": "1"}},
  "inputs": [
    {"name": "BRANCH", "label": "Branch", "kind": "text", "required": true}
  ],
  "executor_source": {"url": "https://github.com/example/repo", "ref": "develop"},
  "default_environment": "gated"
}"#;

fn legacy_config() -> PipelineConfig {
    serde_json::from_str(LEGACY_PIPELINE).expect("legacy config parses")
}

fn pipeline(slug: &str, deps: &[&str]) -> PipelineConfig {
    let depends_on: Vec<Value> = deps
        .iter()
        .map(|dep| json!({"pipeline": dep, "service": dep}))
        .collect();
    serde_json::from_value(json!({
        "slug": slug,
        "name": slug,
        "depends_on": depends_on
    }))
    .expect("pipeline config")
}

fn entries(items: &[(&str, bool, &[&str])]) -> Vec<(String, bool, PipelineConfig)> {
    items
        .iter()
        .map(|(slug, enabled, deps)| ((*slug).to_string(), *enabled, pipeline(slug, deps)))
        .collect()
}

// ---------------------------------------------------------------------------------------------
// PipelineConfig / StageConfig compatibility
// ---------------------------------------------------------------------------------------------

#[test]
fn legacy_config_parses_with_queue_defaults_and_roundtrips() {
    let cfg = legacy_config();
    assert_eq!(cfg.slug, "anideck-release");
    assert_eq!(cfg.service, None);
    assert_eq!(cfg.stack, None);
    assert!(cfg.locks.is_empty());
    assert!(cfg.depends_on.is_empty());
    assert_eq!(cfg.stages.len(), 2);
    assert!(cfg.stages[0].docker, "legacy docker preserved");
    assert!(!cfg.stages[0].deploy);
    assert!(!cfg.stages[1].deploy);

    // Serialization keeps the legacy fields and does not invent queue fields.
    let value = serde_json::to_value(&cfg).expect("serialize");
    assert!(
        value.get("service").is_none(),
        "service omitted when absent: {value}"
    );
    assert!(
        value.get("stack").is_none(),
        "stack omitted when absent: {value}"
    );
    assert!(
        value.get("locks").is_none(),
        "locks omitted when empty: {value}"
    );
    assert!(
        value.get("depends_on").is_none(),
        "depends_on omitted when empty: {value}"
    );
    assert!(
        value["stages"][0].get("deploy").is_none(),
        "deploy omitted when false: {value}"
    );
    assert_eq!(value["stages"][0]["command"], "pipeline-build");
    assert_eq!(value["default_environment"], "gated");

    // Roundtrip is lossless and still parses.
    let again: PipelineConfig = serde_json::from_value(value).expect("reparse");
    assert_eq!(again.slug, cfg.slug);
    assert_eq!(again.stages, cfg.stages);
    assert_eq!(again.inputs, cfg.inputs);
    assert_eq!(again.executor_source, cfg.executor_source);
    assert_eq!(again.environments, cfg.environments);
    assert_eq!(again.default_environment, cfg.default_environment);
}

#[test]
fn queue_config_fields_parse_and_serialize() {
    let raw = json!({
        "slug": "anideck-release",
        "name": "AniDeck release",
        "service": "anideck",
        "stack": "anime2",
        "locks": ["stack:anime2", "volume:event-hub-gates-work"],
        "depends_on": [
            {
                "pipeline": "nervature-release",
                "service": "hub",
                "health_url": "http://anime2-hub:8095/ready",
                "health_timeout_ms": 2000
            },
            {"pipeline": "base"}
        ],
        "stages": [
            {"name": "build", "command": "pipeline-build"},
            {"name": "deploy", "command": "pipeline-deploy", "deploy": true}
        ]
    });
    let cfg: PipelineConfig = serde_json::from_value(raw).expect("new config parses");
    assert_eq!(cfg.service.as_deref(), Some("anideck"));
    assert_eq!(cfg.stack.as_deref(), Some("anime2"));
    assert_eq!(
        cfg.locks,
        vec![
            "stack:anime2".to_string(),
            "volume:event-hub-gates-work".to_string()
        ]
    );
    assert_eq!(cfg.depends_on.len(), 2);
    assert_eq!(cfg.depends_on[0].pipeline, "nervature-release");
    assert_eq!(cfg.depends_on[0].service.as_deref(), Some("hub"));
    assert_eq!(
        cfg.depends_on[0].health_url.as_deref(),
        Some("http://anime2-hub:8095/ready")
    );
    assert_eq!(cfg.depends_on[0].health_timeout_ms, Some(2000));
    assert_eq!(cfg.depends_on[1].pipeline, "base");
    assert_eq!(cfg.depends_on[1].service, None);
    assert_eq!(cfg.depends_on[1].health_url, None);
    assert_eq!(cfg.depends_on[1].health_timeout_ms, None);
    assert!(!cfg.stages[0].deploy);
    assert!(cfg.stages[1].deploy);

    let value = serde_json::to_value(&cfg).expect("serialize new config");
    assert_eq!(value["service"], "anideck");
    assert_eq!(value["stack"], "anime2");
    assert_eq!(value["locks"][0], "stack:anime2");
    assert_eq!(value["depends_on"][0]["pipeline"], "nervature-release");
    assert_eq!(value["depends_on"][0]["health_timeout_ms"], 2000);
    assert_eq!(value["stages"][1]["deploy"], true);

    // Stage with deploy defaults to false when parsed alone.
    let stage: StageConfig =
        serde_json::from_value(json!({"name": "s", "command": "true"})).expect("stage");
    assert!(!stage.deploy);
    let stage_deploy: StageConfig =
        serde_json::from_value(json!({"name": "s", "command": "true", "deploy": true}))
            .expect("stage deploy");
    assert!(stage_deploy.deploy);
}

// ---------------------------------------------------------------------------------------------
// normalize_locks
// ---------------------------------------------------------------------------------------------

#[test]
fn normalize_locks_trims_drops_empty_and_dedups_deterministically() {
    let input = vec![
        " stack:anime2 ".to_string(),
        "".to_string(),
        "   ".to_string(),
        "stack:anime2".to_string(),
        "volume:event-hub-gates-work".to_string(),
        "stack:anime2".to_string(),
    ];
    let expected = vec![
        "stack:anime2".to_string(),
        "volume:event-hub-gates-work".to_string(),
    ];
    assert_eq!(normalize_locks(&input), expected);
    // Deterministic across repetitions.
    for _ in 0..5 {
        assert_eq!(normalize_locks(&input), expected);
    }
    assert!(normalize_locks(&[]).is_empty());
    assert!(normalize_locks(&[" ".to_string(), "\t".to_string()]).is_empty());
}

// ---------------------------------------------------------------------------------------------
// validate_dependency_graph
// ---------------------------------------------------------------------------------------------

#[test]
fn valid_graphs_pass() {
    let empty: Vec<(String, bool, PipelineConfig)> = Vec::new();
    assert!(validate_dependency_graph(&empty).is_ok());
    assert!(validate_pipeline_dependencies(&empty).is_ok());

    let chain = entries(&[("a", true, &["b"]), ("b", true, &["c"]), ("c", true, &[])]);
    assert!(validate_dependency_graph(&chain).is_ok());
    assert!(validate_pipeline_dependencies(&chain).is_ok());

    // Disabled entries are not part of the active graph and their own deps are ignored.
    let with_disabled = entries(&[("a", true, &[]), ("old", false, &["missing"])]);
    assert!(validate_dependency_graph(&with_disabled).is_ok());
}

#[test]
fn missing_and_disabled_dependencies_are_named() {
    let missing = entries(&[("a", true, &["base"])]);
    let err = validate_dependency_graph(&missing).expect_err("missing dependency");
    let text = err.to_string();
    assert!(
        text.contains("dependency_missing: base"),
        "missing error must name the slug: {text}"
    );

    let disabled = entries(&[("a", true, &["base"]), ("base", false, &[])]);
    let err = validate_dependency_graph(&disabled).expect_err("disabled dependency");
    let text = err.to_string();
    assert!(
        text.contains("dependency_missing: base"),
        "disabled dependency must be dependency_missing: {text}"
    );

    let wrapper = validate_pipeline_dependencies(&disabled).expect_err("wrapper");
    assert!(wrapper.to_string().contains("dependency_missing: base"));
}

#[test]
fn cycles_report_full_path_including_self_dependency() {
    let cycle = entries(&[
        ("a", true, &["b"]),
        ("b", true, &["c"]),
        ("c", true, &["a"]),
    ]);
    let err = validate_dependency_graph(&cycle).expect_err("cycle");
    let text = err.to_string();
    assert!(
        text.contains("dependency_cycle: a -> b -> c -> a"),
        "cycle error must include the full path: {text}"
    );

    let self_cycle = entries(&[("a", true, &["a"])]);
    let err = validate_dependency_graph(&self_cycle).expect_err("self cycle");
    let text = err.to_string();
    assert!(
        text.contains("dependency_cycle: a -> a"),
        "self cycle error must include the path: {text}"
    );

    // Cycle behind a valid prefix is still found and does not get reported as missing.
    let prefixed = entries(&[
        ("root", true, &["a"]),
        ("a", true, &["b"]),
        ("b", true, &["a"]),
    ]);
    let err = validate_dependency_graph(&prefixed).expect_err("prefixed cycle");
    let text = err.to_string();
    assert!(
        text.contains("dependency_cycle: a -> b -> a"),
        "cycle path should start at the cycle node: {text}"
    );
}
