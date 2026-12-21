//! Declared pipeline inputs (Task 1): typed schema, serde defaults and validation.
//!
//! A manifest written before the block existed must keep parsing and validating; a malformed
//! declaration (bad name/label, select without options, default outside options, secret with a
//! literal default, duplicate names) must be refused at config validation.

use nervature::repo_config;
use nervature::routes::{EventsConfig, InputKind, PipelineConfig};

fn manifest_with(inputs: &str) -> String {
    format!(
        r#"{{"version":1,"namespace":"a","pipelines":[{{"slug":"pipe","name":"Pipe","stages":[{{"name":"only","command":"true"}}],"inputs":{inputs}}}]}}"#
    )
}

fn parsed_pipeline(inputs: &str) -> PipelineConfig {
    let cfg = repo_config::parse(&manifest_with(inputs)).expect("manifest parses");
    cfg.pipelines.into_iter().next().expect("one pipeline")
}

fn validation_error(inputs: &str) -> String {
    let cfg = repo_config::parse(&manifest_with(inputs)).expect("manifest parses");
    let events: EventsConfig = repo_config::to_events_config(&cfg);
    events.validate().expect_err("config should be rejected")
}

fn validate_ok(inputs: &str) {
    let cfg = repo_config::parse(&manifest_with(inputs)).expect("manifest parses");
    let events: EventsConfig = repo_config::to_events_config(&cfg);
    events.validate().expect("config should validate");
}

#[test]
fn config_without_inputs_stays_valid() {
    let json = r#"{"version":1,"namespace":"a","pipelines":[{"slug":"pipe","name":"Pipe","stages":[{"name":"only","command":"true"}]}]}"#;
    let cfg = repo_config::parse(json).expect("legacy manifest parses");

    // Positive: the pipeline exists and the block is simply empty.
    assert_eq!(cfg.pipelines.len(), 1);
    assert!(cfg.pipelines[0].inputs.is_empty());

    // Negative: the legacy manifest is accepted by both validation entry points.
    repo_config::validate(&cfg, "a").expect("legacy manifest still validates");
    let events: EventsConfig = repo_config::to_events_config(&cfg);
    events
        .validate()
        .expect("legacy manifest validates as events config");
}

#[test]
fn declared_fields_keep_every_property() {
    let inputs = r#"[
        {"name":"TARGET","label":"Target","kind":"text","required":true,"default":"anime2","help":"host name"},
        {"name":"MODE","label":"Mode","kind":"select","required":true,"options":["a","b"],"default":"b"},
        {"name":"FORCE","label":"Force","kind":"confirm","default":"false"},
        {"name":"TOKEN","label":"Token","kind":"secret","required":true}
    ]"#;
    let pipeline = parsed_pipeline(inputs);
    assert_eq!(pipeline.inputs.len(), 4);

    let target = &pipeline.inputs[0];
    assert_eq!(target.name, "TARGET");
    assert_eq!(target.label, "Target");
    assert_eq!(target.kind, InputKind::Text);
    assert!(target.required);
    assert_eq!(target.default.as_deref(), Some("anime2"));
    assert!(target.options.is_empty());
    assert_eq!(target.help.as_deref(), Some("host name"));

    let mode = &pipeline.inputs[1];
    assert_eq!(mode.kind, InputKind::Select);
    let mode_values: Vec<&str> = mode.options.iter().map(|option| option.value()).collect();
    assert_eq!(mode_values, vec!["a", "b"]);
    assert_eq!(mode.default.as_deref(), Some("b"));

    assert_eq!(pipeline.inputs[2].kind, InputKind::Confirm);
    assert_eq!(pipeline.inputs[3].kind, InputKind::Secret);
    assert!(pipeline.inputs[3].default.is_none());

    validate_ok(inputs);
}

#[test]
fn absent_optional_fields_take_defaults() {
    let pipeline = parsed_pipeline(r#"[{"name":"TARGET","label":"Target"}]"#);
    let field = &pipeline.inputs[0];

    assert_eq!(field.name, "TARGET");
    assert_eq!(field.kind, InputKind::Text, "kind defaults to text");
    assert!(!field.required, "required defaults to false");
    assert!(field.default.is_none());
    assert!(field.options.is_empty());
    assert!(field.help.is_none());
}

#[test]
fn name_must_be_an_upper_env_identifier() {
    for bad in ["target", "TARGET-1", "TARGET 1", ""] {
        let inputs = serde_json::json!([{"name": bad, "label": "Target"}]).to_string();
        let error = validation_error(&inputs);
        assert!(error.contains("name"), "name {bad:?}: {error}");
        assert!(error.contains("invalid"), "name {bad:?}: {error}");
    }

    let long_name = "A".repeat(65);
    let inputs = serde_json::json!([{"name": long_name, "label": "Target"}]).to_string();
    let error = validation_error(&inputs);
    assert!(error.contains("name"), "65 chars: {error}");

    // Positive boundary: 64 chars, uppercase/digits/underscore, accepted by validation too.
    let max_name = format!("{}_1", "A".repeat(62));
    let inputs = serde_json::json!([{"name": max_name, "label": "Target"}]).to_string();
    let pipeline = parsed_pipeline(&inputs);
    assert_eq!(pipeline.inputs[0].name.len(), 64);
    validate_ok(&inputs);
}

#[test]
fn empty_or_overlong_label_is_rejected() {
    for bad in ["", "   "] {
        let inputs = serde_json::json!([{"name": "TARGET", "label": bad}]).to_string();
        let error = validation_error(&inputs);
        assert!(error.contains("label"), "label {bad:?}: {error}");
    }

    let long_label = "x".repeat(121);
    let inputs = serde_json::json!([{"name": "TARGET", "label": long_label}]).to_string();
    let error = validation_error(&inputs);
    assert!(error.contains("label"), "121 chars: {error}");

    // Positive boundary: 120 chars is accepted by validation too.
    let max_label = "x".repeat(120);
    let inputs = serde_json::json!([{"name": "TARGET", "label": max_label}]).to_string();
    let pipeline = parsed_pipeline(&inputs);
    assert_eq!(pipeline.inputs[0].label.len(), 120);
    validate_ok(&inputs);
}

#[test]
fn config_without_inputs_serializes_without_the_block() {
    let json = r#"{"version":1,"namespace":"a","pipelines":[{"slug":"pipe","name":"Pipe","stages":[{"name":"only","command":"true"}]}]}"#;
    let cfg = repo_config::parse(json).expect("legacy manifest parses");

    let pipeline = serde_json::to_value(&cfg.pipelines[0]).expect("pipeline serializes");
    assert!(
        pipeline.get("inputs").is_none(),
        "empty `inputs` must be skipped on the wire: {pipeline}"
    );

    let whole = serde_json::to_value(&cfg).expect("config serializes");
    assert!(
        whole["pipelines"][0].get("inputs").is_none(),
        "manifest keeps its legacy shape: {whole}"
    );
}

#[test]
fn repo_config_validate_rejects_invalid_inputs_block() {
    // Regression for the T1 review finding: `/nerv/run` and `/nerv/update` go through
    // `repo_config::validate`, not `EventsConfig::validate`, so the declared block must be
    // validated here before `apply_text`.
    let manifest =
        manifest_with(r#"[{"name":"TOKEN","label":"Token","kind":"secret","default":"hunter2"}]"#);
    let cfg = repo_config::parse(&manifest).expect("manifest parses");
    let err = repo_config::validate(&cfg, "a").expect_err("invalid inputs must be refused");
    assert!(err.to_string().contains("secret"), "{err}");
    assert!(err.to_string().contains("default"), "{err}");

    let valid = manifest_with(r#"[{"name":"TARGET","label":"Target"}]"#);
    let cfg = repo_config::parse(&valid).expect("manifest parses");
    repo_config::validate(&cfg, "a").expect("valid inputs pass repo validation");
}

#[test]
fn select_requires_a_non_empty_options_list() {
    for inputs in [
        r#"[{"name":"MODE","label":"Mode","kind":"select"}]"#,
        r#"[{"name":"MODE","label":"Mode","kind":"select","options":[]}]"#,
    ] {
        let error = validation_error(inputs);
        assert!(error.contains("options"), "{inputs}: {error}");
    }

    validate_ok(r#"[{"name":"MODE","label":"Mode","kind":"select","options":["a","b"]}]"#);
}

#[test]
fn select_default_must_belong_to_options() {
    let error = validation_error(
        r#"[{"name":"MODE","label":"Mode","kind":"select","options":["a","b"],"default":"c"}]"#,
    );
    assert!(error.contains("default"), "{error}");
    assert!(error.contains("MODE"), "{error}");

    validate_ok(
        r#"[{"name":"MODE","label":"Mode","kind":"select","options":["a","b"],"default":"b"}]"#,
    );
}

#[test]
fn secret_cannot_declare_a_literal_default() {
    let error = validation_error(
        r#"[{"name":"TOKEN","label":"Token","kind":"secret","default":"hunter2"}]"#,
    );
    assert!(error.contains("secret"), "{error}");
    assert!(error.contains("default"), "{error}");

    validate_ok(r#"[{"name":"TOKEN","label":"Token","kind":"secret"}]"#);
}

#[test]
fn duplicate_input_names_are_rejected() {
    let error = validation_error(
        r#"[{"name":"TARGET","label":"Target"},{"name":"TARGET","label":"Other"}]"#,
    );
    assert!(error.contains("declared twice"), "{error}");
    assert!(error.contains("TARGET"), "{error}");
}

#[test]
fn unknown_kind_is_rejected_at_parse() {
    let error = repo_config::parse(&manifest_with(
        r#"[{"name":"TARGET","label":"Target","kind":"number"}]"#,
    ))
    .expect_err("unknown kind must not parse");

    assert!(error.to_string().contains("unknown variant"), "{error}");
}

#[test]
fn when_referencing_an_earlier_input_validates_and_roundtrips() {
    let pipeline = parsed_pipeline(
        r#"[
          {"name":"STACK","label":"Stack","kind":"select","required":true,"options":["headless","plex"]},
          {"name":"CLAIM","label":"Claim","kind":"secret","required":true,"when":"STACK=plex"}
        ]"#,
    );
    validate_ok(
        r#"[
          {"name":"STACK","label":"Stack","kind":"select","required":true,"options":["headless","plex"]},
          {"name":"CLAIM","label":"Claim","kind":"secret","required":true,"when":"STACK=plex"}
        ]"#,
    );
    let value = serde_json::to_value(&pipeline).expect("serializa");
    assert_eq!(value["inputs"][1]["when"], serde_json::json!("STACK=plex"));
}

#[test]
fn when_referencing_future_self_unknown_or_malformed_is_rejected() {
    // Future reference: STACK is declared after CLAIM.
    let err = validation_error(
        r#"[
          {"name":"CLAIM","label":"Claim","kind":"secret","required":true,"when":"STACK=plex"},
          {"name":"STACK","label":"Stack","kind":"select","required":true,"options":["headless","plex"]}
        ]"#,
    );
    assert!(err.contains("when"), "erro deve nomear o when: {err}");

    // Self reference.
    let err = validation_error(
        r#"[{"name":"CLAIM","label":"Claim","kind":"secret","required":true,"when":"CLAIM=x"}]"#,
    );
    assert!(err.contains("when"), "erro deve nomear o when: {err}");

    // Unknown reference.
    let err = validation_error(
        r#"[{"name":"CLAIM","label":"Claim","kind":"secret","required":true,"when":"NOPE=x"}]"#,
    );
    assert!(err.contains("when"), "erro deve nomear o when: {err}");

    // Malformed: no '=' separating name and value.
    let err = validation_error(
        r#"[
          {"name":"STACK","label":"Stack","kind":"text"},
          {"name":"CLAIM","label":"Claim","kind":"secret","required":true,"when":"STACK"}
        ]"#,
    );
    assert!(err.contains("when"), "erro deve nomear o when: {err}");
}

#[test]
fn labeled_select_options_parse_validate_and_roundtrip() {
    let pipeline = parsed_pipeline(
        r#"[{"name":"STACK","label":"Stack","kind":"select","required":true,"default":"headless","options":[{"value":"headless","label":"AniDeck"},"plex","jellyfin"]}]"#,
    );
    validate_ok(
        r#"[{"name":"STACK","label":"Stack","kind":"select","required":true,"default":"headless","options":[{"value":"headless","label":"AniDeck"},"plex","jellyfin"]}]"#,
    );
    let value = serde_json::to_value(&pipeline).expect("serializa");
    assert_eq!(
        value["inputs"][0]["options"][0],
        serde_json::json!({"value":"headless","label":"AniDeck"})
    );
    assert_eq!(value["inputs"][0]["options"][1], serde_json::json!("plex"));
    assert_eq!(
        value["inputs"][0]["options"][2],
        serde_json::json!("jellyfin")
    );
}

#[test]
fn labeled_select_default_must_be_a_value_not_a_label() {
    let err = validation_error(
        r#"[{"name":"STACK","label":"Stack","kind":"select","required":true,"default":"AniDeck","options":[{"value":"headless","label":"AniDeck"},"plex"]}]"#,
    );
    assert!(
        err.contains("options"),
        "default por label deve falhar nomeando options: {err}"
    );
}
