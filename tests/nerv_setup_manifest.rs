//! Minimal schema fixture for the media-stack domain manifest: the real `nerv.json` lives at
//! the root of the media-stack repo (the CLI's default path), so this file keeps only the
//! smallest manifest that exercises the same parse/validate contract — one declarative
//! `setup-apply` pipeline. It is validated by parse only — nothing here executes a pipeline
//! or a shell script.

use nervature::repo_config;
use nervature::routes::{EventsConfig, InputKind, PipelineConfig, StageConfig};

const MANIFEST: &str = include_str!("fixtures/nerv_setup_manifest.fixture.json");
const NAMESPACE: &str = "media-stack";
const SETUP_SLUG: &str = "setup-apply";

fn parsed() -> repo_config::RepoConfigFile {
    repo_config::parse(MANIFEST).expect("setup manifest parses")
}

fn setup_pipeline(cfg: &repo_config::RepoConfigFile) -> &PipelineConfig {
    cfg.pipelines
        .iter()
        .find(|pipeline| pipeline.slug == SETUP_SLUG)
        .expect("setup-apply pipeline exists")
}

/// `^[a-z0-9][a-z0-9._-]*$`, 1..=64: the same command shape the executor accepts.
fn command_valid(command: &str) -> bool {
    let bytes = command.as_bytes();
    (1..=64).contains(&bytes.len())
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes.iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

#[test]
fn manifest_parses_and_validates_for_its_namespace() {
    let cfg = parsed();
    repo_config::validate(&cfg, NAMESPACE).expect("manifest validates");

    // Positive: version/namespace are the declared ones.
    assert_eq!(cfg.version, 1);
    assert_eq!(cfg.namespace, NAMESPACE);
    // Negative: it is a pipeline-only file (no topics/subscribers added).
    assert!(cfg.topics.is_empty(), "no topics in this manifest");
    assert!(cfg.producers.is_empty(), "no producers in this manifest");

    // The same manifest reaches `EventsConfig` (single typed schema).
    let events: EventsConfig = repo_config::to_events_config(&cfg);
    assert_eq!(events.pipelines.len(), cfg.pipelines.len());
}

#[test]
fn exactly_one_pipeline_named_setup_apply() {
    let cfg = parsed();
    assert_eq!(cfg.pipelines.len(), 1, "exactly one pipeline");
    assert_ne!(cfg.pipelines.len(), 0);
    let pipeline = setup_pipeline(&cfg);
    assert_eq!(pipeline.slug, SETUP_SLUG);
    assert!(!pipeline.name.trim().is_empty());
    // Negative: no other slug sneaks in.
    assert!(
        !cfg.pipelines.iter().any(|p| p.slug != SETUP_SLUG),
        "only setup-apply is declared"
    );
}

#[test]
fn every_command_is_safe_and_never_setup() {
    let cfg = parsed();
    let mut commands = Vec::new();
    for pipeline in &cfg.pipelines {
        for stage in &pipeline.stages {
            // Action-only stages carry command=None, which reads as empty here.
            let command = stage.command.as_deref().unwrap_or("");
            assert!(
                command_valid(command),
                "command {:?} violates ^[a-z0-9][a-z0-9._-]*$",
                command
            );
            assert!(
                !command.contains("setup"),
                "command {:?} must not touch setup",
                command
            );
            let lowered = command.to_ascii_lowercase();
            assert!(
                !lowered.contains(';')
                    && !lowered.contains('|')
                    && !lowered.contains('&')
                    && !lowered.contains('$')
                    && !lowered.contains('>')
                    && !lowered.contains('<')
                    && !lowered.contains('`'),
                "command {:?} carries a shell metacharacter",
                command
            );
            commands.push(command.to_string());
        }
    }
    // Negative: the manifest declares at least one stage, and none is the bare `setup`.
    assert!(!commands.is_empty());
    assert!(!commands.iter().any(|command| command == "setup"));
}

#[test]
fn declared_inputs_cover_the_provision_contract() {
    let cfg = parsed();
    // The whole manifest (secret without a literal default included) still validates.
    repo_config::validate(&cfg, NAMESPACE).expect("manifest with declared inputs validates");
    let pipeline = setup_pipeline(&cfg);

    let names: Vec<&str> = pipeline
        .inputs
        .iter()
        .map(|input| input.name.as_str())
        .collect();
    assert_eq!(
        names,
        [
            "MEDIA_DIR",
            "DOWNLOAD_DIR",
            "STACK",
            "LAN_DOMAIN",
            "PLEX_CLAIM"
        ],
        "inputs: {names:?}"
    );
    // Negative: no duplicate and no undeclared input sneaks in.
    assert_eq!(names.len(), 5);
    assert!(!names.contains(&"PLEX_TOKEN"));

    let by_name = |name: &str| {
        pipeline
            .inputs
            .iter()
            .find(|input| input.name == name)
            .expect("declared input")
    };

    for dir in ["MEDIA_DIR", "DOWNLOAD_DIR"] {
        let input = by_name(dir);
        assert_eq!(input.kind, InputKind::Text, "{dir}: {:?}", input.kind);
        assert!(input.required, "{dir} is required");
        assert!(input.default.is_none(), "{dir} declares no default");
        assert!(input.options.is_empty(), "{dir}: {:?}", input.options);
    }

    let stack = by_name("STACK");
    assert_eq!(stack.kind, InputKind::Select);
    assert!(stack.required, "STACK is required");
    let stack_values: Vec<&str> = stack.options.iter().map(|option| option.value()).collect();
    assert_eq!(stack_values, ["plex", "jellyfin", "headless"]);
    assert_eq!(stack.default.as_deref(), Some("plex"));
    // Negative: no flavor outside the select options.
    assert!(!stack.allows_option_value("emby"));

    let lan = by_name("LAN_DOMAIN");
    assert_eq!(lan.kind, InputKind::Text);
    assert!(!lan.required, "LAN_DOMAIN is optional");
    assert!(lan.default.is_none(), "LAN_DOMAIN declares no default");

    let claim = by_name("PLEX_CLAIM");
    assert_eq!(claim.kind, InputKind::Secret);
    assert!(
        !claim.required,
        "PLEX_CLAIM is optional: only the plex flavor uses it"
    );
    // Negative: a secret never carries a literal default in the committed manifest.
    assert!(
        claim.default.is_none(),
        "PLEX_CLAIM must not declare a default"
    );
}

#[test]
fn stages_run_provision_sync_verify_in_order() {
    let cfg = parsed();
    let pipeline = setup_pipeline(&cfg);

    let names: Vec<&str> = pipeline
        .stages
        .iter()
        .map(|stage| stage.name.as_str())
        .collect();
    assert_eq!(
        names,
        ["provision", "sync-stack", "verify"],
        "stages: {names:?}"
    );
    // Negative: exactly the three stages, in that order — provision is not after sync
    // and verify is not before it.
    assert_eq!(names.len(), 3);
    let provision_at = names
        .iter()
        .position(|name| *name == "provision")
        .expect("provision");
    let sync_at = names
        .iter()
        .position(|name| *name == "sync-stack")
        .expect("sync-stack");
    let verify_at = names
        .iter()
        .position(|name| *name == "verify")
        .expect("verify");
    assert!(provision_at < sync_at, "provision runs before sync");
    assert!(sync_at < verify_at, "verify runs after sync");

    let provision: &StageConfig = &pipeline.stages[provision_at];
    assert_eq!(provision.command.as_deref(), Some("pipeline-provision-stack"));
    assert!(provision.docker, "provision runs dockerized like sync");
    assert_eq!(provision.timeout_ms, Some(1_800_000));
    assert_eq!(
        provision.env,
        [
            "EVENT_HUB_INPUT_MEDIA_DIR",
            "EVENT_HUB_INPUT_DOWNLOAD_DIR",
            "EVENT_HUB_INPUT_STACK",
            "EVENT_HUB_INPUT_LAN_DOMAIN",
            "EVENT_HUB_INPUT_PLEX_CLAIM",
        ],
        "provision env is exactly the declared-input env names: {:?}",
        provision.env
    );
    assert!(
        provision.outputs.is_empty(),
        "outputs: {:?}",
        provision.outputs
    );
    assert!(!provision.manual, "the stage runs, it does not pause");

    let verify: &StageConfig = &pipeline.stages[verify_at];
    assert_eq!(verify.command.as_deref(), Some("pipeline-verify-stack"));
    assert!(verify.docker, "verify runs dockerized like sync");
    assert_eq!(verify.timeout_ms, Some(300_000));
    assert_eq!(
        verify.env,
        [
            "EVENT_HUB_ARTIFACT",
            "STACK_DIR",
            "EVENT_HUB_INPUT_STACK",
            "EVENT_HUB_INPUT_LAN_DOMAIN",
        ],
        "verify env: {:?}",
        verify.env
    );
    assert!(verify.outputs.is_empty(), "outputs: {:?}", verify.outputs);
    assert!(!verify.manual, "the stage runs, it does not pause");
    // Negative: verify never receives the secret input.
    assert!(
        !verify.env.iter().any(|name| name.contains("PLEX_CLAIM")),
        "verify env must not carry the secret: {:?}",
        verify.env
    );
}

#[test]
fn sync_stack_is_dockerized_with_the_expected_env_and_no_outputs() {
    let cfg = parsed();
    let pipeline = setup_pipeline(&cfg);
    let stage: &StageConfig = pipeline
        .stages
        .iter()
        .find(|stage| stage.name == "sync-stack")
        .expect("sync-stack stage");

    assert_eq!(stage.command.as_deref(), Some("pipeline-sync-stack"));
    assert!(
        stage.docker,
        "docker: true is required for the socket/stack mounts"
    );
    assert_eq!(stage.timeout_ms, Some(900_000));
    assert!(
        stage.env.iter().any(|name| name == "EVENT_HUB_ARTIFACT"),
        "env: {:?}",
        stage.env
    );
    assert!(
        stage
            .env
            .iter()
            .any(|name| name == "PIPELINE_RESTART_SCRIPT"),
        "restart is delegated to the helper declared in env"
    );
    // Negative: no outputs (this stage publishes no topic) and no manual pause.
    assert!(stage.outputs.is_empty(), "outputs: {:?}", stage.outputs);
    assert!(!stage.manual, "the stage runs, it does not pause");
}

#[test]
fn anime2_environment_pins_the_stack_dir() {
    let cfg = parsed();
    let pipeline = setup_pipeline(&cfg);
    let env = pipeline
        .environments
        .get("anime2")
        .expect("anime2 environment");

    assert_eq!(
        env.get("STACK_DIR").map(String::as_str),
        Some("/opt/stacks/anime2")
    );
    assert_eq!(
        env.get("PIPELINE_RESTART_SCRIPT").map(String::as_str),
        Some("/scripts/pipeline-restart-hub.sh")
    );
    // Negative: the manifest does not pin a second environment by accident.
    assert_eq!(pipeline.environments.len(), 1);
    assert!(!pipeline.environments.contains_key("outro"));
}

#[test]
fn manifest_never_ships_a_setup_script() {
    // Negative by content: no setup command and no shell script reference at all.
    assert!(
        !MANIFEST.contains("\"command\": \"setup\""),
        "manifest must not declare a `setup` command"
    );
    assert!(
        !MANIFEST.contains("setup.sh"),
        "manifest must not reference the interactive host provisioner"
    );
    // Positive control: the declarative commands are the ones present.
    assert!(MANIFEST.contains("\"command\": \"pipeline-provision-stack\""));
    assert!(MANIFEST.contains("\"command\": \"pipeline-sync-stack\""));
    assert!(MANIFEST.contains("\"command\": \"pipeline-verify-stack\""));
}
