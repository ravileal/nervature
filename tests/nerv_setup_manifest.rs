//! Versioned `media-stack/nerv.setup.json` (Task 6): one declarative `setup-apply` pipeline that
//! renders the stack configs and delegates the restart to the existing helper. It is validated by
//! parse only — nothing here executes a pipeline or a shell script.

use nervature::repo_config;
use nervature::routes::{EventsConfig, PipelineConfig, StageConfig};

const MANIFEST: &str = include_str!("../media-stack/nerv.setup.json");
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
            assert!(
                command_valid(&stage.command),
                "command {:?} violates ^[a-z0-9][a-z0-9._-]*$",
                stage.command
            );
            assert!(
                !stage.command.contains("setup"),
                "command {:?} must not touch setup",
                stage.command
            );
            let lowered = stage.command.to_ascii_lowercase();
            assert!(
                !lowered.contains(';')
                    && !lowered.contains('|')
                    && !lowered.contains('&')
                    && !lowered.contains('$')
                    && !lowered.contains('>')
                    && !lowered.contains('<')
                    && !lowered.contains('`'),
                "command {:?} carries a shell metacharacter",
                stage.command
            );
            commands.push(stage.command.clone());
        }
    }
    // Negative: the manifest declares at least one stage, and none is the bare `setup`.
    assert!(!commands.is_empty());
    assert!(!commands.iter().any(|command| command == "setup"));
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

    assert_eq!(stage.command, "pipeline-sync-stack");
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
    // Positive control: the declarative command is the one present.
    assert!(MANIFEST.contains("\"command\": \"pipeline-sync-stack\""));
}
