//! Acceptance tests for the embedded Nervature Hub context skill.
//!
//! States (AGENTS-DEVELOPMENT before/during/after): BEFORE = catalog from
//! `list_hub_skills()`; DURING = `serve_hub_skill` calls (valid, traversal,
//! unknown) must not mutate the catalog; AFTER = catalog re-listed and
//! compared. Every check asserts both presence (positive) and absence
//! (negative): rejected calls return no content, accepted content carries no
//! secret-shaped token material.

use nervature::mcp_hub_skill::{
    list_hub_skills, serve_hub_skill, HubSkillError, HUB_CONTEXT_SKILL_NAME,
    HUB_CONTEXT_SKILL_SOURCE, PIPELINE_DEPLOY_SKILL_NAME,
};

fn catalog_names() -> Vec<String> {
    list_hub_skills()
        .iter()
        .map(|d| d.name.to_string())
        .collect()
}

#[test]
fn list_exposes_exactly_the_two_embedded_skills() {
    // BEFORE
    let before = list_hub_skills();
    // positive: exactly two descriptors — hub-context first, then
    // pipeline-deploy, both under the shared embedded source
    assert_eq!(before.len(), 2);
    assert_eq!(before[0].name, HUB_CONTEXT_SKILL_NAME);
    assert_eq!(HUB_CONTEXT_SKILL_NAME, "nervature-hub-context");
    assert_eq!(before[0].source, HUB_CONTEXT_SKILL_SOURCE);
    assert_eq!(HUB_CONTEXT_SKILL_SOURCE, "mcp_embedded");
    assert!(!before[0].description.trim().is_empty());
    assert_eq!(before[1].name, PIPELINE_DEPLOY_SKILL_NAME);
    assert_eq!(PIPELINE_DEPLOY_SKILL_NAME, "hub-pipeline-deploy");
    assert_eq!(before[1].source, HUB_CONTEXT_SKILL_SOURCE);
    assert!(!before[1].description.trim().is_empty());
    // negative: no other skill is advertised as embedded
    assert!(!catalog_names().contains(&"filesystem_fallback".to_string()));
}

#[test]
fn serve_by_exact_name_returns_factual_hub_context() {
    let before = catalog_names();
    let served = serve_hub_skill(HUB_CONTEXT_SKILL_NAME)
        .expect("embedded hub-context skill must be served by its exact name");
    // positive: mirrors the P1 skills.get payload shape
    assert_eq!(served.name, HUB_CONTEXT_SKILL_NAME);
    assert_eq!(served.source, HUB_CONTEXT_SKILL_SOURCE);
    let content = served.content;
    // factual anchors: the four roles of a hub run
    for anchor in ["manager-", "executor-", "operator-", "watcher-"] {
        assert!(content.contains(anchor), "missing role anchor {anchor:?}");
    }
    // factual anchors: the only nrv chat subcommands, with cursor + token var
    for anchor in [
        "nrv chat announce|send|wait",
        "--since",
        "--token",
        "status.md",
    ] {
        assert!(content.contains(anchor), "missing anchor {anchor:?}");
    }
    // use-case shape: the skill is organized by cases, not reference sections
    for anchor in [
        "Case: run a pipeline now",
        "Case: read one request end to end",
        "Case: coordinate a multi-agent run",
    ] {
        assert!(content.contains(anchor), "missing use-case anchor {anchor:?}");
    }
    // factual anchors: prohibitions the skill must state explicitly
    for anchor in [
        "never in a url",
        "background listener",
        "operator",
        "push",
        "merge",
    ] {
        assert!(
            content.to_lowercase().contains(anchor),
            "missing prohibition anchor {anchor:?}"
        );
    }
    // negative: no secret material — instruction uses the variable only
    assert!(
        !content.contains("?token"),
        "token must never ride in a URL"
    );
    assert!(
        !content.contains("token="),
        "token must never be a URL/query value"
    );
    // The only TOK= allowed is loading from the operator-provisioned file;
    // a literal value assignment would leak a secret into the skill.
    for (idx, _) in content.match_indices("TOK=") {
        assert!(
            content[idx..].starts_with("TOK=$(cat"),
            "skill must not carry a literal token value assignment"
        );
    }
    // AFTER: catalog unchanged by serving (deterministic, pure)
    assert_eq!(catalog_names(), before);
    let again = serve_hub_skill(HUB_CONTEXT_SKILL_NAME).expect("repeatable serve");
    assert_eq!(again.content, content);
    assert_eq!(catalog_names(), before);
}

#[test]
fn invalid_and_traversal_names_are_rejected_without_content() {
    let before = catalog_names();
    let invalid_names: Vec<String> = vec![
        String::new(),
        ".".to_string(),
        "..".to_string(),
        "../x".to_string(),
        "a/b".to_string(),
        "a\\b".to_string(),
        "/abs".to_string(),
        "a\0b".to_string(),
    ];
    for name in &invalid_names {
        match serve_hub_skill(name) {
            Err(HubSkillError::InvalidName(_)) => {}
            other => panic!("name {name:?} must be InvalidName, got {other:?}"),
        }
        assert_eq!(
            serve_hub_skill(name).unwrap_err().code(),
            "invalid_arguments",
            "name {name:?} must map to the P1 invalid_arguments code"
        );
        // AFTER each rejection: catalog intact, nothing served
        assert_eq!(catalog_names(), before, "catalog changed after {name:?}");
    }
}

#[test]
fn unknown_valid_name_is_explicit_not_found() {
    let before = catalog_names();
    let err = serve_hub_skill("nao-existe").unwrap_err();
    assert!(
        matches!(err, HubSkillError::NotFound(_)),
        "unknown valid name must be NotFound, got {err:?}"
    );
    assert_eq!(err.code(), "skill_not_found");
    // negative: rejection is an error, never an empty success; catalog intact
    assert_eq!(catalog_names(), before);
    // near-miss names are not silently normalized into a hit
    assert!(serve_hub_skill("nervature-hub-context ").is_err());
    assert!(serve_hub_skill("Nervature-Hub-Context").is_err());
    assert_eq!(catalog_names(), before);
}
