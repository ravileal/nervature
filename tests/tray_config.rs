//! Task 1 of the tray launcher: the `tray` section of `events.json` is declared, parsed and
//! validated by the hub. The client only renders what this config declares, so the schema is the
//! single owner of the menu contents.
//!
//! Coverage:
//! - absent section: old configs stay valid and decode to an empty, disabled menu;
//! - declared items: positive parse with and without `timeout_ms`;
//! - invalid entries are refused (command regex/length, label emptiness/length, duplicates);
//! - unknown keys inside the block are refused instead of silently ignored.

use nervature::routes::EventsConfig;

fn parse(raw: &str) -> EventsConfig {
    serde_json::from_str(raw).expect("config must parse")
}

fn validate(raw: &str) -> Result<(), String> {
    parse(raw).validate()
}

const TRAY_OK: &str = r#"{
    "tray": {
        "enabled": true,
        "items": [
            { "command": "hello", "label": "Ping de teste" },
            { "command": "deploy.prod-2", "label": "Deploy", "timeout_ms": 30000 }
        ]
    }
}"#;

#[test]
fn config_without_tray_stays_valid_and_defaults_to_empty_menu() {
    let cfg = parse("{}");

    assert!(!cfg.tray.enabled, "absent tray must mean disabled");
    assert!(cfg.tray.items.is_empty(), "absent tray must mean empty");

    // A file with other sections but no `tray` keeps loading too.
    let cfg = parse(r#"{ "producers": {} }"#);
    assert!(!cfg.tray.enabled);
    assert!(cfg.tray.items.is_empty());

    // After/positive: the empty menu is accepted by validation as well.
    assert!(cfg.validate().is_ok(), "old config must stay valid");
}

#[test]
fn declared_items_parse_and_validate() {
    let cfg = parse(TRAY_OK);

    assert!(cfg.tray.enabled);
    assert_eq!(cfg.tray.items.len(), 2);
    assert_eq!(cfg.tray.items[0].command, "hello");
    assert_eq!(cfg.tray.items[0].label, "Ping de teste");
    assert_eq!(cfg.tray.items[0].timeout_ms, None);
    assert_eq!(cfg.tray.items[1].timeout_ms, Some(30000));

    assert_eq!(cfg.validate(), Ok(()));
}

#[test]
fn command_must_match_the_run_regex() {
    // Uppercase is refused (regex is lowercase-only).
    let raw = r#"{ "tray": { "enabled": true, "items": [
        { "command": "Hello", "label": "x" }
    ] } }"#;
    let err = validate(raw).expect_err("uppercase command must be refused");
    assert!(err.contains("tray"), "error must name the section: {err}");
    assert!(err.contains("Hello"), "error must name the item: {err}");

    // A leading separator is refused, and so is an empty command.
    for command in ["-bad", ".bad", "_bad", ""] {
        let raw = format!(
            r#"{{ "tray": {{ "enabled": true, "items": [ {{ "command": "{}", "label": "x" }} ] }} }}"#,
            command
        );
        assert!(
            validate(&raw).is_err(),
            "command {command:?} must be refused"
        );
    }

    // Boundaries: 64 chars pass, 65 fail.
    let ok = format!(
        r#"{{ "tray": {{ "enabled": true, "items": [ {{ "command": "{}", "label": "x" }} ] }} }}"#,
        "a".repeat(64)
    );
    assert!(validate(&ok).is_ok(), "64-char command must pass");

    let too_long = format!(
        r#"{{ "tray": {{ "enabled": true, "items": [ {{ "command": "{}", "label": "x" }} ] }} }}"#,
        "a".repeat(65)
    );
    assert!(validate(&too_long).is_err(), "65-char command must fail");
}

#[test]
fn label_must_be_1_to_120_chars() {
    // Empty and whitespace-only labels are refused.
    for label in ["", "   "] {
        let raw = format!(
            r#"{{ "tray": {{ "enabled": true, "items": [ {{ "command": "hello", "label": "{label}" }} ] }} }}"#
        );
        assert!(validate(&raw).is_err(), "label {label:?} must be refused");
    }

    // Boundaries: 120 chars pass, 121 fail.
    let ok = format!(
        r#"{{ "tray": {{ "enabled": true, "items": [ {{ "command": "hello", "label": "{}" }} ] }} }}"#,
        "l".repeat(120)
    );
    assert!(validate(&ok).is_ok(), "120-char label must pass");

    let too_long = format!(
        r#"{{ "tray": {{ "enabled": true, "items": [ {{ "command": "hello", "label": "{}" }} ] }} }}"#,
        "l".repeat(121)
    );
    let err = validate(&too_long).expect_err("121-char label must fail");
    assert!(err.contains("tray"), "error must name the section: {err}");
}

#[test]
fn duplicate_commands_are_refused() {
    let raw = r#"{ "tray": { "enabled": true, "items": [
        { "command": "hello", "label": "One" },
        { "command": "hello", "label": "Two" }
    ] } }"#;

    let err = validate(raw).expect_err("duplicate command must be refused");
    assert!(err.contains("duplicate"), "error must say duplicate: {err}");
    assert!(err.contains("hello"), "error must name the command: {err}");
}

#[test]
fn unknown_keys_inside_tray_are_refused() {
    let raw = r#"{ "tray": { "enabled": true, "items": [], "extra": 1 } }"#;
    assert!(
        serde_json::from_str::<EventsConfig>(raw).is_err(),
        "unknown tray key must be refused"
    );

    let raw = r#"{ "tray": { "enabled": true, "items": [
        { "command": "hello", "label": "x", "icon": "nope" }
    ] } }"#;
    assert!(
        serde_json::from_str::<EventsConfig>(raw).is_err(),
        "unknown item key must be refused"
    );
}
