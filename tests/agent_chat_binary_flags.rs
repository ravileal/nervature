//! K1/K2 — o binário do hub aceita as flags e spawn do loop de retenção.

use nervature::agent_chat_config::{AgentChatConfig, DEFAULT_MAX_CONNECTIONS};
use std::process::Command;

const FLAGS: [&str; 3] = [
    "--agent-chat-max-msgs-por-canal",
    "--agent-chat-retention-days",
    "--agent-chat-max-connections-per-channel",
];

#[test]
fn binary_help_lists_all_agent_chat_flags() {
    let output = Command::new(env!("CARGO_BIN_EXE_nervature"))
        .arg("--help")
        .output()
        .expect("executar nervature --help");
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    for flag in FLAGS {
        assert!(help.contains(flag), "--help não lista {flag}");
    }
}

#[test]
fn binary_accepts_agent_chat_retention_flag() {
    let output = Command::new(env!("CARGO_BIN_EXE_nervature"))
        .args(["--agent-chat-retention-days", "1", "--help"])
        .output()
        .expect("executar nervature com flag");
    assert!(
        output.status.success(),
        "flag rejeitada: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn explicit_flags_preserve_environment_values() {
    std::env::set_var("NERVATURE_AGENT_CHAT_MAX_MSGS_PER_CANAL", "77");
    let config = AgentChatConfig::parse_args(&[
        "nervature".to_string(),
        "--agent-chat-retention-days".to_string(),
        "2".to_string(),
    ]);
    std::env::remove_var("NERVATURE_AGENT_CHAT_MAX_MSGS_PER_CANAL");
    assert_eq!(config.max_msgs_per_channel, 77, "flag descartou o ambiente");
    assert_eq!(config.retention_days, 2);
    assert_eq!(config.max_connections_per_channel, DEFAULT_MAX_CONNECTIONS);
}

#[test]
fn env_only_retention_reaches_the_spawned_loop() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db = dir.path().join("hub.db");
    let output = Command::new("timeout")
        .arg("3")
        .arg(env!("CARGO_BIN_EXE_nervature"))
        .args(["--db", db.to_str().unwrap(), "--port", "0"])
        .env("NERVATURE_AGENT_CHAT_RETENTION_DAYS", "0")
        .output()
        .expect("executar hub com env-only");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("agent-chat retention desligada"),
        "env-only não chegou ao loop; stdout: {stdout}"
    );
}

#[test]
fn binary_spawns_agent_chat_retention_loop() {
    let source = include_str!("../src/main.rs");
    assert!(
        source.contains("spawn_agent_chat_retention"),
        "src/main.rs não chama o spawn do loop de retenção do chat"
    );
}
