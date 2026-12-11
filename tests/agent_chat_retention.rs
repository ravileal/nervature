//! Task 2 WS-only — flags, teto por canal e retenção por dias (RED antes do GREEN).

use nervature::agent_chat::AgentChatHub;
use nervature::agent_chat_config::{
    AgentChatConfig, DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_MSGS, DEFAULT_RETENTION_DAYS,
};
use nervature::db::{self, agent_chat::AgentChatStore};
use nervature::retention;

async fn setup() -> (tempfile::TempDir, sqlx::SqlitePool) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("retention.sqlite");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (dir, pool)
}

#[tokio::test]
async fn overflowing_channel_a_does_not_prune_channel_b() {
    let (_dir, pool) = setup().await;
    let store = AgentChatStore::new(pool.clone());
    for _ in 0..DEFAULT_MAX_MSGS {
        store
            .insert_message("a", "agent", "msg", "{\"text\":\"x\"}", "2026-12-08T18:00:00Z")
            .await
            .expect("seed A");
    }
    for _ in 0..3 {
        store
            .insert_message("b", "agent", "msg", "{\"text\":\"x\"}", "2026-12-08T18:00:00Z")
            .await
            .expect("seed B");
    }
    let hub = AgentChatHub::new_with_config(store.clone(), AgentChatConfig::default());
    hub.publish("a", "agent", "nova", None).await.expect("publish");

    assert_eq!(store.count_messages("a").await.expect("count A"), DEFAULT_MAX_MSGS);
    assert_eq!(store.count_messages("b").await.expect("count B"), 3, "canal B não pode ser podado");
}

#[tokio::test]
async fn day_retention_removes_only_old_messages_of_the_requested_channel() {
    let (_dir, pool) = setup().await;
    let store = AgentChatStore::new(pool.clone());
    store
        .insert_message("a", "agent", "msg", "{\"text\":\"old\"}", "2026-01-01T00:00:00Z")
        .await
        .expect("old A");
    store
        .insert_message("a", "agent", "msg", "{\"text\":\"new\"}", "2026-12-08T00:00:00Z")
        .await
        .expect("new A");
    store
        .insert_message("b", "agent", "msg", "{\"text\":\"old\"}", "2026-01-01T00:00:00Z")
        .await
        .expect("old B");

    let removed = retention::clean_agent_chat(pool.clone(), "a", "2026-12-01T00:00:00Z")
        .await
        .expect("clean A");
    assert_eq!(removed, 1);
    assert_eq!(store.count_messages("a").await.expect("count A"), 1);
    assert_eq!(store.count_messages("b").await.expect("count B"), 1, "canal B intacto");
    assert_eq!(store.channels().await.expect("channels"), vec!["a".to_string(), "b".to_string()]);
}

#[tokio::test]
async fn retention_loop_spawn_marks_itself_started() {
    let (_dir, pool) = setup().await;
    let task = retention::spawn_agent_chat_retention(pool, AgentChatConfig::default());
    tokio::task::yield_now().await;
    assert!(retention::agent_chat_retention_started(), "loop não foi spawned");
    task.abort();
}

#[tokio::test]
async fn flags_have_defaults_and_accept_custom_values() {
    let defaults = AgentChatConfig::parse_args(&["nervature".to_string()]);
    assert_eq!(defaults.max_msgs_per_channel, DEFAULT_MAX_MSGS);
    assert_eq!(defaults.retention_days, DEFAULT_RETENTION_DAYS);
    assert_eq!(defaults.max_connections_per_channel, DEFAULT_MAX_CONNECTIONS);

    let custom = AgentChatConfig::parse_args(&[
        "nervature".to_string(),
        "--agent-chat-max-msgs-por-canal".to_string(),
        "12".to_string(),
        "--agent-chat-retention-days".to_string(),
        "3".to_string(),
        "--agent-chat-max-connections-per-channel".to_string(),
        "9".to_string(),
    ]);
    assert_eq!(custom.max_msgs_per_channel, 12);
    assert_eq!(custom.retention_days, 3);
    assert_eq!(custom.max_connections_per_channel, 9);
}
