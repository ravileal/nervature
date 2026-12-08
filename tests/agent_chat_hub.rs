//! Task 2 — validação, limites e broadcast do hub de canais (RED antes do GREEN).

use nervature::agent_chat::AgentChatHub;
use nervature::db::agent_chat::AgentChatStore;
use nervature::db::migration::init;
use std::time::Duration;

async fn hub() -> (tempfile::TempDir, AgentChatHub) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("hub.sqlite");
    let pool = init(path.to_str().expect("path")).await.expect("init db");
    (dir, AgentChatHub::new(AgentChatStore::new(pool), 20))
}

#[tokio::test]
async fn invalid_names_are_rejected() {
    let (_dir, hub) = hub().await;
    let long = "a".repeat(121);
    for name in ["", "Bad Name", long.as_str()] {
        let err = hub.connect("geral", name).await.expect_err("nome inválido");
        assert_eq!(err.code, "invalid_name", "nome {name:?}: {}", err.message);
    }
}

#[tokio::test]
async fn invalid_channels_are_rejected_including_reserved_prefixes() {
    let (_dir, hub) = hub().await;
    let long = "a".repeat(121);
    for channel in ["", "Bad Channel", long.as_str(), "agent.req.foo", "agent.reply.foo"] {
        let err = hub.connect(channel, "agent").await.expect_err("canal inválido");
        assert_eq!(err.code, "invalid_channel", "canal {channel:?}: {}", err.message);
    }
}

#[tokio::test]
async fn text_above_eight_kib_is_rejected() {
    let (_dir, hub) = hub().await;
    let err = hub
        .publish("geral", "agent", &"x".repeat(8193))
        .await
        .expect_err("texto acima do limite");
    assert_eq!(err.code, "invalid_message", "{}", err.message);

    let ok = hub
        .publish("geral", "agent", &"x".repeat(8192))
        .await
        .expect("8192 bytes devem passar");
    assert_eq!(ok.id, 1);
}

#[tokio::test]
async fn twenty_first_connection_is_rejected_without_killing_the_first_twenty() {
    let (_dir, hub) = hub().await;
    let mut connections = Vec::new();
    for i in 0..20 {
        connections.push(
            hub.connect("geral", &format!("agent-{i}"))
                .await
                .expect("conexão dentro do limite"),
        );
    }
    let err = hub
        .connect("geral", "agent-20")
        .await
        .expect_err("21ª conexão deve falhar");
    assert_eq!(err.code, "limit_exceeded", "{}", err.message);
    assert_eq!(connections.len(), 20, "as 20 primeiras devem seguir vivas");

    drop(connections.remove(0));
    hub.connect("geral", "agent-21")
        .await
        .expect("vaga liberada deve aceitar nova conexão");
}

#[tokio::test]
async fn publish_broadcasts_after_commit_to_sender_and_peers() {
    let (_dir, hub) = hub().await;
    let mut first = hub.connect("geral", "agent-a").await.expect("connect a");
    let mut second = hub.connect("geral", "agent-b").await.expect("connect b");

    let sent = hub.publish("geral", "agent-a", "ola").await.expect("publish");
    assert_eq!(sent.id, 1, "id deve vir do servidor");
    assert!(!sent.ts.is_empty(), "ts deve vir do servidor");
    assert_eq!(sent.from, "agent-a");

    for receiver in [&mut first, &mut second] {
        let got = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("broadcast não demorar")
            .expect("canal não fechado");
        assert_eq!(got.id, sent.id);
        assert_eq!(got.from, sent.from);
        assert_eq!(got.ts, sent.ts);
    }
}
