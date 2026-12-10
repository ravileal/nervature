//! Task 2 — validação, limites e broadcast do hub de canais (RED antes do GREEN).

use nervature::agent_chat::{set_publish_send_delay_once_for_tests, AgentChatHub};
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
        .publish("geral", "agent", &"x".repeat(8193), None)
        .await
        .expect_err("texto acima do limite");
    assert_eq!(err.code, "invalid_message", "{}", err.message);

    let ok = hub
        .publish("geral", "agent", &"x".repeat(8192), None)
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

    let sent = hub
        .publish("geral", "agent-a", "ola", None)
        .await
        .expect("publish");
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

/// Follow-up do achado 2 da Task 2: `insert` commita e `tx.send` publica fora de
/// um mesmo lock, então dois publishes concorrentes podem emitir o id 7 antes do
/// 6 e o filtro live `id <= sent` descarta o 6 para sempre. O seam atrasa só o
/// canal `sendrace` entre commit e broadcast; com o commit→broadcast
/// serializado por canal, o segundo publish nem chega a commitar antes do
/// primeiro ter publicado.
#[tokio::test]
async fn concurrent_publish_broadcasts_in_ascending_id_order() {
    let (_dir, hub) = hub().await;
    let mut watcher = hub
        .connect("sendrace", "watcher")
        .await
        .expect("connect watcher");
    set_publish_send_delay_once_for_tests(500);

    let first = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.publish("sendrace", "agent-a", "um", None).await })
    };
    tokio::time::sleep(Duration::from_millis(150)).await;
    let second = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.publish("sendrace", "agent-b", "dois", None).await })
    };
    let first = first.await.expect("join a").expect("publish a");
    let second = second.await.expect("join b").expect("publish b");
    set_publish_send_delay_once_for_tests(0);

    assert_eq!(first.id, 1);
    assert_eq!(second.id, 2);

    let mut ids = Vec::new();
    for label in ["primeiro broadcast", "segundo broadcast"] {
        let got = tokio::time::timeout(Duration::from_secs(3), watcher.recv())
            .await
            .expect(label)
            .expect("canal não fechado");
        ids.push(got.id);
    }
    assert_eq!(
        ids,
        vec![1, 2],
        "broadcast fora de ordem de id (o receptor descartaria o id menor): {ids:?}"
    );
}
