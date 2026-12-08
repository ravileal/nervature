//! Task 1 — persistência atômica do chat nativo (RED antes do GREEN).

use nervature::db::agent_chat::AgentChatStore;
use nervature::db::migration::init;

async fn store() -> (tempfile::TempDir, AgentChatStore) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("chat.sqlite");
    let pool = init(path.to_str().expect("path")).await.expect("init db");
    (dir, AgentChatStore::new(pool))
}

#[tokio::test]
async fn concurrent_inserts_get_contiguous_ids_per_channel() {
    let (_dir, store) = store().await;
    let mut handles = Vec::new();
    for i in 0..20 {
        let s = store.clone();
        handles.push(tokio::spawn(async move {
            s.insert_message(
                "geral",
                &format!("agente-{i}"),
                "msg",
                &format!("{{\"text\":\"m{i}\"}}"),
                "2026-12-08T18:00:00Z",
            )
            .await
            .expect("insert")
        }));
    }
    let mut ids: Vec<i64> = Vec::new();
    for handle in handles {
        ids.push(handle.await.expect("join"));
    }
    ids.sort_unstable();
    assert_eq!(ids, (1..=20).collect::<Vec<_>>(), "ids com buraco: {ids:?}");
}

#[tokio::test]
async fn history_uses_exclusive_before_and_respects_limit() {
    let (_dir, store) = store().await;
    for id in 1..=5 {
        store
            .insert_message(
                "geral",
                "agente",
                "msg",
                &format!("{{\"text\":\"m{id}\"}}"),
                "2026-12-08T18:00:00Z",
            )
            .await
            .expect("insert");
    }
    let newest_two = store.history("geral", None, 2).await.expect("history");
    assert_eq!(
        newest_two.iter().map(|m| m.id).collect::<Vec<_>>(),
        vec![4, 5],
        "history sem before deve devolver os 2 mais recentes"
    );
    let older = store.history("geral", Some(4), 10).await.expect("history");
    assert_eq!(
        older.iter().map(|m| m.id).collect::<Vec<_>>(),
        vec![1, 2, 3],
        "before deve ser exclusivo"
    );
}

#[tokio::test]
async fn retention_never_touches_another_channel() {
    let (_dir, store) = store().await;
    for channel in ["a", "b"] {
        for i in 1..=3 {
            store
                .insert_message(
                    channel,
                    "agente",
                    "msg",
                    &format!("{{\"text\":\"{channel}{i}\"}}"),
                    &format!("2026-12-0{}T18:00:00Z", i),
                )
                .await
                .expect("insert");
        }
    }
    let removed = store.delete_excess("a", 1).await.expect("delete_excess");
    assert_eq!(removed, 2, "canal A devia perder 2 mensagens");
    assert_eq!(store.history("a", None, 10).await.expect("history").len(), 1);
    assert_eq!(store.history("b", None, 10).await.expect("history").len(), 3);

    store
        .delete_before("b", "2026-12-02T00:00:00Z")
        .await
        .expect("delete_before");
    assert_eq!(store.history("b", None, 10).await.expect("history").len(), 2);
    assert_eq!(store.history("a", None, 10).await.expect("history").len(), 1);
}
