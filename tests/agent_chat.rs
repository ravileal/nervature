use nervature::db;
use sqlx::SqlitePool;

async fn test_pool() -> SqlitePool {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("agent_chat.db");
    // Leak the tempdir so the DB file lives for the duration of the test.
    std::mem::forget(dir);
    db::init(path.to_str().unwrap()).await.expect("init db")
}

#[tokio::test]
async fn db_persists_and_lists_messages_in_order() {
    let pool = test_pool().await;

    let m1 = db::agent_chat::insert_message(&pool, "geral", "alice", "msg", "oi")
        .await
        .expect("insert m1");
    let m2 = db::agent_chat::insert_message(&pool, "geral", "bob", "msg", "ola")
        .await
        .expect("insert m2");
    let m3 = db::agent_chat::insert_message(&pool, "geral", "alice", "system", "entrou")
        .await
        .expect("insert m3");

    // Different channel must not be mixed in.
    let _other = db::agent_chat::insert_message(&pool, "outro", "eve", "msg", "x")
        .await
        .expect("insert other");

    let all = db::agent_chat::list_messages(&pool, "geral", None, 10)
        .await
        .expect("list all");
    assert_eq!(all.len(), 3);
    assert_eq!(all[0].id, m1.id);
    assert_eq!(all[1].id, m2.id);
    assert_eq!(all[2].id, m3.id);
    assert!(all[0].id < all[1].id && all[1].id < all[2].id);
    assert_eq!(all[0].channel, "geral");
    assert_eq!(all[0].from_name, "alice");
    assert_eq!(all[0].kind, "msg");
    assert_eq!(all[0].text, "oi");
    for m in &all {
        assert!(!m.ts.is_empty(), "ts must be set by server");
    }

    // before filter: only messages with id < m3.id
    let before = db::agent_chat::list_messages(&pool, "geral", Some(m3.id), 10)
        .await
        .expect("list before");
    assert_eq!(before.len(), 2);
    assert_eq!(before[0].id, m1.id);
    assert_eq!(before[1].id, m2.id);

    // limit
    let limited = db::agent_chat::list_messages(&pool, "geral", None, 2)
        .await
        .expect("list limited");
    assert_eq!(limited.len(), 2);
    assert_eq!(limited[0].id, m1.id);
    assert_eq!(limited[1].id, m2.id);
}
