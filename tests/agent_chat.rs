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

#[test]
fn validates_names() {
    use nervature::agent_chat::validate_name;

    // valid
    for name in ["alice", "bob-1", "a_b.c", "a", "z0-9._-"] {
        assert!(validate_name(name).is_ok(), "expected valid: {name}");
    }
    // 120 chars boundary
    let max = "a".repeat(120);
    assert!(validate_name(&max).is_ok(), "120 chars should be valid");

    // invalid
    for name in ["", "Alice", "has space", "inv@lid", "a/b", "name!"] {
        assert!(validate_name(name).is_err(), "expected invalid: {name:?}");
    }
    let too_long = "a".repeat(121);
    assert!(validate_name(&too_long).is_err(), "121 chars should be invalid");
}

#[tokio::test]
async fn hub_broadcasts_to_subscribers() {
    use nervature::agent_chat::ChatHub;
    use nervature::db;

    let hub = ChatHub::new();
    let mut rx = hub.subscribe("geral");

    let msg = db::agent_chat::AgentChatMessage {
        id: 1,
        channel: "geral".to_string(),
        from_name: "alice".to_string(),
        kind: "msg".to_string(),
        text: "oi".to_string(),
        ts: "2026-12-08T00:00:00Z".to_string(),
    };
    hub.publish(msg.clone());

    let got = rx.recv().await.expect("should receive");
    assert_eq!(got, msg);
}

#[test]
fn hub_publish_without_subscribers_does_not_panic() {
    use nervature::agent_chat::ChatHub;
    use nervature::db;

    let hub = ChatHub::new();
    let msg = db::agent_chat::AgentChatMessage {
        id: 1,
        channel: "geral".to_string(),
        from_name: "alice".to_string(),
        kind: "msg".to_string(),
        text: "oi".to_string(),
        ts: "2026-12-08T00:00:00Z".to_string(),
    };
    // No subscribers: must not panic.
    hub.publish(msg);
}

#[test]
fn serde_shapes_match_spec() {
    use nervature::agent_chat::{ClientMsg, MsgOut, ServerMsg};

    // ClientMsg
    let msg: ClientMsg = serde_json::from_str(r#"{"type":"msg","text":"hi"}"#).unwrap();
    match msg {
        ClientMsg::Msg { text } => assert_eq!(text, "hi"),
        _ => panic!("expected msg"),
    }
    let hist: ClientMsg =
        serde_json::from_str(r#"{"type":"history","before":10,"limit":5}"#).unwrap();
    match hist {
        ClientMsg::History { before, limit } => {
            assert_eq!(before, Some(10));
            assert_eq!(limit, Some(5));
        }
        _ => panic!("expected history"),
    }
    let ping: ClientMsg = serde_json::from_str(r#"{"type":"ping"}"#).unwrap();
    assert!(matches!(ping, ClientMsg::Ping));

    // ServerMsg / MsgOut shape: `from` (not from_name)
    let out = MsgOut {
        id: 7,
        channel: "geral".to_string(),
        from: "alice".to_string(),
        text: "oi".to_string(),
        ts: "2026-12-08T00:00:00Z".to_string(),
        kind: "msg".to_string(),
    };
    let v = serde_json::to_value(&ServerMsg::Msg(out.clone())).unwrap();
    assert_eq!(v["type"], "msg");
    assert_eq!(v["from"], "alice");
    assert!(v.get("from_name").is_none(), "must not serialize from_name");
    assert_eq!(v["id"], 7);
    assert_eq!(v["channel"], "geral");
    assert_eq!(v["text"], "oi");

    let hello = serde_json::to_value(&ServerMsg::Hello {
        channel: "geral".to_string(),
        name: "alice".to_string(),
        last_id: Some(7),
    })
    .unwrap();
    assert_eq!(hello["type"], "hello");
    assert_eq!(hello["channel"], "geral");
    assert_eq!(hello["name"], "alice");
    assert_eq!(hello["last_id"], 7);

    let history = serde_json::to_value(&ServerMsg::History {
        messages: vec![out.clone()],
    })
    .unwrap();
    assert_eq!(history["type"], "history");
    assert_eq!(history["messages"][0]["from"], "alice");

    let err = serde_json::to_value(&ServerMsg::Error {
        code: "bad".to_string(),
        message: "nope".to_string(),
    })
    .unwrap();
    assert_eq!(err["type"], "error");
    assert_eq!(err["code"], "bad");

    let pong = serde_json::to_value(&ServerMsg::Pong).unwrap();
    assert_eq!(pong["type"], "pong");
}
