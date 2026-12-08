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

    // limit: returns the LAST N messages, in asc order
    let limited = db::agent_chat::list_messages(&pool, "geral", None, 2)
        .await
        .expect("list limited");
    assert_eq!(limited.len(), 2);
    assert_eq!(limited[0].id, m2.id);
    assert_eq!(limited[1].id, m3.id);
}

#[tokio::test]
async fn db_lists_last_n_messages_with_before_and_zero_limit() {
    let pool = test_pool().await;

    let m1 = db::agent_chat::insert_message(&pool, "geral", "alice", "msg", "m1")
        .await
        .unwrap();
    let m2 = db::agent_chat::insert_message(&pool, "geral", "alice", "msg", "m2")
        .await
        .unwrap();
    let m3 = db::agent_chat::insert_message(&pool, "geral", "alice", "msg", "m3")
        .await
        .unwrap();
    let m4 = db::agent_chat::insert_message(&pool, "geral", "alice", "msg", "m4")
        .await
        .unwrap();
    let m5 = db::agent_chat::insert_message(&pool, "geral", "alice", "msg", "m5")
        .await
        .unwrap();
    let _ = (m1.id, m2.id);

    // no before, limit=2 => last 2 (m4,m5) in asc order
    let last2 = db::agent_chat::list_messages(&pool, "geral", None, 2)
        .await
        .unwrap();
    let ids: Vec<i64> = last2.iter().map(|m| m.id).collect();
    assert_eq!(ids, vec![m4.id, m5.id]);
    assert_eq!(last2[0].text, "m4");
    assert_eq!(last2[1].text, "m5");

    // before=m5, limit=2 => (m3,m4)
    let before_m5 = db::agent_chat::list_messages(&pool, "geral", Some(m5.id), 2)
        .await
        .unwrap();
    let ids: Vec<i64> = before_m5.iter().map(|m| m.id).collect();
    assert_eq!(ids, vec![m3.id, m4.id]);

    // limit=0 => empty
    let zero = db::agent_chat::list_messages(&pool, "geral", None, 0)
        .await
        .unwrap();
    assert!(zero.is_empty(), "limit=0 should return empty");

    // negative limit => empty (defensive)
    let neg = db::agent_chat::list_messages(&pool, "geral", None, -1)
        .await
        .unwrap();
    assert!(neg.is_empty(), "negative limit should return empty");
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

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use futures_util::{SinkExt, StreamExt};
use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::fila::FilaAviso;
use nervature::stream::StreamHub;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

async fn app_state(pool: sqlx::SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: None,
        fila: FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        pipeline_worker: None,
        agent_chat: Arc::new(nervature::agent_chat::ChatHub::new()),
    }
}

async fn serve(app: Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    addr
}

async fn ws_connect(
    addr: SocketAddr,
    channel: &str,
    name: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let url = format!("ws://{addr}/agent-chat/{channel}/ws?name={name}");
    let (ws, _resp) = tokio_tungstenite::connect_async(url).await.expect("ws connect");
    ws
}

fn msg_json(text: &str) -> String {
    serde_json::json!({"type":"msg","text":text}).to_string()
}

async fn recv_json(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> serde_json::Value {
    loop {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(2), ws.next())
            .await
            .expect("timeout waiting ws msg")
            .expect("ws stream ended")
            .expect("ws msg error");
        match msg {
            Message::Text(t) => return serde_json::from_str(&t).expect("json"),
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("unexpected ws message: {other:?}"),
        }
    }
}

#[tokio::test]
async fn ws_chat_two_agents_exchange_and_receive_history() {
    let pool = test_pool().await;
    let app = router(app_state(pool).await);
    let addr = serve(app).await;

    let mut alice = ws_connect(addr, "geral", "alice").await;
    // hello
    let hello = recv_json(&mut alice).await;
    assert_eq!(hello["type"], "hello");
    assert_eq!(hello["channel"], "geral");
    assert_eq!(hello["name"], "alice");
    assert!(hello.get("last_id").is_some());
    // history (empty)
    let hist = recv_json(&mut alice).await;
    assert_eq!(hist["type"], "history");
    assert_eq!(hist["messages"].as_array().unwrap().len(), 0);

    let mut bob = ws_connect(addr, "geral", "bob").await;
    let hello_b = recv_json(&mut bob).await;
    assert_eq!(hello_b["type"], "hello");
    assert_eq!(hello_b["name"], "bob");
    let hist_b = recv_json(&mut bob).await;
    assert_eq!(hist_b["type"], "history");
    assert_eq!(hist_b["messages"].as_array().unwrap().len(), 0);

    // alice sends message
    alice
        .send(Message::Text(msg_json("oi bob").into()))
        .await
        .expect("send");

    // both receive server-stamped msg
    let got_alice = recv_json(&mut alice).await;
    let got_bob = recv_json(&mut bob).await;
    for got in [&got_alice, &got_bob] {
        assert_eq!(got["type"], "msg");
        assert_eq!(got["channel"], "geral");
        assert_eq!(got["from"], "alice");
        assert_eq!(got["text"], "oi bob");
        assert!(got["id"].as_i64().unwrap() > 0);
        assert!(!got["ts"].as_str().unwrap().is_empty());
        assert_eq!(got["kind"], "msg");
        assert!(got.get("from_name").is_none());
    }
    assert_eq!(got_alice["id"], got_bob["id"]);
    assert_eq!(got_alice["ts"], got_bob["ts"]);

    // third connects and receives history containing msg
    let mut carol = ws_connect(addr, "geral", "carol").await;
    let _hello_c = recv_json(&mut carol).await;
    let hist_c = recv_json(&mut carol).await;
    assert_eq!(hist_c["type"], "history");
    let msgs = hist_c["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0]["text"], "oi bob");
    assert_eq!(msgs[0]["from"], "alice");
    assert_eq!(msgs[0]["id"], got_alice["id"]);

    // cleanup
    let _ = alice.close(None).await;
    let _ = bob.close(None).await;
    let _ = carol.close(None).await;
}

#[tokio::test]
async fn ws_rejects_invalid_name() {
    let pool = test_pool().await;
    let app = router(app_state(pool).await);
    let addr = serve(app).await;

    let url = format!("ws://{addr}/agent-chat/geral/ws?name=Bad%20Name");
    let err = tokio_tungstenite::connect_async(url).await;
    assert!(err.is_err(), "invalid name must be rejected");
}

#[tokio::test]
async fn ws_rejects_empty_message() {
    let pool = test_pool().await;
    let app = router(app_state(pool).await);
    let addr = serve(app).await;

    let mut alice = ws_connect(addr, "geral", "alice").await;
    let _hello = recv_json(&mut alice).await;
    let _hist = recv_json(&mut alice).await;

    // send empty message
    alice
        .send(Message::Text(r#"{"type":"msg","text":""}"#.into()))
        .await
        .expect("send");

    let err = recv_json(&mut alice).await;
    assert_eq!(err["type"], "error");
    // connection must remain usable
    alice
        .send(Message::Text(msg_json("depois do erro").into()))
        .await
        .expect("send after error");
    let got = recv_json(&mut alice).await;
    assert_eq!(got["type"], "msg");
    assert_eq!(got["text"], "depois do erro");
    let _ = alice.close(None).await;
}
