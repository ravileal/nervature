//! Task 1 — contrato do `nrv chat` sobre o WS nativo (RED antes do GREEN).

use nervature::nrv_chat::{
    CONTRACT_KEYS, channel_endpoint, first_object, message_input, parse_message, url_encode,
    ws_endpoint,
};
use serde_json::{Value, json};

#[test]
fn input_uses_top_level_text_without_payload() {
    let value = message_input("oi");
    assert_eq!(value["type"], "msg");
    assert_eq!(value["text"], "oi");
    assert!(
        value.get("payload").is_none(),
        "payload não deve ir na entrada"
    );
    assert_eq!(value.as_object().expect("objeto").len(), 2);
}

#[test]
fn output_parses_exactly_six_keys_and_payload_text() {
    let raw = json!({
        "id": 7,
        "channel": "geral",
        "from": "opencode-main",
        "ts": "2026-12-08T23:00:00Z",
        "type": "msg",
        "payload": {"text": "oi"}
    });
    let message = parse_message(&raw).expect("contrato válido");
    assert_eq!(message.id, 7);
    assert_eq!(message.channel, "geral");
    assert_eq!(message.from, "opencode-main");
    assert!(!message.ts.is_empty());
    assert_eq!(message.kind, "msg");
    assert_eq!(message.text, "oi");

    let mut extra = raw.clone();
    extra["extra"] = json!(1);
    assert!(
        parse_message(&extra).is_err(),
        "chave extra deve ser rejeitada"
    );

    let mut missing = raw.clone();
    missing.as_object_mut().expect("objeto").remove("ts");
    assert!(
        parse_message(&missing).is_err(),
        "chave faltando deve ser rejeitada"
    );
    assert_eq!(CONTRACT_KEYS.len(), 6);
}

#[test]
fn history_array_is_skipped_until_a_typed_object() {
    let array = json!([
        {"nada": 1},
        "texto solto",
        {"id": 3, "channel": "geral", "from": "a", "ts": "t", "type": "msg", "payload": {"text": "x"}}
    ]);
    let object = first_object(&array).expect("deve encontrar o dict com type");
    assert_eq!(object["type"], "msg");
    assert_eq!(object["id"], 3);
    assert!(first_object(&json!([1, 2, 3])).is_none());

    let single: Value = json!({"type": "hello", "payload": {"last_id": 3}});
    assert_eq!(first_object(&single).expect("dict")["type"], "hello");
}

#[test]
fn base_url_becomes_ws_endpoint() {
    assert_eq!(ws_endpoint("http://127.0.0.1:8097"), "ws://127.0.0.1:8097");
    assert_eq!(ws_endpoint("https://hub.example/"), "wss://hub.example");
    assert_eq!(
        channel_endpoint("http://127.0.0.1:8097", "geral"),
        "ws://127.0.0.1:8097/agent-chat/geral/ws"
    );
    assert_eq!(
        channel_endpoint("http://127.0.0.1:8097", "a b/c"),
        "ws://127.0.0.1:8097/agent-chat/a%20b%2Fc/ws"
    );
    assert_eq!(url_encode("a b/c?d"), "a%20b%2Fc%3Fd");
    assert_eq!(url_encode("canal-seguro_1"), "canal-seguro_1");
}
