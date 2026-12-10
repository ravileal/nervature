//! Helpers do contrato WS nativo para o `nrv chat`.
//! Nenhum ack, correlation_id ou journal: o `id` do servidor é a ordem.

use serde_json::{json, Value};

pub const CONTRACT_KEYS: [&str; 6] = ["id", "channel", "from", "ts", "type", "payload"];

#[derive(Debug, Clone)]
pub struct ChatMessage {
    pub id: i64,
    pub channel: String,
    pub from: String,
    pub ts: String,
    pub kind: String,
    pub text: String,
}

fn string_field<'a>(value: &'a Value, key: &str) -> Result<&'a str, String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("campo {key} ausente ou não-string"))
}

/// Entrada aceita pelo handler do hub: `text` no topo, sem `payload`.
pub fn message_input(text: &str) -> Value {
    message_frame(text, None)
}

/// Frame `msg` client→server. `to` é anotação opcional (nunca roteamento);
/// sem `to` o frame é byte-idêntico ao v1.
pub fn message_frame(text: &str, to: Option<&str>) -> Value {
    let mut frame = json!({ "type": "msg", "text": text });
    if let Some(to) = to {
        frame["to"] = json!(to);
    }
    frame
}

/// Frame `ack` proto2: só `type` e `id`, como o servidor espera.
pub fn ack_frame(id: i64) -> Value {
    json!({ "type": "ack", "id": id })
}

/// Linha de stdin do `stream --ack` (`{"type":"ack","id":N}`) → id validado.
/// Linha vazia, JSON inválido, `type` diferente ou `id` não-inteiro é erro.
pub fn parse_ack_line(line: &str) -> Result<i64, String> {
    let value: Value =
        serde_json::from_str(line.trim()).map_err(|err| format!("JSON inválido: {err}"))?;
    let object = value.as_object().ok_or("linha não é objeto")?;
    if object.get("type").and_then(Value::as_str) != Some("ack") {
        return Err("type deve ser ack".to_string());
    }
    object
        .get("id")
        .and_then(Value::as_i64)
        .ok_or_else(|| "id ausente ou não-inteiro".to_string())
}

/// Saída do hub: exatamente seis chaves, com `payload.text`.
pub fn parse_message(value: &Value) -> Result<ChatMessage, String> {
    let object = value.as_object().ok_or("mensagem não é objeto")?;
    if object.len() != CONTRACT_KEYS.len()
        || !CONTRACT_KEYS.iter().all(|key| object.contains_key(*key))
    {
        return Err(format!(
            "contrato deve ter exatamente {:?}, recebido {:?}",
            CONTRACT_KEYS,
            object.keys().collect::<Vec<_>>()
        ));
    }
    let payload = object
        .get("payload")
        .and_then(Value::as_object)
        .ok_or("payload não é objeto")?;
    let text = payload
        .get("text")
        .and_then(Value::as_str)
        .ok_or("payload.text ausente")?;
    let id = object
        .get("id")
        .and_then(Value::as_i64)
        .ok_or("id não é inteiro")?;
    Ok(ChatMessage {
        id,
        channel: string_field(value, "channel")?.to_string(),
        from: string_field(value, "from")?.to_string(),
        ts: string_field(value, "ts")?.to_string(),
        kind: string_field(value, "type")?.to_string(),
        text: text.to_string(),
    })
}

/// `hello`/`error`/`pong` também seguem as seis chaves; este helper apenas
/// localiza o primeiro objeto com `type` (o `history` chega como array puro).
pub fn first_object(value: &Value) -> Option<&Value> {
    if value.is_object() && value.get("type").is_some() {
        return Some(value);
    }
    value
        .as_array()?
        .iter()
        .find(|item| item.is_object() && item.get("type").is_some())
}

/// Codifica um componente de URL (path/query), preservando caracteres não-reservados.
pub fn url_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Deriva o endpoint WS da base URL HTTP, sem caminho do canal.
pub fn ws_endpoint(base_url: &str) -> String {
    let base = base_url.trim_end_matches('/');
    if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else {
        base.to_string()
    }
}

/// Cursor exclusivo + seen-set: imprime só uma vez cada id maior que `since`.
pub fn should_emit(id: i64, since: i64, seen: &mut std::collections::HashSet<i64>) -> bool {
    id > since && seen.insert(id)
}

/// Endpoint completo do canal, usado pelos subcomandos na Task 2.
pub fn channel_endpoint(base_url: &str, channel: &str) -> String {
    format!(
        "{}/agent-chat/{}/ws",
        ws_endpoint(base_url),
        url_encode(channel)
    )
}
