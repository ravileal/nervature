//! Proto2 (spec 2026-12-10): handshake `hello` estendido, replay ascendente e
//! `synced`. Cobre as convenções `id`/`from`, o isolamento do cliente v1 e o
//! replay sem teto de 200 (o `history` v1 continua com teto próprio).

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::Value;
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tower::ServiceExt;

use nervature::agent_chat::AgentChatHub;
use nervature::agent_chat_config::AgentChatConfig;
use nervature::api::{self, AppState};
use nervature::api_agent_chat::set_proto2_handshake_delay_for_tests;
use nervature::cache::SubscriberCache;
use nervature::db::{self, agent_chat::AgentChatStore};
use nervature::mesh;

const TOKEN: &str = "secret";
const KEYS: [&str; 6] = ["id", "channel", "from", "ts", "type", "payload"];

fn base_state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: None,
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        mesh: mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some(TOKEN.into()),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
    }
}

async fn setup() -> (Router, tempfile::TempDir, SqlitePool) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("stream-ws.sqlite");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (api::router(base_state(pool.clone())), dir, pool)
}

fn assert_exact_contract(value: &Value, label: &str) {
    let object = value.as_object().expect("objeto de contrato");
    assert_eq!(object.len(), KEYS.len(), "{label} com chaves extras: {value}");
    for key in KEYS {
        assert!(value.get(key).is_some(), "{label} fora do contrato ({key}): {value}");
    }
}

async fn read_upgrade_response(stream: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut byte = [0u8; 1];
    while !bytes.ends_with(b"\r\n\r\n") {
        let read = tokio::time::timeout(Duration::from_secs(3), stream.read(&mut byte))
            .await
            .expect("handshake não travar")
            .expect("handshake lido");
        if read == 0 {
            break;
        }
        bytes.push(byte[0]);
    }
    String::from_utf8_lossy(&bytes).to_string()
}

async fn read_ws_frame(stream: &mut TcpStream) -> (u8, String) {
    let mut header = [0u8; 2];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut header))
        .await
        .expect("frame não travar")
        .expect("frame lido");
    let mut length = (header[1] & 0x7f) as u64;
    if length == 126 {
        let mut ext = [0u8; 2];
        stream.read_exact(&mut ext).await.expect("len estendido");
        length = u16::from_be_bytes(ext) as u64;
    } else if length == 127 {
        let mut ext = [0u8; 8];
        stream.read_exact(&mut ext).await.expect("len estendido");
        length = u64::from_be_bytes(ext);
    }
    let mut payload = vec![0u8; length as usize];
    stream.read_exact(&mut payload).await.expect("payload lido");
    (header[0] & 0x0f, String::from_utf8_lossy(&payload).to_string())
}

async fn read_json(stream: &mut TcpStream, label: &str) -> Value {
    let (opcode, text) = read_ws_frame(stream).await;
    assert_eq!(opcode, 1, "{label}: esperava frame de texto, veio opcode {opcode}: {text}");
    serde_json::from_str(&text).unwrap_or_else(|_| panic!("{label}: JSON inválido: {text}"))
}

async fn send_ws_text(stream: &mut TcpStream, text: &str) {
    let payload = text.as_bytes();
    let mask = [1u8, 2u8, 3u8, 4u8];
    let mut frame = vec![0x81u8];
    if payload.len() < 126 {
        frame.push(0x80 | payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(0x80 | 127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    frame.extend_from_slice(&mask);
    frame.extend(payload.iter().enumerate().map(|(i, byte)| byte ^ mask[i % 4]));
    stream.write_all(&frame).await.expect("texto enviado");
}

async fn connect_ws_with(app: &Router, channel: &str, query: &str) -> TcpStream {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server_app = app.clone();
    tokio::spawn(async move {
        axum::serve(listener, server_app).await.expect("serve");
    });
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let request = format!(
        "GET /agent-chat/{channel}/ws?{query} HTTP/1.1\r\n\
         Host: {addr}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         x-mesh-token: {TOKEN}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.expect("upgrade");
    let handshake = read_upgrade_response(&mut stream).await;
    assert!(handshake.starts_with("HTTP/1.1 101"), "handshake: {handshake}");
    stream
}

async fn connect_proto2(app: &Router, channel: &str, since: Option<i64>) -> TcpStream {
    let query = match since {
        Some(id) => format!("name=agent&proto=2&since={id}"),
        None => "name=agent&proto=2".to_string(),
    };
    connect_ws_with(app, channel, &query).await
}

async fn connect_v1(app: &Router, channel: &str) -> TcpStream {
    connect_ws_with(app, channel, "name=agent&limit=50").await
}

async fn seed(store: &AgentChatStore, channel: &str, count: i64) {
    for index in 1..=count {
        store
            .insert_message(
                channel,
                "seed",
                "msg",
                &format!(r#"{{"text":"m{index}"}}"#),
                &format!("2026-12-10T10:00:{index:02}Z"),
            )
            .await
            .expect("seed mensagem");
    }
}

/// Hub separado, sobre o mesmo SQLite, só para semear com teto reduzido.
async fn seed_with_cap(pool: &SqlitePool, channel: &str, count: usize, cap: i64) -> AgentChatStore {
    let store = AgentChatStore::new(pool.clone());
    let hub = AgentChatHub::new_with_config(
        store.clone(),
        AgentChatConfig {
            max_msgs_per_channel: cap,
            ..AgentChatConfig::default()
        },
    );
    for index in 1..=count {
        hub.publish(channel, "seed", &format!("m{index}"))
            .await
            .expect("seed via hub");
    }
    store
}

/// Consome os frames do handshake proto2 e devolve (hello, ids do replay, synced).
async fn read_handshake(stream: &mut TcpStream, label: &str) -> (Value, Vec<i64>, Value) {
    let hello = read_json(stream, &format!("{label} hello")).await;
    assert_eq!(hello["type"], "hello", "{label}: primeiro frame precisa ser hello: {hello}");
    assert_exact_contract(&hello, &format!("{label} hello"));
    let mut ids = Vec::new();
    loop {
        let frame = read_json(stream, &format!("{label} frame")).await;
        if frame["type"] == "synced" {
            assert_exact_contract(&frame, &format!("{label} synced"));
            return (hello, ids, frame);
        }
        assert_eq!(frame["type"], "msg", "{label}: replay fora do contrato: {frame}");
        assert_exact_contract(&frame, &format!("{label} replay"));
        ids.push(frame["id"].as_i64().expect("id do replay"));
    }
}

fn ascending(ids: &[i64]) -> bool {
    ids.windows(2).all(|pair| pair[0] < pair[1])
}

#[tokio::test]
async fn proto2_since_replays_after_the_cursor_then_streams_live() {
    let (app, _dir, pool) = setup().await;
    seed(&AgentChatStore::new(pool), "geral", 5).await;

    let mut stream = connect_proto2(&app, "geral", Some(2)).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "since=2").await;

    // ANTES do replay: hello carrega o snapshot e a posição pedida.
    assert_eq!(hello["id"], 5, "hello.id = last_id do snapshot: {hello}");
    assert_eq!(hello["from"], "agent", "hello.from = nome da conexão: {hello}");
    assert_eq!(hello["payload"]["proto"], 2);
    assert_eq!(hello["payload"]["last_id"], 5);
    assert_eq!(hello["payload"]["since"], 2);
    assert_eq!(hello["payload"]["oldest_id"], 1);
    assert_eq!(hello["payload"]["truncated"], false);

    // DURANTE: replay só do que é maior que o since, em ordem crescente.
    assert_eq!(replay, vec![3, 4, 5], "replay dos ids > 2 em ordem");
    assert!(ascending(&replay));

    // synced fecha o backlog com o MESMO snapshot do hello.
    assert_eq!(synced["id"], 5);
    assert_eq!(synced["from"], "server");
    assert_eq!(synced["payload"]["last_id"], 5);
    assert_eq!(synced["payload"]["truncated"], false);

    // DEPOIS: live chega normalmente e não há segundo synced.
    send_ws_text(&mut stream, r#"{"type":"msg","text":"live"}"#).await;
    let live = read_json(&mut stream, "live").await;
    assert_eq!(live["type"], "msg");
    assert_eq!(live["id"], 6);
    assert_eq!(live["from"], "agent");
}

#[tokio::test]
async fn proto2_control_frames_follow_id_from_conventions() {
    let (app, _dir, pool) = setup().await;
    seed(&AgentChatStore::new(pool), "convencoes", 2).await;

    let mut stream = connect_proto2(&app, "convencoes", Some(0)).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "convencoes").await;
    assert_eq!(hello["id"], 2);
    assert_eq!(hello["from"], "agent");
    assert_eq!(replay, vec![1, 2]);
    assert_eq!(synced["id"], 2);
    assert_eq!(synced["from"], "server");

    // Publica uma terceira mensagem e espera o live.
    send_ws_text(&mut stream, r#"{"type":"msg","text":"tres"}"#).await;
    let live = read_json(&mut stream, "live").await;
    assert_eq!(live["id"], 3);

    // pong usa o `last_id` do canal no momento do ping (3), não o snapshot.
    send_ws_text(&mut stream, r#"{"type":"ping"}"#).await;
    let pong = read_json(&mut stream, "pong").await;
    assert_exact_contract(&pong, "pong");
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["id"], 3, "pong.id = último id do canal: {pong}");
    assert_eq!(pong["from"], "agent");
}

#[tokio::test]
async fn proto2_empty_channel_syncs_immediately_without_replay() {
    let (app, _dir, _pool) = setup().await;
    let mut stream = connect_proto2(&app, "vazio", None).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "vazio").await;

    assert_eq!(hello["id"], 0);
    assert_eq!(hello["payload"]["last_id"], 0);
    assert_eq!(hello["payload"]["since"], 0);
    assert_eq!(hello["payload"]["oldest_id"], 0);
    assert_eq!(hello["payload"]["truncated"], false);
    assert!(replay.is_empty(), "canal vazio não tem replay: {replay:?}");
    assert_eq!(synced["id"], 0);
    assert_eq!(synced["payload"]["last_id"], 0);
    assert_eq!(synced["payload"]["truncated"], false);

    // Nem um array de history v1, nem hello atrasado: o próximo frame é o pong.
    send_ws_text(&mut stream, r#"{"type":"ping"}"#).await;
    let pong = read_json(&mut stream, "pong").await;
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["id"], 0);
}

#[tokio::test]
async fn proto2_query_token_is_rejected_even_with_valid_header() {
    let (app, _dir, _pool) = setup().await;
    let request = Request::builder()
        .method(Method::GET)
        .uri("/agent-chat/geral/ws?name=agent&proto=2&token=secret")
        .header("x-mesh-token", TOKEN)
        .header("connection", "upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(request).await.expect("ws response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value: Value = serde_json::from_slice(&body).expect("erro JSON");
    assert_eq!(value["error"], "unauthorized");
}

#[tokio::test]
async fn proto2_replay_has_no_200_cap() {
    let (app, _dir, pool) = setup().await;
    seed(&AgentChatStore::new(pool), "longo", 250).await;

    let mut stream = connect_proto2(&app, "longo", Some(0)).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "longo").await;
    assert_eq!(hello["payload"]["last_id"], 250);
    assert_eq!(hello["payload"]["truncated"], false);
    assert_eq!(replay.len(), 250, "replay proto2 não herda o teto de 200");
    assert_eq!(replay.first().copied(), Some(1));
    assert_eq!(replay.last().copied(), Some(250));
    assert!(ascending(&replay), "replay precisa sair em id crescente");
    assert_eq!(synced["payload"]["last_id"], 250);
    assert_eq!(synced["payload"]["truncated"], false);
}

#[tokio::test]
async fn proto2_since_before_retained_oldest_is_truncated() {
    let (app, _dir, pool) = setup().await;
    let store = seed_with_cap(&pool, "podado", 8, 5).await;
    assert_eq!(store.oldest_id("podado").await.expect("oldest"), 4);
    assert_eq!(store.last_id("podado").await.expect("last"), 8);

    let mut stream = connect_proto2(&app, "podado", Some(0)).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "podado since=0").await;
    assert_eq!(hello["payload"]["truncated"], true);
    assert_eq!(hello["payload"]["oldest_id"], 4);
    assert_eq!(hello["payload"]["last_id"], 8);
    assert_eq!(
        hello["payload"]["since"], 3,
        "posição efetiva = id anterior ao primeiro frame retido"
    );
    assert_eq!(replay, vec![4, 5, 6, 7, 8]);
    assert_eq!(synced["payload"]["truncated"], true);

    // Fronteira: since = oldest_id - 1 não perde nada, logo não trunca.
    let mut stream = connect_proto2(&app, "podado", Some(3)).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "podado since=3").await;
    assert_eq!(hello["payload"]["truncated"], false);
    assert_eq!(replay, vec![4, 5, 6, 7, 8]);
    assert_eq!(synced["payload"]["truncated"], false);
}

#[tokio::test]
async fn proto2_absent_since_resumes_from_stored_ack() {
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool);
    seed(&store, "ack", 6).await;
    store.set_ack("ack", "agent", 4).await.expect("grava ack");

    let mut stream = connect_proto2(&app, "ack", None).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "ack").await;
    assert_eq!(hello["payload"]["since"], 4, "since ausente resolve para o ack");
    assert_eq!(replay, vec![5, 6]);
    assert_eq!(hello["payload"]["truncated"], false);
    assert_eq!(synced["payload"]["last_id"], 6);
}

#[tokio::test]
async fn proto2_stored_ack_beyond_last_id_truncates_instead_of_gap_looping() {
    let (app, _dir, pool) = setup().await;
    let store = seed_with_cap(&pool, "ack-futuro", 8, 5).await;
    store
        .set_ack("ack-futuro", "agent", 99)
        .await
        .expect("grava ack adiantado");

    let mut stream = connect_proto2(&app, "ack-futuro", None).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "ack-futuro").await;
    assert_eq!(hello["payload"]["truncated"], true, "ack > last_id trunca: {hello}");
    assert_eq!(hello["payload"]["oldest_id"], 4);
    assert_eq!(
        hello["payload"]["since"], 3,
        "since reflete a posição efetiva do replay, não o ack 99"
    );
    assert_eq!(replay, vec![4, 5, 6, 7, 8]);
    assert_eq!(synced["payload"]["truncated"], true);

    // Sem `gap` em loop: a conexão continua viva e responde ao ping.
    send_ws_text(&mut stream, r#"{"type":"ping"}"#).await;
    let pong = read_json(&mut stream, "pong").await;
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["id"], 8);
}

#[tokio::test]
async fn proto2_retention_emptied_channel_is_truncated_for_old_cursor() {
    // Ruling da Task 1: canal esvaziado pela retenção mantém o high-water e
    // `oldest_id=0`. Um `since` atrás do high-water perdeu mensagens.
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool);
    seed(&store, "esvaziado", 5).await;
    store.delete_excess("esvaziado", 0).await.expect("esvazia");
    assert_eq!(store.oldest_id("esvaziado").await.expect("oldest"), 0);
    assert_eq!(store.last_id("esvaziado").await.expect("last"), 5);

    let mut stream = connect_proto2(&app, "esvaziado", Some(2)).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "esvaziado since=2").await;
    assert_eq!(hello["payload"]["truncated"], true, "perda declarada: {hello}");
    assert_eq!(hello["payload"]["oldest_id"], 0);
    assert_eq!(hello["payload"]["last_id"], 5);
    assert_eq!(
        hello["payload"]["since"], 5,
        "sem replay, a posição efetiva é o snapshot"
    );
    assert!(replay.is_empty(), "nada retido para reenviar: {replay:?}");
    assert_eq!(synced["payload"]["truncated"], true);

    // Em dia com o high-water não há perda: sincroniza sem truncar.
    let mut stream = connect_proto2(&app, "esvaziado", Some(5)).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "esvaziado since=5").await;
    assert_eq!(hello["payload"]["truncated"], false);
    assert!(replay.is_empty());
    assert_eq!(
        hello["payload"]["since"], 5,
        "sem replay, a posição efetiva é o snapshot"
    );
    assert_eq!(synced["payload"]["last_id"], 5);
    assert_eq!(synced["payload"]["truncated"], false);
}

#[tokio::test]
async fn proto2_retention_prune_during_handshake_is_declared_truncated() {
    // TOCTOU: a retenção pode podar entre a leitura do snapshot e a query de
    // replay. O `truncated` precisa vir do próprio replay; sem isso o cliente
    // avançaria o ack sobre um buraco silencioso.
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool);
    seed(&store, "racesync", 8).await;

    set_proto2_handshake_delay_for_tests(800);
    let app2 = app.clone();
    let handle = tokio::spawn(async move {
        let mut stream = connect_proto2(&app2, "racesync", Some(3)).await;
        read_handshake(&mut stream, "racesync").await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Poda DENTRO da janela: some 4..6, sobra 7..8. O `oldest_id` lido pelo
    // handshake ainda era 1, então só a derivação do replay detecta a perda.
    store.delete_excess("racesync", 2).await.expect("poda");
    assert_eq!(store.oldest_id("racesync").await.expect("oldest"), 7);
    let (hello, replay, synced) = handle.await.expect("handshake");
    set_proto2_handshake_delay_for_tests(0);

    assert_eq!(
        hello["payload"]["truncated"], true,
        "buraco entre reads precisa ser declarado: {hello}"
    );
    assert_eq!(
        hello["payload"]["since"], 6,
        "posição efetiva = id anterior ao primeiro frame do replay"
    );
    assert_eq!(replay, vec![7, 8], "replay pós-poda sem id pulado");
    assert_eq!(synced["payload"]["truncated"], true);
    assert_eq!(synced["payload"]["last_id"], 8);
}

#[tokio::test]
async fn proto2_explicit_since_beyond_last_id_errors_gap_and_closes() {
    let (app, _dir, pool) = setup().await;
    seed(&AgentChatStore::new(pool), "gap", 3).await;

    let mut stream = connect_proto2(&app, "gap", Some(10)).await;
    let error = read_json(&mut stream, "gap error").await;
    assert_exact_contract(&error, "gap error");
    assert_eq!(error["type"], "error");
    assert_eq!(error["id"], 0);
    assert_eq!(error["from"], "agent");
    assert_eq!(error["payload"]["error"], "gap");

    // Depois do `gap` o servidor fecha: nenhum hello/synced vem em seguida.
    let (opcode, text) = read_ws_frame(&mut stream).await;
    assert_eq!(opcode, 8, "gap precisa fechar a conexão: opcode {opcode}: {text}");
}

#[tokio::test]
async fn v1_client_in_same_channel_gets_no_proto2_frames() {
    let (app, _dir, pool) = setup().await;
    seed(&AgentChatStore::new(pool), "misto", 1).await;

    let mut v1 = connect_v1(&app, "misto").await;
    let hello = read_json(&mut v1, "v1 hello").await;
    assert_eq!(hello["type"], "hello");
    assert!(hello["payload"].get("proto").is_none(), "hello v1 sem proto: {hello}");
    assert_eq!(
        hello["payload"].as_object().expect("payload").len(),
        1,
        "hello v1 permanece {{last_id}}: {hello}"
    );
    let history = read_json(&mut v1, "v1 history").await;
    assert!(history.is_array(), "v1 recebe o array de history: {history}");

    // Um peer proto2 conecta e percorre hello/replay/synced.
    let mut proto2 = connect_proto2(&app, "misto", Some(0)).await;
    let _ = read_handshake(&mut proto2, "peer proto2").await;

    // E publica uma mensagem: o v1 vê só o `msg`, nunca `synced`/`presence`.
    send_ws_text(&mut proto2, r#"{"type":"msg","text":"so-proto2"}"#).await;
    let frame = read_json(&mut v1, "v1 pós-proto2").await;
    assert_eq!(frame["type"], "msg", "v1 não pode ver frame proto2: {frame}");
    assert_eq!(frame["id"], 2);
    let live = read_json(&mut proto2, "proto2 live").await;
    assert_eq!(live["type"], "msg");
    assert_eq!(live["id"], 2);
}
