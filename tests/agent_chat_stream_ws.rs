//! Proto2 (spec 2026-12-10): handshake `hello` estendido, replay ascendente e
//! `synced`. Cobre as convenções `id`/`from`, o isolamento do cliente v1 e o
//! replay sem teto de 200 (o `history` v1 continua com teto próprio).

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tower::ServiceExt;

use nervature::agent_chat::AgentChatHub;
use nervature::agent_chat_config::AgentChatConfig;
use nervature::api::{self, AppState};
use nervature::api_agent_chat::{
    set_catch_up_batch_delay_for_tests, set_lag_delay_for_tests,
    set_proto2_handshake_delay_for_tests, CATCH_UP_BATCH_LIMIT,
};
use nervature::cache::SubscriberCache;
use nervature::db::{self, agent_chat::AgentChatStore};
use nervature::mesh;

const TOKEN: &str = "secret";
const KEYS: [&str; 6] = ["id", "channel", "from", "ts", "type", "payload"];

fn base_state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        mesh: mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some(TOKEN.into()),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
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

/// Envia vários frames de texto em UM `write_all`: o socket nunca fica vazio
/// entre eles, então o servidor processa a rajada inteira antes de um `recv`
/// (sem a janela em que um atraso injetado deixaria o broadcast vencer).
async fn send_ws_texts(stream: &mut TcpStream, texts: &[String]) {
    let mask = [1u8, 2u8, 3u8, 4u8];
    let mut buffer = Vec::new();
    for text in texts {
        let payload = text.as_bytes();
        buffer.push(0x81u8);
        if payload.len() < 126 {
            buffer.push(0x80 | payload.len() as u8);
        } else if payload.len() <= u16::MAX as usize {
            buffer.push(0x80 | 126);
            buffer.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            buffer.push(0x80 | 127);
            buffer.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        buffer.extend_from_slice(&mask);
        buffer.extend(payload.iter().enumerate().map(|(i, byte)| byte ^ mask[i % 4]));
    }
    stream
        .write_all(&buffer)
        .await
        .expect("lote de frames enviado");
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

fn proto2_query(name: &str, since: Option<i64>) -> String {
    match since {
        Some(id) => format!("name={name}&proto=2&since={id}"),
        None => format!("name={name}&proto=2"),
    }
}

async fn connect_proto2_as(
    app: &Router,
    channel: &str,
    name: &str,
    since: Option<i64>,
) -> TcpStream {
    connect_ws_with(app, channel, &proto2_query(name, since)).await
}

async fn connect_proto2(app: &Router, channel: &str, since: Option<i64>) -> TcpStream {
    connect_proto2_as(app, channel, "agent", since).await
}

async fn connect_v1_as(app: &Router, channel: &str, name: &str) -> TcpStream {
    connect_ws_with(app, channel, &format!("name={name}&limit=50")).await
}

async fn connect_v1(app: &Router, channel: &str) -> TcpStream {
    connect_v1_as(app, channel, "agent").await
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
        hub.publish(channel, "seed", &format!("m{index}"), None)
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

/// Atrasos injetados são estáticos do processo: os testes que os usam precisam
/// de exclusividade mesmo com o libtest rodando os casos em paralelo.
static LAG_DELAY_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static HANDSHAKE_DELAY_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Teto do lote de catch-up vem do prod (`CATCH_UP_BATCH_LIMIT`), sem literal
/// duplicado. O RED desta rodada foi medido com o valor literal 64 (idêntico)
/// contra a implementação anterior, que não exportava a constante.
const CATCH_UP_BATCH: usize = CATCH_UP_BATCH_LIMIT as usize;

/// Lê o backlog até o ÚNICO `synced` final (contrato: `synced` = fim do
/// backlog, nunca um checkpoint por lote), devolvendo os ids reemitidos e esse
/// frame. Um `error` no caminho reprova na hora: o lag proto2 não pode virar
/// `limit_exceeded`/`internal`.
async fn read_catch_up(
    stream: &mut TcpStream,
    label: &str,
    expected_last_id: i64,
) -> (Vec<i64>, Value) {
    let mut ids = Vec::new();
    loop {
        let frame = read_json(stream, label).await;
        assert_ne!(
            frame["type"], "error",
            "{label}: catch-up não pode emitir error: {frame}"
        );
        if frame["type"] == "synced" {
            assert_exact_contract(&frame, label);
            assert_eq!(frame["from"], "server", "{label}: {frame}");
            assert_eq!(
                frame["payload"]["last_id"], frame["id"],
                "{label}: synced.id = last_id: {frame}"
            );
            let last_id = frame["id"].as_i64().expect("synced.id");
            assert_eq!(last_id, expected_last_id, "{label}: synced prematuro: {frame}");
            assert_eq!(
                ids.last().copied(),
                Some(last_id),
                "{label}: synced precisa vir depois de todo o backlog: {frame}"
            );
            return (ids, frame);
        }
        assert_eq!(frame["type"], "msg", "{label}: frame fora do contrato: {frame}");
        assert_exact_contract(&frame, label);
        ids.push(frame["id"].as_i64().expect("id do catch-up"));
    }
}

async fn read_presence(stream: &mut TcpStream, label: &str) -> Value {
    let frame = read_json(stream, label).await;
    assert_eq!(
        frame["type"], "presence",
        "{label}: esperava frame presence: {frame}"
    );
    assert_exact_contract(&frame, label);
    frame
}

/// Prova negativa: nada chega dentro da janela. Usada para isolar o cliente v1
/// e para provar que o próprio peer não recebe eco da sua presence.
async fn assert_silent(stream: &mut TcpStream, label: &str) {
    match tokio::time::timeout(Duration::from_millis(400), read_ws_frame(stream)).await {
        Err(_) => {}
        Ok((opcode, text)) => {
            panic!("{label}: frame inesperado (opcode {opcode}): {text}")
        }
    }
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
    let _delay_guard = HANDSHAKE_DELAY_LOCK.lock().await;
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

fn ack(stored: i64) -> String {
    format!("ack gravado: {stored}")
}

#[tokio::test]
async fn proto2_ack_is_monotonic_and_resumes_next_connection() {
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool);
    seed(&store, "ack-frame", 6).await;

    let mut stream = connect_proto2_as(&app, "ack-frame", "agent", Some(0)).await;
    let (_hello, replay, _synced) = read_handshake(&mut stream, "ack-frame").await;
    assert_eq!(replay, vec![1, 2, 3, 4, 5, 6]);

    // Ack válido: grava o watermark 4 (ping depois serve de barreira FIFO).
    send_ws_text(&mut stream, r#"{"type":"ack","id":4}"#).await;
    send_ws_text(&mut stream, r#"{"type":"ping"}"#).await;
    let pong = read_json(&mut stream, "pong pós-ack").await;
    assert_eq!(pong["type"], "pong");
    assert_eq!(
        store.get_ack("ack-frame", "agent").await.expect("get_ack"),
        4,
        "{}",
        ack(4)
    );

    // Ack regressivo é ignorado, não regride o watermark.
    send_ws_text(&mut stream, r#"{"type":"ack","id":2}"#).await;
    send_ws_text(&mut stream, r#"{"type":"ping"}"#).await;
    let _ = read_json(&mut stream, "pong pós-ack regressivo").await;
    assert_eq!(
        store.get_ack("ack-frame", "agent").await.expect("get_ack"),
        4,
        "ack 2 não pode regredir de 4"
    );

    // Ack além do high-water é invalid_ack e não grava nada.
    send_ws_text(&mut stream, r#"{"type":"ack","id":99}"#).await;
    let error = read_json(&mut stream, "ack futuro").await;
    assert_exact_contract(&error, "ack futuro");
    assert_eq!(error["type"], "error");
    assert_eq!(error["id"], 0, "error.id=0: {error}");
    assert_eq!(
        error["from"], "agent",
        "error.from=nome da conexão: {error}"
    );
    assert_eq!(error["payload"]["error"], "invalid_ack");
    assert_eq!(
        store.get_ack("ack-frame", "agent").await.expect("get_ack"),
        4,
        "invalid_ack não pode alterar o watermark"
    );

    // Nova conexão sem `since` retoma exatamente do ack gravado.
    drop(stream);
    let mut resumed = connect_proto2_as(&app, "ack-frame", "agent", None).await;
    let (hello, replay, synced) = read_handshake(&mut resumed, "retomada").await;
    assert_eq!(
        hello["payload"]["since"], 4,
        "since ausente resolve para o ack"
    );
    assert_eq!(replay, vec![5, 6], "replay dos ids > ack");
    assert_eq!(synced["payload"]["last_id"], 6);
}

#[tokio::test]
async fn proto2_msg_to_is_annotation_validated_before_persisting() {
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool);
    seed(&store, "destino", 1).await;

    // `to` inválido: erro, sem linha nova e sem broadcast.
    let mut bad = connect_proto2_as(&app, "destino", "agent", Some(1)).await;
    let _ = read_handshake(&mut bad, "destino").await;
    send_ws_text(&mut bad, r#"{"type":"msg","text":"x","to":"Bad Name"}"#).await;
    let error = read_json(&mut bad, "to inválido").await;
    assert_exact_contract(&error, "to inválido");
    assert_eq!(error["type"], "error");
    assert_eq!(error["payload"]["error"], "invalid_message");
    assert_eq!(
        store.count_messages("destino").await.expect("count"),
        1,
        "to inválido não pode persistir nada"
    );
    // `to` que não é string também não é coagido a texto.
    send_ws_text(&mut bad, r#"{"type":"msg","text":"x","to":123}"#).await;
    let error = read_json(&mut bad, "to não-string").await;
    assert_eq!(error["payload"]["error"], "invalid_message");
    assert_eq!(
        store.count_messages("destino").await.expect("count"),
        1,
        "to de tipo errado não pode persistir nada"
    );
    assert_silent(&mut bad, "sem broadcast de to inválido").await;

    // `to` válido: anotação no payload e entrega para todos os assinantes.
    let mut sender = bad;
    let mut peer = connect_proto2_as(&app, "destino", "watcher", Some(1)).await;
    let (_hello, replay, _synced) = read_handshake(&mut peer, "watcher").await;
    assert!(replay.is_empty(), "watcher já está no snapshot: {replay:?}");

    let online_peer = read_presence(&mut sender, "sender vê watcher online").await;
    assert_eq!(online_peer["from"], "watcher");
    assert_eq!(
        online_peer["payload"],
        json!({ "name": "watcher", "state": "online" })
    );
    let snapshot = read_presence(&mut peer, "snapshot do watcher").await;
    assert_eq!(
        snapshot["payload"],
        json!({ "name": "agent", "state": "online" })
    );

    send_ws_text(&mut sender, r#"{"type":"msg","text":"oi","to":"watcher"}"#).await;

    for (stream, label) in [(&mut sender, "sender"), (&mut peer, "peer")] {
        let live = read_json(stream, label).await;
        assert_eq!(live["type"], "msg", "{label}: {live}");
        assert_eq!(live["id"], 2, "{label}: {live}");
        assert_eq!(live["payload"], json!({ "text": "oi", "to": "watcher" }));
    }

    let rows = store.history("destino", None, 10).await.expect("history");
    let persisted: Value =
        serde_json::from_str(&rows.last().expect("linha persistida").payload).expect("payload");
    assert_eq!(
        persisted,
        json!({ "text": "oi", "to": "watcher" }),
        "payload persistido carrega `to`"
    );
}

#[tokio::test]
async fn proto2_presence_snapshot_is_proto2_only_and_excludes_self() {
    let (app, _dir, pool) = setup().await;
    seed(&AgentChatStore::new(pool), "presenca", 1).await;

    // Cliente v1 no mesmo canal: não pode ver nenhum byte de presence/synced.
    let mut legacy = connect_v1_as(&app, "presenca", "legacy").await;
    let hello = read_json(&mut legacy, "v1 hello").await;
    assert_eq!(hello["type"], "hello");
    let history = read_json(&mut legacy, "v1 history").await;
    assert!(history.is_array());

    let mut alpha = connect_proto2_as(&app, "presenca", "alpha", Some(1)).await;
    let _ = read_handshake(&mut alpha, "alpha").await;

    // beta conecta: alpha vê online beta; beta vê o snapshot de alpha (sem si).
    let mut beta = connect_proto2_as(&app, "presenca", "beta", Some(1)).await;
    let _ = read_handshake(&mut beta, "beta").await;

    let online_beta = read_presence(&mut alpha, "alpha vê beta").await;
    assert_eq!(online_beta["from"], "beta");
    assert_eq!(
        online_beta["payload"],
        json!({ "name": "beta", "state": "online" })
    );
    let seen_by_beta = read_presence(&mut beta, "snapshot do beta").await;
    assert_eq!(
        seen_by_beta["payload"],
        json!({ "name": "alpha", "state": "online" }),
        "snapshot pós-synced não inclui o próprio nome"
    );
    assert_silent(&mut legacy, "v1 não vê presence de connect").await;

    // Transição proibida: `offline` é só do servidor no disconnect.
    send_ws_text(&mut beta, r#"{"type":"presence","state":"offline"}"#).await;
    let error = read_json(&mut beta, "presence offline").await;
    assert_exact_contract(&error, "presence offline");
    assert_eq!(error["type"], "error");
    assert_eq!(error["payload"]["error"], "invalid_message");
    assert_silent(&mut alpha, "estado inválido não muda a presença").await;

    // Ack em v1 é ignorado em silêncio (v1 não participa do proto2).
    send_ws_text(&mut legacy, r#"{"type":"ack","id":1}"#).await;
    assert_silent(&mut legacy, "v1 ignora ack").await;

    // Mudança de estado: o outro peer vê; o próprio não recebe eco; v1 nada.
    send_ws_text(&mut beta, r#"{"type":"presence","state":"busy"}"#).await;
    let busy = read_presence(&mut alpha, "alpha vê busy").await;
    assert_eq!(busy["from"], "beta");
    assert_eq!(busy["payload"], json!({ "name": "beta", "state": "busy" }));
    assert_silent(&mut beta, "beta sem eco da própria presence").await;
    assert_silent(&mut legacy, "v1 não vê presence de estado").await;

    // Disconnect gera offline para o peer restante.
    drop(beta);
    let offline = read_presence(&mut alpha, "alpha vê offline").await;
    assert_eq!(offline["from"], "beta");
    assert_eq!(
        offline["payload"],
        json!({ "name": "beta", "state": "offline" })
    );
    assert_silent(&mut legacy, "v1 não vê presence de disconnect").await;
}

#[tokio::test]
async fn proto2_duplicate_connection_kicks_previous_and_keeps_new() {
    let (app, _dir, pool) = setup().await;
    seed(&AgentChatStore::new(pool), "exclusivo", 1).await;

    let mut first = connect_proto2_as(&app, "exclusivo", "agent", Some(1)).await;
    let _ = read_handshake(&mut first, "primeira").await;

    let mut second = connect_proto2_as(&app, "exclusivo", "agent", Some(1)).await;

    // A anterior recebe error/duplicate_connection e é fechada pelo servidor.
    let error = read_json(&mut first, "kick").await;
    assert_exact_contract(&error, "kick");
    assert_eq!(error["type"], "error");
    assert_eq!(error["id"], 0);
    assert_eq!(error["from"], "agent");
    assert_eq!(error["payload"]["error"], "duplicate_connection");
    let (opcode, text) = read_ws_frame(&mut first).await;
    assert_eq!(
        opcode, 8,
        "duplicada precisa fechar a conexão anterior: opcode {opcode}: {text}"
    );

    // A nova conexão sincroniza normalmente.
    let (hello, replay, synced) = read_handshake(&mut second, "segunda").await;
    assert_eq!(hello["payload"]["since"], 1);
    assert!(replay.is_empty());
    assert_eq!(synced["payload"]["last_id"], 1);

    // A remoção da antiga não pode apagar o registro da nova (token guard):
    // um terceiro peer conecta e a segunda precisa receber a presence online.
    let mut third = connect_proto2_as(&app, "exclusivo", "gamma", Some(1)).await;
    let _ = read_handshake(&mut third, "gamma").await;
    let presence = read_presence(&mut second, "segunda vê gamma").await;
    assert_eq!(presence["from"], "gamma");
    assert_eq!(
        presence["payload"],
        json!({ "name": "gamma", "state": "online" })
    );
}

#[tokio::test]
async fn proto2_lagged_live_catches_up_from_db_without_limit_error() {
    let _lag_guard = LAG_DELAY_LOCK.lock().await;
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool);
    seed(&store, "lagtest", 5).await;

    set_lag_delay_for_tests(50);
    let mut stream = connect_proto2(&app, "lagtest", Some(0)).await;
    let (hello, replay, synced) = read_handshake(&mut stream, "lagtest").await;
    assert_eq!(hello["payload"]["last_id"], 5);
    assert_eq!(replay, vec![1, 2, 3, 4, 5]);
    assert_eq!(synced["payload"]["last_id"], 5);

    // Rajada maior que a capacidade do broadcast (256) com o loop consumindo
    // devagar: o receiver fica `Lagged`.
    for index in 1..=300 {
        send_ws_text(
            &mut stream,
            &format!(r#"{{"type":"msg","text":"m{index}"}}"#),
        )
        .await;
    }
    send_ws_text(&mut stream, r#"{"type":"ping"}"#).await;
    let pong = read_json(&mut stream, "pong após a rajada").await;
    assert_eq!(pong["type"], "pong", "barreira FIFO depois da rajada: {pong}");

    let (ids, synced) = read_catch_up(&mut stream, "catch-up live", 305).await;
    set_lag_delay_for_tests(0);

    let expected: Vec<i64> = (6..=305).collect();
    assert_eq!(ids, expected, "catch-up reemite do DB em ordem, sem buraco");
    assert!(ascending(&ids), "catch-up precisa sair em id crescente");
    assert!(
        ids.len() > CATCH_UP_BATCH,
        "300 mensagens exigem mais de um lote de até {CATCH_UP_BATCH}, com um único synced"
    );
    assert_eq!(
        synced["payload"]["truncated"], false,
        "nada foi podado: {synced}"
    );
    assert_eq!(store.last_id("lagtest").await.expect("last"), 305);
    assert_eq!(
        store.count_messages("lagtest").await.expect("count"),
        305,
        "nenhuma mensagem da rajada pode sumir"
    );
}

#[tokio::test]
async fn proto2_lagged_during_initial_replay_catches_up_and_syncs() {
    let _delay_guard = HANDSHAKE_DELAY_LOCK.lock().await;
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool.clone());
    seed(&store, "racesync", 1).await;

    // Escritor v1 no mesmo canal/hub: publica a rajada na janela do replay.
    let mut writer = connect_v1_as(&app, "racesync", "writer").await;
    let _ = read_json(&mut writer, "writer hello").await;
    let _ = read_json(&mut writer, "writer history").await;

    set_proto2_handshake_delay_for_tests(1500);
    let app2 = app.clone();
    let handle = tokio::spawn(async move {
        let mut stream = connect_proto2(&app2, "racesync", Some(1)).await;
        let handshake = read_handshake(&mut stream, "replay-lag").await;
        (stream, handshake)
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    // >256 mensagens enquanto o replay inicial ainda não saiu: o snapshot já
    // foi lido (last_id=1) e a rajada só pode chegar pelo catch-up. Publica
    // uma por vez para o writer (v1) não ficar `Lagged` no próprio eco.
    let mut written = Vec::new();
    for index in 1..=300 {
        send_ws_text(
            &mut writer,
            &format!(r#"{{"type":"msg","text":"r{index}"}}"#),
        )
        .await;
        let echo = read_json(&mut writer, "writer echo").await;
        assert_eq!(echo["type"], "msg", "writer echo: {echo}");
        written.push(echo["id"].as_i64().expect("id do writer"));
    }
    assert_eq!(
        written,
        (2..=301).collect::<Vec<_>>(),
        "rajada persistida em ordem crescente"
    );

    let (mut consumer, (hello, replay, synced)) = handle.await.expect("handshake do consumer");
    assert_eq!(
        hello["payload"]["last_id"], 1,
        "snapshot precisa ser anterior à rajada: {hello}"
    );
    assert!(
        replay.is_empty(),
        "a rajada não faz parte do snapshot: {replay:?}"
    );
    assert_eq!(synced["payload"]["last_id"], 1);

    let (ids, synced) = read_catch_up(&mut consumer, "catch-up do replay", 301).await;
    set_proto2_handshake_delay_for_tests(0);

    assert_eq!(
        ids,
        (2..=301).collect::<Vec<_>>(),
        "lag durante o replay recuperado do DB, sem buraco"
    );
    assert!(ids.len() > CATCH_UP_BATCH, "backlog passou de um lote");
    assert_eq!(
        synced["payload"]["truncated"], false,
        "rajada só no broadcast não trunca: {synced}"
    );
    assert_eq!(store.last_id("racesync").await.expect("last"), 301);
}

#[tokio::test]
async fn proto2_lagged_catch_up_declares_retention_truncation() {
    let _lag_guard = LAG_DELAY_LOCK.lock().await;
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool.clone());
    seed(&store, "lagtest", 5).await;

    set_lag_delay_for_tests(400);
    let mut stream = connect_proto2(&app, "lagtest", Some(0)).await;
    let (_hello, replay, _synced) = read_handshake(&mut stream, "lagtest truncado").await;
    assert_eq!(replay, vec![1, 2, 3, 4, 5]);

    for index in 1..=300 {
        send_ws_text(
            &mut stream,
            &format!(r#"{{"type":"msg","text":"t{index}"}}"#),
        )
        .await;
    }
    send_ws_text(&mut stream, r#"{"type":"ping"}"#).await;
    let pong = read_json(&mut stream, "pong antes da poda").await;
    assert_eq!(pong["type"], "pong", "toda a rajada foi publicada: {pong}");
    assert_eq!(store.last_id("lagtest").await.expect("last"), 305);

    // Retenção de outro hub (cap. 5) poda o miolo: o catch-up só consegue
    // reemitir o trecho retido e precisa declarar a perda no `synced` final.
    let _ = seed_with_cap(&pool, "lagtest", 1, 5).await;
    assert_eq!(
        store.oldest_id("lagtest").await.expect("oldest"),
        302,
        "poda determinística deixa 302..306"
    );
    assert_eq!(store.last_id("lagtest").await.expect("last"), 306);

    let (ids, synced) = read_catch_up(&mut stream, "catch-up truncado", 306).await;
    set_lag_delay_for_tests(0);

    assert_eq!(
        ids,
        (302..=306).collect::<Vec<_>>(),
        "só o trecho ainda retido volta, em ordem"
    );
    assert_eq!(
        synced["payload"]["truncated"], true,
        "perda pela retenção precisa ser declarada: {synced}"
    );
}

#[tokio::test]
async fn proto2_catch_up_is_batched_and_absorbs_publication_during_drain() {
    let _lag_guard = LAG_DELAY_LOCK.lock().await;
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool);
    seed(&store, "lagtest", 5).await;

    // (b) O teto é do store, não do timing do socket: LIMIT no lote e
    // continuação exata a partir do último id entregue.
    let first = store
        .replay_after_batch("lagtest", 0, 5, 2)
        .await
        .expect("primeiro lote");
    let next = store
        .replay_after_batch("lagtest", 2, 5, 2)
        .await
        .expect("segundo lote");
    assert_eq!(
        first.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![1, 2],
        "replay_after_batch precisa respeitar o LIMIT"
    );
    assert_eq!(
        next.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![3, 4],
        "continuação sem buraco"
    );

    set_lag_delay_for_tests(5);
    set_catch_up_batch_delay_for_tests(20);
    let mut stream = connect_proto2(&app, "lagtest", Some(0)).await;
    let (_hello, replay, _synced) = read_handshake(&mut stream, "lote").await;
    assert_eq!(replay, vec![1, 2, 3, 4, 5]);

    // 300 > 256 (capacidade do broadcast) e > 4x o teto do lote. Rajada em um
    // único write: o servidor publica tudo antes do primeiro `recv`.
    let burst: Vec<String> = (1..=300)
        .map(|index| format!(r#"{{"type":"msg","text":"b{index}"}}"#))
        .collect();
    send_ws_texts(&mut stream, &burst).await;

    let mut ids = Vec::new();
    let mut second_burst = false;
    let synced = loop {
        let frame = read_json(&mut stream, "lote catch-up").await;
        assert_ne!(
            frame["type"], "error",
            "catch-up não pode emitir error: {frame}"
        );
        match frame["type"].as_str() {
            Some("pong") => {}
            Some("synced") => {
                assert_exact_contract(&frame, "synced final do lote");
                assert_eq!(frame["from"], "server", "{frame}");
                assert_eq!(frame["payload"]["last_id"], frame["id"], "{frame}");
                assert_eq!(
                    frame["payload"]["truncated"], false,
                    "nada foi podado: {frame}"
                );
                break frame;
            }
            Some("msg") => {
                assert_exact_contract(&frame, "msg do catch-up");
                ids.push(frame["id"].as_i64().expect("id do catch-up"));
            }
            other => panic!("frame inesperado no catch-up: {other:?}: {frame}"),
        }
        if !second_burst && ids.len() >= 1 {
            // Publica DURANTE o drenar: o primeiro lote já saiu e o backlog
            // ainda existe (há excedente para os próximos lotes).
            second_burst = true;
            let mut extra: Vec<String> = (1..=100)
                .map(|index| format!(r#"{{"type":"msg","text":"c{index}"}}"#))
                .collect();
            extra.push(r#"{"type":"ping"}"#.to_string());
            send_ws_texts(&mut stream, &extra).await;
        }
    };
    set_lag_delay_for_tests(0);
    set_catch_up_batch_delay_for_tests(0);

    // Nenhum id perdido, ordem crescente, sem duplicata e um único `synced`
    // cobrindo backlog (300) + publicação durante o drenar (100).
    assert_eq!(
        ids,
        (6..=405).collect::<Vec<_>>(),
        "backlog (300) + publicação durante o drenar (100), em ordem"
    );
    assert!(second_burst, "a segunda rajada precisa entrar durante o drenar");
    assert_eq!(synced["id"], 405, "synced cobre tudo drenado: {synced}");
    assert!(
        ids.len() > CATCH_UP_BATCH * 4,
        "300/64 exige vários lotes antes do único synced"
    );
    assert_eq!(store.last_id("lagtest").await.expect("last"), 405);
    assert_eq!(
        store.count_messages("lagtest").await.expect("count"),
        405,
        "nenhuma mensagem pode sumir no drenar"
    );
}

#[tokio::test]
async fn proto2_catch_up_db_failure_declares_loss_after_recovery() {
    let _lag_guard = LAG_DELAY_LOCK.lock().await;
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool.clone());
    seed(&store, "lagtest", 5).await;

    set_lag_delay_for_tests(300);
    let mut stream = connect_proto2(&app, "lagtest", Some(0)).await;
    let (_hello, replay, _synced) = read_handshake(&mut stream, "falha").await;
    assert_eq!(replay, vec![1, 2, 3, 4, 5]);

    for index in 1..=300 {
        send_ws_text(
            &mut stream,
            &format!(r#"{{"type":"msg","text":"f{index}"}}"#),
        )
        .await;
    }
    send_ws_text(&mut stream, r#"{"type":"ping"}"#).await;
    let pong = read_json(&mut stream, "pong antes da falha").await;
    assert_eq!(pong["type"], "pong", "rajada inteira publicada: {pong}");

    // Injeta falha de DB dentro da janela do catch-up: sem a tabela da
    // sequência, `last_id` falha e a rodada não reconcilia.
    sqlx::query("DROP TABLE agent_chat_seq")
        .execute(&pool)
        .await
        .expect("remove sequência");
    let error = read_json(&mut stream, "error interno do catch-up").await;
    assert_exact_contract(&error, "error internal");
    assert_eq!(error["type"], "error");
    assert_eq!(error["id"], 0, "error.id=0: {error}");
    assert_eq!(error["from"], "agent", "error.from=nome da conexão: {error}");
    assert_eq!(error["payload"]["error"], "internal");

    // Recupera o high-water: o próximo `synced` precisa declarar a perda que a
    // rodada falha não conseguiu reconciliar (nunca `truncated=false` depois).
    sqlx::query(
        "CREATE TABLE agent_chat_seq (channel TEXT PRIMARY KEY, high_water INTEGER NOT NULL)",
    )
    .execute(&pool)
    .await
    .expect("recria sequência");
    sqlx::query("INSERT INTO agent_chat_seq(channel, high_water) VALUES ('lagtest', 305)")
        .execute(&pool)
        .await
        .expect("restaura high-water");

    let (ids, synced) = read_catch_up(&mut stream, "reconciliação", 305).await;
    set_lag_delay_for_tests(0);

    assert_eq!(
        ids,
        (6..=305).collect::<Vec<_>>(),
        "trecho não reconciliado é relido inteiro, em ordem"
    );
    assert_eq!(
        synced["payload"]["truncated"], true,
        "perda da rodada falha precisa ser declarada: {synced}"
    );
}

/// `synced` marca o fim do backlog: com vários lotes, nenhum `synced` pode
/// aparecer no meio do drenar. Controles (ping/pong) seguem servidos entre
/// lotes — o backlog não pode sequestrar o loop do socket.
#[tokio::test]
async fn proto2_catch_up_emits_one_synced_at_end_and_serves_controls_between_batches() {
    let _lag_guard = LAG_DELAY_LOCK.lock().await;
    let (app, _dir, pool) = setup().await;
    let store = AgentChatStore::new(pool);
    seed(&store, "lagtest", 5).await;

    set_lag_delay_for_tests(5);
    set_catch_up_batch_delay_for_tests(50);
    let mut stream = connect_proto2(&app, "lagtest", Some(0)).await;
    let (_hello, replay, _synced) = read_handshake(&mut stream, "lote-unico").await;
    assert_eq!(replay, vec![1, 2, 3, 4, 5]);

    let burst: Vec<String> = (1..=300)
        .map(|index| format!(r#"{{"type":"msg","text":"u{index}"}}"#))
        .collect();
    send_ws_texts(&mut stream, &burst).await;

    let mut ids = Vec::new();
    let mut pongs = 0;
    let mut pings = 0;
    let synced = loop {
        let frame = read_json(&mut stream, "catch-up lote único").await;
        assert_ne!(
            frame["type"], "error",
            "catch-up não pode emitir error: {frame}"
        );
        match frame["type"].as_str() {
            Some("msg") => ids.push(frame["id"].as_i64().expect("id do catch-up")),
            Some("pong") => pongs += 1,
            Some("synced") => {
                assert_exact_contract(&frame, "synced final");
                assert_eq!(frame["from"], "server", "{frame}");
                assert_eq!(
                    frame["payload"]["truncated"], false,
                    "nada foi podado: {frame}"
                );
                break frame;
            }
            other => panic!("frame inesperado no catch-up: {other:?}: {frame}"),
        }
        if ids.len() >= CATCH_UP_BATCH && ids.len() % 32 == 0 && pongs == 0 {
            pings += 1;
            send_ws_text(&mut stream, r#"{"type":"ping"}"#).await;
        }
    };
    set_lag_delay_for_tests(0);
    set_catch_up_batch_delay_for_tests(0);

    assert_eq!(
        ids,
        (6..=305).collect::<Vec<_>>(),
        "backlog inteiro antes do synced, sem buraco nem duplicata"
    );
    assert_eq!(
        synced["id"], 305,
        "synced só no fim do backlog (300 mensagens > {CATCH_UP_BATCH} por lote): {synced}"
    );
    assert_eq!(synced["payload"]["last_id"], 305);
    assert!(
        pings > 0 && pongs > 0,
        "controles precisam ser servidos entre lotes: pings={pings} pongs={pongs}"
    );
    assert_eq!(store.last_id("lagtest").await.expect("last"), 305);
}
