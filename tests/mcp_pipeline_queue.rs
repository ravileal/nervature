//! Task 7 — tools MCP da fila de CI/CD (RED antes do GREEN).
//!
//! Três camadas, nos padrões de `tests/mcp_read.rs`, `tests/mcp_gated.rs` e
//! `tests/mcp_hub.rs`:
//! 1. plano puro (`plan_get`/`plan`): caminho/corpo exatos e rejeição explícita sem HTTP;
//! 2. matriz do gate para as três ações novas (negada sem env/confirm, um único envio com as duas);
//! 3. execução in-process (`handle_request`) contra hub HTTP fake: endpoints corretos,
//!    segredo nunca em resposta/log, `dry_run` redige o segredo do plano.
//!
//! A env `NERV_MCP_ENABLE_WRITE_ACTIONS` é global do processo: todo teste que a toca
//! segura `ENV_LOCK` e restaura o valor anterior no Drop do guard.

use std::future::Future;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use nervature::mcp_gated::{
    execute, plan, GateError, GateFuture, GatePolicy, GateTransport, GatedAction, GatedCall,
    GatedOutcome, PlannedRequest, TransportResponse,
};
use nervature::mcp_hub::{handle_request, tools_list, McpConfig};
use nervature::mcp_read::{plan_get, tool_definitions, ReadError, ResponseKind};
use serde_json::{json, Value};

const WRITE_ENV: &str = "NERV_MCP_ENABLE_WRITE_ACTIONS";
const TOKEN: &str = "mcp-queue-token";
const SECRET: &str = "hook-secret-valor-unico-mcp";

// ---------------------------------------------------------------------------------------------
// Camada 1: plano puro dos tools de leitura (mcp_read).
// ---------------------------------------------------------------------------------------------

fn read_names() -> Vec<String> {
    tool_definitions()
        .iter()
        .filter_map(|d| d.get("name").and_then(Value::as_str).map(str::to_string))
        .collect()
}

#[test]
fn pipelines_queue_plans_the_queue_endpoint() {
    let planned = plan_get("pipelines.queue", &json!({})).expect("plans");
    assert_eq!(planned.tool, "pipelines.queue");
    assert_eq!(planned.path, "/pipeline-queue");
    assert_eq!(planned.response, ResponseKind::Json);
    assert!(read_names().contains(&"pipelines.queue".to_string()));
}

#[test]
fn pipeline_events_list_builds_query_with_all_filters() {
    let bare = plan_get("pipeline_events.list", &json!({})).expect("bare plans");
    assert_eq!(bare.path, "/pipeline-events");

    let full = plan_get(
        "pipeline_events.list",
        &json!({
            "since": 40,
            "limit": 5,
            "pipeline": "anime-tracker",
            "service": "anideck",
            "stack": "anime2",
            "environment": "gated",
            "run_id": 7,
            "status": "waiting_lock",
            "type": "pipeline.blocked",
            "stage": "build"
        }),
    )
    .expect("full plans");
    assert_eq!(
        full.path,
        "/pipeline-events?since=40&limit=5&pipeline=anime-tracker&service=anideck&stack=anime2&environment=gated&run_id=7&status=waiting_lock&type=pipeline.blocked&stage=build"
    );

    // valores com caracteres reservados são percent-encoded, nunca colados crus
    let encoded =
        plan_get("pipeline_events.list", &json!({"pipeline": "a b&c=d"})).expect("encoded plans");
    assert_eq!(encoded.path, "/pipeline-events?pipeline=a%20b%26c%3Dd");
    assert!(read_names().contains(&"pipeline_events.list".to_string()));
}

#[test]
fn pipeline_events_list_rejects_invalid_arguments_without_a_path() {
    let cases: Vec<Value> = vec![
        json!({"limit": 0}),
        json!({"limit": -1}),
        json!({"limit": "10"}),
        json!({"since": -1}),
        json!({"since": "40"}),
        json!({"run_id": 0}),
        json!({"run_id": "7"}),
        json!({"pipeline": ""}),
        json!({"pipeline": "   "}),
        json!({"type": 5}),
        json!({"status": true}),
        json!({"stage": ["x"]}),
    ];
    for args in cases {
        let err = plan_get("pipeline_events.list", &args)
            .err()
            .unwrap_or_else(|| panic!("{args} deveria ser InvalidArguments"));
        assert!(
            matches!(err, ReadError::InvalidArguments(_)),
            "{args} deu {err:?}"
        );
        assert_eq!(err.code(), "invalid_arguments", "{args}");
    }
}

#[test]
fn pipeline_events_subscriptions_plans_the_list_endpoint() {
    let planned =
        plan_get("pipeline_events.subscriptions", &json!({})).expect("plans");
    assert_eq!(planned.path, "/pipeline-events/subscriptions");
    assert_eq!(planned.response, ResponseKind::Json);
    assert!(read_names().contains(&"pipeline_events.subscriptions".to_string()));
}

#[test]
fn read_tool_definitions_have_schemas_without_gate_fields() {
    let defs = tool_definitions();
    for expected in ["pipelines.queue", "pipeline_events.list", "pipeline_events.subscriptions"] {
        let def = defs
            .iter()
            .find(|d| d.get("name").and_then(Value::as_str) == Some(expected))
            .unwrap_or_else(|| panic!("definição ausente: {expected}"));
        assert!(
            !def["description"].as_str().unwrap_or("").trim().is_empty(),
            "{expected} precisa de descrição"
        );
        assert_eq!(def["inputSchema"]["type"], json!("object"), "{expected}");
        let props = def["inputSchema"]["properties"].as_object().expect("props");
        assert!(!props.contains_key("confirm"), "{expected} é leitura");
        assert!(!props.contains_key("dry_run"), "{expected} é leitura");
    }
    // pipeline_events.list expõe os filtros no schema
    let events_def = defs
        .iter()
        .find(|d| d.get("name").and_then(Value::as_str) == Some("pipeline_events.list"))
        .expect("definition");
    let props = events_def["inputSchema"]["properties"].as_object().unwrap();
    for field in [
        "since", "limit", "pipeline", "service", "stack", "environment", "run_id", "status",
        "type", "stage",
    ] {
        assert!(props.contains_key(field), "schema sem {field}");
    }
    // nomes únicos no catálogo
    let mut sorted = read_names();
    let total = sorted.len();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), total, "duplicatas em tool_definitions");
}

// ---------------------------------------------------------------------------------------------
// Camada 2: plano + gate das três ações gated (mcp_gated).
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
struct FakeTransport {
    calls: Arc<Mutex<Vec<PlannedRequest>>>,
    respond: Result<TransportResponse, String>,
}

impl FakeTransport {
    fn ok() -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            respond: Ok(TransportResponse {
                status: 202,
                body: json!({"run_id": 7, "status": "cancelled"}),
            }),
        }
    }

    fn recorded(&self) -> Vec<PlannedRequest> {
        self.calls.lock().expect("calls lock").clone()
    }
}

impl GateTransport for FakeTransport {
    fn send<'a>(&'a self, request: &'a PlannedRequest) -> GateFuture<'a> {
        let fut: Pin<Box<dyn Future<Output = Result<TransportResponse, String>> + Send + 'a>> =
            Box::pin(async move {
                self.calls.lock().expect("calls lock").push(request.clone());
                self.respond.clone()
            });
        fut
    }
}

fn policy(enabled: bool) -> GatePolicy {
    GatePolicy::new(enabled)
}

fn call(action: GatedAction, confirm: bool, dry_run: bool) -> GatedCall {
    GatedCall {
        action,
        confirm,
        dry_run,
    }
}

fn subscribe_action() -> GatedAction {
    GatedAction::PipelineEventSubscribe {
        channel_kind: "http".to_string(),
        channel: "https://hooks.example/x".to_string(),
        filters: Some(json!({"pipeline": "anime-tracker", "types": ["pipeline.queued"]})),
        secret: Some(nervature::mcp_gated::Secret::new(SECRET)),
        name: Some("minha-sub".to_string()),
        idempotency_key: Some("chave-1".to_string()),
    }
}

#[test]
fn cancel_plan_hits_the_cancel_route() {
    let planned = plan(&GatedAction::PipelineCancel { run_id: 7 }).expect("plans");
    assert_eq!(planned.action, "pipeline.cancel");
    assert_eq!(planned.method, "POST");
    assert_eq!(planned.path, "/pipeline-runs/7/cancel");
    assert_eq!(planned.body, json!({}));

    for run_id in [0, -1] {
        let err = plan(&GatedAction::PipelineCancel { run_id }).unwrap_err();
        assert!(matches!(err, GateError::InvalidArgument(_)), "run_id {run_id}: {err:?}");
    }
}

#[test]
fn subscribe_plan_builds_the_subscription_body() {
    let planned = plan(&subscribe_action()).expect("plans");
    assert_eq!(planned.action, "pipeline_events.subscribe");
    assert_eq!(planned.method, "POST");
    assert_eq!(planned.path, "/pipeline-events/subscriptions");
    assert_eq!(
        planned.body,
        json!({
            "channel_kind": "http",
            "channel": "https://hooks.example/x",
            "filters": {"pipeline": "anime-tracker", "types": ["pipeline.queued"]},
            "secret": SECRET,
            "name": "minha-sub",
            "idempotency_key": "chave-1"
        })
    );

    // mínimo válido: sem filtros/secret/name/idempotency
    let bare = plan(&GatedAction::PipelineEventSubscribe {
        channel_kind: "chat".to_string(),
        channel: "ops".to_string(),
        filters: None,
        secret: None,
        name: None,
        idempotency_key: None,
    })
    .expect("bare plans");
    assert_eq!(bare.body, json!({"channel_kind": "chat", "channel": "ops"}));

    // inválidos: channel_kind fora do enum, channel vazio, filters não-objeto
    for action in [
        GatedAction::PipelineEventSubscribe {
            channel_kind: "ftp".to_string(),
            channel: "x".to_string(),
            filters: None,
            secret: None,
            name: None,
            idempotency_key: None,
        },
        GatedAction::PipelineEventSubscribe {
            channel_kind: "chat".to_string(),
            channel: "   ".to_string(),
            filters: None,
            secret: None,
            name: None,
            idempotency_key: None,
        },
        GatedAction::PipelineEventSubscribe {
            channel_kind: "chat".to_string(),
            channel: "ops".to_string(),
            filters: Some(json!(5)),
            secret: None,
            name: None,
            idempotency_key: None,
        },
    ] {
        let err = plan(&action).unwrap_err();
        assert!(matches!(err, GateError::InvalidArgument(_)), "{action:?}: {err:?}");
    }
}

#[test]
fn secret_debug_never_exposes_the_value() {
    let action = subscribe_action();
    let debug = format!("{action:?}");
    assert!(
        !debug.contains(SECRET),
        "Debug do segredo vazou: {debug}"
    );
}

#[test]
fn unsubscribe_plan_hits_the_delete_route() {
    let planned = plan(&GatedAction::PipelineEventUnsubscribe { id: 5 }).expect("plans");
    assert_eq!(planned.action, "pipeline_events.unsubscribe");
    assert_eq!(planned.method, "DELETE");
    assert_eq!(planned.path, "/pipeline-events/subscriptions/5");

    for id in [0, -3] {
        let err = plan(&GatedAction::PipelineEventUnsubscribe { id }).unwrap_err();
        assert!(matches!(err, GateError::InvalidArgument(_)), "id {id}: {err:?}");
    }
}

#[tokio::test]
async fn gate_matrix_for_the_three_new_actions() {
    let actions = vec![
        GatedAction::PipelineCancel { run_id: 7 },
        subscribe_action(),
        GatedAction::PipelineEventUnsubscribe { id: 5 },
    ];
    for action in actions {
        let name = action.name();

        // ANTES: plano válido existe.
        let planned = plan(&action).expect("plano valido");

        // sem env: recusa explícita, zero envios (mesmo com confirm=true).
        let fake = FakeTransport::ok();
        let result = execute(&policy(false), &fake, call(action.clone(), true, false)).await;
        assert!(
            matches!(result, Err(GateError::WriteActionsDisabled)),
            "{name} sem env: {result:?}"
        );
        assert_eq!(fake.recorded().len(), 0, "{name} sem env enviou requisição");

        // env sem confirm: recusa explícita, zero envios.
        let fake = FakeTransport::ok();
        let result = execute(&policy(true), &fake, call(action.clone(), false, false)).await;
        assert!(
            matches!(result, Err(GateError::ConfirmRequired)),
            "{name} sem confirm: {result:?}"
        );
        assert_eq!(fake.recorded().len(), 0, "{name} sem confirm enviou requisição");

        // dry_run: devolve o plano e nunca toca o transport (mesmo sem env).
        let fake = FakeTransport::ok();
        let result = execute(&policy(false), &fake, call(action.clone(), false, true)).await;
        match result {
            Ok(GatedOutcome::DryRun(returned)) => assert_eq!(returned, planned, "{name}"),
            other => panic!("{name} dry_run: {other:?}"),
        }
        assert_eq!(fake.recorded().len(), 0, "{name} dry_run enviou requisição");

        // env + confirm: exatamente um envio com o método/path do plano.
        let fake = FakeTransport::ok();
        let result = execute(&policy(true), &fake, call(action.clone(), true, false)).await;
        match result {
            Ok(GatedOutcome::Executed { status, .. }) => assert_eq!(status, 202, "{name}"),
            other => panic!("{name} execução: {other:?}"),
        }
        let recorded = fake.recorded();
        assert_eq!(recorded.len(), 1, "{name}: {} envios", recorded.len());
        assert_eq!(recorded[0].method, planned.method, "{name}");
        assert_eq!(recorded[0].path, planned.path, "{name}");
    }
}

#[tokio::test]
async fn invalid_arguments_never_reach_the_transport_even_with_gate_open() {
    let fake = FakeTransport::ok();
    let result = execute(
        &policy(true),
        &fake,
        call(GatedAction::PipelineCancel { run_id: 0 }, true, false),
    )
    .await;
    assert!(
        matches!(result, Err(GateError::InvalidArgument(_))),
        "{result:?}"
    );
    assert_eq!(fake.recorded().len(), 0);
}

// ---------------------------------------------------------------------------------------------
// Camada 3: execução in-process via handle_request + hub fake (mcp_hub wiring).
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
struct Recorded {
    method: String,
    path: String,
    token: Option<String>,
    body: String,
}

struct FakeHub {
    url: String,
    requests: Arc<Mutex<Vec<Recorded>>>,
}

const FAKE_QUEUE_JSON: &str = r#"{"pipelines": [{"slug": "anime-tracker", "service": "anideck", "stack": "anime2", "locks": ["stack:anime2"], "depends_on": []}], "runs": [], "locks": []}"#;

const FAKE_EVENTS_JSON: &str = r#"{"events": [{"id": 42, "type": "pipeline.blocked", "run_id": 7, "pipeline": "anime-tracker", "status": "waiting_lock", "code": "lock_busy"}], "next_since": 42, "has_more": false}"#;

const FAKE_SUBSCRIPTIONS_JSON: &str =
    r#"[{"id": 3, "channel_kind": "http", "channel": "https://hooks.example/x", "enabled": true}]"#;

const FAKE_SUBSCRIBE_RESULT_JSON: &str =
    r#"{"id": 3, "channel_kind": "http", "channel": "https://hooks.example/x", "enabled": true}"#;

fn spawn_fake_hub() -> FakeHub {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake hub");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).is_err() {
                continue;
            }
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or("").to_string();
            let path = parts.next().unwrap_or("").to_string();
            let mut token = None;
            let mut content_length = 0usize;
            loop {
                let mut line = String::new();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if line == "\r\n" || line.is_empty() {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':') {
                            if k.trim().eq_ignore_ascii_case("x-mesh-token") {
                                token = Some(v.trim().to_string());
                            }
                            if k.trim().eq_ignore_ascii_case("content-length") {
                                content_length = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                }
            }
            let mut body = vec![0u8; content_length];
            if content_length > 0 {
                let _ = reader.read_exact(&mut body);
            }
            recorded.lock().expect("lock").push(Recorded {
                method: method.clone(),
                path: path.clone(),
                token,
                body: String::from_utf8_lossy(&body).to_string(),
            });
            let clean = path.split('?').next().unwrap_or(path.as_str()).to_string();
            let (status, reason, resp_body) = match (method.as_str(), clean.as_str()) {
                ("GET", "/pipeline-queue") => (200, "OK", FAKE_QUEUE_JSON.to_string()),
                ("GET", "/pipeline-events") => (200, "OK", FAKE_EVENTS_JSON.to_string()),
                ("GET", "/pipeline-events/subscriptions") => {
                    (200, "OK", FAKE_SUBSCRIPTIONS_JSON.to_string())
                }
                ("POST", "/pipeline-events/subscriptions") => {
                    (201, "Created", FAKE_SUBSCRIBE_RESULT_JSON.to_string())
                }
                ("POST", "/pipeline-runs/7/cancel") => (
                    202,
                    "Accepted",
                    r#"{"run_id": 7, "status": "cancelled", "cancel_requested": true}"#
                        .to_string(),
                ),
                ("DELETE", "/pipeline-events/subscriptions/3") => (204, "No Content", String::new()),
                ("DELETE", "/pipeline-events/subscriptions/99") => (
                    404,
                    "Not Found",
                    r#"{"error":"subscription_not_found"}"#.to_string(),
                ),
                _ => (404, "Not Found", r#"{"error":"no_route"}"#.to_string()),
            };
            let resp = format!(
                "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{resp_body}",
                resp_body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });
    FakeHub { url, requests }
}

impl FakeHub {
    fn seen(&self) -> Vec<Recorded> {
        self.requests.lock().expect("lock").clone()
    }
    fn config(&self) -> McpConfig {
        McpConfig::new(self.url.clone(), Some(TOKEN.to_string()), PathBuf::from("/nonexistent"))
    }
}

fn call_req(id: u64, name: &str, arguments: Value) -> Value {
    json!({
        "jsonrpc": "2.0", "id": id, "method": "tools/call",
        "params": {"name": name, "arguments": arguments}
    })
}

fn tool_text(resp: &Value) -> Value {
    let text = resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("content text ausente em {resp}"));
    if text == "null" {
        return Value::Null;
    }
    serde_json::from_str(text).unwrap_or_else(|e| panic!("content não é JSON ({e}): {text}"))
}

fn assert_tool_error(resp: &Value, code: &str) -> Value {
    assert_eq!(resp["result"]["isError"], true, "esperado isError=true em {resp}");
    let body = tool_text(resp);
    assert_eq!(body["error"], json!(code), "corpo de erro: {body}");
    body
}

static ENV_LOCK: Mutex<()> = Mutex::new(());

/// Serializa o acesso à env do gate e restaura o valor anterior no Drop.
struct EnvGuard {
    _lock: MutexGuard<'static, ()>,
    previous: Option<String>,
}

impl EnvGuard {
    fn set(value: Option<&str>) -> Self {
        let lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var(WRITE_ENV).ok();
        match value {
            Some(v) => std::env::set_var(WRITE_ENV, v),
            None => std::env::remove_var(WRITE_ENV),
        }
        Self {
            _lock: lock,
            previous,
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        match &self.previous {
            Some(v) => std::env::set_var(WRITE_ENV, v),
            None => std::env::remove_var(WRITE_ENV),
        }
    }
}

#[tokio::test]
async fn tools_list_shows_reads_always_and_gated_only_with_env() {
    let skills = tempfile::tempdir().expect("skills tmp");
    let _ = skills;

    // gate desligado: as 3 leituras presentes; nenhuma das 3 gated.
    {
        let _off = EnvGuard::set(None);
        let list = tools_list();
        let names: Vec<&str> = list
            .as_array()
            .expect("array")
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str))
            .collect();
        for read in [
            "pipelines.queue",
            "pipeline_events.list",
            "pipeline_events.subscriptions",
        ] {
            assert!(names.contains(&read), "gate off sem {read}");
        }
        for gated in [
            "pipeline.cancel",
            "pipeline_events.subscribe",
            "pipeline_events.unsubscribe",
        ] {
            assert!(!names.contains(&gated), "gate off não pode listar {gated}");
        }
    }

    // gate ligado: as 3 gated aparecem também.
    let _on = EnvGuard::set(Some("1"));
    let list = tools_list();
    let names: Vec<&str> = list
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|t| t.get("name").and_then(Value::as_str))
        .collect();
    for gated in [
        "pipeline.cancel",
        "pipeline_events.subscribe",
        "pipeline_events.unsubscribe",
    ] {
        assert!(names.contains(&gated), "gate on sem {gated}");
    }
}

#[tokio::test]
async fn read_tools_call_the_right_endpoints() {
    let hub = spawn_fake_hub();
    let cfg = hub.config();
    let http = reqwest::Client::new();

    // pipelines.queue
    let resp = handle_request(
        &call_req(1, "pipelines.queue", json!({})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], false, "{resp}");
    assert_eq!(tool_text(&resp)["pipelines"][0]["slug"], "anime-tracker");

    // pipeline_events.list com filtros
    let resp = handle_request(
        &call_req(
            2,
            "pipeline_events.list",
            json!({"since": 40, "limit": 5, "pipeline": "anime-tracker", "run_id": 7}),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], false, "{resp}");
    assert_eq!(tool_text(&resp)["next_since"], 42);

    // pipeline_events.subscriptions
    let resp = handle_request(
        &call_req(3, "pipeline_events.subscriptions", json!({})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], false, "{resp}");
    assert_eq!(tool_text(&resp)[0]["id"], 3);

    let seen = hub.seen();
    assert_eq!(seen.len(), 3, "requests: {:?}", seen);
    assert_eq!(seen[0].method, "GET");
    assert_eq!(seen[0].path, "/pipeline-queue");
    assert_eq!(seen[1].method, "GET");
    for expected in ["since=40", "limit=5", "pipeline=anime-tracker", "run_id=7"] {
        assert!(
            seen[1].path.contains(expected),
            "query {} sem {expected}",
            seen[1].path
        );
    }
    assert_eq!(seen[2].path, "/pipeline-events/subscriptions");
}

#[tokio::test]
async fn read_tools_reject_invalid_arguments_before_http() {
    let hub = spawn_fake_hub();
    let cfg = hub.config();
    let http = reqwest::Client::new();

    let resp = handle_request(
        &call_req(1, "pipeline_events.list", json!({"limit": 0})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");

    let resp = handle_request(
        &call_req(2, "pipeline_events.list", json!({"run_id": "7"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");

    assert!(hub.seen().is_empty(), "validação antes de qualquer HTTP");
}

#[tokio::test]
async fn pipeline_cancel_gated_end_to_end() {
    let hub = spawn_fake_hub();
    let cfg = hub.config();
    let http = reqwest::Client::new();

    // sem env: negado, zero requests (confirmar não adianta).
    {
        let _off = EnvGuard::set(None);
        let resp = handle_request(
            &call_req(1, "pipeline.cancel", json!({"run_id": 7, "confirm": true})),
            &cfg,
            &http,
        )
        .await
        .expect("resposta");
        assert_tool_error(&resp, "write_actions_disabled");
        assert!(hub.seen().is_empty(), "gate fechado não pode enviar");
    }

    // env sem confirm: negado, zero requests.
    let _on = EnvGuard::set(Some("1"));
    let resp = handle_request(
        &call_req(2, "pipeline.cancel", json!({"run_id": 7})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "confirm_required");
    assert!(hub.seen().is_empty(), "sem confirm não pode enviar");

    // run_id inválido: negado antes do gate, zero requests.
    let resp = handle_request(
        &call_req(3, "pipeline.cancel", json!({"run_id": 0, "confirm": true})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    assert!(hub.seen().is_empty(), "argumento inválido não toca o hub");

    // env + confirm: exatamente um POST com token no header e corpo do hub de volta.
    let resp = handle_request(
        &call_req(4, "pipeline.cancel", json!({"run_id": 7, "confirm": true})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], false, "{resp}");
    assert_eq!(tool_text(&resp)["status"], "cancelled");
    let seen = hub.seen();
    assert_eq!(seen.len(), 1, "requests: {:?}", seen);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(seen[0].path, "/pipeline-runs/7/cancel");
    assert_eq!(seen[0].token.as_deref(), Some(TOKEN));
}

#[tokio::test]
async fn subscribe_gated_sends_secret_in_body_and_never_echoes_it() {
    let hub = spawn_fake_hub();
    let cfg = hub.config();
    let http = reqwest::Client::new();
    let dir = tempfile::tempdir().expect("tempdir");
    let secret_path = dir.path().join("hook.secret");
    std::fs::write(&secret_path, format!("{SECRET}\n")).expect("write secret file");

    let _guard = EnvGuard::set(Some("1"));

    // secret_file + confirm: segredo só no corpo; resposta sem segredo.
    let resp = handle_request(
        &call_req(
            1,
            "pipeline_events.subscribe",
            json!({
                "channel_kind": "http",
                "channel": "https://hooks.example/x",
                "filters": {"pipeline": "anime-tracker"},
                "secret_file": secret_path.to_str().unwrap(),
                "confirm": true
            }),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], false, "{resp}");
    let text = resp["result"]["content"][0]["text"].as_str().unwrap().to_string();
    assert!(
        !text.contains(SECRET),
        "segredo vazou na resposta: {text}"
    );
    assert_eq!(tool_text(&resp)["id"], 3);

    let seen = hub.seen();
    assert_eq!(seen.len(), 1, "requests: {:?}", seen);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(seen[0].path, "/pipeline-events/subscriptions");
    assert_eq!(seen[0].token.as_deref(), Some(TOKEN));
    let body: Value = serde_json::from_str(&seen[0].body).expect("body JSON");
    assert_eq!(body["channel_kind"], "http");
    assert_eq!(body["channel"], "https://hooks.example/x");
    assert_eq!(body["filters"]["pipeline"], "anime-tracker");
    assert_eq!(body["secret"], SECRET, "segredo viaja só no corpo");
    assert!(!seen[0].path.contains(SECRET), "segredo nunca na URL");

    // secret e secret_file juntos: ambíguo, inválido, zero requests extras.
    let resp = handle_request(
        &call_req(
            2,
            "pipeline_events.subscribe",
            json!({
                "channel_kind": "chat",
                "channel": "ops",
                "secret": "direto",
                "secret_file": secret_path.to_str().unwrap(),
                "confirm": true
            }),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    assert_eq!(hub.seen().len(), 1, "nenhuma requisição extra");

    // secret_file vazio: inválido, zero requests extras.
    let empty_path = dir.path().join("vazio.secret");
    std::fs::write(&empty_path, "   \n").expect("write empty secret");
    let resp = handle_request(
        &call_req(
            3,
            "pipeline_events.subscribe",
            json!({
                "channel_kind": "chat",
                "channel": "ops",
                "secret_file": empty_path.to_str().unwrap(),
                "confirm": true
            }),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    assert_eq!(hub.seen().len(), 1, "nenhuma requisição extra");
}

#[tokio::test]
async fn subscribe_dry_run_redacts_the_secret_in_the_plan() {
    let hub = spawn_fake_hub();
    let cfg = hub.config();
    let http = reqwest::Client::new();

    // dry_run curto-circuita antes do gate (sem env) e devolve o plano...
    let _guard = EnvGuard::set(None);
    let resp = handle_request(
        &call_req(
            1,
            "pipeline_events.subscribe",
            json!({
                "channel_kind": "http",
                "channel": "https://hooks.example/x",
                "secret": SECRET,
                "dry_run": true
            }),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], false, "{resp}");
    let body = tool_text(&resp);
    assert_eq!(body["dry_run"], true);
    assert_eq!(body["method"], "POST");
    assert_eq!(body["path"], "/pipeline-events/subscriptions");
    // ...sem ecoar o segredo no plano devolvido.
    let raw = resp["result"]["content"][0]["text"].as_str().unwrap().to_string();
    assert!(
        !raw.contains(SECRET),
        "dry_run vazou o segredo: {raw}"
    );
    assert_eq!(body["body"]["secret"], json!("[redacted]"));
    assert!(hub.seen().is_empty(), "dry_run não toca o hub");
}

#[tokio::test]
async fn unsubscribe_gated_end_to_end() {
    let hub = spawn_fake_hub();
    let cfg = hub.config();
    let http = reqwest::Client::new();

    // sem env: negado.
    {
        let _off = EnvGuard::set(None);
        let resp = handle_request(
            &call_req(1, "pipeline_events.unsubscribe", json!({"id": 3, "confirm": true})),
            &cfg,
            &http,
        )
        .await
        .expect("resposta");
        assert_tool_error(&resp, "write_actions_disabled");
        assert!(hub.seen().is_empty());
    }

    // env + confirm: DELETE com token; 204 vira sucesso sem corpo.
    let _on = EnvGuard::set(Some("1"));
    let resp = handle_request(
        &call_req(2, "pipeline_events.unsubscribe", json!({"id": 3, "confirm": true})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], false, "{resp}");
    let seen = hub.seen();
    assert_eq!(seen.len(), 1, "requests: {:?}", seen);
    assert_eq!(seen[0].method, "DELETE");
    assert_eq!(seen[0].path, "/pipeline-events/subscriptions/3");
    assert_eq!(seen[0].token.as_deref(), Some(TOKEN));

    // 404 do hub: hub_rejected com status explícito.
    let resp = handle_request(
        &call_req(3, "pipeline_events.unsubscribe", json!({"id": 99, "confirm": true})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    let body = assert_tool_error(&resp, "hub_rejected");
    assert_eq!(body["hub_status"], json!(404));

    // id inválido: negado antes do gate.
    let resp = handle_request(
        &call_req(4, "pipeline_events.unsubscribe", json!({"id": 0, "confirm": true})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    assert_eq!(hub.seen().len(), 2, "nenhuma requisição extra");
}