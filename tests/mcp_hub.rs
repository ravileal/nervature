//! nerv-mcp P1 (spec/nerv-mcp-p1.md): protocolo MCP stdio sobre
//! `nervature::mcp_hub` + hub HTTP fake que registra cada requisição.
//!
//! Cada teste de hub segue ANTES (log de requisições vazio/inalterado) → DURANTE
//! (o handler registra exatamente o método/caminho/header esperado) → DEPOIS
//! (payload de sucesso presente E payload de erro/ausência explícitos).

use nervature::mcp_hub::{handle_request, McpConfig};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Cursor, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Recorded {
    method: String,
    path: String,
    token: Option<String>,
}

/// Fake hub: responde rotas fixas e registra tudo que recebe, em ordem.
struct FakeHub {
    url: String,
    requests: Arc<Mutex<Vec<Recorded>>>,
}

fn fake_response(path: &str) -> (u16, &'static str, String) {
    let clean = path.split('?').next().unwrap_or(path);
    match clean {
        "/health" => (200, "OK", r#"{"ok":true,"version":"1.1.0"}"#.to_string()),
        "/pipelines" => (200, "OK", r#"[{"slug":"demo","enabled":true}]"#.to_string()),
        "/pipelines/demo" => (200, "OK", r#"{"slug":"demo","enabled":true}"#.to_string()),
        "/pipelines/missing" => (
            404,
            "Not Found",
            r#"{"error":"pipeline_not_found"}"#.to_string(),
        ),
        "/trace" => (200, "OK", r#"{"tvdb":"371310","results":[]}"#.to_string()),
        "/trace/flame" if path.contains("window=bogus") => (
            400,
            "Bad Request",
            r#"{"error":"invalid_window"}"#.to_string(),
        ),
        "/trace/flame" => (200, "OK", r#"{"name":"all","value_ns":0}"#.to_string()),
        p if p.starts_with("/trace/") && p.ends_with("/spans") => {
            let id = p.trim_start_matches("/trace/").trim_end_matches("/spans");
            (
                200,
                "OK",
                format!(r#"{{"trace_id":"{id}","spans":[],"truncated":false}}"#),
            )
        }
        _ => (404, "Not Found", r#"{"error":"no_route"}"#.to_string()),
    }
}

fn spawn_fake_hub() -> FakeHub {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake hub");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).is_err() {
                continue;
            }
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or("").to_string();
            let path = parts.next().unwrap_or("").to_string();
            let mut token = None;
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
                        }
                    }
                }
            }
            recorded.lock().expect("lock").push(Recorded {
                method: method.clone(),
                path: path.clone(),
                token,
            });
            let (status, reason, body) = fake_response(&path);
            let resp = format!(
                "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
            let _ = method;
        }
    });
    FakeHub { url, requests }
}

impl FakeHub {
    fn seen(&self) -> Vec<Recorded> {
        self.requests.lock().expect("lock").clone()
    }
    fn count(&self) -> usize {
        self.seen().len()
    }
    fn config(&self, skills_dir: PathBuf) -> McpConfig {
        McpConfig::new(self.url.clone(), None, skills_dir)
    }
}

fn empty_skills() -> tempfile::TempDir {
    tempfile::tempdir().expect("skills tmp")
}

fn call_req(id: u64, name: &str, arguments: Value) -> Value {
    json!({
        "jsonrpc": "2.0", "id": id, "method": "tools/call",
        "params": {"name": name, "arguments": arguments}
    })
}

/// Extrai e faz parse do texto JSON do primeiro content do result.
fn tool_text(resp: &Value) -> Value {
    let text = resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("content text ausente em {resp}"));
    serde_json::from_str(text).unwrap_or_else(|e| panic!("content nao e JSON ({e}): {text}"))
}

fn assert_tool_error(resp: &Value, code: &str) -> Value {
    assert_eq!(
        resp["result"]["isError"], true,
        "esperado isError=true em {resp}"
    );
    let body = tool_text(resp);
    assert_eq!(body["error"], json!(code), "corpo de erro: {body}");
    body
}

#[tokio::test]
async fn protocol_initialize_ping_tools_list_unknown_method() {
    let hub = spawn_fake_hub();
    let tmp = empty_skills();
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    // ANTES: nenhuma requisição de protocolo toca o hub.
    assert_eq!(hub.count(), 0);

    let init = handle_request(
        &json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}),
        &cfg,
        &http,
    )
    .await
    .expect("initialize responde");
    assert_eq!(init["result"]["protocolVersion"], json!("2024-11-05"));
    assert_eq!(init["result"]["serverInfo"]["name"], json!("nerv-mcp"));
    assert!(
        init["result"]["capabilities"]["tools"].is_object(),
        "capabilities.tools: {init}"
    );

    let ping = handle_request(
        &json!({"jsonrpc":"2.0","id":2,"method":"ping"}),
        &cfg,
        &http,
    )
    .await
    .expect("ping responde");
    assert_eq!(ping["result"], json!({}));

    let list = handle_request(
        &json!({"jsonrpc":"2.0","id":3,"method":"tools/list"}),
        &cfg,
        &http,
    )
    .await
    .expect("tools/list responde");
    let tools = list["result"]["tools"].as_array().expect("tools array");
    let names: BTreeSet<String> = tools
        .iter()
        .map(|t| t["name"].as_str().expect("name").to_string())
        .collect();
    // Gate desligado: 8 read-only do P1 + 19 do lote leitura
    // (spec/nerv-mcp-read-tools.md) + 3 da fila CI/CD (spec/50), nenhuma gated.
    let expected: BTreeSet<String> = [
        "skills.list",
        "skills.get",
        "pipelines.list",
        "pipelines.get",
        "traces.list",
        "traces.get",
        "flame.get",
        "health.get",
        "activities.list",
        "activities.runs",
        "deliveries.list",
        "topics.list",
        "flow.get",
        "mesh.peers",
        "mesh.status",
        "mesh.identity",
        "mesh.group",
        "mesh.subscriptions",
        "mesh.namespaces.head",
        "config.status",
        "config.sync_runs",
        "metrics.get",
        "metrics.prometheus",
        "ephemeral.list",
        "stream.stats",
        "proxied.list",
        "mdns.address",
        "pipelines.queue",
        "pipeline_events.list",
        "pipeline_events.subscriptions",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    assert_eq!(names, expected, "tools expostas: {names:?}");
    for t in tools {
        assert_eq!(t["inputSchema"]["type"], json!("object"), "schema de {t}");
        assert!(
            t["description"].as_str().is_some_and(|d| !d.is_empty()),
            "description de {t}"
        );
    }

    // Notificação (sem id): nenhuma resposta.
    let notif = handle_request(
        &json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        &cfg,
        &http,
    )
    .await;
    assert!(notif.is_none(), "notificacao nao gera resposta: {notif:?}");

    // Método desconhecido: erro JSON-RPC -32601.
    let unknown = handle_request(
        &json!({"jsonrpc":"2.0","id":4,"method":"tools/nope"}),
        &cfg,
        &http,
    )
    .await
    .expect("metodo desconhecido responde erro");
    assert_eq!(unknown["error"]["code"], json!(-32601), "{unknown}");

    // DEPOIS: protocolo puro nunca chamou o hub.
    assert_eq!(
        hub.count(),
        0,
        "hub nao devia receber nada: {:?}",
        hub.seen()
    );
}

#[tokio::test]
async fn health_get_happy_path() {
    let hub = spawn_fake_hub();
    let tmp = empty_skills();
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    // ANTES
    assert_eq!(hub.count(), 0);
    let resp = handle_request(&call_req(1, "health.get", json!({})), &cfg, &http)
        .await
        .expect("resposta");
    // DEPOIS (positivo): corpo do hub; (negativo): sem isError.
    assert_ne!(resp["result"]["isError"], true, "{resp}");
    assert_eq!(tool_text(&resp), json!({"ok": true, "version": "1.1.0"}));
    // DURANTE registrado pelo fake: exatamente um GET /health, sem token.
    let seen = hub.seen();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].method, "GET");
    assert_eq!(seen[0].path, "/health");
    assert_eq!(seen[0].token, None);
}

#[tokio::test]
async fn pipelines_list_get_and_404() {
    let hub = spawn_fake_hub();
    let tmp = empty_skills();
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    let resp = handle_request(&call_req(1, "pipelines.list", json!({})), &cfg, &http)
        .await
        .expect("resposta");
    assert_eq!(tool_text(&resp)[0]["slug"], json!("demo"));

    let resp = handle_request(
        &call_req(2, "pipelines.get", json!({"slug": "demo"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(tool_text(&resp)["slug"], json!("demo"));
    assert_eq!(tool_text(&resp)["enabled"], json!(true));

    // 404 do hub: isError not_found com hub_status, e NENHUM slug de sucesso.
    let resp = handle_request(
        &call_req(3, "pipelines.get", json!({"slug": "missing"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    let err = assert_tool_error(&resp, "not_found");
    assert_eq!(err["hub_status"], json!(404));
    assert!(
        !tool_text(&resp).to_string().contains("demo"),
        "404 nao pode conter payload de sucesso: {resp}"
    );

    // Slug com caractere especial: percent-encoded na URL (fake devolve 404).
    let resp = handle_request(
        &call_req(4, "pipelines.get", json!({"slug": "demo slug"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    let err = assert_tool_error(&resp, "not_found");
    assert_eq!(err["hub_status"], json!(404));

    let paths: Vec<String> = hub.seen().iter().map(|r| r.path.clone()).collect();
    assert_eq!(
        paths,
        vec![
            "/pipelines",
            "/pipelines/demo",
            "/pipelines/missing",
            "/pipelines/demo%20slug"
        ],
        "{paths:?}"
    );
    assert!(hub.seen().iter().all(|r| r.method == "GET"), "so GETs");
}

#[tokio::test]
async fn pipelines_get_missing_arg_never_calls_hub() {
    let hub = spawn_fake_hub();
    let tmp = empty_skills();
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    let before = hub.count();
    let resp = handle_request(&call_req(1, "pipelines.get", json!({})), &cfg, &http)
        .await
        .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    let resp = handle_request(
        &call_req(2, "pipelines.get", json!({"slug": 42})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    // DEPOIS: zero requisições novas (asserção negativa).
    assert_eq!(hub.count(), before, "arg invalido nao chama o hub");
}

#[tokio::test]
async fn traces_list_requires_exactly_one_anchor() {
    let hub = spawn_fake_hub();
    let tmp = empty_skills();
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    // Positivo: uma âncora -> GET /trace?tvdb=371310.
    let resp = handle_request(
        &call_req(1, "traces.list", json!({"tvdb": "371310"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(tool_text(&resp)["tvdb"], json!("371310"));
    assert_eq!(hub.seen()[0].path, "/trace?tvdb=371310");

    // Negativos: zero, duas e vazia -> invalid_arguments sem nova requisição.
    let before = hub.count();
    for (id, args) in [
        (2u64, json!({})),
        (3, json!({"tvdb": "1", "tmdb": "2"})),
        (4, json!({"path": ""})),
        (5, json!({"torrent": 7})),
    ] {
        let resp = handle_request(&call_req(id, "traces.list", args), &cfg, &http)
            .await
            .expect("resposta");
        assert_tool_error(&resp, "invalid_arguments");
    }
    assert_eq!(hub.count(), before, "ancora invalida nao chama o hub");
}

#[tokio::test]
async fn traces_get_validates_id_and_limit_before_hub() {
    let hub = spawn_fake_hub();
    let tmp = empty_skills();
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();
    let valid = "0123456789abcdef0123456789abcdef";

    let resp = handle_request(
        &call_req(1, "traces.get", json!({"trace_id": valid, "limit": 2})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(tool_text(&resp)["trace_id"], json!(valid));
    assert_eq!(hub.seen()[0].path, format!("/trace/{valid}/spans?limit=2"));

    let before = hub.count();
    for (id, args) in [
        (2u64, json!({"trace_id": "XYZ"})),
        (3, json!({"trace_id": "0123456789ABCDEF0123456789ABCDEF"})),
        (4, json!({"trace_id": valid, "limit": 0})),
        (5, json!({"trace_id": valid, "limit": "2"})),
        (6, json!({})),
    ] {
        let resp = handle_request(&call_req(id, "traces.get", args), &cfg, &http)
            .await
            .expect("resposta");
        assert_tool_error(&resp, "invalid_arguments");
    }
    assert_eq!(hub.count(), before, "id/limit invalido nao chama o hub");
}

#[tokio::test]
async fn flame_get_forwards_params_and_token_header() {
    let hub = spawn_fake_hub();
    let tmp = empty_skills();
    let cfg = McpConfig::new(
        hub.url.clone(),
        Some("tok-test".to_string()),
        tmp.path().to_path_buf(),
    );
    let http = reqwest::Client::new();

    let resp = handle_request(&call_req(1, "flame.get", json!({})), &cfg, &http)
        .await
        .expect("resposta");
    assert_eq!(tool_text(&resp)["name"], json!("all"));
    let seen = hub.seen();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].path.starts_with("/trace/flame"), "{seen:?}");
    // DURANTE: token so no header, nunca na URL.
    assert_eq!(seen[0].token.as_deref(), Some("tok-test"));
    assert!(!seen[0].path.contains("tok-test"), "token fora da URL");

    let resp = handle_request(
        &call_req(2, "flame.get", json!({"window": "1h", "limit": 5})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(tool_text(&resp)["name"], json!("all"));
    let seen = hub.seen();
    assert_eq!(seen[1].path, "/trace/flame?window=1h&limit=5", "{seen:?}");

    let before = hub.count();
    let resp = handle_request(&call_req(3, "flame.get", json!({"limit": 0})), &cfg, &http)
        .await
        .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    assert_eq!(hub.count(), before);

    // window de tipo errado: validacao local, zero requisicoes.
    let resp = handle_request(&call_req(4, "flame.get", json!({"window": 7})), &cfg, &http)
        .await
        .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    assert_eq!(hub.count(), before);

    // window invalida repassada: o hub responde 400 e ele vira hub_bad_request.
    let resp = handle_request(
        &call_req(5, "flame.get", json!({"window": "bogus"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    let err = assert_tool_error(&resp, "hub_bad_request");
    assert_eq!(err["hub_status"], json!(400));
    assert_eq!(hub.count(), before + 1);
    assert_eq!(hub.seen()[before].path, "/trace/flame?window=bogus");
}

#[tokio::test]
async fn skills_fallback_list_get_and_traversal_guard() {
    let hub = spawn_fake_hub();
    let base = tempfile::tempdir().expect("base tmp");
    let skills = base.path().join("skills");
    std::fs::create_dir_all(skills.join("alpha")).expect("mkdir alpha");
    std::fs::create_dir_all(skills.join("beta")).expect("mkdir beta");
    std::fs::create_dir_all(skills.join("gamma-no-skill")).expect("mkdir gamma");
    std::fs::write(skills.join("alpha/SKILL.md"), "# Alpha\n").expect("skill alpha");
    std::fs::write(skills.join("beta/SKILL.md"), "# Beta\nconteudo-beta").expect("skill beta");
    // Segredo FORA do diretório de skills: traversal jamais pode lê-lo.
    std::fs::write(base.path().join("segredo.txt"), "TOPSECRET-MARKER").expect("segredo");

    let cfg = hub.config(skills.clone());
    let http = reqwest::Client::new();

    let resp = handle_request(&call_req(1, "skills.list", json!({})), &cfg, &http)
        .await
        .expect("resposta");
    let body = tool_text(&resp);
    assert_eq!(body["source"], json!("filesystem_fallback"));
    // Lista composta da integracao (spec/nerv-mcp-integration.md): os nomes
    // do diretorio mais a skill embutida, sem duplicar, com proveniencia
    // nomeada no campo aditivo `embedded_skills`.
    assert_eq!(
        body["skills"],
        json!([
            "alpha",
            "beta",
            "hub-pipeline-deploy",
            "nervature-hub-context"
        ]),
        "{body}"
    );
    assert_eq!(
        body["embedded_skills"],
        json!(["nervature-hub-context", "hub-pipeline-deploy"]),
        "{body}"
    );

    let resp = handle_request(
        &call_req(2, "skills.get", json!({"name": "beta"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    let body = tool_text(&resp);
    assert_eq!(body["name"], json!("beta"));
    assert_eq!(body["source"], json!("filesystem_fallback"));
    assert!(
        body["content"]
            .as_str()
            .is_some_and(|c| c.contains("conteudo-beta")),
        "{body}"
    );

    // Traversal: erro explícito e o marcador fora do diretório NÃO vaza.
    for (id, name) in [
        (3u64, "../segredo"),
        (4, ".."),
        (5, "alpha/../../segredo"),
        (6, "/etc/passwd"),
        (7, "..\\segredo"),
        (8, ""),
        (9, "alpha/beta"),
    ] {
        let resp = handle_request(
            &call_req(id, "skills.get", json!({"name": name})),
            &cfg,
            &http,
        )
        .await
        .expect("resposta");
        assert_tool_error(&resp, "invalid_arguments");
        assert!(
            !resp.to_string().contains("TOPSECRET-MARKER"),
            "traversal vazou segredo: {resp}"
        );
    }

    // Inexistente: erro explícito, sem conteúdo inventado.
    let resp = handle_request(
        &call_req(10, "skills.get", json!({"name": "missing"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "skill_not_found");

    // Skills é 100% filesystem: zero requisições ao hub em todo o teste.
    assert_eq!(hub.count(), 0, "skills nao toca a rede: {:?}", hub.seen());
}

#[tokio::test]
async fn skills_list_without_skills_dir_returns_embedded_only() {
    // Dentro do container do hub o diretorio de fallback nao existe: a lista
    // segue servindo a skill embutida em vez de derrubar com erro.
    let hub = spawn_fake_hub();
    let base = tempfile::tempdir().expect("base tmp");
    let missing = base.path().join("nao-existe");
    let cfg = hub.config(missing);
    let http = reqwest::Client::new();

    let resp = handle_request(&call_req(1, "skills.list", json!({})), &cfg, &http)
        .await
        .expect("resposta");
    let body = tool_text(&resp);
    assert_eq!(
        body["skills"],
        json!(["hub-pipeline-deploy", "nervature-hub-context"]),
        "{body}"
    );
    assert_eq!(
        body["embedded_skills"],
        json!(["nervature-hub-context", "hub-pipeline-deploy"]),
        "{body}"
    );
}

#[tokio::test]
async fn hub_down_is_explicit_error_not_panic() {
    // Porta efêmera já liberada: conexão recusada determinística.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let dead_url = format!("http://{}", listener.local_addr().expect("addr"));
    drop(listener);
    let tmp = empty_skills();
    let cfg = McpConfig::new(dead_url, None, tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    let resp = handle_request(&call_req(1, "health.get", json!({})), &cfg, &http)
        .await
        .expect("erro vira resposta, nao panic");
    assert_tool_error(&resp, "hub_unavailable");
    assert!(
        !resp.to_string().contains("\"ok\":true"),
        "hub fora nao pode fingir sucesso: {resp}"
    );
}

#[tokio::test]
async fn unknown_tool_never_calls_hub() {
    let hub = spawn_fake_hub();
    let tmp = empty_skills();
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    let resp = handle_request(
        &call_req(1, "pipelines.delete", json!({"slug": "demo"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "unknown_tool");
    assert_eq!(hub.count(), 0, "tool desconhecida nao chama o hub");
}

#[tokio::test]
async fn config_from_env_reads_hub_url_token_and_skills_dir() {
    let tmp = empty_skills();
    std::env::set_var("NERV_MCP_HUB_URL", "http://127.0.0.1:9/");
    std::env::set_var("NERV_MCP_HUB_TOKEN", "env-tok");
    std::env::set_var("NERV_MCP_SKILLS_DIR", tmp.path());
    let cfg = McpConfig::from_env();
    std::env::remove_var("NERV_MCP_HUB_URL");
    std::env::remove_var("NERV_MCP_HUB_TOKEN");
    std::env::remove_var("NERV_MCP_SKILLS_DIR");
    assert_eq!(cfg.hub_url, "http://127.0.0.1:9");
    assert_eq!(cfg.hub_token.as_deref(), Some("env-tok"));
    assert_eq!(cfg.skills_dir, tmp.path().to_path_buf());
}

/// E2E do binário: linhas JSON-RPC no stdin, somente JSON no stdout,
/// notificação sem resposta, logs (se houver) confinados ao stderr.
#[test]
fn stdio_binary_newline_protocol() {
    let hub = spawn_fake_hub();
    let tmp = empty_skills();
    let bin = env!("CARGO_BIN_EXE_nerv_mcp");
    let mut child = Command::new(bin)
        .env("NERV_MCP_HUB_URL", &hub.url)
        .env("NERV_MCP_SKILLS_DIR", tmp.path())
        .env_remove("NERV_MCP_HUB_TOKEN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn nerv_mcp");
    let input = concat!(
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2024-11-05\"}}\n",
        "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"health.get\",\"arguments\":{}}}\n"
    );
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(input.as_bytes())
        .expect("write stdin");
    let out = child.wait_with_output().expect("wait");
    assert!(out.status.success(), "exit {:?}", out.status);

    let stdout = String::from_utf8_lossy(&out.stdout);
    let lines: Vec<&str> = stdout.lines().filter(|l| !l.trim().is_empty()).collect();
    // 3 respostas: initialize, ping, tools/call; nenhuma p/ notification.
    assert_eq!(
        lines.len(),
        3,
        "stdout={stdout} stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Vec<Value> = lines
        .iter()
        .map(|l| {
            serde_json::from_str(l).unwrap_or_else(|e| panic!("linha stdout nao e JSON ({e}): {l}"))
        })
        .collect();
    assert_eq!(parsed[0]["id"], json!(1));
    assert_eq!(parsed[0]["result"]["serverInfo"]["name"], json!("nerv-mcp"));
    assert_eq!(parsed[1]["id"], json!(2));
    assert_eq!(parsed[2]["id"], json!(3));
    let health = Cursor::new(
        parsed[2]["result"]["content"][0]["text"]
            .as_str()
            .expect("text"),
    );
    let health: Value = serde_json::from_reader(health).expect("health json");
    assert_eq!(health["ok"], json!(true));

    let seen = hub.seen();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].path, "/health");
}
