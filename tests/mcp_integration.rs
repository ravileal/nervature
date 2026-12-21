//! Integracao nerv-mcp (spec/nerv-mcp-integration.md): wiring do P2 gated
//! no binario P1 + skill embutida da F2 servida pelas tools existentes.
//!
//! Cada teste segue ANTES (contador do hub falso) -> DURANTE (gate/lista/
//! skill decididos) -> DEPOIS (payload presente E ausencia explicita do que
//! nao pode existir: zero HTTP nos caminhos de recusa, nenhuma tool gated
//! sem env, nenhuma duplicacao na lista composta).
//!
//! A env `NERV_MCP_ENABLE_WRITE_ACTIONS` e global do processo: todo teste
//! que a toca segura `ENV_LOCK` e a restaura no Drop do guard.

use nervature::mcp_hub::{handle_request, McpConfig};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

const WRITE_ENV: &str = "NERV_MCP_ENABLE_WRITE_ACTIONS";

#[derive(Debug, Clone, PartialEq, Eq)]
struct Recorded {
    method: String,
    path: String,
}

struct FakeHub {
    url: String,
    requests: Arc<Mutex<Vec<Recorded>>>,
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
                            if k.trim().eq_ignore_ascii_case("content-length") {
                                content_length = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                }
            }
            if content_length > 0 {
                let mut body = vec![0u8; content_length];
                let _ = reader.read_exact(&mut body);
            }
            recorded.lock().expect("lock").push(Recorded {
                method: method.clone(),
                path: path.clone(),
            });
            let (status, reason, body) = match (method.as_str(), path.as_str()) {
                ("POST", "/pipelines/demo/run") => {
                    (200, "OK", r#"{"ok":true,"run_id":7}"#.to_string())
                }
                ("POST", "/activities/sync-media/pause") => {
                    (200, "OK", r#"{"status":"paused"}"#.to_string())
                }
                ("PUT", "/mesh/release") => (
                    200,
                    "OK",
                    r#"{"version":"1.2.3","status":"published"}"#.to_string(),
                ),
                ("POST", "/ingest") => (202, "Accepted", r#"{"accepted":1}"#.to_string()),
                _ => (404, "Not Found", r#"{"error":"no_route"}"#.to_string()),
            };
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

static ENV_LOCK: Mutex<()> = Mutex::new(());

/// Serializa o acesso a env do gate e restaura o valor anterior no Drop.
struct EnvGuard {
    _lock: MutexGuard<'static, ()>,
    previous: Option<String>,
}

impl EnvGuard {
    fn set(value: Option<&str>) -> Self {
        // Recupera de poison: um teste que falhou segurando o guard nao pode
        // derrubar os demais em cascata (o RED inicial mediu esse efeito).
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
async fn gated_call_refused_without_env_sends_zero_http() {
    let hub = spawn_fake_hub();
    let tmp = tempfile::tempdir().expect("skills tmp");
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();
    let _guard = EnvGuard::set(None);

    // ANTES: nenhuma requisicao.
    assert_eq!(hub.count(), 0);
    // DURANTE: env desligada recusa mesmo com confirm=true.
    let resp = handle_request(
        &call_req(
            1,
            "pipeline.trigger",
            json!({"slug": "demo", "confirm": true}),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    let body = assert_tool_error(&resp, "write_actions_disabled");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|m| m.contains(WRITE_ENV)),
        "mensagem nomeia a env: {body}"
    );
    // DEPOIS: zero HTTP — a recusa nao tocou o hub.
    assert_eq!(hub.count(), 0, "recusa sem env nao envia: {:?}", hub.seen());
}

#[tokio::test]
async fn gated_matrix_confirm_dry_run_execute_and_validation() {
    let hub = spawn_fake_hub();
    let tmp = tempfile::tempdir().expect("skills tmp");
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();
    let _guard = EnvGuard::set(Some("1"));

    assert_eq!(hub.count(), 0);

    // Sem confirm: recusa explicita, zero envios.
    let resp = handle_request(
        &call_req(1, "pipeline.trigger", json!({"slug": "demo"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "confirm_required");
    assert_eq!(hub.count(), 0, "sem confirm nao envia: {:?}", hub.seen());

    // dry_run com env+confirm: plano devolvido, zero envios.
    let resp = handle_request(
        &call_req(
            2,
            "pipeline.trigger",
            json!({"slug": "demo", "confirm": true, "dry_run": true}),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
    let plan = tool_text(&resp);
    assert_eq!(plan["dry_run"], json!(true), "{plan}");
    assert_eq!(plan["action"], json!("pipeline.trigger"), "{plan}");
    assert_eq!(plan["method"], json!("POST"), "{plan}");
    assert_eq!(plan["path"], json!("/pipelines/demo/run"), "{plan}");
    assert_eq!(hub.count(), 0, "dry_run nao envia: {:?}", hub.seen());

    // Validacao do P2 (slug invalido) antes da rede, mesmo com tudo ligado.
    let resp = handle_request(
        &call_req(
            3,
            "pipeline.trigger",
            json!({"slug": "BAD SLUG", "confirm": true}),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_argument");
    assert_eq!(hub.count(), 0, "slug invalido nao envia: {:?}", hub.seen());

    // run_id ausente: erro de extracao do binario, zero envios.
    let resp = handle_request(
        &call_req(4, "pipeline.approve", json!({"confirm": true})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    assert_eq!(hub.count(), 0, "run_id ausente nao envia: {:?}", hub.seen());

    // executor.run sem event: o plan() do P2 rejeita (dono unico), zero envios.
    let resp = handle_request(
        &call_req(
            5,
            "executor.run",
            json!({"command": "hostname", "confirm": true, "dry_run": true}),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_argument");
    assert_eq!(hub.count(), 0, "event ausente nao envia: {:?}", hub.seen());

    // env+confirm validos: exatamente 1 POST, body do hub como payload.
    let resp = handle_request(
        &call_req(
            6,
            "pipeline.trigger",
            json!({"slug": "demo", "confirm": true}),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
    let body = tool_text(&resp);
    assert_eq!(body, json!({"ok": true, "run_id": 7}), "{body}");
    assert_eq!(
        hub.seen(),
        vec![Recorded {
            method: "POST".to_string(),
            path: "/pipelines/demo/run".to_string(),
        }],
        "exatamente um POST no path do plano"
    );
}

#[tokio::test]
async fn tools_list_gated_only_when_env_enabled() {
    let hub = spawn_fake_hub();
    let tmp = tempfile::tempdir().expect("skills tmp");
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    // Read-only = 8 do P1 + 19 do lote leitura (spec/nerv-mcp-read-tools.md)
    // + 3 da fila CI/CD (spec/50).
    let read_only: BTreeSet<String> = [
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
    let gated: BTreeSet<String> = [
        "pipeline.trigger",
        "pipeline.deploy",
        "pipeline.approve",
        "pipeline.reject",
        "config.apply",
        "config.plan",
        "config.rollback",
        "config.sync_github",
        "executor.run",
        "docker.nginx_apply",
        // Lote escrita (spec/nerv-mcp-write-tools.md): +16 gated = 26 no total.
        "activities.run",
        "activities.pause",
        "activities.resume",
        "deliveries.retry",
        "deliveries.retry_failed",
        "events.publish",
        "mesh.sync",
        "mesh.group_promote",
        "mesh.group.wake",
        "mesh.group.sleep",
        "mesh.group.heartbeat",
        "mesh.namespaces_propose",
        "mesh.namespaces_resolve",
        "mesh.release",
        "group.events.publish",
        "group.pipeline.trigger",
        // Fila CI/CD (spec/50): +3 gated = 29 no total.
        "pipeline.cancel",
        "pipeline_events.subscribe",
        "pipeline_events.unsubscribe",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();

    async fn list_names(cfg: &McpConfig, http: &reqwest::Client) -> (BTreeSet<String>, Vec<Value>) {
        let resp = handle_request(
            &json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
            cfg,
            http,
        )
        .await
        .expect("tools/list responde");
        let tools = resp["result"]["tools"]
            .as_array()
            .expect("tools array")
            .clone();
        let names = tools
            .iter()
            .map(|t| t["name"].as_str().expect("name").to_string())
            .collect();
        (names, tools)
    }

    // ANTES (sem env): exatamente as 30 read-only (8 P1 + 19 lote leitura + 3
    // fila CI/CD); nenhuma gated exposta.
    let _guard_off = EnvGuard::set(None);
    let (names, _tools) = list_names(&cfg, &http).await;
    assert_eq!(names, read_only, "sem env so as read-only: {names:?}");
    assert!(names.is_disjoint(&gated), "gated vazou sem env: {names:?}");
    drop(_guard_off);

    // DURANTE/DEPOIS (env=1): 59 tools, gated com descricao de env+confirm.
    let _guard_on = EnvGuard::set(Some("1"));
    let (names, tools) = list_names(&cfg, &http).await;
    let mut expected = read_only.clone();
    expected.extend(gated.iter().cloned());
    // Integrado (lote leitura + lote escrita + fila): 30 leitura + 29 gated = 59.
    assert_eq!(
        names, expected,
        "com env 59 tools (30 leitura + 29 gated): {names:?}"
    );
    for t in &tools {
        let name = t["name"].as_str().expect("name");
        if gated.contains(name) {
            let desc = t["description"].as_str().expect("description");
            assert!(
                desc.contains("NERV_MCP_ENABLE_WRITE_ACTIONS=1") && desc.contains("confirm=true"),
                "descricao gated de {name} cita env+confirm: {desc}"
            );
        }
    }
    assert_eq!(hub.count(), 0, "tools/list nao toca o hub");
}

#[tokio::test]
async fn embedded_skill_served_and_listed_with_empty_skills_dir() {
    let hub = spawn_fake_hub();
    let tmp = tempfile::tempdir().expect("skills tmp");
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    // ANTES: diretorio vazio, zero HTTP.
    assert_eq!(hub.count(), 0);

    // skills.get da embutida: source=mcp_embedded com ancoras factuais.
    let resp = handle_request(
        &call_req(1, "skills.get", json!({"name": "nervature-hub-context"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
    let body = tool_text(&resp);
    assert_eq!(body["name"], json!("nervature-hub-context"), "{body}");
    assert_eq!(body["source"], json!("mcp_embedded"), "{body}");
    let content = body["content"].as_str().expect("content");
    // Ancora do canal na forma atual da skill remodelada: os subcomandos
    // aparecem como `nrv chat announce|send|wait`, nao um por linha.
    for anchor in [
        "manager-",
        "executor-",
        "operator-",
        "watcher-",
        "nrv chat announce|send|wait",
        "--since",
        "--token \"$TOK\"",
        "status.md",
    ] {
        assert!(content.contains(anchor), "conteudo sem ancora {anchor:?}");
    }

    // skills.list composta: embutido presente mesmo com diretorio vazio.
    let resp = handle_request(&call_req(2, "skills.list", json!({})), &cfg, &http)
        .await
        .expect("resposta");
    let body = tool_text(&resp);
    assert_eq!(body["source"], json!("filesystem_fallback"), "{body}");
    // `skills` sai ordenada (composicao ordena depois de juntar o
    // embutido); `embedded_skills` segue a ordem do catalogo embutido:
    // hub-context primeiro, pipeline-deploy depois.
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

    // skills.get da segunda embutida, com o diretorio ainda vazio.
    let resp = handle_request(
        &call_req(3, "skills.get", json!({"name": "hub-pipeline-deploy"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
    let body = tool_text(&resp);
    assert_eq!(body["name"], json!("hub-pipeline-deploy"), "{body}");
    assert_eq!(body["source"], json!("mcp_embedded"), "{body}");
    let content = body["content"].as_str().expect("content");
    for anchor in [
        "hub-pipeline-deploy",
        "nrv pipeline run",
        "pipeline.trigger",
        "pipeline.deploy",
        "x-mesh-token",
        "deploy: unchanged",
        "PIPELINE_PUBLISH=1",
        "hub-executor:trace-95538a3",
    ] {
        assert!(content.contains(anchor), "conteudo sem ancora {anchor:?}");
    }

    // DEPOIS: skills continuam 100% fora da rede.
    assert_eq!(hub.count(), 0, "skills nao toca o hub: {:?}", hub.seen());
}

#[tokio::test]
async fn embedded_skill_precedence_dedup_and_traversal_still_guarded() {
    let hub = spawn_fake_hub();
    let base = tempfile::tempdir().expect("base tmp");
    let skills = base.path().join("skills");
    std::fs::create_dir_all(skills.join("nervature-hub-context")).expect("mkdir embutida fs");
    std::fs::create_dir_all(skills.join("alpha")).expect("mkdir alpha");
    std::fs::write(
        skills.join("nervature-hub-context/SKILL.md"),
        "FS-VERSION-MARKER",
    )
    .expect("skill fs");
    std::fs::write(skills.join("alpha/SKILL.md"), "# Alpha").expect("skill alpha");
    std::fs::write(base.path().join("segredo.txt"), "TOPSECRET-MARKER").expect("segredo");

    let cfg = hub.config(skills.clone());
    let http = reqwest::Client::new();

    // Precedencia: a embutida vence a versao do diretorio no skills.get.
    let resp = handle_request(
        &call_req(1, "skills.get", json!({"name": "nervature-hub-context"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    let body = tool_text(&resp);
    assert_eq!(body["source"], json!("mcp_embedded"), "{body}");
    assert!(
        !body["content"]
            .as_str()
            .expect("content")
            .contains("FS-VERSION-MARKER"),
        "embutido nao pode servir a versao do filesystem: {body}"
    );

    // Lista composta sem duplicar, ordenada.
    let resp = handle_request(&call_req(2, "skills.list", json!({})), &cfg, &http)
        .await
        .expect("resposta");
    let body = tool_text(&resp);
    assert_eq!(
        body["skills"],
        json!(["alpha", "hub-pipeline-deploy", "nervature-hub-context"]),
        "sem duplicacao: {body}"
    );

    // Traversal e desconhecido seguem o caminho atual do P1.
    let resp = handle_request(
        &call_req(3, "skills.get", json!({"name": "../segredo"})),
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
    let resp = handle_request(
        &call_req(4, "skills.get", json!({"name": "missing"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "skill_not_found");

    assert_eq!(hub.count(), 0, "skills nao toca o hub: {:?}", hub.seen());
}

// ---------------------------------------------------------------------------
// Lote escrita gated (spec/nerv-mcp-write-tools.md): matriz no binario para
// as familias novas — gate off/sem confirm = zero HTTP, env+confirm = 1 envio.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn new_gated_families_matrix_and_put_release() {
    let hub = spawn_fake_hub();
    let tmp = tempfile::tempdir().expect("skills tmp");
    let cfg = hub.config(tmp.path().to_path_buf());
    let http = reqwest::Client::new();

    // Gate off: activities.pause com confirm recusa sem tocar o hub.
    {
        let _guard = EnvGuard::set(None);
        assert_eq!(hub.count(), 0);
        let resp = handle_request(
            &call_req(
                1,
                "activities.pause",
                json!({"activity": "sync-media", "confirm": true}),
            ),
            &cfg,
            &http,
        )
        .await
        .expect("resposta");
        assert_tool_error(&resp, "write_actions_disabled");
        assert_eq!(hub.count(), 0, "gate off nao envia: {:?}", hub.seen());
    }

    let _guard = EnvGuard::set(Some("1"));

    // Sem confirm: confirm_required, zero HTTP.
    let resp = handle_request(
        &call_req(2, "activities.pause", json!({"activity": "sync-media"})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "confirm_required");
    assert_eq!(hub.count(), 0, "sem confirm nao envia: {:?}", hub.seen());

    // env+confirm: exatamente 1 POST no path do plano.
    let resp = handle_request(
        &call_req(
            3,
            "activities.pause",
            json!({"activity": "sync-media", "confirm": true}),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(tab_is_error_false(&resp), true, "{resp}");
    assert_eq!(tool_text(&resp), json!({"status": "paused"}));
    assert_eq!(
        hub.seen(),
        vec![Recorded {
            method: "POST".to_string(),
            path: "/activities/sync-media/pause".to_string(),
        }]
    );

    // events.publish dry_run: plano /ingest, zero HTTP novo.
    let resp = handle_request(
        &call_req(
            4,
            "events.publish",
            json!({"payload": {"id": 1}, "confirm": true, "dry_run": true}),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    let plan = tool_text(&resp);
    assert_eq!(plan["action"], json!("events.publish"), "{plan}");
    assert_eq!(plan["path"], json!("/ingest"), "{plan}");
    assert_eq!(hub.count(), 1, "dry_run nao envia: {:?}", hub.seen());

    // mesh.group.wake sem epoch: erro de extracao do binario, zero HTTP novo.
    let resp = handle_request(
        &call_req(5, "mesh.group.wake", json!({"confirm": true})),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_tool_error(&resp, "invalid_arguments");
    assert_eq!(hub.count(), 1, "epoch ausente nao envia: {:?}", hub.seen());

    // mesh.release: transporte real honra o PUT do plano, exatamente 1 envio.
    let resp = handle_request(
        &call_req(
            6,
            "mesh.release",
            json!({"version": "1.2.3", "confirm": true}),
        ),
        &cfg,
        &http,
    )
    .await
    .expect("resposta");
    assert_eq!(tab_is_error_false(&resp), true, "{resp}");
    assert_eq!(
        tool_text(&resp),
        json!({"version": "1.2.3", "status": "published"})
    );
    let seen = hub.seen();
    assert_eq!(seen.len(), 2, "release soma exatamente 1 envio: {seen:?}");
    assert_eq!(
        seen[1],
        Recorded {
            method: "PUT".to_string(),
            path: "/mesh/release".to_string(),
        }
    );
}

fn tab_is_error_false(resp: &Value) -> bool {
    resp["result"]["isError"] == json!(false)
}
