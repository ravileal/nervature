//! Plan tests for the read-tools module (`src/mcp_read.rs`), by family.
//!
//! `plan_get` is pure: a positive assertion pins the exact GET path (and
//! response kind) built from the arguments; a negative assertion pins an
//! explicit error with no path produced. Execution through the binary
//! (`call_tool` -> `hub_get`) is covered in `mcp_integration`-style wiring
//! tests appended with the later families.

use nervature::mcp_read::{plan_get, tool_definitions, ReadError, ResponseKind};
use serde_json::{json, Value};

fn names() -> Vec<String> {
    tool_definitions()
        .iter()
        .filter_map(|d| d.get("name").and_then(Value::as_str).map(str::to_string))
        .collect()
}

#[test]
fn activities_list_builds_path_and_query() {
    let bare = plan_get("activities.list", &json!({})).expect("bare list plans");
    assert_eq!(bare.tool, "activities.list");
    assert_eq!(bare.path, "/activities");
    assert_eq!(bare.response, ResponseKind::Json);

    let full = plan_get(
        "activities.list",
        &json!({"q": "nightly", "status": "active", "tag": "media", "limit": 5, "offset": 10}),
    )
    .expect("full list plans");
    assert_eq!(
        full.path,
        "/activities?q=nightly&status=active&tag=media&limit=5&offset=10"
    );

    // query values are percent-encoded, never spliced raw into the path
    let encoded = plan_get("activities.list", &json!({"q": "a b&c=d"})).expect("encoded plans");
    assert_eq!(encoded.path, "/activities?q=a%20b%26c%3Dd");
}

#[test]
fn activities_runs_builds_segment_path() {
    let by_slug = plan_get("activities.runs", &json!({"id_or_slug": "nightly-news"})).unwrap();
    assert_eq!(by_slug.path, "/activities/nightly-news/runs");
    let paged = plan_get(
        "activities.runs",
        &json!({"id_or_slug": "42", "limit": 3, "offset": 1}),
    )
    .unwrap();
    assert_eq!(paged.path, "/activities/42/runs?limit=3&offset=1");
    // a segment with separators/spaces is encoded into one path segment
    let tricky = plan_get("activities.runs", &json!({"id_or_slug": "a b/c"})).unwrap();
    assert_eq!(tricky.path, "/activities/a%20b%2Fc/runs");
}

#[test]
fn deliveries_and_topics_and_flow_build_paths() {
    let bare = plan_get("deliveries.list", &json!({})).unwrap();
    assert_eq!(bare.path, "/deliveries");
    let filtered = plan_get(
        "deliveries.list",
        &json!({"status": "failed", "topic": "media.new", "limite": 25}),
    )
    .unwrap();
    assert_eq!(
        filtered.path,
        "/deliveries?status=failed&topic=media.new&limite=25"
    );

    let topics = plan_get("topics.list", &json!({})).unwrap();
    assert_eq!(topics.path, "/topics");
    assert_eq!(topics.response, ResponseKind::Json);

    let flow = plan_get("flow.get", &json!({"per_topic": 5, "topic": "media.new"})).unwrap();
    assert_eq!(flow.path, "/flow?per_topic=5&topic=media.new");
    let flow_bare = plan_get("flow.get", &json!({})).unwrap();
    assert_eq!(flow_bare.path, "/flow");
}

#[test]
fn invalid_arguments_are_rejected_without_a_path() {
    let cases: Vec<(&str, Value)> = vec![
        // activities.list: status outside the hub enum, limit/offset out of range, wrong types
        ("activities.list", json!({"status": "running"})),
        ("activities.list", json!({"limit": 0})),
        ("activities.list", json!({"limit": -1})),
        ("activities.list", json!({"limit": "10"})),
        ("activities.list", json!({"offset": -1})),
        ("activities.list", json!({"q": 7})),
        ("activities.list", json!({"q": "  "})),
        // activities.runs: required segment missing/empty/wrong type
        ("activities.runs", json!({})),
        ("activities.runs", json!({"id_or_slug": ""})),
        ("activities.runs", json!({"id_or_slug": "   "})),
        ("activities.runs", json!({"id_or_slug": 42})),
        // deliveries.list / flow.get: ranges and types
        ("deliveries.list", json!({"limite": 0})),
        ("deliveries.list", json!({"topic": true})),
        ("flow.get", json!({"per_topic": 0})),
        ("flow.get", json!({"per_topic": "3"})),
    ];
    for (tool, args) in cases {
        match plan_get(tool, &args) {
            Err(ReadError::InvalidArguments(_)) => {}
            other => panic!("{tool} {args} must be InvalidArguments, got {other:?}"),
        }
        assert_eq!(
            plan_get(tool, &args).unwrap_err().code(),
            "invalid_arguments",
            "{tool} {args}"
        );
    }
}

#[test]
fn unknown_tool_is_distinct_from_invalid_arguments() {
    let err = plan_get("activities.nope", &json!({})).unwrap_err();
    assert!(matches!(err, ReadError::UnknownTool(_)), "got {err:?}");
    assert_eq!(err.code(), "unknown_tool");
    // near-miss names are not normalized into a hit
    assert!(plan_get("Activities.list", &json!({})).is_err());
    assert!(plan_get("activities.list ", &json!({})).is_err());
}

#[test]
fn definitions_cover_family_one_with_schemas() {
    let defs = tool_definitions();
    for expected in [
        "activities.list",
        "activities.runs",
        "deliveries.list",
        "topics.list",
        "flow.get",
    ] {
        assert!(
            names().contains(&expected.to_string()),
            "missing {expected}"
        );
        let def = defs
            .iter()
            .find(|d| d.get("name").and_then(Value::as_str) == Some(expected))
            .expect("definition present");
        // positive: description + object schema; negative: no gated fields leaked in
        assert!(
            !def["description"].as_str().unwrap_or("").trim().is_empty(),
            "{expected} needs a description"
        );
        assert_eq!(def["inputSchema"]["type"], json!("object"), "{expected}");
        let props = def["inputSchema"]["properties"].as_object().expect("props");
        assert!(!props.contains_key("confirm"), "{expected} is read-only");
        assert!(!props.contains_key("dry_run"), "{expected} is read-only");
    }
    // names are unique in the catalog
    let mut sorted = names();
    let total = sorted.len();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), total, "duplicate tool definitions");
}

#[test]
fn mesh_family_builds_paths() {
    for (tool, path) in [
        ("mesh.peers", "/mesh/peers"),
        ("mesh.status", "/mesh/status"),
        ("mesh.identity", "/mesh/identity"),
        ("mesh.group", "/mesh/group"),
        ("mesh.subscriptions", "/mesh/subscriptions"),
    ] {
        let planned = plan_get(tool, &json!({})).unwrap_or_else(|e| panic!("{tool}: {e}"));
        assert_eq!(planned.path, path, "{tool}");
        assert_eq!(planned.response, ResponseKind::Json, "{tool}");
        assert!(
            names().contains(&tool.to_string()),
            "definition missing {tool}"
        );
    }
    let head = plan_get("mesh.namespaces.head", &json!({"namespace": "media"})).unwrap();
    assert_eq!(head.path, "/mesh/namespaces/media/head");
    let encoded = plan_get("mesh.namespaces.head", &json!({"namespace": "a b"})).unwrap();
    assert_eq!(encoded.path, "/mesh/namespaces/a%20b/head");
}

#[test]
fn mesh_family_rejections() {
    // namespaces.head requires a non-empty namespace segment
    for args in [json!({}), json!({"namespace": ""}), json!({"namespace": 7})] {
        assert!(
            matches!(
                plan_get("mesh.namespaces.head", &args),
                Err(ReadError::InvalidArguments(_))
            ),
            "args {args} must be InvalidArguments"
        );
    }
    // mesh.peer is deliberately absent: the hub has no single-peer GET
    // (PATCH only) — pinning UnknownTool so adding it needs a conscious change.
    assert!(matches!(
        plan_get("mesh.peer", &json!({"node_id": "n1"})),
        Err(ReadError::UnknownTool(_))
    ));
}

// ---------------------------------------------------------------------------
// Family 3 plan tests + binary wiring (gate counts, execution representatives)
// ---------------------------------------------------------------------------

use nervature::mcp_hub::{handle_request, McpConfig};
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

#[test]
fn config_metrics_ephemeral_stream_build_paths() {
    assert_eq!(
        plan_get("config.status", &json!({})).unwrap().path,
        "/config/status"
    );
    assert_eq!(
        plan_get("config.sync_runs", &json!({})).unwrap().path,
        "/config/sync-runs"
    );
    assert_eq!(
        plan_get(
            "config.sync_runs",
            &json!({"limit": 10, "namespace": "media", "repo": "stacks"})
        )
        .unwrap()
        .path,
        "/config/sync-runs?limit=10&namespace=media&repo=stacks"
    );

    let metrics = plan_get("metrics.get", &json!({})).unwrap();
    assert_eq!(metrics.path, "/metrics");
    assert_eq!(metrics.response, ResponseKind::Json);

    let prom = plan_get("metrics.prometheus", &json!({})).unwrap();
    assert_eq!(prom.path, "/metrics/prometheus");
    assert_eq!(prom.response, ResponseKind::Text);

    assert_eq!(
        plan_get("ephemeral.list", &json!({})).unwrap().path,
        "/ephemeral/services"
    );

    // stream.stats is the snapshot endpoint, never the SSE stream itself
    let stats = plan_get("stream.stats", &json!({})).unwrap();
    assert_eq!(stats.path, "/stream/stats");
    assert_eq!(stats.response, ResponseKind::Json);
}

#[test]
fn proxied_and_mdns_build_paths() {
    assert_eq!(
        plan_get("proxied.list", &json!({})).unwrap().path,
        "/proxied"
    );
    assert_eq!(
        plan_get(
            "proxied.list",
            &json!({"source": "anime2", "destination": "hub", "limite": 5})
        )
        .unwrap()
        .path,
        "/proxied?source=anime2&destination=hub&limite=5"
    );
    assert_eq!(
        plan_get("mdns.address", &json!({"name": "hub"}))
            .unwrap()
            .path,
        "/mdns/address?name=hub"
    );
}

#[test]
fn family_three_rejections_and_documented_discards() {
    for (tool, args) in [
        ("config.sync_runs", json!({"limit": 0})),
        ("config.sync_runs", json!({"namespace": 3})),
        ("mdns.address", json!({})),
        ("mdns.address", json!({"name": " "})),
        ("proxied.list", json!({"limite": "5"})),
    ] {
        assert!(
            matches!(plan_get(tool, &args), Err(ReadError::InvalidArguments(_))),
            "{tool} {args} must be InvalidArguments"
        );
    }
    // Documented discards (spec): no GET route in the hub, or not a pure
    // snapshot — pinned UnknownTool so any future addition is conscious.
    for tool in [
        "events.get",
        "topics.subscribers",
        "status.get",
        "stream.get",
    ] {
        assert!(
            matches!(plan_get(tool, &json!({})), Err(ReadError::UnknownTool(_))),
            "{tool} must stay unplanned"
        );
    }
}

#[test]
fn catalog_now_has_twenty_two_read_tools() {
    let names = names();
    // 19 do lote leitura original + 3 da fila CI/CD (spec/50).
    assert_eq!(names.len(), 22, "definitions: {names:?}");
    for expected in [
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
    ] {
        assert!(names.contains(&expected.to_string()), "missing {expected}");
    }
}

// --- wiring: fake hub + env guard (pattern from tests/mcp_integration.rs) ---

const WRITE_ENV: &str = "NERV_MCP_ENABLE_WRITE_ACTIONS";

struct FakeHub {
    url: String,
    requests: Arc<Mutex<Vec<(String, String)>>>,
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
            loop {
                let mut line = String::new();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if line == "\r\n" || line.is_empty() {
                            break;
                        }
                    }
                }
            }
            recorded
                .lock()
                .expect("lock")
                .push((method.clone(), path.clone()));
            let (ctype, body) = if path == "/metrics/prometheus" {
                (
                    "text/plain; version=0.0.4; charset=utf-8",
                    "events_total 3\n".to_string(),
                )
            } else {
                ("application/json", r#"{"ok":true}"#.to_string())
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: {ctype}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });
    FakeHub { url, requests }
}

struct EnvGuard {
    _lock: MutexGuard<'static, ()>,
    previous: Option<String>,
}

static ENV_LOCK: Mutex<()> = Mutex::new(());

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

fn tool_text(resp: &Value) -> Value {
    let text = resp["result"]["content"][0]["text"]
        .as_str()
        .expect("tool reply text");
    serde_json::from_str(text).expect("tool reply is JSON text")
}

#[tokio::test]
async fn tools_list_gate_off_30_gate_on_59_with_new_reads() {
    let hub = spawn_fake_hub();
    let cfg = McpConfig::new(hub.url.clone(), None, std::env::temp_dir());
    let http = reqwest::Client::new();
    let list_req = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}});

    let _off = EnvGuard::set(None);
    let resp = handle_request(&list_req, &cfg, &http)
        .await
        .expect("list reply");
    let names: BTreeSet<String> = resp["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_string))
        .collect();
    // BEFORE/AFTER: 8 read-only P1 + 19 new reads + 3 fila CI/CD (spec/50) = 30;
    // no gated tool leaks
    assert_eq!(names.len(), 30, "gate off list: {names:?}");
    assert!(names.contains("activities.list"));
    assert!(names.contains("metrics.prometheus"));
    assert!(names.contains("stream.stats"));
    assert!(
        !names.contains("pipeline.trigger"),
        "gated leaked: {names:?}"
    );
    assert_eq!(
        hub.requests.lock().expect("lock").len(),
        0,
        "list hits no hub"
    );
    drop(_off);

    let _on = EnvGuard::set(Some("1"));
    let resp = handle_request(&list_req, &cfg, &http)
        .await
        .expect("list reply");
    let names: BTreeSet<String> = resp["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_string))
        .collect();
    // Integrado (leitura + escrita): 30 leitura + 29 gated = 59.
    assert_eq!(names.len(), 59, "gate on list: {names:?}");
    assert!(names.contains("pipeline.trigger"));
    assert!(names.contains("activities.list"));
}

#[tokio::test]
async fn read_tools_execute_one_get_and_invalid_sends_zero() {
    let hub = spawn_fake_hub();
    let cfg = McpConfig::new(hub.url.clone(), None, std::env::temp_dir());
    let http = reqwest::Client::new();
    let _guard = EnvGuard::set(None);
    let seen = |hub: &FakeHub| hub.requests.lock().expect("lock").clone();
    assert_eq!(seen(&hub).len(), 0, "BEFORE: zero requests");

    // representative per distinct path shape: segment, query, text body
    for (id, tool, args, want_path) in [
        (
            1u64,
            "activities.runs",
            json!({"id_or_slug": "nightly"}),
            "/activities/nightly/runs",
        ),
        (
            2,
            "deliveries.list",
            json!({"status": "failed", "limite": 5}),
            "/deliveries?status=failed&limite=5",
        ),
        (
            3,
            "mesh.namespaces.head",
            json!({"namespace": "media"}),
            "/mesh/namespaces/media/head",
        ),
        (4, "stream.stats", json!({}), "/stream/stats"),
    ] {
        let req = json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
                         "params": {"name": tool, "arguments": args}});
        let resp = handle_request(&req, &cfg, &http).await.expect("call reply");
        assert_eq!(resp["result"]["isError"], json!(false), "{tool}: {resp}");
        assert_eq!(tool_text(&resp), json!({"ok": true}), "{tool}");
        let after: Vec<(String, String)> = seen(&hub);
        assert_eq!(
            after.last().map(|(_, p)| p.as_str()),
            Some(want_path),
            "{tool} must GET the planned path exactly once"
        );
    }

    // prometheus text path
    let req = json!({"jsonrpc": "2.0", "id": 5, "method": "tools/call",
                     "params": {"name": "metrics.prometheus", "arguments": {}}});
    let resp = handle_request(&req, &cfg, &http).await.expect("call reply");
    assert_eq!(
        resp["result"]["isError"],
        json!(false),
        "prometheus: {resp}"
    );
    assert_eq!(
        tool_text(&resp).get("content").and_then(Value::as_str),
        Some("events_total 3\n")
    );

    // invalid arguments: explicit error, zero additional HTTP
    let before = seen(&hub).len();
    let req = json!({"jsonrpc": "2.0", "id": 6, "method": "tools/call",
                     "params": {"name": "activities.list", "arguments": {"status": "bogus"}}});
    let resp = handle_request(&req, &cfg, &http).await.expect("call reply");
    assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
    assert_eq!(tool_text(&resp)["error"], json!("invalid_arguments"));
    assert_eq!(seen(&hub).len(), before, "invalid call must send zero HTTP");
}
