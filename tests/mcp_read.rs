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
