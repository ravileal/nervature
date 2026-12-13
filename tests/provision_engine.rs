//! Task 4 contract: builtin dispatch, ordered PROGRESS emission through
//! the live sink, and the persisted redacted failure summary. Fake
//! transport/workspace only — no Docker daemon. Written in the
//! no-compile round — executed only after the operator releases CPU
//! (see `.superpowers/sdd/provision-engine-runtime/report.md`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use nervature::docker_adapter::{ComposeOutput, ComposeRequest, ComposeTransport};
use nervature::provision_engine::{
    builtin_action_for_command, execute_builtin, execute_for_command, redact_tail, BuiltinAction,
    BuiltinCtx,
};
use nervature::run_workspace::RunWorkspace;

#[derive(Clone)]
enum Behavior {
    Succeed { stdout: String },
    Exit { code: i64, stderr: String },
    Fail { message: String },
}

struct FakeTransport {
    requests: Arc<Mutex<Vec<ComposeRequest>>>,
    behavior: Behavior,
}

impl ComposeTransport for FakeTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        self.requests.lock().unwrap().push(req.clone());
        match &self.behavior {
            Behavior::Succeed { stdout } => Ok(ComposeOutput {
                exit_code: 0,
                stdout: stdout.clone(),
                stderr: String::new(),
            }),
            Behavior::Exit { code, stderr } => Ok(ComposeOutput {
                exit_code: *code,
                stdout: String::new(),
                stderr: stderr.clone(),
            }),
            Behavior::Fail { message } => Err(anyhow::anyhow!("{message}")),
        }
    }
}

fn make_ctx(
    host_root: PathBuf,
    transport: Arc<dyn ComposeTransport>,
    live: Option<nervature::destinations::command::LiveSink>,
) -> BuiltinCtx {
    BuiltinCtx {
        run_id: 42,
        project_name: "media-stack-42".to_string(),
        workspace: RunWorkspace {
            host_root,
            container_root: PathBuf::from("/work"),
            project_name: "media-stack-42".to_string(),
        },
        transport,
        live,
        redactions: vec!["claim-secret".to_string()],
        http_port: 8080,
        alt_port: 8081,
        sections: vec![
            "preflight".to_string(),
            "act".to_string(),
            "verify".to_string(),
        ],
        compose_files: vec![PathBuf::from("docker-compose.yml")],
        env: BTreeMap::new(),
    }
}

fn drain(rx: &mut tokio::sync::mpsc::Receiver<String>) -> Vec<String> {
    let mut lines = Vec::new();
    while let Ok(line) = rx.try_recv() {
        lines.push(line);
    }
    lines
}

#[test]
fn provision_stack_emits_ordered_progress_and_writes_no_summary() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: "compose ok token=claim-secret".to_string(),
        },
    });
    let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(16);
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        Some(tx),
    );

    // ANTES: no summary, no transport call yet.
    assert!(!root.path().join(".provision-failure.json").exists());
    assert!(requests.lock().unwrap().is_empty());

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();

    // DEPOIS (positive): ordered progress, success code, one typed call.
    assert_eq!(outcome.code, Some(0));
    assert_eq!(outcome.summary_path, None);
    assert_eq!(
        drain(&mut rx),
        [
            "PROGRESS 1/3 preflight",
            "PROGRESS 2/3 act",
            "PROGRESS 3/3 verify"
        ]
    );
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].args, ["config", "--quiet"]);
    assert_eq!(recorded[0].workspace_host, root.path());
    // Negative: secret redacted everywhere, and no summary on success.
    assert!(!outcome.output.contains("claim-secret"));
    assert!(outcome.output.contains("***"));
    assert!(!root.path().join(".provision-failure.json").exists());
}

#[test]
fn injected_failure_writes_redacted_summary_before_returning() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Fail {
            message: "boom token=claim-secret".to_string(),
        },
    });
    let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(16);
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        Some(tx),
    );

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("boom"), "error must carry the failure: {err}");
    assert!(!err.contains("claim-secret"), "error leaked the secret: {err}");

    // DURANTE a falha: progress stopped at the failing section.
    assert_eq!(drain(&mut rx), ["PROGRESS 1/3 preflight", "PROGRESS 2/3 act"]);

    // DEPOIS: the summary persisted with section/action/project/ports
    // and a redacted tail; the secret appears nowhere in the file.
    let path = root.path().join(".provision-failure.json");
    let text = std::fs::read_to_string(&path).expect("summary must be persisted");
    assert!(!text.contains("claim-secret"), "summary leaked the secret: {text}");
    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(value["run_id"], 42);
    assert_eq!(value["section"], "act");
    assert_eq!(value["action"], "provision_stack");
    assert_eq!(value["project_name"], "media-stack-42");
    assert_eq!(value["http_port"], 8080);
    assert_eq!(value["alt_port"], 8081);
    let tail = value["tail"].as_str().unwrap();
    assert!(tail.contains("boom"), "tail must carry the failure: {tail}");
    assert!(tail.contains("***"), "tail must redact: {tail}");
    assert_eq!(requests.lock().unwrap().len(), 1);
}

#[test]
fn nonzero_exit_returns_outcome_and_writes_summary() {
    let root = tempfile::tempdir().unwrap();
    let fake = Arc::new(FakeTransport {
        requests: Arc::new(Mutex::new(Vec::new())),
        behavior: Behavior::Exit {
            code: 3,
            stderr: "bad compose claim-secret".to_string(),
        },
    });
    let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(16);
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        Some(tx),
    );

    let outcome = execute_builtin(BuiltinAction::VerifyStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(3));
    assert_eq!(
        outcome.summary_path,
        Some(root.path().join(".provision-failure.json"))
    );
    assert_eq!(drain(&mut rx), ["PROGRESS 1/3 preflight", "PROGRESS 2/3 act"]);
    let text = std::fs::read_to_string(root.path().join(".provision-failure.json")).unwrap();
    assert!(!text.contains("claim-secret"), "summary leaked the secret: {text}");
    assert!(text.contains("bad compose"), "tail must carry stderr: {text}");
}

#[test]
fn unknown_builtin_errors_before_any_transport_call() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: String::new(),
        },
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    let err = execute_for_command("provision_now", &ctx).unwrap_err().to_string();
    assert!(err.contains("provision_now"), "error must name the action: {err}");
    assert!(requests.lock().unwrap().is_empty());
    assert!(!root.path().join(".provision-failure.json").exists());
}

#[test]
fn legacy_command_takes_no_builtin_path() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: String::new(),
        },
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    assert_eq!(
        builtin_action_for_command("pipeline-provision-stack").unwrap(),
        None
    );
    let outcome = execute_for_command("pipeline-provision-stack", &ctx).unwrap();
    assert!(outcome.is_none(), "legacy command must not enter the engine");
    assert!(requests.lock().unwrap().is_empty());

    // And the canonical names dispatch, each exactly once.
    for (command, action) in [
        ("provision_stack", BuiltinAction::ProvisionStack),
        ("sync_stack", BuiltinAction::SyncStack),
        ("verify_stack", BuiltinAction::VerifyStack),
    ] {
        assert_eq!(builtin_action_for_command(command).unwrap(), Some(action));
    }
}

#[test]
fn builtin_action_parse_uses_canonical_catalog_only() {
    for action in [
        BuiltinAction::ProvisionStack,
        BuiltinAction::SyncStack,
        BuiltinAction::VerifyStack,
    ] {
        assert_eq!(BuiltinAction::parse(action.as_str()).unwrap(), action);
    }
    // Legacy stage names are not builtin actions anymore.
    assert!(BuiltinAction::parse("provision").is_err());
    assert!(BuiltinAction::parse("sync-stack").is_err());
    assert!(BuiltinAction::parse("").is_err());
}

#[test]
fn tail_keeps_last_40_lines_and_redacts() {
    let mut output = String::from("first-secret-line claim-secret\n");
    for index in 1..45 {
        output.push_str(&format!("line{index}\n"));
    }
    output.push_str("last claim-secret\n");
    let tail = redact_tail(&output, &["claim-secret".to_string()]);
    assert_eq!(tail.lines().count(), 40);
    assert!(!tail.contains("claim-secret"), "tail leaked: {tail}");
    assert!(tail.contains("***"), "tail must redact: {tail}");
    assert!(tail.contains("last ***"), "last line redacted: {tail}");
    assert!(!tail.contains("first-secret-line"), "old lines must be cut: {tail}");
}

#[test]
fn default_scaffolding_contains_plan_for_every_action() {
    for action in [
        BuiltinAction::ProvisionStack,
        BuiltinAction::SyncStack,
        BuiltinAction::VerifyStack,
    ] {
        let root = tempfile::tempdir().unwrap();
        let fake = Arc::new(FakeTransport {
            requests: Arc::new(Mutex::new(Vec::new())),
            behavior: Behavior::Succeed {
                stdout: String::new(),
            },
        });
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(16);
        let mut ctx = make_ctx(
            root.path().to_path_buf(),
            fake as Arc<dyn ComposeTransport>,
            Some(tx),
        );
        // No caller-provided sections: the per-action default scaffolding
        // must still run the full preflight -> plan -> act -> verify.
        ctx.sections.clear();
        let outcome = execute_builtin(action, &ctx).unwrap();
        assert_eq!(outcome.code, Some(0), "action {action:?}");
        assert_eq!(
            drain(&mut rx),
            [
                "PROGRESS 1/4 preflight",
                "PROGRESS 2/4 plan",
                "PROGRESS 3/4 act",
                "PROGRESS 4/4 verify"
            ],
            "action {action:?} must include the plan phase"
        );
    }
}

#[test]
fn two_runs_same_source_get_distinct_roots_and_no_summary_leak() {
    let source = tempfile::tempdir().unwrap();
    std::fs::write(source.path().join("provision.yaml"), "schema: provision/v1\n").unwrap();
    let base = tempfile::tempdir().unwrap();

    // Run 7 fails and persists its summary inside its own workspace.
    let first = RunWorkspace::prepare(source.path(), base.path(), 7, "media-stack-7").unwrap();
    let fake = Arc::new(FakeTransport {
        requests: Arc::new(Mutex::new(Vec::new())),
        behavior: Behavior::Fail {
            message: "boom".to_string(),
        },
    });
    let mut ctx = make_ctx(
        first.host_root.clone(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.run_id = 7;
    ctx.project_name = "media-stack-7".to_string();
    assert!(execute_builtin(BuiltinAction::ProvisionStack, &ctx).is_err());
    assert!(first.host_root.join(".provision-failure.json").exists());

    // Run 8 over the same source and base: distinct root, and the first
    // run's summary must not be visible there (positive + negative).
    let second = RunWorkspace::prepare(source.path(), base.path(), 8, "media-stack-8").unwrap();
    assert_ne!(first.host_root, second.host_root);
    assert!(second.host_root.join("provision.yaml").exists());
    assert!(!second.host_root.join(".provision-failure.json").exists());
    // And the immutable source never gained the summary either.
    assert!(!source.path().join(".provision-failure.json").exists());
}
