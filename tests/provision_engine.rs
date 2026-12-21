//! Task 4 contract: builtin dispatch, ordered PROGRESS emission through
//! the live sink, and the persisted redacted failure summary. Fake
//! transport/workspace only — no Docker daemon. Written in the
//! no-compile round — executed only after the operator releases CPU
//! (see `.superpowers/sdd/provision-engine-runtime/report.md`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use nervature::docker_adapter::{
    CidrV4, CommandRequest, ComposeOutput, ComposeRequest, ComposeTransport, ContainerSnapshot,
    NetworkSnapshot, NetworkSubnetSource, PublishedPortSource, ServiceHealthProbe,
    SiblingCommandRunner, StackInspector, SIBLING_IMAGE,
};
use nervature::provision_engine::{
    builtin_action_for_command, execute_builtin, execute_for_command, redact_tail,
    remove_created_bind_segments, ArgvOutput, ArgvRunner, BuiltinAction, BuiltinCtx,
    ContainerTelemetryEvent, TelemetryCollector,
};
use nervature::provision_spec::Profile;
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

/// Fake pre-`up` argv runner: `--version` ok, events render writes a stub
/// `events.json`, WARP registration writes a stub `vpn/warp.conf` — the
/// happy-path artifacts, without a real `python3`.
struct FakeArgvRunner {
    calls: Arc<Mutex<Vec<(String, Vec<String>)>>>,
    fail_render: bool,
    fail_warp: bool,
}

impl FakeArgvRunner {
    fn succeeding() -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            fail_render: false,
            fail_warp: false,
        }
    }
}

impl ArgvRunner for FakeArgvRunner {
    fn run(
        &self,
        program: &str,
        args: &[String],
        cwd: &Path,
        _env: &BTreeMap<String, String>,
    ) -> anyhow::Result<ArgvOutput> {
        self.calls
            .lock()
            .unwrap()
            .push((program.to_string(), args.to_vec()));
        let ok = |stdout: &str| ArgvOutput {
            exit_code: 0,
            stdout: stdout.to_string(),
            stderr: String::new(),
        };
        if args.iter().any(|arg| arg == "--version") {
            return Ok(ok("Python 3.12.0\n"));
        }
        if args.iter().any(|arg| arg.contains("events-render.py")) {
            if self.fail_render {
                return Ok(ArgvOutput {
                    exit_code: 1,
                    stdout: String::new(),
                    stderr: "render boom".to_string(),
                });
            }
            std::fs::write(cwd.join("events.json"), "{\"rendered\":true}\n")?;
            return Ok(ok("rendered\n"));
        }
        if args.iter().any(|arg| arg.contains("warp-register.py")) {
            if self.fail_warp {
                return Ok(ArgvOutput {
                    exit_code: 1,
                    stdout: String::new(),
                    stderr: "warp boom".to_string(),
                });
            }
            std::fs::create_dir_all(cwd.join("vpn"))?;
            std::fs::write(cwd.join("vpn/warp.conf"), "STUB-WARP-CONF\n")?;
            return Ok(ok("registered\n"));
        }
        if args.iter().any(|arg| arg.contains("-render-conf.py")) {
            // Player/lan/headless renders: copy input conf to the output
            // path (args[1] -> args[2]), stubbing upstream content when
            // the input does not exist in the fixture root.
            let out = args.get(2).cloned().unwrap_or_else(|| "nginx/nginx.headless.conf".to_string());
            let content = args
                .get(1)
                .and_then(|rel| std::fs::read_to_string(cwd.join(rel)).ok())
                .unwrap_or_else(|| "set $tr_upstream transmission:9091;\n".to_string());
            let out_path = cwd.join(&out);
            if let Some(parent) = out_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(&out_path, content)?;
            return Ok(ok("rendered conf\n"));
        }
        Ok(ok(""))
    }
}

fn make_ctx(
    host_root: PathBuf,
    transport: Arc<dyn ComposeTransport>,
    live: Option<nervature::destinations::command::LiveSink>,
) -> BuiltinCtx {
    // Seed the media-stack inputs the pre-up artifacts render from: the
    // transmission settings template and the base nginx conf.
    std::fs::create_dir_all(host_root.join("transmission")).unwrap();
    std::fs::write(
        host_root.join("transmission/settings.template.json"),
        "{\"rpc-whitelist\": \"__LAN_WHITELIST__\", \"proxy_url\": \"__VPN_PROXY__\"}\n",
    )
    .unwrap();
    std::fs::create_dir_all(host_root.join("nginx")).unwrap();
    std::fs::write(
        host_root.join("nginx/nginx.conf"),
        "set $tr_upstream transmission:9091;\n",
    )
    .unwrap();
    // Existing executor-bootstrap dir inside the fixture root (the hub
    // overlay bind source is pre-checked, never created by the engine).
    let bootstrap_dir = host_root.join("executor-bootstrap");
    std::fs::create_dir_all(&bootstrap_dir).unwrap();
    let bootstrap_env = bootstrap_dir.to_string_lossy().into_owned();
    // Real run workspaces carry the cloned executor/scripts tree.
    std::fs::create_dir_all(host_root.join("executor/scripts")).unwrap();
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
        // Empty: the fileset is derived from the profile (the production
        // seam passes empty too); a test that exercises the explicit
        // caller override sets it itself.
        compose_files: Vec::new(),
        // AniDeck-shaped declaration: anime profile, engine historical
        // fileset/flavor/nginx defaults (the new fields stay absent).
        profile: Profile {
            media_server: Some("anideck".to_string()),
            anime: true,
            image: Some(MANIFEST_IMAGE.to_string()),
            ..Profile::default()
        },
        env: BTreeMap::from([
            ("HUB_EXECUTOR_BOOTSTRAP_DIR".to_string(), bootstrap_env),
            // Fixture default: existing scenarios opt into gluetun explicit
            // (the engine default is now none — see the opt-in test below).
            ("VPN".to_string(), "gluetun".to_string()),
        ]),
        published_ports: BTreeSet::new(),
        media_net_subnet: None,
        stack_inspector: None,
        argv_runner: Some(Arc::new(FakeArgvRunner::succeeding())),
        teardown: None,
        sibling_runner: None,
        service_health: Some(Arc::new(FakeServiceHealthProbe {
            calls: Arc::new(Mutex::new(Vec::new())),
            healthy: true,
            fail_first: 0,
            unhealthy_services: Vec::new(),
        })),
        telemetry: nervature::provision_engine::new_shared_telemetry(),
        progress: nervature::provision_engine::new_shared_progress(),
        before_rename: None,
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
    // Act sequence: validate, start the tunnel and wait for it, bring
    // the stack up, then the single nginx recreate after the app
    // service reports healthy.
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[0].args, ["config", "--quiet"]);
    assert_eq!(recorded[1].args, ["up", "-d", "vpn"]);
    assert_eq!(recorded[2].args, ["up", "-d"]);
    assert_eq!(
        recorded[3].args,
        ["up", "-d", "--no-deps", "--force-recreate", "nginx"]
    );
    assert_eq!(recorded[0].workspace_host, root.path());
    // Negative: secret redacted everywhere, and no summary on success.
    assert!(!outcome.output.contains("claim-secret"));
    assert!(outcome.output.contains("***"));
    assert!(!root.path().join(".provision-failure.json").exists());
    // Pre-up artifacts exist with the right kinds (fake runner rendered
    // events.json and registered warp; bind sources were created).
    assert!(
        root.path().join("events.json").is_file(),
        "events.json must be a regular file before up"
    );
    assert!(root.path().join("hub-data").is_dir());
    assert!(root.path().join("anime-data").is_dir());
    assert_eq!(
        std::fs::read_to_string(root.path().join("proxy.json")).unwrap(),
        "{}"
    );
    assert!(
        root.path().join("vpn/warp.conf").is_file(),
        "vpn/warp.conf must exist before up"
    );
}

#[test]
fn provision_render_failure_aborts_before_any_compose_call() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: "compose ok".to_string(),
        },
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.argv_runner = Some(Arc::new(FakeArgvRunner {
        calls: Arc::new(Mutex::new(Vec::new())),
        fail_render: true,
        fail_warp: false,
    }));

    // ANTES: no rendered events, no compose call yet.
    assert!(!root.path().join("events.json").exists());
    assert!(requests.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("rendering events.json"),
        "failure must name the render step: {err}"
    );

    // DEPOIS: zero compose calls (no config, no up), named summary persisted.
    assert!(
        requests.lock().unwrap().is_empty(),
        "render failure must abort before any compose call"
    );
    assert!(!root.path().join("events.json").is_file());
    let text = std::fs::read_to_string(root.path().join(".provision-failure.json"))
        .expect("failure summary must be persisted");
    assert!(
        text.contains("rendering events.json"),
        "summary must name the render failure: {text}"
    );
}

#[test]
fn provision_replaces_stale_empty_events_dir() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: "compose ok".to_string(),
        },
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    // The daemon-created artifact of a previous failed run: an empty
    // directory where the render output file belongs.
    std::fs::create_dir_all(root.path().join("events.json")).unwrap();

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(
        root.path().join("events.json").is_file(),
        "stale empty dir must be replaced by the rendered file"
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("events.json")).unwrap(),
        "{\"rendered\":true}\n"
    );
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
    assert!(
        !err.contains("claim-secret"),
        "error leaked the secret: {err}"
    );

    // DURANTE a falha: progress stopped at the failing section.
    assert_eq!(
        drain(&mut rx),
        ["PROGRESS 1/3 preflight", "PROGRESS 2/3 act"]
    );

    // DEPOIS: the summary persisted with section/action/project/ports
    // and a redacted tail; the secret appears nowhere in the file.
    let path = root.path().join(".provision-failure.json");
    let text = std::fs::read_to_string(&path).expect("summary must be persisted");
    assert!(
        !text.contains("claim-secret"),
        "summary leaked the secret: {text}"
    );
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
    assert_eq!(
        drain(&mut rx),
        ["PROGRESS 1/3 preflight", "PROGRESS 2/3 act"]
    );
    let text = std::fs::read_to_string(root.path().join(".provision-failure.json")).unwrap();
    assert!(
        !text.contains("claim-secret"),
        "summary leaked the secret: {text}"
    );
    assert!(
        text.contains("bad compose"),
        "tail must carry stderr: {text}"
    );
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

    let err = execute_for_command("provision_now", &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("provision_now"),
        "error must name the action: {err}"
    );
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
    assert!(
        outcome.is_none(),
        "legacy command must not enter the engine"
    );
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
    assert!(
        !tail.contains("first-secret-line"),
        "old lines must be cut: {tail}"
    );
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
        // Sync/Verify legitimately require the artifacts a provision of
        // this same run generated: seed that state (this test pins the
        // scaffolding labels, not the missing-artifact failures, which
        // have their own tests).
        let mut generated = BTreeMap::new();
        generated.insert(
            "COMPOSE_PROJECT_NAME".to_string(),
            "media-stack-42".to_string(),
        );
        generated.insert("NGINX_HTTP_PORT".to_string(), "8080".to_string());
        generated.insert("NGINX_ALT_PORT".to_string(), "8081".to_string());
        write_run_env(root.path(), &generated).unwrap();
        ctx.stack_inspector = Some(Arc::new(FakeInspector {
            calls: Arc::new(Mutex::new(Vec::new())),
            running: true,
        }));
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
    std::fs::write(
        source.path().join("provision.yaml"),
        "schema: provision/v1\n",
    )
    .unwrap();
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

// ---------------------------------------------------------------------------
// Task 6: AniDeck semantics
// ---------------------------------------------------------------------------

use nervature::provision_engine::{
    build_anideck_env, derive_whitelist, derive_whitelist_for_subnet, plan_anideck, read_run_env,
    verify_stack_with, verify_stack_with_inspector, write_run_env, HealthProber, TcpHealthProber,
    WHITELIST_FALLBACK,
};

/// Published app image the fixture profile declares (manifest-owned).
const MANIFEST_IMAGE: &str = "ghcr.io/ravileal/anideck-api:latest";

fn succeed_transport() -> Arc<FakeTransport> {
    Arc::new(FakeTransport {
        requests: Arc::new(Mutex::new(Vec::new())),
        behavior: Behavior::Succeed {
            stdout: String::new(),
        },
    })
}

#[test]
fn provision_writes_structured_env_with_allocated_ports() {
    let root = tempfile::tempdir().unwrap();
    // ANTES: fresh workspace has no .env.
    assert!(!root.path().join(".env").exists());
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("GITHUB_TOKEN".to_string(), "tok-must-not-leak".to_string());
    ctx.redactions.push("tok-must-not-leak".to_string());

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DEPOIS (positive): generated env carries the allocated ports and the
    // derived keys, written atomically (no tmp left behind).
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert_eq!(values["COMPOSE_PROJECT_NAME"], "media-stack-42");
    assert_eq!(values["NGINX_HTTP_PORT"], "8080");
    assert_eq!(values["NGINX_ALT_PORT"], "8081");
    assert_eq!(values["SONARR_BASE"], "http://127.0.0.1:8081");
    assert_eq!(values["TRANSMISSION_HOST"], "vpn");
    assert_eq!(values["ANIME"], "1");
    assert_eq!(values["ANIME_IMAGE"], MANIFEST_IMAGE);
    assert!(!values.contains_key("ANIME_DIR"));
    assert!(!values.contains_key("ANIME_REPO"));
    assert!(values["WHITELIST"].starts_with("127.0.0.1,::1,172.*"));
    assert!(!root.path().join(".env.tmp").exists());
    // Negative: the token never lands in the env file or the output.
    let raw = std::fs::read_to_string(root.path().join(".env")).unwrap();
    assert!(!raw.contains("tok-must-not-leak"));
    assert!(!outcome.output.contains("tok-must-not-leak"));
    // VPN default warp is recorded and registered before up (fake runner
    // stub): gluetun would die without the endpoint config.
    assert_eq!(values["VPN"], "gluetun");
    assert_eq!(values["VPN_CONF"], "vpn/warp.conf");
    assert!(
        root.path().join("vpn/warp.conf").is_file(),
        "warp registration must land before up"
    );
}

#[test]
fn vpn_is_opt_in_default_off_and_declared_input_enables_gluetun() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    // No VPN choice anywhere: the setup step stays off entirely.
    ctx.env.remove("VPN");
    assert!(!plan_anideck(&ctx, String::new()).unwrap().vpn_enabled);
    // Declared pipeline input opts in.
    ctx.env
        .insert("EVENT_HUB_INPUT_VPN".to_string(), "gluetun".to_string());
    assert!(plan_anideck(&ctx, String::new()).unwrap().vpn_enabled);
    // Invalid values still fail named.
    ctx.env
        .insert("EVENT_HUB_INPUT_VPN".to_string(), "bogus".to_string());
    assert!(plan_anideck(&ctx, String::new()).is_err());
}

#[test]
fn declared_player_input_pulls_conditional_player_overlays_and_token() {
    use nervature::provision_spec::ConditionalComposeFile;
    let root = tempfile::tempdir().unwrap();
    for f in [
        "docker-compose.ffmpeg.yml",
        "docker-compose.translator.yml",
        "docker-compose.player.yml",
    ] {
        std::fs::write(root.path().join(f), "services: {}\n").unwrap();
    }
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.remove("VPN");
    ctx.profile.conditional_compose_files = vec![
        ConditionalComposeFile {
            file: PathBuf::from("docker-compose.ffmpeg.yml"),
            input: "PLAYER".to_string(),
            equals: "1".to_string(),
        },
        ConditionalComposeFile {
            file: PathBuf::from("docker-compose.translator.yml"),
            input: "PLAYER".to_string(),
            equals: "1".to_string(),
        },
        ConditionalComposeFile {
            file: PathBuf::from("docker-compose.player.yml"),
            input: "PLAYER".to_string(),
            equals: "1".to_string(),
        },
    ];
    // Declared PLAYER=1: conditional overlays join before nginx-conf and
    // the builder writes a generated player token (never empty).
    ctx.env
        .insert("EVENT_HUB_INPUT_PLAYER".to_string(), "1".to_string());
    let plan = plan_anideck(&ctx, String::new()).unwrap();
    let names: Vec<String> = plan
        .compose_files
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    let pos = |n: &str| names.iter().position(|x| x == n).unwrap();
    assert!(pos("docker-compose.ffmpeg.yml") < pos("docker-compose.translator.yml"));
    assert!(pos("docker-compose.translator.yml") < pos("docker-compose.player.yml"));
    assert!(pos("docker-compose.player.yml") < pos("docker-compose.nginx-conf.yml"));
    // Through the builtin the wrapper generates the player token (the
    // builder alone only forwards a caller-provided one).
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert_eq!(values["PLAYER"], "1");
    assert_eq!(values["PLAYER_TOKEN"].len(), 32);
    // The ffmpeg overlay's player service is behind profiles:[ffmpeg-player];
    // without COMPOSE_PROFILES the player would be skipped by compose up.
    assert_eq!(values["COMPOSE_PROFILES"], "ffmpeg-player");
    assert_eq!(values["FFMPEG_BIN"], "/opt/ffmpeg/ffmpeg");
    assert_eq!(values["FFPROBE_BIN"], "/opt/ffmpeg/ffprobe");
    // Declared PLAYER=0: no conditional overlays, no token written.
    ctx.env
        .insert("EVENT_HUB_INPUT_PLAYER".to_string(), "0".to_string());
    let plan = plan_anideck(&ctx, String::new()).unwrap();
    assert!(
        !plan
            .compose_files
            .iter()
            .any(|p| p.to_string_lossy().contains("player"))
    );
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert!(!values.contains_key("PLAYER_TOKEN"));
    assert!(!values.contains_key("COMPOSE_PROFILES"));
    assert!(!values.contains_key("FFMPEG_BIN"));
    assert!(!values.contains_key("FFPROBE_BIN"));
}

fn write_verify_env(root: &Path, http_port: u16, alt_port: u16) {
    let mut env_values = BTreeMap::new();
    env_values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    env_values.insert("NGINX_HTTP_PORT".to_string(), http_port.to_string());
    env_values.insert("NGINX_ALT_PORT".to_string(), alt_port.to_string());
    write_run_env(root, &env_values).unwrap();
}

#[test]
fn lan_domain_and_access_label_shape_sonarr_base_and_lan_probe_line() {
    // Matrix: LAN via the canonical `LAN_DOMAIN` key (not only the pipeline
    // EVENT_HUB_INPUT_* form). The printed verify line is the URL actually
    // handed to the prober (the LAN URL).
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile.access_label = Some("anime".to_string());
    ctx.env
        .insert("LAN_DOMAIN".to_string(), "home.lan".to_string());
    assert!(!ctx.env.contains_key("EVENT_HUB_INPUT_LAN_DOMAIN"));

    let plan = plan_anideck(&ctx, WHITELIST_FALLBACK.to_string()).unwrap();
    let values = build_anideck_env(&ctx, &plan).unwrap();
    assert_eq!(values["SONARR_BASE"], "http://anime.home.lan:8081");

    write_verify_env(root.path(), 8080, 8081);
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        outcome.output,
        "ok http://anime.home.lan:8080/\nok http://anime.home.lan:8081/\nservice anime http://anime.home.lan:8081/tv\nservice transmission http://transmission.home.lan:8081/transmission/web/"
    );
    assert_eq!(
        *urls.lock().unwrap(),
        [
            "http://anime.home.lan:8080/".to_string(),
            "http://anime.home.lan:8081/".to_string()
        ]
    );
    assert!(!outcome.output.contains("127.0.0.1"));
}

#[test]
fn input_lan_domain_and_access_label_shape_env_and_probe_lan_url() {
    // Matrix: access_label + EVENT_HUB_INPUT_LAN_DOMAIN (preferred input
    // form) drives both env and verify; a bare LAN_DOMAIN in context loses
    // to the pipeline input when both are present.
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile.access_label = Some("anime".to_string());
    ctx.env.insert(
        "EVENT_HUB_INPUT_LAN_DOMAIN".to_string(),
        "input.lan".to_string(),
    );
    ctx.env
        .insert("LAN_DOMAIN".to_string(), "env.lan".to_string());

    let plan = plan_anideck(&ctx, WHITELIST_FALLBACK.to_string()).unwrap();
    let values = build_anideck_env(&ctx, &plan).unwrap();
    assert_eq!(values["SONARR_BASE"], "http://anime.input.lan:8081");
    assert!(!values["SONARR_BASE"].contains("env.lan"));

    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    let serve_once = |listener: TcpListener| {
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut buf = [0u8; 512];
            let read = stream.read(&mut buf).unwrap();
            let request = String::from_utf8_lossy(&buf[..read]).into_owned();
            stream
                .write_all(b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
            request
        })
    };
    let http_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let alt_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let http_port = http_listener.local_addr().unwrap().port();
    let alt_port = alt_listener.local_addr().unwrap().port();
    let http_thread = serve_once(http_listener);
    let alt_thread = serve_once(alt_listener);

    write_verify_env(root.path(), http_port, alt_port);
    let prober = TcpHealthProber {
        timeout: Duration::from_secs(2),
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    let http_request = http_thread.join().unwrap();
    let alt_request = alt_thread.join().unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        outcome.output,
        format!("ok http://anime.input.lan:{http_port}/\nok http://anime.input.lan:{alt_port}/\nservice anime http://anime.input.lan:{alt_port}/tv\nservice transmission http://transmission.input.lan:{alt_port}/transmission/web/")
    );
    assert!(
        http_request.contains("Host: anime.input.lan\r\n"),
        "http probe must send the input LAN Host header: {http_request:?}"
    );
    assert!(
        alt_request.contains("Host: anime.input.lan\r\n"),
        "alt probe must send the input LAN Host header: {alt_request:?}"
    );
    assert!(!outcome.output.contains("127.0.0.1"));
    assert!(!outcome.output.contains("env.lan"));
}

#[test]
fn access_label_without_lan_domain_stays_loopback() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile.access_label = Some("anime".to_string());

    let plan = plan_anideck(&ctx, WHITELIST_FALLBACK.to_string()).unwrap();
    let values = build_anideck_env(&ctx, &plan).unwrap();
    assert_eq!(values["SONARR_BASE"], "http://127.0.0.1:8081");

    write_verify_env(root.path(), 8080, 8081);
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(
        outcome.output,
        "ok http://127.0.0.1:8080/\nok http://127.0.0.1:8081/\nservice anime http://anime.localhost:8081/tv\nservice transmission http://transmission.localhost:8081/transmission/web/"
    );
    assert_eq!(
        *urls.lock().unwrap(),
        [
            "http://127.0.0.1:8080/".to_string(),
            "http://127.0.0.1:8081/".to_string()
        ]
    );
    assert!(!outcome.output.contains("anime.0.0.1"), "loopback suffix bug: {}", outcome.output);
}

#[test]
fn lan_domain_without_access_label_stays_loopback() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert(
        "EVENT_HUB_INPUT_LAN_DOMAIN".to_string(),
        "home.lan".to_string(),
    );

    let plan = plan_anideck(&ctx, WHITELIST_FALLBACK.to_string()).unwrap();
    let values = build_anideck_env(&ctx, &plan).unwrap();
    assert_eq!(values["SONARR_BASE"], "http://127.0.0.1:8081");

    write_verify_env(root.path(), 8080, 8081);
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(
        outcome.output,
        "ok http://127.0.0.1:8080/\nok http://127.0.0.1:8081/\nservice anime http://anime.localhost:8081/tv\nservice transmission http://transmission.localhost:8081/transmission/web/"
    );
    assert_eq!(
        *urls.lock().unwrap(),
        [
            "http://127.0.0.1:8080/".to_string(),
            "http://127.0.0.1:8081/".to_string()
        ]
    );
    assert!(!outcome.output.contains("home.lan"));
}

#[test]
fn explicit_sonarr_base_override_wins_in_env_and_verify() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile.access_label = Some("anime".to_string());
    ctx.env
        .insert("LAN_DOMAIN".to_string(), "home.lan".to_string());
    ctx.env.insert(
        "SONARR_BASE".to_string(),
        "http://override.lan:9999".to_string(),
    );

    let plan = plan_anideck(&ctx, WHITELIST_FALLBACK.to_string()).unwrap();
    let values = build_anideck_env(&ctx, &plan).unwrap();
    assert_eq!(values["SONARR_BASE"], "http://override.lan:9999");

    write_verify_env(root.path(), 8080, 8081);
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        outcome.output,
        "ok http://override.lan:9999\nok http://override.lan:9999\nservice anime http://anime.lan:8081/tv\nservice transmission http://transmission.lan:8081/transmission/web/"
    );
    assert_eq!(
        *urls.lock().unwrap(),
        [
            "http://override.lan:9999".to_string(),
            "http://override.lan:9999".to_string()
        ]
    );
    assert!(!outcome.output.contains("anime.home.lan"));
    assert!(!outcome.output.contains("127.0.0.1"));
}

#[test]
fn verify_inspector_reports_resolved_lan_base() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile.access_label = Some("anime".to_string());
    ctx.env
        .insert("LAN_DOMAIN".to_string(), "home.lan".to_string());
    write_verify_env(root.path(), 8080, 8081);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let inspector = FakeInspector {
        calls: Arc::clone(&calls),
        running: true,
    };
    let outcome = verify_stack_with_inspector(&ctx, &inspector).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        outcome.output,
        "ok http://anime.home.lan:8080/\nok http://anime.home.lan:8081/\nservice anime http://anime.home.lan:8081/tv\nservice transmission http://transmission.home.lan:8081/transmission/web/"
    );
    assert_eq!(
        *calls.lock().unwrap(),
        [
            ("media-stack-42".to_string(), 8080),
            ("media-stack-42".to_string(), 8081),
        ]
    );
}

#[test]
fn lan_tcp_probe_dials_loopback_with_lan_host_header() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile.access_label = Some("anime".to_string());
    ctx.env
        .insert("LAN_DOMAIN".to_string(), "home.lan".to_string());

    let serve_once = |listener: TcpListener| {
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut buf = [0u8; 512];
            let read = stream.read(&mut buf).unwrap();
            let request = String::from_utf8_lossy(&buf[..read]).into_owned();
            stream
                .write_all(b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
            request
        })
    };
    let http_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let alt_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let http_port = http_listener.local_addr().unwrap().port();
    let alt_port = alt_listener.local_addr().unwrap().port();
    let http_thread = serve_once(http_listener);
    let alt_thread = serve_once(alt_listener);

    write_verify_env(root.path(), http_port, alt_port);
    let prober = TcpHealthProber {
        timeout: Duration::from_secs(2),
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    let http_request = http_thread.join().unwrap();
    let alt_request = alt_thread.join().unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        outcome.output,
        format!("ok http://anime.home.lan:{http_port}/\nok http://anime.home.lan:{alt_port}/\nservice anime http://anime.home.lan:{alt_port}/tv\nservice transmission http://transmission.home.lan:{alt_port}/transmission/web/")
    );
    assert!(
        http_request.contains("Host: anime.home.lan\r\n"),
        "http probe must send the LAN Host header: {http_request:?}"
    );
    assert!(
        alt_request.contains("Host: anime.home.lan\r\n"),
        "alt probe must send the LAN Host header: {alt_request:?}"
    );
}

#[test]
fn provision_env_records_absolute_hub_scripts_dir_and_no_other_key() {
    let root = tempfile::tempdir().unwrap();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        succeed_transport() as Arc<dyn ComposeTransport>,
        None,
    );
    let scripts_dir = root.path().join("executor/scripts");
    assert!(scripts_dir.is_dir(), "fixture scripts dir must exist");

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    let values = read_run_env(&root.path().join(".env")).unwrap();
    let recorded = values
        .get("HUB_SCRIPTS_DIR")
        .expect(".env must carry HUB_SCRIPTS_DIR");
    assert_eq!(recorded, scripts_dir.to_string_lossy().as_ref());
    assert!(
        Path::new(recorded).is_absolute(),
        "HUB_SCRIPTS_DIR must be an absolute host path: {recorded:?}"
    );
    assert!(
        Path::new(recorded).is_dir(),
        "HUB_SCRIPTS_DIR must point to an existing dir: {recorded:?}"
    );

    // Contract 3: the addition introduces no other env key beyond the
    // PLAYER=1 contract (ffmpeg overlay profile and binary paths).
    let keys: Vec<&str> = values.keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        [
            "ANIME",
            "ANIME_DATA",
            "ANIME_IMAGE",
            "ANIME_IMPORT_MODE",
            "COMPOSE_FILE",
            "COMPOSE_PROFILES",
            "COMPOSE_PROJECT_NAME",
            "DOWNLOAD_DIR",
            "FFMPEG_BIN",
            "FFPROBE_BIN",
            "HUB_EXECUTOR_BOOTSTRAP_DIR",
            "HUB_EXECUTOR_NETWORK",
            "HUB_SCRIPTS_DIR",
            "MEDIA_DIR",
            "NAME_PREFIX",
            "NGINX_ALT_PORT",
            "NGINX_HTTP_PORT",
            "PLAYER",
            "PLAYER_TOKEN",
            "SONARR_BASE",
            "TRANSMISSION_HOST",
            "TRANSMISSION_URL",
            "VPN",
            "VPN_CONF",
            "WHITELIST",
        ]
    );
    assert_eq!(values["COMPOSE_PROJECT_NAME"], "media-stack-42");
    assert_eq!(values["NGINX_HTTP_PORT"], "8080");
    assert_eq!(values["NGINX_ALT_PORT"], "8081");
    assert_eq!(values["ANIME"], "1");
    assert_eq!(values["ANIME_IMAGE"], MANIFEST_IMAGE);
}

#[test]
fn provision_refuses_named_before_up_when_executor_scripts_dir_is_missing() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    let scripts_dir = root.path().join("executor/scripts");
    std::fs::remove_dir_all(&scripts_dir).unwrap();
    assert!(!scripts_dir.exists(), "ANTES: scripts dir absent");

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("executor scripts directory") && err.contains("executor/scripts"),
        "missing scripts dir must fail by name: {err}"
    );

    // DURANTE/DEPOIS: no compose call, no .env (provision never reaches
    // config/up), and the named failure is persisted in the summary.
    assert!(fake.requests.lock().unwrap().is_empty());
    assert!(!root.path().join(".env").exists());
    assert!(!root.path().join(".env.tmp").exists());
    let summary = std::fs::read_to_string(root.path().join(".provision-failure.json"))
        .expect("the missing scripts dir must persist a failure summary");
    assert!(
        summary.contains("executor/scripts"),
        "summary must name the missing scripts dir: {summary}"
    );
}

#[test]
fn missing_optional_vars_do_not_break_env_generation() {
    // Regression (run 6 class): absent optional registry vars must not
    // fail generation — they are omitted or defaulted, never unbound.
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let plan = plan_anideck(&ctx, WHITELIST_FALLBACK.to_string()).unwrap();
    let values = build_anideck_env(&ctx, &plan).unwrap();
    for key in [
        "COMPOSE_PROJECT_NAME",
        "NGINX_HTTP_PORT",
        "NGINX_ALT_PORT",
        "SONARR_BASE",
        "TRANSMISSION_HOST",
        "WHITELIST",
        "ANIME_IMAGE",
        "COMPOSE_FILE",
        "HUB_EXECUTOR_NETWORK",
        "NAME_PREFIX",
    ] {
        assert!(!values[key].is_empty(), "missing required env key {key}");
    }
    // Optionals stay absent instead of being written empty/unbound.
    assert!(!values.contains_key("ANIME_INDEXERS"));
    assert!(!values.contains_key("LAN_DOMAIN"));
    assert!(!values.contains_key("GITHUB_TOKEN"));
    // MEDIA_DIR/DOWNLOAD_DIR are always written resolved, never conditional.
    assert_eq!(
        values["MEDIA_DIR"],
        root.path().join("media").to_string_lossy().into_owned()
    );
    assert_eq!(
        values["DOWNLOAD_DIR"],
        root.path()
            .join("media/downloads")
            .to_string_lossy()
            .into_owned()
    );

    let path = write_run_env(root.path(), &values).unwrap();
    let reread = read_run_env(&path).unwrap();
    assert_eq!(reread, values);
}

#[test]
fn plan_verify_and_teardown_share_one_fileset_resolver() {
    let anideck_legacy = Profile {
        media_server: Some("anideck".to_string()),
        anime: true,
        ..Profile::default()
    };
    let compose = |names: &[&str]| -> Vec<PathBuf> {
        names.iter().map(PathBuf::from).collect()
    };
    // (label, profile, product, caller override, expected fileset)
    let scenarios: Vec<(&str, Profile, Option<&str>, Vec<PathBuf>, Vec<PathBuf>)> = vec![
        // Declared plex list the manifest carries, plus the engine's
        // overlays: vpn (default gluetun) and nginx-conf last.
        (
            "manifest list",
            plex_profile(),
            Some("plex"),
            Vec::new(),
            compose(&[
                "docker-compose.yml",
                "docker-compose.hub.yml",
                "docker-compose.vpn-gluetun.yml",
                "docker-compose.vpn-netns.yml",
                "docker-compose.nginx-conf.yml",
            ]),
        ),
        // Legacy AniDeck: no compose_files, the full historical fallback.
        (
            "legacy anideck",
            anideck_legacy.clone(),
            None,
            Vec::new(),
            nervature::provision_engine::anideck_compose_files(true),
        ),
        // Explicit caller override: taken as given, no overlay appended.
        (
            "explicit override",
            anideck_legacy,
            None,
            compose(&["docker-compose.yml", "docker-compose.custom.yml"]),
            compose(&["docker-compose.yml", "docker-compose.custom.yml"]),
        ),
    ];

    for (label, profile, product, override_files, expected) in scenarios {
        let root = tempfile::tempdir().unwrap();
        // verify reads project/ports from the generated .env.
        let mut values = BTreeMap::new();
        values.insert(
            "COMPOSE_PROJECT_NAME".to_string(),
            "media-stack-42".to_string(),
        );
        values.insert("NGINX_HTTP_PORT".to_string(), "18080".to_string());
        values.insert("NGINX_ALT_PORT".to_string(), "18081".to_string());
        write_run_env(root.path(), &values).unwrap();

        let build = |transport: Arc<dyn ComposeTransport>| {
            let mut ctx = make_ctx(root.path().to_path_buf(), transport, None);
            ctx.profile = profile.clone();
            if let Some(product) = product {
                ctx.env.insert("PRODUCT".to_string(), product.to_string());
            }
            ctx.compose_files = override_files.clone();
            ctx.stack_inspector = Some(Arc::new(FakeInspector {
                calls: Arc::new(Mutex::new(Vec::new())),
                running: true,
            }));
            ctx.teardown = Some(TeardownPolicy {
                enabled: true,
                scope: Some("per-run".to_string()),
            });
            ctx
        };

        let planned = nervature::provision_engine::plan_anideck(
            &build(capturing_fake().0 as Arc<dyn ComposeTransport>),
            nervature::provision_engine::WHITELIST_FALLBACK.to_string(),
        )
        .unwrap()
        .compose_files;
        assert_eq!(
            planned, expected,
            "{label}: the plan must carry the expected fileset, in order"
        );

        let (fake, requests) = capturing_fake();
        let outcome = execute_builtin(
            BuiltinAction::VerifyStack,
            &build(fake as Arc<dyn ComposeTransport>),
        )
        .unwrap();
        assert_eq!(outcome.code, Some(0));
        let recorded = requests.lock().unwrap();
        let captured_args: Vec<Vec<String>> =
            recorded.iter().map(|request| request.args.clone()).collect();
        assert_eq!(
            captured_args,
            [
                vec!["config".to_string(), "--quiet".to_string()],
                vec!["down".to_string(), "--remove-orphans".to_string()],
            ],
            "{label}: verify config then teardown down, exact argv"
        );
        for (request, expected_argv) in recorded.iter().zip(["config", "down"]) {
            assert_eq!(
                request.files, expected,
                "{label}: {expected_argv} must use the expected fileset"
            );
        }
    }
}

#[test]
fn incomplete_profile_fails_every_builtin_action_before_effects() {
    // One incomplete non-anideck profile must refuse ALL actions by name,
    // before any workspace artifact or transport call — including a
    // teardown policy that would otherwise fire `down` on the failure path.
    for action in [
        BuiltinAction::ProvisionStack,
        BuiltinAction::SyncStack,
        BuiltinAction::VerifyStack,
    ] {
        let root = tempfile::tempdir().unwrap();
        let (fake, requests) = capturing_fake();
        let mut ctx = make_ctx(
            root.path().to_path_buf(),
            fake as Arc<dyn ComposeTransport>,
            None,
        );
        ctx.env.insert("PRODUCT".to_string(), "plex".to_string());
        ctx.profile = Profile::default();
        ctx.teardown = Some(TeardownPolicy {
            enabled: true,
            scope: Some("containers_only".to_string()),
        });

        let err = execute_builtin(action, &ctx)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("profile incomplete in manifest"),
            "{action:?} must name the refusal: {err}"
        );
        assert!(err.contains("plex"), "{action:?}: {err}");
        assert!(
            requests.lock().unwrap().is_empty(),
            "{action:?} must not reach the transport (no config, no up, no down)"
        );
        // No run artifact of any kind: no env, no summary, no events, no
        // checkout — the refusal precedes every effect.
        assert!(!root.path().join(".env").exists(), "{action:?}");
        assert!(
            !root.path().join(".provision-failure.json").exists(),
            "{action:?} must not persist a summary for a pre-effect refusal"
        );
        assert!(!root.path().join("events.json").exists(), "{action:?}");
        assert!(!root.path().join("anideck").exists(), "{action:?}");
    }
}

#[test]
fn unknown_product_is_refused_by_name_before_side_effects() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert("PRODUCT".to_string(), "emby".to_string());
    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("unknown product"), "must name the refusal: {err}");
    assert!(err.contains("emby"), "must name the product: {err}");
    assert!(fake.requests.lock().unwrap().is_empty());
    assert!(!root.path().join(".env").exists());
}

#[test]
fn incomplete_plex_profile_is_refused_before_side_effects() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert("PRODUCT".to_string(), "plex".to_string());
    // The AniDeck declaration carries no plex execution data: plex has no
    // historical fallback, so the run must refuse by name.
    ctx.profile = Profile::default();

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("profile incomplete in manifest"),
        "must name the refusal: {err}"
    );
    assert!(err.contains("plex"), "must name the profile: {err}");
    assert!(
        err.contains("compose_files"),
        "must name the missing field: {err}"
    );
    // Negative: nothing was started — no env, no checkout, no transport.
    assert!(!root.path().join(".env").exists());
    assert!(!root.path().join("anideck").exists());
    assert!(fake.requests.lock().unwrap().is_empty());
}

/// Complete Plex declaration: the three fields the engine runs it with.
fn plex_profile() -> Profile {
    Profile {
        media_server: Some("plex".to_string()),
        anime: false,
        requires_secret: Some("plex_claim".to_string()),
        compose_files: vec![
            PathBuf::from("docker-compose.yml"),
            PathBuf::from("docker-compose.hub.yml"),
        ],
        conditional_compose_files: Vec::new(),
        stack_flavor: Some("plex".to_string()),
        nginx_base: Some("nginx/nginx.plex.conf".to_string()),
        image: None,
        access_label: None,
    }
}

#[test]
fn local_sync_cannot_target_production() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("STACK_DIR".to_string(), "/opt/stacks/anime2".to_string());
    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("production"), "must name production: {err}");
    assert!(fake.requests.lock().unwrap().is_empty());

    // Positive control: sync without a target stays inside the run root,
    // validates the generated artifacts and records the sync marker.
    let mut generated = BTreeMap::new();
    generated.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    generated.insert("NGINX_HTTP_PORT".to_string(), "8080".to_string());
    generated.insert("NGINX_ALT_PORT".to_string(), "8081".to_string());
    write_run_env(root.path(), &generated).unwrap();
    let ok_fake = succeed_transport();
    let ok_ctx = make_ctx(
        root.path().to_path_buf(),
        ok_fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    let outcome = execute_builtin(BuiltinAction::SyncStack, &ok_ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(ok_fake.requests.lock().unwrap().len(), 1);
    assert!(root.path().join(".provision-synced.json").exists());
}

#[test]
fn whitelist_derivation_from_route_table() {
    let with_default = "Iface\tDestination\tGateway\tFlags\neth0\t00000000\t0101A8C0\t0003\neth0\t0001A8C0\t00000000\t0001\n";
    assert_eq!(
        derive_whitelist(with_default, Some("192.168.1.10".parse().unwrap())),
        "127.0.0.1,::1,172.*,192.168.1.*"
    );
    // No default route -> documented fallback even with an address.
    assert_eq!(
        derive_whitelist(
            "eth0\t0001A8C0\t00000000\t0001\n",
            Some("192.168.1.10".parse().unwrap())
        ),
        WHITELIST_FALLBACK
    );
    // No proven LAN address -> fallback.
    assert_eq!(derive_whitelist(with_default, None), WHITELIST_FALLBACK);
}

#[test]
fn whitelist_with_allocated_subnet_replaces_generic_172() {
    let with_default = "Iface\tDestination\tGateway\tFlags\neth0\t00000000\t0101A8C0\t0003\n";
    let lan = Some("192.168.1.10".parse().unwrap());
    let subnet = CidrV4::parse("172.20.0.0/16").unwrap();
    let whitelist = derive_whitelist_for_subnet(with_default, lan, Some(&subnet));
    // Positive: loopback + allocated /16 prefix + physical LAN /24 prefix.
    assert_eq!(
        whitelist,
        "127.0.0.1,::1,172.20.*,192.168.1.*"
    );
    // Negative: the generic 172.* is gone and the LAN is never widened to
    // a broad 192.168.*.
    assert!(!whitelist.contains(",172.*"), "generic 172.* remains: {whitelist}");
    assert!(
        !whitelist.contains("192.168.*"),
        "broad 192.168.* must not appear: {whitelist}"
    );
    // Without a proven LAN the allocated prefix still stands alone.
    assert_eq!(
        derive_whitelist_for_subnet(with_default, None, Some(&subnet)),
        "127.0.0.1,::1,172.20.*"
    );
    // Without an allocated subnet the legacy fallback stays untouched.
    assert_eq!(
        derive_whitelist_for_subnet(with_default, lan, None),
        "127.0.0.1,::1,172.*,192.168.1.*"
    );
}

#[test]
fn provision_with_allocated_subnet_exports_it_and_derives_whitelist() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    let subnet = CidrV4::parse("172.21.0.0/16").unwrap();
    ctx.media_net_subnet = Some(subnet);
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert_eq!(values["MEDIA_NET_SUBNET"], "172.21.0.0/16");
    assert!(
        values["WHITELIST"].starts_with("127.0.0.1,::1,172.21.*"),
        "allocated subnet prefix must lead the whitelist: {}",
        values["WHITELIST"]
    );
    assert!(
        !values["WHITELIST"].contains(",172.*"),
        "generic 172.* must not survive an allocated subnet: {}",
        values["WHITELIST"]
    );
    let settings =
        std::fs::read_to_string(root.path().join("transmission/config/settings.json")).unwrap();
    assert!(settings.contains(&values["WHITELIST"]));
    // All compose calls carry MEDIA_NET_SUBNET in their env.
    let recorded = fake.requests.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    for request in recorded.iter() {
        assert_eq!(
            request.env.get("MEDIA_NET_SUBNET").map(String::as_str),
            Some("172.21.0.0/16")
        );
    }
}

struct FakeProber {
    urls: Arc<Mutex<Vec<String>>>,
    healthy: bool,
}

impl HealthProber for FakeProber {
    fn healthy(&self, url: &str) -> bool {
        self.urls.lock().unwrap().push(url.to_string());
        self.healthy
    }
}

/// Prober that fails the first N probes per URL, then succeeds.
struct FlakyProber {
    fail_first: BTreeMap<String, usize>,
    counts: Arc<Mutex<BTreeMap<String, usize>>>,
}

impl HealthProber for FlakyProber {
    fn healthy(&self, url: &str) -> bool {
        let mut counts = self.counts.lock().unwrap();
        let entry = counts.entry(url.to_string()).or_insert(0);
        *entry += 1;
        let seen = *entry;
        seen > self.fail_first.get(url).copied().unwrap_or(0)
    }
}

fn verify_ctx_with_ports(root: &Path) -> BuiltinCtx {
    let mut values = BTreeMap::new();
    values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-99".to_string(),
    );
    values.insert("NGINX_HTTP_PORT".to_string(), "18080".to_string());
    values.insert("NGINX_ALT_PORT".to_string(), "18081".to_string());
    write_run_env(root, &values).unwrap();
    let fake = succeed_transport();
    make_ctx(root.to_path_buf(), fake as Arc<dyn ComposeTransport>, None)
}

#[test]
fn verify_retries_each_port_until_healthy_within_shared_deadline() {
    let root = tempfile::tempdir().unwrap();
    let ctx = verify_ctx_with_ports(root.path());
    let alt_url = "http://127.0.0.1:18081/".to_string();
    let counts = Arc::new(Mutex::new(BTreeMap::new()));
    let prober = FlakyProber {
        fail_first: BTreeMap::from([(alt_url.clone(), 3)]),
        counts: Arc::clone(&counts),
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    let counts = counts.lock().unwrap();
    assert_eq!(counts.get("http://127.0.0.1:18080/"), Some(&1));
    assert_eq!(counts.get(&alt_url), Some(&4), "3 misses then healthy");
    assert!(outcome.output.contains("ok http://127.0.0.1:18081/"));
}

#[test]
fn verify_never_healthy_fails_named_at_ceiling_with_bounded_probes() {
    let root = tempfile::tempdir().unwrap();
    let mut ctx = verify_ctx_with_ports(root.path());
    ctx.env
        .insert("VERIFY_TIMEOUT_SECS".to_string(), "1".to_string());
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: false,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(1));
    assert!(outcome.output.contains("FAIL http://127.0.0.1:18080/"));
    assert!(outcome.output.contains("FAIL http://127.0.0.1:18081/"));
    // Shared 1s deadline, round-robin: both ports probe at t=0 and at
    // t~=1s (2 each) — neither port starves the other of the window.
    let urls = urls.lock().unwrap();
    assert_eq!(
        urls.iter()
            .filter(|url| url.as_str() == "http://127.0.0.1:18080/")
            .count(),
        2
    );
    assert_eq!(
        urls.iter()
            .filter(|url| url.as_str() == "http://127.0.0.1:18081/")
            .count(),
        2
    );
}

/// Prober that fails the first N probes per URL and records the exact
/// probe order (the round-robin discriminator).
struct RecordingFlakyProber {
    fail_first: BTreeMap<String, usize>,
    order: Arc<Mutex<Vec<String>>>,
}

impl HealthProber for RecordingFlakyProber {
    fn healthy(&self, url: &str) -> bool {
        let mut order = self.order.lock().unwrap();
        order.push(url.to_string());
        let seen = order.iter().filter(|seen| seen.as_str() == url).count();
        seen > self.fail_first.get(url).copied().unwrap_or(0)
    }
}

#[test]
fn verify_probes_round_robin_until_both_ports_settle() {
    // Timing v2: http needs 5 probes, alt needs 2, under one shared
    // deadline. Round-robin order interleaves them (alt settles on
    // round 2 and is never re-probed); sequential probing would drain
    // the http loop first and only then touch alt.
    let root = tempfile::tempdir().unwrap();
    let ctx = verify_ctx_with_ports(root.path());
    let http_url = "http://127.0.0.1:18080/".to_string();
    let alt_url = "http://127.0.0.1:18081/".to_string();
    let order = Arc::new(Mutex::new(Vec::new()));
    let prober = RecordingFlakyProber {
        fail_first: BTreeMap::from([(http_url.clone(), 4), (alt_url.clone(), 1)]),
        order: Arc::clone(&order),
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        *order.lock().unwrap(),
        [
            http_url.clone(),
            alt_url.clone(),
            http_url.clone(),
            alt_url.clone(),
            http_url.clone(),
            http_url.clone(),
            http_url.clone(),
        ],
        "rounds interleave until each port settles exactly once"
    );
}

#[test]
fn verify_invalid_timeout_env_bails_before_probing() {
    let root = tempfile::tempdir().unwrap();
    let mut ctx = verify_ctx_with_ports(root.path());
    ctx.env
        .insert("VERIFY_TIMEOUT_SECS".to_string(), "abc".to_string());
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let err = verify_stack_with(&ctx, &prober).unwrap_err().to_string();
    assert!(
        err.contains("VERIFY_TIMEOUT_SECS"),
        "invalid timeout must be named: {err}"
    );
    assert!(urls.lock().unwrap().is_empty(), "bail before any probe");
}

#[test]
fn verify_ignores_stale_loopback_sonarr_base_with_old_port() {
    // C-alpha RED: a preserved destination SONARR_BASE loopback whose
    // port predates this destination's NGINX_ALT_PORT must not hijack
    // verify_url for both probe lines — both probes derive from the
    // .env ports, never the stale seed allocation number.
    let root = tempfile::tempdir().unwrap();
    let mut values = BTreeMap::new();
    values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-99".to_string(),
    );
    values.insert("NGINX_HTTP_PORT".to_string(), "18280".to_string());
    values.insert("NGINX_ALT_PORT".to_string(), "18281".to_string());
    values.insert(
        "SONARR_BASE".to_string(),
        "http://127.0.0.1:32565".to_string(),
    );
    write_run_env(root.path(), &values).unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        *urls.lock().unwrap(),
        [
            "http://127.0.0.1:18280/".to_string(),
            "http://127.0.0.1:18281/".to_string()
        ],
        "stale override port must never be probed or displayed"
    );
}

#[test]
fn verify_keeps_loopback_sonarr_base_override_when_port_matches_alt() {
    // C-alpha negative lock: a loopback SONARR_BASE whose port equals
    // NGINX_ALT_PORT keeps today's verbatim override behavior.
    let root = tempfile::tempdir().unwrap();
    let mut values = BTreeMap::new();
    values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-99".to_string(),
    );
    values.insert("NGINX_HTTP_PORT".to_string(), "18280".to_string());
    values.insert("NGINX_ALT_PORT".to_string(), "18281".to_string());
    values.insert(
        "SONARR_BASE".to_string(),
        "http://127.0.0.1:18281".to_string(),
    );
    write_run_env(root.path(), &values).unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        *urls.lock().unwrap(),
        [
            "http://127.0.0.1:18281".to_string(),
            "http://127.0.0.1:18281".to_string()
        ],
        "matching-port override stays verbatim for both lines"
    );
}

#[test]
fn verify_reads_ports_from_generated_env() {
    let root = tempfile::tempdir().unwrap();
    let mut values = BTreeMap::new();
    values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-99".to_string(),
    );
    values.insert("NGINX_HTTP_PORT".to_string(), "18080".to_string());
    values.insert("NGINX_ALT_PORT".to_string(), "18081".to_string());
    write_run_env(root.path(), &values).unwrap();

    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    // Pin the retry window to zero: this test keeps asserting the
    // single-probe semantics (exactly one probe per port).
    ctx.env
        .insert("VERIFY_TIMEOUT_SECS".to_string(), "0".to_string());
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    // The prober saw the generated ports — never the fixed prod defaults.
    assert_eq!(
        *urls.lock().unwrap(),
        [
            "http://127.0.0.1:18080/".to_string(),
            "http://127.0.0.1:18081/".to_string()
        ]
    );

    // Unhealthy endpoint -> outcome 1 with a summary carrying those ports.
    let failing = FakeProber {
        urls: Arc::new(Mutex::new(Vec::new())),
        healthy: false,
    };
    let outcome = verify_stack_with(&ctx, &failing).unwrap();
    assert_eq!(outcome.code, Some(1));
    let text = std::fs::read_to_string(root.path().join(".provision-failure.json")).unwrap();
    assert!(text.contains("media-stack-99"), "summary project: {text}");
    assert!(
        text.contains("18080") && text.contains("18081"),
        "summary ports: {text}"
    );
}

#[test]
fn verify_without_generated_env_fails_by_name() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let prober = FakeProber {
        urls: Arc::new(Mutex::new(Vec::new())),
        healthy: true,
    };
    let err = verify_stack_with(&ctx, &prober).unwrap_err().to_string();
    assert!(
        err.contains(".env"),
        "error must name the missing env: {err}"
    );
}

#[test]
fn provision_uses_the_published_image_and_creates_no_app_checkout() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );

    // ANTES: fresh run root, no checkout artifact, no env.
    assert!(!root.path().join("anideck").exists());
    assert!(!root.path().join(".env").exists());

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DEPOIS (positivo): the manifest image is the one compose interpolates.
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert_eq!(values["ANIME"], "1");
    assert_eq!(values["ANIME_IMAGE"], MANIFEST_IMAGE);
    // DEPOIS (negativo): no checkout dir, no staging, no repo/dir keys.
    assert!(!root.path().join("anideck").exists());
    assert!(!root.path().join("anideck.cloning").exists());
    assert!(!values.contains_key("ANIME_DIR"));
    assert!(!values.contains_key("ANIME_REPO"));
    assert!(!outcome.output.contains("checkout"));
    // The published image means compose pulls: no build flag anywhere.
    let recorded = fake.requests.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[2].args, ["up", "-d"]);
    for req in recorded.iter() {
        assert!(
            !req.args.iter().any(|arg| arg == "--build"),
            "the engine must never pass --build: {:?}",
            req.args
        );
    }
}

#[test]
fn context_image_override_wins_over_the_manifest_image() {
    let root = tempfile::tempdir().unwrap();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        succeed_transport() as Arc<dyn ComposeTransport>,
        None,
    );
    assert_eq!(ctx.profile.image.as_deref(), Some(MANIFEST_IMAGE));

    // Direct override outranks the manifest declaration.
    ctx.env.insert(
        "ANIME_IMAGE".to_string(),
        "ghcr.io/ravileal/anideck-api:pin-1".to_string(),
    );
    let plan = plan_anideck(&ctx, WHITELIST_FALLBACK.to_string()).unwrap();
    assert_eq!(plan.image(), Some(MANIFEST_IMAGE));
    let values = build_anideck_env(&ctx, &plan).unwrap();
    assert_eq!(values["ANIME_IMAGE"], "ghcr.io/ravileal/anideck-api:pin-1");

    // The pipeline input spelling outranks the direct one.
    ctx.env.insert(
        "EVENT_HUB_INPUT_ANIME_IMAGE".to_string(),
        "ghcr.io/ravileal/anideck-api:pin-2".to_string(),
    );
    let values = build_anideck_env(&ctx, &plan).unwrap();
    assert_eq!(values["ANIME_IMAGE"], "ghcr.io/ravileal/anideck-api:pin-2");
}

#[test]
fn anideck_without_image_or_override_fails_named_before_any_compose() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    // Manifest without `image`, context without override: no build fallback.
    ctx.profile.image = None;

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("profile anideck requires an image"),
        "error must name the missing image: {err}"
    );
    // ANTES/DURANTE: nothing reached compose, no env, no checkout.
    assert!(fake.requests.lock().unwrap().is_empty());
    assert!(!root.path().join(".env").exists());
    assert!(!root.path().join("anideck").exists());
    // The failure persists the named error in the run summary.
    let text = std::fs::read_to_string(root.path().join(".provision-failure.json"))
        .expect("the missing image must persist a summary");
    assert!(text.contains("provision_stack"), "summary action: {text}");
    assert!(text.contains("requires an image"), "summary tail: {text}");
}

#[test]
fn preserved_default_vpn_conf_is_replaced_by_fresh_registration() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("vpn")).unwrap();
    std::fs::write(root.path().join("vpn/warp.conf"), "stale-preserved\n").unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    // DEPOIS: o conf preservado do clone nao chega ao up — quem esta no
    // disco e' a identidade fresca que o runner de registro escreveu.
    assert_eq!(
        std::fs::read_to_string(root.path().join("vpn/warp.conf")).unwrap(),
        "STUB-WARP-CONF\n"
    );
    assert!(
        outcome.output.contains("stale"),
        "output must name the stale removal: {}",
        outcome.output
    );
}

#[test]
fn fresh_registration_failure_with_preserved_conf_fails_before_up() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("vpn")).unwrap();
    std::fs::write(root.path().join("vpn/warp.conf"), "stale-preserved\n").unwrap();
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.argv_runner = Some(Arc::new(FakeArgvRunner {
        calls: Arc::new(Mutex::new(Vec::new())),
        fail_render: false,
        fail_warp: true,
    }));

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("warp-register.py") && err.contains("warp boom"),
        "error must name the failed registration: {err}"
    );
    // Negativa: nenhum compose foi chamado (o stale nao sobe disfarcado).
    assert!(requests.lock().unwrap().is_empty());
    assert!(!root.path().join("vpn/warp.conf").exists());
}

#[test]
fn anideck_fileset_ends_with_nginx_conf_overlay() {
    use nervature::provision_engine::anideck_compose_files;
    let expected = |names: &[&str]| -> Vec<PathBuf> { names.iter().map(PathBuf::from).collect() };
    assert_eq!(
        anideck_compose_files(true),
        expected(&[
            "docker-compose.yml",
            "docker-compose.headless.yml",
            "docker-compose.hub.yml",
            "docker-compose.anime.yml",
            "docker-compose.vpn-gluetun.yml",
            "docker-compose.vpn-netns.yml",
            "docker-compose.nginx-conf.yml",
        ])
    );
    assert_eq!(
        anideck_compose_files(false),
        expected(&[
            "docker-compose.yml",
            "docker-compose.headless.yml",
            "docker-compose.hub.yml",
            "docker-compose.anime.yml",
            "docker-compose.nginx-conf.yml",
        ])
    );
    assert_eq!(
        anideck_compose_files(true).last().unwrap(),
        &PathBuf::from("docker-compose.nginx-conf.yml")
    );
}

#[test]
fn pipeline_input_product_wins_over_generic_product() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("nginx")).unwrap();
    std::fs::write(root.path().join("nginx/nginx.plex.conf"), "plex-base-conf\n").unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    // Both set: the pipeline input (plex) must win over the generic env.
    ctx.profile = plex_profile();
    ctx.env.insert("PRODUCT".to_string(), "anideck".to_string());
    ctx.env
        .insert("EVENT_HUB_INPUT_PRODUCT".to_string(), "plex".to_string());
    ctx.env
        .insert("PLEX_CLAIM".to_string(), "claim-input-wins".to_string());
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    {
        let recorded = fake.requests.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        assert_eq!(recorded[0].args, ["config", "--quiet"]);
        assert_eq!(recorded[1].args, ["up", "-d", "vpn"]);
        assert_eq!(recorded[2].args, ["up", "-d"]);
        assert_eq!(
            recorded[0].files,
            [
                PathBuf::from("docker-compose.yml"),
                PathBuf::from("docker-compose.hub.yml"),
                PathBuf::from("docker-compose.vpn-gluetun.yml"),
                PathBuf::from("docker-compose.vpn-netns.yml"),
                PathBuf::from("docker-compose.nginx-conf.yml"),
            ],
            "the plex declaration drives the fileset"
        );
    }
    assert!(
        !root.path().join("anideck").exists(),
        "the plex profile won: no anideck checkout"
    );

    // Inverse: input anideck wins over a generic plex and the anideck
    // profile runs (checkout + historical headless fileset).
    let fake2 = succeed_transport();
    let mut ctx2 = make_ctx(
        root.path().to_path_buf(),
        fake2.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx2.env.insert("PRODUCT".to_string(), "plex".to_string());
    ctx2.env
        .insert("EVENT_HUB_INPUT_PRODUCT".to_string(), "anideck".to_string());
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx2).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = fake2.requests.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[0].args, ["config", "--quiet"]);
    assert_eq!(recorded[1].args, ["up", "-d", "vpn"]);
    assert_eq!(recorded[2].args, ["up", "-d"]);
    assert_eq!(
        recorded[3].args,
        ["up", "-d", "--no-deps", "--force-recreate", "nginx"]
    );
    assert!(recorded[0]
        .files
        .contains(&PathBuf::from("docker-compose.headless.yml")));
}


fn jellyfin_profile() -> Profile {
    Profile {
        media_server: Some("jellyfin".to_string()),
        anime: false,
        requires_secret: None,
        compose_files: vec![
            PathBuf::from("docker-compose.jellyfin.yml"),
            PathBuf::from("docker-compose.hub.yml"),
        ],
        conditional_compose_files: Vec::new(),
        stack_flavor: Some("jellyfin".to_string()),
        nginx_base: Some("nginx/nginx.conf.jellyfin".to_string()),
        image: None,
        access_label: None,
    }
}

fn argv_calls(
    ctx: &mut BuiltinCtx,
) -> Arc<Mutex<Vec<(String, Vec<String>)>>> {
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.argv_runner = Some(Arc::new(FakeArgvRunner {
        calls: Arc::clone(&calls),
        fail_render: false,
        fail_warp: false,
    }));
    calls
}

/// Every regular file under the run root that carries `needle`.
fn files_carrying(root: &Path, needle: &str) -> Vec<PathBuf> {
    fn walk(dir: &Path, needle: &str, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                walk(&path, needle, found);
            } else if entry.file_type().unwrap().is_file()
                && std::fs::read_to_string(&path)
                    .unwrap_or_default()
                    .contains(needle)
            {
                found.push(path);
            }
        }
    }
    let mut found = Vec::new();
    walk(root, needle, &mut found);
    found
}

#[test]
fn plex_profile_runs_without_checkout_and_keeps_the_claim_in_the_run_env() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("nginx")).unwrap();
    std::fs::write(root.path().join("nginx/nginx.plex.conf"), "plex-base-conf\n").unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile = plex_profile();
    let calls = argv_calls(&mut ctx);
    ctx.env.insert("PRODUCT".to_string(), "plex".to_string());
    ctx.env
        .insert("PLEX_CLAIM".to_string(), "claim-plex-secret-42".to_string());
    // The seam spelling also stays out of every compose env.
    ctx.env.insert(
        "EVENT_HUB_INPUT_PLEX_CLAIM".to_string(),
        "claim-plex-secret-42".to_string(),
    );

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(!outcome.output.contains("claim-plex-secret-42"));

    // No checkout and no staging: the plex profile never clones AniDeck.
    assert!(!root.path().join("anideck").exists());
    assert!(!root.path().join("anideck.cloning").exists());

    // Events render: the profile flavor, and no anime block.
    {
        let recorded = calls.lock().unwrap();
        let render = recorded
            .iter()
            .find(|(_, args)| args.iter().any(|arg| arg.contains("events-render.py")))
            .expect("events render must run");
        let stack_index = render
            .1
            .iter()
            .position(|arg| arg == "--stack")
            .expect("--stack must be present");
        assert_eq!(render.1[stack_index + 1], "plex");
        for forbidden in ["--anime", "--without", "anideck"] {
            assert!(
                !render.1.iter().any(|arg| arg == forbidden),
                "plex render argv must not carry {forbidden}: {:?}",
                render.1
            );
        }
        assert!(
            !recorded
                .iter()
                .any(|(_, args)| args.iter().any(|arg| arg.contains("headless-render-conf.py"))),
            "plex must not run the headless nginx render"
        );
    }

    // The generated nginx conf is the manifest base, byte for byte.
    assert_eq!(
        std::fs::read_to_string(root.path().join("nginx/nginx.generated.conf")).unwrap(),
        "plex-base-conf\n"
    );
    assert!(!root.path().join("nginx/nginx.headless.conf").exists());

    // Exact fileset: declared base, vpn overlays (VPN defaults to
    // gluetun), nginx-conf last.
    {
        let recorded = fake.requests.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        assert_eq!(
            recorded[0].files,
            [
                PathBuf::from("docker-compose.yml"),
                PathBuf::from("docker-compose.hub.yml"),
                PathBuf::from("docker-compose.vpn-gluetun.yml"),
                PathBuf::from("docker-compose.vpn-netns.yml"),
                PathBuf::from("docker-compose.nginx-conf.yml"),
            ]
        );
        for req in recorded.iter() {
            assert!(
                !req.env.keys().any(|key| key.contains("PLEX_CLAIM")),
                "the claim key reached the compose process env"
            );
            assert!(
                !req.env.values().any(|value| value.contains("claim-plex-secret-42")),
                "the claim must not travel in the compose process env"
            );
            assert!(!req.args.iter().any(|arg| arg.contains("claim-plex-secret-42")));
        }
    }

    // The claim lives in the run `.env` as PLEX_TOKEN and nowhere else.
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert_eq!(values["PLEX_TOKEN"], "claim-plex-secret-42");
    assert!(!values.contains_key("ANIME"), "plex writes no anime block");
    assert!(!values.contains_key("ANIME_DATA"));
    let carriers = files_carrying(root.path(), "claim-plex-secret-42");
    assert_eq!(
        carriers,
        [root.path().join(".env")],
        "the run .env must be the only file carrying the claim"
    );
    assert!(!root.path().join(".provision-failure.json").exists());
}

#[test]
fn jellyfin_profile_uses_its_own_flavor_fileset_and_nginx_base() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("nginx")).unwrap();
    std::fs::write(
        root.path().join("nginx/nginx.conf.jellyfin"),
        "jellyfin-base-conf\n",
    )
    .unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile = jellyfin_profile();
    let calls = argv_calls(&mut ctx);
    ctx.env.insert("PRODUCT".to_string(), "jellyfin".to_string());
    ctx.env.insert("VPN".to_string(), "none".to_string());

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(!root.path().join("anideck").exists());

    {
        let recorded = calls.lock().unwrap();
        let render = recorded
            .iter()
            .find(|(_, args)| args.iter().any(|arg| arg.contains("events-render.py")))
            .expect("events render must run");
        let stack_index = render
            .1
            .iter()
            .position(|arg| arg == "--stack")
            .unwrap();
        assert_eq!(render.1[stack_index + 1], "jellyfin");
        assert!(!render.1.iter().any(|arg| arg == "--anime"));
    }
    {
        let recorded = fake.requests.lock().unwrap();
        assert_eq!(
            recorded[0].files,
            [
                PathBuf::from("docker-compose.jellyfin.yml"),
                PathBuf::from("docker-compose.hub.yml"),
                PathBuf::from("docker-compose.nginx-conf.yml"),
            ],
            "VPN=none keeps the vpn overlays out and nginx-conf last"
        );
        assert!(
            !recorded[0]
                .files
                .contains(&PathBuf::from("docker-compose.yml")),
            "the jellyfin base replaces the default compose file"
        );
        assert!(
            !recorded[0]
                .files
                .contains(&PathBuf::from("docker-compose.headless.yml")),
            "jellyfin never carries the headless overlay"
        );
    }
    assert_eq!(
        std::fs::read_to_string(root.path().join("nginx/nginx.generated.conf")).unwrap(),
        "jellyfin-base-conf\n"
    );
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert!(!values.contains_key("PLEX_TOKEN"));
    assert!(!values.contains_key("ANIME"));
}

#[test]
fn anideck_declared_fileset_wins_over_the_historical_default() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile = Profile {
        media_server: Some("anideck".to_string()),
        anime: true,
        compose_files: vec![
            PathBuf::from("docker-compose.yml"),
            PathBuf::from("docker-compose.custom.yml"),
        ],
        stack_flavor: Some("custom-flavor".to_string()),
        nginx_base: Some("nginx/nginx.conf".to_string()),
        image: Some(MANIFEST_IMAGE.to_string()),
        ..Profile::default()
    };
    let calls = argv_calls(&mut ctx);
    ctx.env.insert("VPN".to_string(), "none".to_string());

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(!root.path().join("anideck").exists());
    {
        let recorded = fake.requests.lock().unwrap();
        assert_eq!(
            recorded[0].files,
            [
                PathBuf::from("docker-compose.yml"),
                PathBuf::from("docker-compose.custom.yml"),
                PathBuf::from("docker-compose.nginx-conf.yml"),
            ],
            "a declared base replaces the historical chain, overlays still appended"
        );
    }
    {
        let recorded = calls.lock().unwrap();
        let render = recorded
            .iter()
            .find(|(_, args)| args.iter().any(|arg| arg.contains("events-render.py")))
            .unwrap();
        let stack_index = render.1.iter().position(|arg| arg == "--stack").unwrap();
        assert_eq!(render.1[stack_index + 1], "custom-flavor");
        // anime: true keeps the anideck render block.
        assert!(render.1.iter().any(|arg| arg == "--anime"));
    }
}

#[test]
fn compose_request_never_carries_the_git_credential() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: String::new(),
        },
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("GITHUB_TOKEN".to_string(), "tok-for-compose".to_string());

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = requests.lock().unwrap();
    // config + tunnel pre-up + up + nginx recreate: no credential.
    assert_eq!(recorded.len(), 4);
    for req in recorded.iter() {
        assert!(!req.env.contains_key("GITHUB_TOKEN"));
        assert!(!req
            .env
            .values()
            .any(|value| value.contains("tok-for-compose")));
    }
    let req = &recorded[0];
    assert!(!req.env.contains_key("GITHUB_TOKEN"));
    assert!(
        !req.env
            .values()
            .any(|value| value.contains("tok-for-compose")),
        "credential leaked into compose env: {:?}",
        req.env.keys().collect::<Vec<_>>()
    );
    // The request carries the generated values instead.
    assert_eq!(
        req.env.get("COMPOSE_PROJECT_NAME").map(String::as_str),
        Some("media-stack-42")
    );
    assert_eq!(
        req.env.get("NGINX_HTTP_PORT").map(String::as_str),
        Some("8080")
    );
}

fn capturing_fake() -> (Arc<FakeTransport>, Arc<Mutex<Vec<ComposeRequest>>>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: String::new(),
        },
    });
    (fake, requests)
}

fn secret_ctx(root: &std::path::Path, transport: Arc<dyn ComposeTransport>) -> BuiltinCtx {
    let mut ctx = make_ctx(root.to_path_buf(), transport, None);
    ctx.env.insert(
        "GITHUB_TOKEN".to_string(),
        "tok-sync-verify-secret".to_string(),
    );
    ctx.env
        .insert("OTHER_SECRET".to_string(), "other-secret-value".to_string());
    ctx.env.insert("EXAMPLE".to_string(), "legit-1".to_string());
    ctx
}

fn assert_request_sanitized(req: &ComposeRequest, secrets: &[&str]) {
    assert!(
        !req.env.contains_key("GITHUB_TOKEN"),
        "GITHUB_TOKEN reached compose: {:?}",
        req.env.keys().collect::<Vec<_>>()
    );
    assert!(
        !req.env.contains_key("OTHER_SECRET"),
        "OTHER_SECRET reached compose"
    );
    for secret in secrets {
        assert!(
            !req.env.values().any(|value| value.contains(secret)),
            "secret value leaked into compose env"
        );
    }
}

#[test]
fn sync_request_carries_no_credential() {
    let root = tempfile::tempdir().unwrap();
    // Sync validates the generated artifacts first: seed a generated .env
    // (legitimate EXAMPLE there reaches compose through the file branch).
    let mut generated = BTreeMap::new();
    generated.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    generated.insert("NGINX_HTTP_PORT".to_string(), "8080".to_string());
    generated.insert("NGINX_ALT_PORT".to_string(), "8081".to_string());
    generated.insert("EXAMPLE".to_string(), "legit-1".to_string());
    write_run_env(root.path(), &generated).unwrap();
    let (fake, requests) = capturing_fake();
    let ctx = secret_ctx(root.path(), fake as Arc<dyn ComposeTransport>);

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_request_sanitized(
        &recorded[0],
        &["tok-sync-verify-secret", "other-secret-value"],
    );
    // Legitimate variables still reach compose.
    assert_eq!(
        recorded[0].env.get("EXAMPLE").map(String::as_str),
        Some("legit-1")
    );
}

#[test]
fn verify_request_carries_no_credential() {
    let root = tempfile::tempdir().unwrap();
    let (fake, requests) = capturing_fake();
    let ctx = secret_ctx(root.path(), fake as Arc<dyn ComposeTransport>);

    // No generated .env: the act transport call still happens (and is
    // captured) before the verify hook fails naming the missing .env.
    let err = execute_builtin(BuiltinAction::VerifyStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(".env"),
        "verify must name the missing env: {err}"
    );
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_request_sanitized(
        &recorded[0],
        &["tok-sync-verify-secret", "other-secret-value"],
    );
    assert_eq!(
        recorded[0].env.get("EXAMPLE").map(String::as_str),
        Some("legit-1")
    );
}

fn closed_port() -> u16 {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

#[test]
fn sync_and_verify_requests_from_generated_env_carry_no_secret() {
    let root = tempfile::tempdir().unwrap();
    let http_port = closed_port();
    let mut alt_port = closed_port();
    while alt_port == http_port {
        alt_port = closed_port();
    }
    // Generated-file branch, with a token planted in the file itself:
    // compose must still never see it.
    let mut values = BTreeMap::new();
    values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    values.insert("NGINX_HTTP_PORT".to_string(), http_port.to_string());
    values.insert("NGINX_ALT_PORT".to_string(), alt_port.to_string());
    values.insert(
        "GITHUB_TOKEN".to_string(),
        "planted-in-env-file".to_string(),
    );
    write_run_env(root.path(), &values).unwrap();

    // Sync over the generated env.
    let (fake, requests) = capturing_fake();
    let ctx = secret_ctx(root.path(), fake as Arc<dyn ComposeTransport>);
    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    {
        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_request_sanitized(
            &recorded[0],
            &[
                "tok-sync-verify-secret",
                "other-secret-value",
                "planted-in-env-file",
            ],
        );
        assert_eq!(
            recorded[0]
                .env
                .get("COMPOSE_PROJECT_NAME")
                .map(String::as_str),
            Some("media-stack-42")
        );
        assert_eq!(
            recorded[0].env.get("NGINX_HTTP_PORT").map(String::as_str),
            Some(http_port.to_string().as_str())
        );
    }

    // Verify over the generated env: closed ports -> unhealthy outcome 1,
    // with the captured request sanitized the same way.
    let (fake2, requests2) = capturing_fake();
    let mut ctx2 = secret_ctx(root.path(), fake2 as Arc<dyn ComposeTransport>);
    ctx2.env
        .insert("VERIFY_TIMEOUT_SECS".to_string(), "0".to_string());
    let outcome = execute_builtin(BuiltinAction::VerifyStack, &ctx2).unwrap();
    assert_eq!(outcome.code, Some(1));
    let recorded = requests2.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_request_sanitized(
        &recorded[0],
        &[
            "tok-sync-verify-secret",
            "other-secret-value",
            "planted-in-env-file",
        ],
    );
    assert_eq!(
        recorded[0].env.get("NGINX_ALT_PORT").map(String::as_str),
        Some(alt_port.to_string().as_str())
    );
}

// ---------------------------------------------------------------------------
// Whole-branch review: seam inputs, teardown, scoped token, remaining gaps
// ---------------------------------------------------------------------------

use nervature::provision_engine::{
    builtin_action_for_stage, resolve_seam_plan, run_timed_blocking, ActionOutcome,
};
use nervature::provision_spec::{Product, ProvisionSpec, TeardownPolicy};

#[test]
fn stage_action_field_wins_and_unknown_action_errors() {
    // Explicit action wins over a legacy command name.
    assert_eq!(
        builtin_action_for_stage(Some("verify_stack"), "pipeline-provision-stack").unwrap(),
        Some(BuiltinAction::VerifyStack)
    );
    // Compatibility fallback: exact builtin name in command still dispatches.
    assert_eq!(
        builtin_action_for_stage(None, "sync_stack").unwrap(),
        Some(BuiltinAction::SyncStack)
    );
    // Blank action counts as undeclared and falls back to command.
    assert_eq!(
        builtin_action_for_stage(Some("  "), "provision_stack").unwrap(),
        Some(BuiltinAction::ProvisionStack)
    );
    // Unknown explicit action is a named error, never legacy fallthrough.
    let err = builtin_action_for_stage(Some("destroy_stack"), "pipeline-provision-stack")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("destroy_stack"),
        "error must name the action: {err}"
    );
    // Plain legacy command stays legacy.
    assert_eq!(
        builtin_action_for_stage(None, "pipeline-provision-stack").unwrap(),
        None
    );
}

#[test]
fn stack_input_reaches_the_profile_and_media_dir_reaches_env() {
    // STACK=plex (legacy input name, as the seam receives it) must reach
    // the profile decision: the plex declaration drives the fileset.
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("nginx")).unwrap();
    std::fs::write(
        root.path().join("nginx/nginx.plex.conf"),
        "plex-base-conf\n",
    )
    .unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.profile = plex_profile();
    ctx.env
        .insert("EVENT_HUB_INPUT_STACK".to_string(), "plex".to_string());
    ctx.env
        .insert("PLEX_CLAIM".to_string(), "claim-from-stack-input".to_string());
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    {
        let recorded = fake.requests.lock().unwrap();
        assert_eq!(recorded[0].files[0], PathBuf::from("docker-compose.yml"));
        assert_eq!(
            recorded[0].files,
            [
                PathBuf::from("docker-compose.yml"),
                PathBuf::from("docker-compose.hub.yml"),
                PathBuf::from("docker-compose.vpn-gluetun.yml"),
                PathBuf::from("docker-compose.vpn-netns.yml"),
                PathBuf::from("docker-compose.nginx-conf.yml"),
            ],
            "the plex declaration drives the fileset"
        );
        assert_eq!(
            recorded[0].files.last(),
            Some(&PathBuf::from("docker-compose.nginx-conf.yml"))
        );
    }
    assert!(
        !root.path().join("anideck").exists(),
        "plex runs without an anideck checkout"
    );
    let generated =
        std::fs::read_to_string(root.path().join("nginx/nginx.generated.conf")).unwrap();
    assert_eq!(generated, "plex-base-conf\n");

    // MEDIA_DIR resolved from the pipeline input is written to the .env,
    // with DOWNLOAD_DIR derived from it.
    let fake2 = succeed_transport();
    let mut ctx2 = make_ctx(
        root.path().to_path_buf(),
        fake2 as Arc<dyn ComposeTransport>,
        None,
    );
    // A tempdir media path (not a fictional absolute): the engine now
    // creates the resolved MEDIA_DIR/DOWNLOAD_DIR before up.
    let input_media = root.path().join("input-media");
    ctx2.env.insert(
        "EVENT_HUB_INPUT_MEDIA_DIR".to_string(),
        input_media.to_string_lossy().into_owned(),
    );
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx2).unwrap();
    assert_eq!(outcome.code, Some(0));
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert_eq!(values["MEDIA_DIR"], input_media.to_string_lossy().into_owned());
    assert_eq!(
        values["DOWNLOAD_DIR"],
        input_media.join("downloads").to_string_lossy().into_owned()
    );
    assert!(input_media.join("downloads").is_dir());
}

const SEAM_SPEC_YAML: &str = r#"schema: provision/v1
inputs:
  media_dir:
    type: text
    required: true
    default: $cwd
  product:
    type: select
    required: true
    default: anideck
    options: [anideck, plex, jellyfin]
  lan_domain:
    type: text
    required: false
  plex_claim:
    type: secret
    required: false
    when: product=plex
profiles:
  anideck:
    media_server: anideck
    anime: true
  plex:
    media_server: plex
    anime: false
    requires_secret: plex_claim
    compose_files:
      - docker-compose.yml
      - docker-compose.hub.yml
    stack_flavor: plex
    nginx_base: nginx/nginx.conf
execution:
  isolation: per-run
  project_name: media-stack-{run_id}
  ports:
    http:
      preferred: 18080
      fallback: next-free
    alt:
      preferred: 18090
      fallback: next-free
  teardown:
    enabled: true
    scope: containers_only
environments:
  local:
    stack_dir: null
    project_name: null
  anime2:
    stack_dir: /opt/stacks/anime2
    project_name: custom-stack
stages:
  - name: provision
    action: provision_stack
    timeout_ms: 1800000
"#;

#[test]
fn seam_plan_respects_environment_and_manifest_preferences() {
    let spec = ProvisionSpec::parse(SEAM_SPEC_YAML).unwrap();
    let mut inputs = BTreeMap::new();
    inputs.insert("MEDIA_DIR".to_string(), "/data/media".to_string());

    // The validation clone is always ephemeral; the selected
    // environment's project name travels as destination identity only.
    // Manifest port preferences (not the old hardcoded 80/32560) drive
    // allocation.
    let planned = resolve_seam_plan(
        &spec,
        Some("anime2"),
        7,
        &inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap();
    assert_eq!(planned.project_name, "media-stack-7");
    assert_eq!(planned.http_preference, 18080);
    assert_eq!(planned.alt_preference, 18090);
    assert_eq!(planned.media_dir, PathBuf::from("/data/media"));
    assert_eq!(planned.product, Product::Anideck);
    assert_eq!(
        planned
            .teardown
            .as_ref()
            .map(|policy| policy.scope.as_deref()),
        Some(Some("containers_only"))
    );
    // The production sync destination comes from the selected environment.
    assert_eq!(
        planned.environment_stack_dir,
        Some(PathBuf::from("/opt/stacks/anime2"))
    );
    assert_eq!(
        planned.environment_project_name,
        Some("custom-stack".to_string())
    );

    // Without an environment: Task 2 local name, manifest prefs still apply.
    let local =
        resolve_seam_plan(&spec, None, 7, &inputs, std::path::Path::new("/workdir")).unwrap();
    assert_eq!(local.project_name, "media-stack-7");
    assert_eq!(local.http_preference, 18080);
    // No environment: no production destination (SyncStack stays local).
    assert_eq!(local.environment_stack_dir, None);
    assert_eq!(local.environment_project_name, None);

    // The STACK alias resolves the product through the manifest rules.
    let mut stack_inputs = BTreeMap::new();
    stack_inputs.insert("STACK".to_string(), "plex".to_string());
    stack_inputs.insert("PLEX_CLAIM".to_string(), "claim".to_string());
    let plex = resolve_seam_plan(
        &spec,
        None,
        9,
        &stack_inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap();
    assert_eq!(plex.product, Product::Plex);
}

#[test]
fn seam_plan_without_environment_uses_the_deterministic_stack_dir_template() {
    // Manifest without environments, destination template in execution.
    let templated = SEAM_SPEC_YAML
        .replace(
            "  project_name: media-stack-{run_id}\n",
            "  project_name: media-stack-{uuid8}\n  stack_dir: \"{media_dir}/media-stack-{uuid8}\"\n",
        );
    let templated = templated.replace(
        "environments:\n  local:\n    stack_dir: null\n    project_name: null\n  anime2:\n    stack_dir: /opt/stacks/anime2\n    project_name: custom-stack\n",
        "",
    );
    assert!(
        !templated.contains("environments:"),
        "fixture must not declare environments"
    );
    let spec = ProvisionSpec::parse(&templated).unwrap();
    let mut inputs = BTreeMap::new();
    inputs.insert("MEDIA_DIR".to_string(), "/data/media".to_string());

    // All three stages of the same run resolve the same destination identity.
    let provision = resolve_seam_plan(
        &spec,
        None,
        7,
        &inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap();
    let sync = resolve_seam_plan(
        &spec,
        None,
        7,
        &inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap();
    let verify = resolve_seam_plan(
        &spec,
        None,
        7,
        &inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap();
    assert_eq!(provision, sync);
    assert_eq!(sync, verify);

    let uuid8 = sha256("7:/data/media")[..8].to_string();
    assert_eq!(uuid8.len(), 8);
    assert!(uuid8.chars().all(|ch| ch.is_ascii_hexdigit()));
    assert_eq!(
        provision.environment_stack_dir,
        Some(PathBuf::from(format!("/data/media/media-stack-{uuid8}")))
    );
    assert_eq!(
        provision.environment_project_name,
        Some(format!("media-stack-{uuid8}"))
    );
    assert_eq!(
        provision.media_dir,
        PathBuf::from(format!("/data/media/media-stack-{uuid8}/media"))
    );
    assert_eq!(verify.media_dir, provision.media_dir);
    // Validation clone keeps the ephemeral run-based name, separate from
    // the destination identity.
    assert_eq!(provision.project_name, "media-stack-7");

    // Deterministic per run+media_dir: a different run or media dir differs.
    let other_run = resolve_seam_plan(
        &spec,
        None,
        8,
        &inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap();
    assert_ne!(
        other_run.environment_stack_dir,
        provision.environment_stack_dir
    );
    let mut other_inputs = BTreeMap::new();
    other_inputs.insert("MEDIA_DIR".to_string(), "/data/other".to_string());
    let other_media = resolve_seam_plan(
        &spec,
        None,
        7,
        &other_inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap();
    assert_ne!(
        other_media.environment_stack_dir,
        provision.environment_stack_dir
    );

    // A relative MEDIA_DIR cannot produce an absolute destination: fail closed.
    let mut relative_inputs = BTreeMap::new();
    relative_inputs.insert("MEDIA_DIR".to_string(), "relative/media".to_string());
    let err = resolve_seam_plan(
        &spec,
        None,
        7,
        &relative_inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("stack_dir") && err.contains("absolute"),
        "relative destination must fail by name: {err}"
    );
}

#[test]
fn production_sync_and_verify_target_the_templated_destination_identity() {
    // The destination comes from the seam plan (no environment selected),
    // and sync/verify share that same directory and project name.
    let templated = SEAM_SPEC_YAML
        .replace(
            "  project_name: media-stack-{run_id}\n",
            "  project_name: media-stack-{uuid8}\n  stack_dir: \"{media_dir}/media-stack-{uuid8}\"\n",
        )
        .replace(
            "environments:\n  local:\n    stack_dir: null\n    project_name: null\n  anime2:\n    stack_dir: /opt/stacks/anime2\n    project_name: custom-stack\n",
            "",
        );
    let spec = ProvisionSpec::parse(&templated).unwrap();
    let media = tempfile::tempdir().unwrap();
    let mut inputs = BTreeMap::new();
    inputs.insert(
        "MEDIA_DIR".to_string(),
        media.path().to_string_lossy().into_owned(),
    );
    let plan = resolve_seam_plan(&spec, None, 42, &inputs, std::path::Path::new("/workdir")).unwrap();
    let uuid8 = sha256(&format!("42:{}", media.path().display()))[..8].to_string();
    let destination = media.path().join(format!("media-stack-{uuid8}"));
    assert_eq!(
        plan.environment_stack_dir.as_deref(),
        Some(destination.as_path())
    );
    assert_eq!(
        plan.environment_project_name.as_deref(),
        Some(format!("media-stack-{uuid8}").as_str())
    );

    let root = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), &destination, 0, true);
    // Make the destination fresh: only the templated destination path remains.
    std::fs::remove_dir_all(&destination).unwrap();
    assert!(!destination.exists());
    ctx.env.insert(
        "ENVIRONMENT_PROJECT_NAME".to_string(),
        plan.environment_project_name.clone().unwrap(),
    );

    // ANTES: no destination, no backup manifest.
    assert!(!destination.join(".env").exists());
    assert!(!root.path().join(".provision-sync-backup.json").exists());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DEPOIS: fresh destination created with the templated project identity.
    let dest_values = read_run_env(&destination.join(".env")).unwrap();
    assert_eq!(
        dest_values["COMPOSE_PROJECT_NAME"],
        format!("media-stack-{uuid8}")
    );
    assert_eq!(
        dest_values["NAME_PREFIX"],
        format!("media-stack-{uuid8}-")
    );
    {
        let requests = harness.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].workspace_host, destination);
        assert_eq!(requests[0].project_name, format!("media-stack-{uuid8}"));
    }

    // VERIFY uses that same destination .env (destination project/ports),
    // never the ephemeral run workspace.
    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(!urls.lock().unwrap().is_empty());
}

#[test]
fn seam_plan_never_names_the_validation_clone_after_a_selected_environment() {
    // ENVU RED: even with a production environment selected, the project
    // the validation clone runs under stays the ephemeral per-run name;
    // the destination identity travels separately and the destination
    // stack dir still comes from the selected environment.
    let spec = ProvisionSpec::parse(SEAM_SPEC_YAML).unwrap();
    let mut inputs = BTreeMap::new();
    inputs.insert("MEDIA_DIR".to_string(), "/data/media".to_string());
    let planned = resolve_seam_plan(
        &spec,
        Some("anime2"),
        7,
        &inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap();
    assert_eq!(planned.project_name, "media-stack-7");
    assert_eq!(
        planned.environment_stack_dir,
        Some(PathBuf::from("/opt/stacks/anime2"))
    );
}

#[test]
fn seam_plan_refuses_an_unknown_environment_by_name() {
    // ENVU RED: a named environment the manifest does not declare must
    // fail closed at the seam, never degrade silently to a local run.
    let spec = ProvisionSpec::parse(SEAM_SPEC_YAML).unwrap();
    let err = resolve_seam_plan(
        &spec,
        Some("nope"),
        7,
        &BTreeMap::new(),
        std::path::Path::new("/workdir"),
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("nope"), "error must name the environment: {err}");
    assert!(
        err.contains("anime2"),
        "error must list the declared environments: {err}"
    );
}

#[test]
fn seam_plan_refuses_an_incomplete_profile_before_any_workspace() {
    // Same manifest with the plex execution triple stripped: the seam must
    // reject it before the caller prepares a run workspace (load_seam_plan
    // runs before RunWorkspace::prepare), so no directory is ever created.
    let incomplete = SEAM_SPEC_YAML.replace(
        "    compose_files:\n      - docker-compose.yml\n      - docker-compose.hub.yml\n    stack_flavor: plex\n    nginx_base: nginx/nginx.conf\n",
        "",
    );
    assert!(
        !incomplete.contains("docker-compose.hub.yml"),
        "fixture must drop the plex triple"
    );
    let spec = ProvisionSpec::parse(&incomplete).unwrap();
    let mut inputs = BTreeMap::new();
    inputs.insert("product".to_string(), "plex".to_string());
    inputs.insert("PLEX_CLAIM".to_string(), "claim".to_string());
    let err = resolve_seam_plan(&spec, None, 11, &inputs, std::path::Path::new("/workdir"))
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("profile incomplete in manifest"),
        "seam must name the refusal: {err}"
    );
    assert!(err.contains("plex"), "seam must name the product: {err}");
    assert!(
        err.contains("compose_files"),
        "seam must name the missing field: {err}"
    );

    // Negative: the same manifest resolves fine for anideck (historical
    // fallback), so the refusal is profile-specific, not manifest-wide.
    let mut anideck_inputs = BTreeMap::new();
    anideck_inputs.insert("product".to_string(), "anideck".to_string());
    let planned = resolve_seam_plan(
        &spec,
        None,
        12,
        &anideck_inputs,
        std::path::Path::new("/workdir"),
    )
    .unwrap();
    assert_eq!(planned.product, Product::Anideck);
}

#[test]
fn plan_is_read_only() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    // Plan with the profile-derived fileset (the fixture leaves the
    // override empty, like the production seam).
    ctx.compose_files.clear();
    let entries_before: Vec<_> = std::fs::read_dir(root.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    let plan = plan_anideck(&ctx, WHITELIST_FALLBACK.to_string()).unwrap();
    assert_eq!(
        plan.compose_files,
        nervature::provision_engine::anideck_compose_files(true)
    );
    assert_eq!(plan.http_port, 8080);
    assert_eq!(
        plan.compose_files.last().unwrap(),
        &PathBuf::from("docker-compose.nginx-conf.yml")
    );
    // Planning writes nothing: no .env, no marker, and the root listing
    // is exactly what the fixture seeded before the plan ran.
    assert!(!root.path().join(".env").exists());
    let entries_after: Vec<_> = std::fs::read_dir(root.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(entries_after, entries_before);
}

#[tokio::test]
async fn timed_blocking_names_action_and_project_on_timeout() {
    let err = run_timed_blocking(
        BuiltinAction::ProvisionStack,
        "media-stack-7",
        std::time::Duration::from_millis(100),
        || {
            std::thread::sleep(std::time::Duration::from_secs(5));
            Ok(ActionOutcome {
                code: Some(0),
                output: String::new(),
                summary_path: None,
                telemetry: Vec::new(),
            })
        },
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("provision_stack"),
        "error must name the action: {err}"
    );
    assert!(
        err.contains("media-stack-7"),
        "error must name the project: {err}"
    );
    assert!(err.contains("timed out"), "error must say timed out: {err}");
}

#[test]
fn sync_failure_without_generated_env_writes_summary() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(".env"),
        "error must name the missing env: {err}"
    );
    let text = std::fs::read_to_string(root.path().join(".provision-failure.json"))
        .expect("sync failure must persist a summary");
    assert!(text.contains("sync_stack"), "summary action: {text}");
    assert!(
        text.contains("\"section\": \"act\""),
        "summary section: {text}"
    );
}

struct FakeInspector {
    calls: Arc<Mutex<Vec<(String, u16)>>>,
    running: bool,
}

impl StackInspector for FakeInspector {
    fn port_running(&self, project: &str, host_port: u16) -> bool {
        self.calls
            .lock()
            .unwrap()
            .push((project.to_string(), host_port));
        self.running
    }
}

/// Inspector that reports a port not-running for its first N probes,
/// then running (recreate window flapping through the shared retry).
struct FlakyInspector {
    fail_first_by_port: BTreeMap<u16, usize>,
    calls: Arc<Mutex<Vec<(String, u16)>>>,
}

impl StackInspector for FlakyInspector {
    fn port_running(&self, project: &str, host_port: u16) -> bool {
        let mut calls = self.calls.lock().unwrap();
        calls.push((project.to_string(), host_port));
        let seen = calls.iter().filter(|(_, port)| *port == host_port).count();
        seen > self
            .fail_first_by_port
            .get(&host_port)
            .copied()
            .unwrap_or(0)
    }
}

#[test]
fn verify_inspector_retries_until_port_running_within_window() {
    let root = tempfile::tempdir().unwrap();
    let ctx = verify_ctx_with_ports(root.path());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let inspector = FlakyInspector {
        fail_first_by_port: BTreeMap::from([(18081u16, 2)]),
        calls: Arc::clone(&calls),
    };
    let outcome = verify_stack_with_inspector(&ctx, &inspector).unwrap();
    assert_eq!(outcome.code, Some(0));
    let calls = calls.lock().unwrap();
    assert_eq!(
        calls.iter().filter(|(_, port)| *port == 18080).count(),
        1,
        "http port probed once"
    );
    assert_eq!(
        calls.iter().filter(|(_, port)| *port == 18081).count(),
        3,
        "alt port: 2 misses then running"
    );
}

#[test]
fn green_verify_triggers_teardown_down() {
    let root = tempfile::tempdir().unwrap();
    let mut values = BTreeMap::new();
    values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    values.insert("NGINX_HTTP_PORT".to_string(), "18080".to_string());
    values.insert("NGINX_ALT_PORT".to_string(), "18081".to_string());
    write_run_env(root.path(), &values).unwrap();
    let (fake, requests) = capturing_fake();
    let inspector_calls = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.stack_inspector = Some(Arc::new(FakeInspector {
        calls: Arc::clone(&inspector_calls),
        running: true,
    }));
    ctx.teardown = Some(TeardownPolicy {
        enabled: true,
        scope: Some("per-run".to_string()),
    });

    let outcome = execute_builtin(BuiltinAction::VerifyStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(
        outcome.output.contains("teardown down ok"),
        "output: {}",
        outcome.output
    );
    // Inspector saw the generated ports under the generated project.
    assert_eq!(
        *inspector_calls.lock().unwrap(),
        [
            ("media-stack-42".to_string(), 18080),
            ("media-stack-42".to_string(), 18081),
        ]
    );
    let recorded = requests.lock().unwrap();
    let arg_sets: Vec<Vec<String>> = recorded.iter().map(|req| req.args.clone()).collect();
    assert_eq!(
        arg_sets,
        [
            vec!["config".to_string(), "--quiet".to_string()],
            vec!["down".to_string(), "--remove-orphans".to_string()],
        ]
    );
    // The legacy AniDeck profile (manifest without compose_files) resolves
    // the FULL historical fileset on verify and on teardown — never only
    // the overlays appended by the engine.
    let expected = nervature::provision_engine::anideck_compose_files(true);
    for request in recorded.iter() {
        assert_eq!(
            request.files, expected,
            "legacy anideck {:?} must use the full historical fileset",
            request.args
        );
        assert_eq!(
            request.files.first().unwrap(),
            &PathBuf::from("docker-compose.yml")
        );
    }
}

#[test]
fn legacy_anideck_sync_uses_the_full_historical_fileset() {
    let root = tempfile::tempdir().unwrap();
    let mut values = BTreeMap::new();
    values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    values.insert("NGINX_HTTP_PORT".to_string(), "18080".to_string());
    values.insert("NGINX_ALT_PORT".to_string(), "18081".to_string());
    // No COMPOSE_FILE: the sync fallback must resolve the profile fileset.
    write_run_env(root.path(), &values).unwrap();
    let (fake, requests) = capturing_fake();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        recorded[0].files,
        nervature::provision_engine::anideck_compose_files(true),
        "sync without COMPOSE_FILE must use the full historical fileset"
    );
}

#[test]
fn failure_with_containers_only_teardown_preserves_primary_error() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Fail {
            message: "boom primary".to_string(),
        },
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.teardown = Some(TeardownPolicy {
        enabled: true,
        scope: Some("containers_only".to_string()),
    });

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    // The primary error survives teardown (which also fails on this fake).
    assert!(
        err.contains("boom primary"),
        "primary error preserved: {err}"
    );
    let recorded = requests.lock().unwrap();
    let arg_sets: Vec<Vec<String>> = recorded.iter().map(|req| req.args.clone()).collect();
    assert_eq!(
        arg_sets,
        [
            vec!["config".to_string(), "--quiet".to_string()],
            vec!["down".to_string(), "--remove-orphans".to_string()],
        ]
    );
}

#[test]
fn provision_and_sync_success_do_not_teardown() {
    let root = tempfile::tempdir().unwrap();
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.teardown = Some(TeardownPolicy {
        enabled: true,
        scope: Some("per-run".to_string()),
    });

    // Provision success: config + tunnel pre-up + up + recreate, NO down.
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    {
        let recorded = requests.lock().unwrap();
        let arg_sets: Vec<Vec<String>> = recorded.iter().map(|req| req.args.clone()).collect();
        assert_eq!(
            arg_sets,
            [
                vec!["config".to_string(), "--quiet".to_string()],
                vec![
                    "up".to_string(),
                    "-d".to_string(),
                    "vpn".to_string(),
                ],
                vec!["up".to_string(), "-d".to_string()],
                vec![
                    "up".to_string(),
                    "-d".to_string(),
                    "--no-deps".to_string(),
                    "--force-recreate".to_string(),
                    "nginx".to_string(),
                ],
            ]
        );
    }

    // Sync success (over the .env provision just wrote): config only, NO down.
    let (fake2, requests2) = capturing_fake();
    let mut ctx2 = make_ctx(
        root.path().to_path_buf(),
        fake2 as Arc<dyn ComposeTransport>,
        None,
    );
    ctx2.teardown = Some(TeardownPolicy {
        enabled: true,
        scope: Some("per-run".to_string()),
    });
    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx2).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = requests2.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].args, ["config", "--quiet"]);
    assert!(root.path().join(".provision-synced.json").exists());
}

#[test]
fn sync_validation_failure_leaves_no_marker_but_writes_summary() {
    let root = tempfile::tempdir().unwrap();
    let mut values = BTreeMap::new();
    values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    values.insert("NGINX_HTTP_PORT".to_string(), "8080".to_string());
    values.insert("NGINX_ALT_PORT".to_string(), "8081".to_string());
    write_run_env(root.path(), &values).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Fail {
            message: "compose validation boom".to_string(),
        },
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("compose validation boom"),
        "primary error: {err}"
    );
    // The marker is recorded only after validation passes: none here.
    assert!(!root.path().join(".provision-synced.json").exists());
    // But the failure summary was persisted by the act.
    let text = std::fs::read_to_string(root.path().join(".provision-failure.json"))
        .expect("sync validation failure must persist a summary");
    assert!(text.contains("sync_stack"), "summary action: {text}");
    assert!(
        text.contains("compose validation boom"),
        "summary tail: {text}"
    );
    assert_eq!(requests.lock().unwrap().len(), 1);
}

struct FailingPublishedPorts;

impl PublishedPortSource for FailingPublishedPorts {
    fn published_ports(&self) -> anyhow::Result<std::collections::BTreeSet<u16>> {
        Err(anyhow::anyhow!("daemon unavailable"))
    }
}

struct FailingNetworkSubnets;

impl NetworkSubnetSource for FailingNetworkSubnets {
    fn existing_subnets(&self) -> anyhow::Result<Vec<CidrV4>> {
        Err(anyhow::anyhow!("daemon unavailable"))
    }
}

struct FakeNetworkSubnets(Vec<CidrV4>);

impl NetworkSubnetSource for FakeNetworkSubnets {
    fn existing_subnets(&self) -> anyhow::Result<Vec<CidrV4>> {
        Ok(self.0.clone())
    }
}

#[test]
fn network_subnet_failure_fails_closed_before_any_compose_call() {
    use nervature::provision_engine::apply_media_net_subnet;
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    let err = apply_media_net_subnet(&mut ctx, &FailingNetworkSubnets)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("network subnets"),
        "error must name the source: {err}"
    );
    assert!(
        err.contains("failing closed"),
        "error must say fail-closed: {err}"
    );
    // Nothing was allocated or sent: the seam aborts before the transport.
    assert!(fake.requests.lock().unwrap().is_empty());
    assert!(ctx.media_net_subnet.is_none());
}

#[test]
fn network_subnet_application_allocates_free_slash_24_from_fake_list() {
    use nervature::provision_engine::apply_media_net_subnet;
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let source = FakeNetworkSubnets(vec![
        CidrV4::parse("172.16.0.0/16").unwrap(),
        CidrV4::parse("172.17.5.0/24").unwrap(),
        CidrV4::parse("192.168.48.0/20").unwrap(),
    ]);
    apply_media_net_subnet(&mut ctx, &source).unwrap();
    assert_eq!(
        ctx.media_net_subnet.map(|net| net.to_string()),
        Some("172.18.0.0/16".to_string())
    );
}

#[test]
fn media_net_subnet_reuses_run_env_without_listing_or_allocating() {
    use nervature::provision_engine::{apply_media_net_subnet, write_run_env};
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let mut values = BTreeMap::new();
    values.insert("MEDIA_NET_SUBNET".to_string(), "172.19.0.0/16".to_string());
    write_run_env(root.path(), &values).unwrap();
    // A failing source proves the allocator/list is never touched on reuse.
    apply_media_net_subnet(&mut ctx, &FailingNetworkSubnets).unwrap();
    assert_eq!(
        ctx.media_net_subnet.map(|net| net.to_string()),
        Some("172.19.0.0/16".to_string())
    );
}

#[test]
fn media_net_subnet_allocates_when_run_env_has_no_subnet() {
    use nervature::provision_engine::{apply_media_net_subnet, write_run_env};
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let mut values = BTreeMap::new();
    values.insert("COMPOSE_PROJECT_NAME".to_string(), "media-stack-42".to_string());
    write_run_env(root.path(), &values).unwrap();
    let source = FakeNetworkSubnets(vec![CidrV4::parse("172.16.0.0/16").unwrap()]);
    apply_media_net_subnet(&mut ctx, &source).unwrap();
    assert_eq!(
        ctx.media_net_subnet.map(|net| net.to_string()),
        Some("172.17.0.0/16".to_string())
    );
}

#[test]
fn whitelist_prefix_follows_ten_pool_subnet() {
    let with_default = "Iface\tDestination\tGateway\tFlags\neth0\t00000000\t0101A8C0\t0003\n";
    let subnet = CidrV4::parse("10.20.0.0/16").unwrap();
    let whitelist = derive_whitelist_for_subnet(with_default, None, Some(&subnet));
    assert_eq!(whitelist, "127.0.0.1,::1,10.20.*");
    assert!(!whitelist.contains("172.*"), "generic 172.* must not appear: {whitelist}");
}

#[test]
fn published_ports_failure_fails_closed_before_any_compose_call() {
    use nervature::provision_engine::apply_published_ports;
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    let err = apply_published_ports(&mut ctx, &FailingPublishedPorts)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("published"),
        "error must name the source: {err}"
    );
    assert!(
        err.contains("failing closed"),
        "error must say fail-closed: {err}"
    );
    // Nothing was allocated or sent: the seam aborts before the transport.
    assert!(fake.requests.lock().unwrap().is_empty());
    assert!(ctx.published_ports.is_empty());
}

#[test]
fn absolute_custom_anime_data_dir_is_created_before_up() {
    let root = tempfile::tempdir().unwrap();
    let custom_data = root.path().join("elsewhere/anime-data");
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert(
        "ANIME_DATA".to_string(),
        custom_data.to_string_lossy().into_owned(),
    );
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(custom_data.is_dir(), "absolute custom ANIME_DATA must be created");
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert_eq!(
        values["ANIME_DATA"],
        custom_data.to_string_lossy().into_owned()
    );
    // The run-root default was not created instead.
    assert!(!root.path().join("anime-data").exists());
}

#[test]
#[cfg(unix)]
fn relative_bind_through_escaping_symlink_is_refused() {
    let root = tempfile::tempdir().unwrap();
    // The escape target lives in a separate tempdir, truly outside the run root.
    let outside_root = tempfile::tempdir().unwrap();
    let outside = outside_root.path().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::os::unix::fs::symlink(&outside, root.path().join("link-out")).unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("ANIME_DATA".to_string(), "link-out/subdir".to_string());
    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("escapes the run root"),
        "symlink escape must be refused by name: {err}"
    );
    assert!(!outside.join("subdir").exists(), "nothing may be created outside");
    assert!(fake.requests.lock().unwrap().is_empty());
    assert!(root.path().join(".provision-failure.json").exists());
}

#[test]
#[cfg(unix)]
fn relative_bind_through_internal_symlink_is_accepted() {
    let root = tempfile::tempdir().unwrap();
    let real = root.path().join("real-data");
    std::fs::create_dir_all(&real).unwrap();
    std::os::unix::fs::symlink(&real, root.path().join("link-in")).unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("ANIME_DATA".to_string(), "link-in/sub".to_string());
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(real.join("sub").is_dir(), "created through the internal symlink");
}

#[test]
fn cleanup_removes_only_recorded_missing_segments_deepest_first() {
    let root = tempfile::tempdir().unwrap();
    // Two nested levels recorded as missing before creation: both are
    // removed (deepest first), their pre-existing parent stays.
    let target = root.path().join("outside-target");
    let level1 = target.join("level1");
    let level2 = level1.join("level2");
    std::fs::create_dir_all(&level2).unwrap();
    let errors = remove_created_bind_segments(&[level2.clone(), level1.clone()]);
    assert!(errors.is_empty(), "cleanup errors: {errors:?}");
    assert!(!level2.exists() && !level1.exists());
    assert!(target.exists(), "the pre-existing parent is never a candidate");

    // A pre-existing segment on the path (not recorded) stays intact
    // with its content, while the recorded missing ones below it go.
    let pre = root.path().join("pre-existing");
    std::fs::create_dir_all(pre.join("new1/new2")).unwrap();
    std::fs::write(pre.join("keep.txt"), "keep me\n").unwrap();
    let errors = remove_created_bind_segments(&[
        pre.join("new1/new2"),
        pre.join("new1"),
    ]);
    assert!(errors.is_empty(), "cleanup errors: {errors:?}");
    assert!(pre.join("keep.txt").is_file());
    assert!(!pre.join("new1").exists());

    // Non-empty protection: remove_dir refuses, the failure is reported
    // (not swallowed) and the foreign content survives.
    let busy = root.path().join("busy");
    std::fs::create_dir_all(&busy).unwrap();
    std::fs::write(busy.join("foreign.txt"), "not ours to delete\n").unwrap();
    let errors = remove_created_bind_segments(&[busy.clone()]);
    assert_eq!(errors.len(), 1, "cleanup failure must be reported: {errors:?}");
    assert!(errors[0].contains("busy"), "error names the segment: {}", errors[0]);
    assert!(busy.join("foreign.txt").is_file());
}

#[test]
fn custom_hub_data_and_bootstrap_are_written_and_prepared() {
    let root = tempfile::tempdir().unwrap();
    let bootstrap_abs = root.path().join("my-bootstrap");
    std::fs::create_dir_all(&bootstrap_abs).unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("HUB_DATA".to_string(), "custom-hub-data".to_string());
    ctx.env.insert(
        "HUB_EXECUTOR_BOOTSTRAP_DIR".to_string(),
        bootstrap_abs.to_string_lossy().into_owned(),
    );
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    // The generated .env carries exactly the customized values compose
    // will interpolate — the same paths the bind pass prepared.
    let values = read_run_env(&root.path().join(".env")).unwrap();
    assert_eq!(values["HUB_DATA"], "custom-hub-data");
    assert_eq!(
        values["HUB_EXECUTOR_BOOTSTRAP_DIR"],
        bootstrap_abs.to_string_lossy().into_owned()
    );
    assert!(root.path().join("custom-hub-data").is_dir());
    assert!(!root.path().join("hub-data").exists());
    assert!(bootstrap_abs.is_dir());
}

#[test]
fn relative_bind_escape_is_refused_and_creates_nothing_outside() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().join("ws"),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("ANIME_DATA".to_string(), "../escape".to_string());
    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("escapes the run root"),
        "escape must be refused by name: {err}"
    );
    assert!(fake.requests.lock().unwrap().is_empty());
    assert!(!root.path().join("escape").exists(), "nothing created outside the run root");
    assert!(root.path().join("ws/.provision-failure.json").exists());
}

// ---------------------------------------------------------------------------
// Production sync: destination via environment, backup/rollback, rebuild
// and restart through typed seams (no Docker daemon, no real stack dir).
// ---------------------------------------------------------------------------

struct FakeSiblingRunner {
    calls: Arc<Mutex<Vec<CommandRequest>>>,
    exit_code: i64,
}

impl SiblingCommandRunner for FakeSiblingRunner {
    fn run(&self, request: &CommandRequest) -> anyhow::Result<ComposeOutput> {
        self.calls.lock().unwrap().push(request.clone());
        Ok(ComposeOutput {
            exit_code: self.exit_code,
            stdout: "sibling output".to_string(),
            stderr: String::new(),
        })
    }
}

/// Sibling runner modelling the real `docker build` over the executor
/// context: it snapshots the context files at call time and fails the
/// build when the Dockerfile (or its sole `COPY` source) is absent.
struct ExecutorContextBuildRunner {
    calls: Arc<Mutex<Vec<CommandRequest>>>,
    snapshots: Arc<Mutex<Vec<BTreeMap<PathBuf, (String, Option<Vec<u8>>)>>>>,
}

impl SiblingCommandRunner for ExecutorContextBuildRunner {
    fn run(&self, request: &CommandRequest) -> anyhow::Result<ComposeOutput> {
        self.calls.lock().unwrap().push(request.clone());
        let context = PathBuf::from(
            request
                .argv
                .last()
                .expect("docker build argv must carry the executor context dir")
                .as_str(),
        );
        let mut snapshot = BTreeMap::new();
        for name in ["Dockerfile", "runner.py"] {
            snapshot.insert(PathBuf::from(name), bind_snapshot(&context.join(name)));
        }
        let missing = snapshot
            .iter()
            .find(|(_, (kind, _))| kind.as_str() != "file")
            .map(|(name, _)| name.display().to_string());
        self.snapshots.lock().unwrap().push(snapshot);
        let (exit_code, stdout) = match missing {
            Some(name) if name == "Dockerfile" => (
                1,
                "failed to read dockerfile: open Dockerfile: no such file or directory".to_string(),
            ),
            Some(name) => (1, format!("failed to solve: context file {name} not found")),
            None => (0, "built".to_string()),
        };
        Ok(ComposeOutput {
            exit_code,
            stdout,
            stderr: String::new(),
        })
    }
}

struct FixedHealthProbe {
    calls: Arc<Mutex<Vec<String>>>,
    healthy: bool,
}

impl ServiceHealthProbe for FixedHealthProbe {
    fn healthy(&self, container: &str) -> bool {
        self.calls.lock().unwrap().push(container.to_string());
        self.healthy
    }
}

fn write_fixture_file(path: &Path, content: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

struct ProductionSyncHarness {
    requests: Arc<Mutex<Vec<ComposeRequest>>>,
    build_calls: Arc<Mutex<Vec<CommandRequest>>>,
    health_calls: Arc<Mutex<Vec<String>>>,
}

/// Run root artifacts (`run_root`) and the pre-existing destination stack
/// (`stack`). The stack seeds every replaced file with an OLD marker plus a
/// file outside the allowlist that must never be touched.
fn seed_production_sync(root: &Path, stack: &Path) {
    write_fixture_file(
        &root.join(".env"),
        "COMPOSE_PROJECT_NAME=media-stack-42\nNGINX_HTTP_PORT=18080\nNGINX_ALT_PORT=18081\nNAME_PREFIX=media-stack-42-\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\n",
    );
    write_fixture_file(&root.join("executor/scripts/run.sh"), "new run\n");
    write_fixture_file(&root.join("executor/scripts/nested/lib.sh"), "new lib\n");
    write_fixture_file(&root.join("docker-compose.hub.yml"), "new hub compose\n");
    write_fixture_file(&root.join("events.json"), "NEW-EVENTS\n");
    write_fixture_file(&root.join("nginx/nginx.generated.conf"), "NEW-NGINX\n");
    write_fixture_file(
        &root.join("transmission/config/settings.json"),
        "NEW-SETTINGS\n",
    );
    // Not in the allowlist: must never be promoted.
    write_fixture_file(&root.join("notes.txt"), "NOT-PROMOTED\n");
    write_fixture_file(&root.join("nginx/nginx.custom.conf"), "NOT-PROMOTED\n");

    write_fixture_file(&stack.join(".env"), "OLD-ENV\n");
    write_fixture_file(&stack.join("events.json"), "OLD-EVENTS\n");
    write_fixture_file(&stack.join("docker-compose.hub.yml"), "OLD-HUB\n");
    write_fixture_file(&stack.join("nginx/nginx.generated.conf"), "OLD-NGINX\n");
    write_fixture_file(&stack.join("transmission/config/settings.json"), "OLD-SETTINGS\n");
    write_fixture_file(&stack.join("keep.txt"), "KEEP\n");
}

fn production_sync_ctx(
    root: &Path,
    stack: &Path,
    build_exit: i64,
    healthy: bool,
) -> (BuiltinCtx, ProductionSyncHarness) {
    seed_production_sync(root, stack);
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    let build_calls = Arc::new(Mutex::new(Vec::new()));
    ctx.sibling_runner = Some(Arc::new(FakeSiblingRunner {
        calls: Arc::clone(&build_calls),
        exit_code: build_exit,
    }));
    let health_calls = Arc::new(Mutex::new(Vec::new()));
    ctx.service_health = Some(Arc::new(FixedHealthProbe {
        calls: Arc::clone(&health_calls),
        healthy,
    }));
    (
        ctx,
        ProductionSyncHarness {
            requests,
            build_calls,
            health_calls,
        },
    )
}

fn read_manifest(root: &Path) -> serde_json::Value {
    let text = std::fs::read_to_string(root.join(".provision-sync-backup.json"))
        .expect("production sync must write the backup manifest");
    serde_json::from_str(&text).expect("manifest must be valid JSON")
}

fn sha256(text: &str) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(text.as_bytes()))
}

#[test]
fn production_sync_promotes_allowlist_with_backup_and_restarts_hub() {
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);

    // ANTES: destination holds the OLD markers, no executor tree, no marker.
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(!stack.path().join("executor").exists());
    assert!(!root.path().join(".provision-synced.json").exists());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DEPOIS: repo copy + allowlist promoted byte for byte.
    assert_eq!(
        std::fs::read_to_string(stack.path().join("executor/scripts/run.sh")).unwrap(),
        "new run\n"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("executor/scripts/nested/lib.sh")).unwrap(),
        "new lib\n"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("docker-compose.hub.yml")).unwrap(),
        "new hub compose\n"
    );
    for (rel, expected) in [
        (".env", "COMPOSE_PROJECT_NAME=media-stack-42\n"),
        ("events.json", "NEW-EVENTS\n"),
        ("nginx/nginx.generated.conf", "NEW-NGINX\n"),
        ("transmission/config/settings.json", "NEW-SETTINGS\n"),
    ] {
        let promoted = std::fs::read_to_string(stack.path().join(rel)).unwrap();
        assert!(
            promoted.starts_with(expected),
            "{rel} not promoted: {promoted:?}"
        );
    }
    // Absence: files outside the allowlist never travel.
    assert!(!stack.path().join("notes.txt").exists());
    assert!(!stack.path().join("nginx/nginx.custom.conf").exists());
    // The promoted .env carries the destination scripts dir even when the
    // run-level file came without the key (legacy fixtures).
    assert_eq!(
        read_run_env(&stack.path().join(".env")).unwrap()["HUB_SCRIPTS_DIR"],
        stack
            .path()
            .join("executor/scripts")
            .to_string_lossy()
            .into_owned()
    );
    // A destination file outside the write set is untouched.
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );

    // Backup: the OLD contents live under backup/<timestamp>, the manifest
    // carries pre/post sha256 and the backup path per replaced file.
    let manifest = read_manifest(root.path());
    assert_eq!(manifest["run_id"], 42);
    assert_eq!(manifest["project_name"], "media-stack-42");
    assert_eq!(
        manifest["stack_dir"].as_str(),
        Some(stack.path().to_string_lossy().as_ref())
    );
    let backup_dir = PathBuf::from(manifest["backup_dir"].as_str().unwrap());
    assert!(backup_dir.starts_with(root.path().join("backup")));
    assert_eq!(
        std::fs::read_to_string(backup_dir.join(".env")).unwrap(),
        "OLD-ENV\n",
        "the replaced .env must be backed up before the promotion"
    );
    assert_eq!(
        std::fs::read_to_string(backup_dir.join("events.json")).unwrap(),
        "OLD-EVENTS\n"
    );
    let files = manifest["files"].as_array().expect("files array");
    let entry = |rel: &str| {
        files
            .iter()
            .find(|entry| entry["path"] == rel)
            .unwrap_or_else(|| panic!("manifest missing {rel}"))
    };
    assert_eq!(entry(".env")["existed_before"], true);
    assert_eq!(entry(".env")["sha256_before"], sha256("OLD-ENV\n"));
    assert_eq!(
        entry(".env")["sha256_after"],
        sha256(&std::fs::read_to_string(stack.path().join(".env")).unwrap())
    );
    assert_eq!(
        entry("executor/scripts/run.sh")["existed_before"],
        false,
        "a new file has no backup"
    );
    assert_eq!(entry("executor/scripts/run.sh")["backup"], serde_json::Value::Null);
    // Every recorded post hash matches the file now in the destination.
    for entry in files {
        let destination = PathBuf::from(entry["destination"].as_str().unwrap());
        let bytes = std::fs::read_to_string(&destination).unwrap();
        assert_eq!(
            entry["sha256_after"],
            sha256(&bytes),
            "sha256_after diverged for {}",
            destination.display()
        );
    }

    // Rebuild argv and restart argv captured through the typed seams.
    {
        let builds = harness.build_calls.lock().unwrap();
        assert_eq!(builds.len(), 1);
        assert_eq!(builds[0].workdir, stack.path());
        assert_eq!(
            builds[0].argv,
            [
                "build".to_string(),
                "-t".to_string(),
                "hub-executor:local".to_string(),
                stack.path().join("executor").to_string_lossy().into_owned(),
            ]
        );
    }
    {
        let requests = harness.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "only the destination up compose call");
        assert_eq!(requests[0].workspace_host, stack.path());
        assert_eq!(requests[0].project_name, "media-stack-42");
        assert_eq!(requests[0].args, ["up", "-d", "--force-recreate"]);
        assert_eq!(
            requests[0].files,
            [
                PathBuf::from("docker-compose.yml"),
                PathBuf::from("docker-compose.hub.yml"),
            ],
            "restart uses the promoted COMPOSE_FILE"
        );
        assert!(!requests[0].env.keys().any(|key| key.contains("TOKEN")));
    }
    // Health first candidate is the generated NAME_PREFIX + hub.
    assert_eq!(
        *harness.health_calls.lock().unwrap(),
        ["media-stack-42-hub".to_string()]
    );
    // Marker records the production destination.
    let marker: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(root.path().join(".provision-synced.json")).unwrap())
            .unwrap();
    assert_eq!(marker["synced"], true);
    assert_eq!(
        marker["stack_dir"].as_str(),
        Some(stack.path().to_string_lossy().as_ref())
    );
    assert!(!root.path().join(".provision-failure.json").exists());
}

#[test]
fn production_sync_rewrites_hub_scripts_dir_to_stack_without_touching_other_env_keys() {
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let run_scripts = root.path().join("executor/scripts");
    let run_env = format!(
        "COMPOSE_PROJECT_NAME=media-stack-42\nNGINX_HTTP_PORT=18080\nNGINX_ALT_PORT=18081\nNAME_PREFIX=media-stack-42-\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\nHUB_SCRIPTS_DIR={}\nMEDIA_DIR=/host/media\n",
        run_scripts.display()
    );
    std::fs::write(root.path().join(".env"), &run_env).unwrap();
    let before = read_run_env(&root.path().join(".env")).unwrap();

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    let promoted_raw = std::fs::read_to_string(stack.path().join(".env")).unwrap();
    let promoted = read_run_env(&stack.path().join(".env")).unwrap();
    let expected = stack
        .path()
        .join("executor/scripts")
        .to_string_lossy()
        .into_owned();
    assert_eq!(promoted["HUB_SCRIPTS_DIR"], expected);
    assert!(
        !promoted_raw.contains(&run_scripts.to_string_lossy().into_owned()),
        "the disposable run workspace path must not leak into the stack .env: {promoted_raw}"
    );
    // Only the HUB_SCRIPTS_DIR line changes: other keys keep exact values
    // and the rest of the file is byte-identical.
    let expected_line = format!("HUB_SCRIPTS_DIR={}\n", run_scripts.display());
    let rewritten_line = format!("HUB_SCRIPTS_DIR={expected}\n");
    assert_eq!(
        promoted_raw,
        run_env.replace(&expected_line, &rewritten_line)
    );
    let mut before_other = before.clone();
    before_other.remove("HUB_SCRIPTS_DIR");
    let mut promoted_other = promoted.clone();
    promoted_other.remove("HUB_SCRIPTS_DIR");
    assert_eq!(promoted_other, before_other);

    // The pre-existing destination .env backup keeps its original bytes.
    let manifest = read_manifest(root.path());
    let backup_dir = PathBuf::from(manifest["backup_dir"].as_str().unwrap());
    assert_eq!(
        std::fs::read_to_string(backup_dir.join(".env")).unwrap(),
        "OLD-ENV\n"
    );
}

#[test]
fn production_sync_restores_replaced_files_when_a_later_step_fails() {
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    // Build fails after the promotion: everything written must roll back.
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 1, true);

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("hub-executor:local") && err.contains("exited 1"),
        "error must name the failed rebuild: {err}"
    );
    assert!(
        err.contains("rollback restored"),
        "error must report the rollback outcome: {err}"
    );

    // Replaced files are back to their pre-sync bytes.
    for (rel, old) in [
        (".env", "OLD-ENV\n"),
        ("events.json", "OLD-EVENTS\n"),
        ("docker-compose.hub.yml", "OLD-HUB\n"),
        ("nginx/nginx.generated.conf", "OLD-NGINX\n"),
        ("transmission/config/settings.json", "OLD-SETTINGS\n"),
    ] {
        assert_eq!(
            std::fs::read_to_string(stack.path().join(rel)).unwrap(),
            old,
            "{rel} must be restored from the backup"
        );
    }
    // Files this sync created did not exist before: rollback removes them.
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert!(!stack.path().join("executor/scripts/nested/lib.sh").exists());
    // The untouched destination file and the backup tree stay.
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );
    assert!(root.path().join("backup").is_dir());
    assert!(root.path().join(".provision-sync-backup.json").is_file());
    // The restart never ran on a failed build; the marker never appeared.
    assert!(harness.requests.lock().unwrap().is_empty());
    assert!(!root.path().join(".provision-synced.json").exists());
}

#[test]
fn production_sync_refuses_a_source_symlink_that_escapes() {
    let outer = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let outside = outer.path().join("outside-secret.txt");
    write_fixture_file(&outside, "OUTSIDE\n");
    std::os::unix::fs::symlink(&outside, root.path().join("executor/scripts/escape")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("escapes the source root"),
        "error must name the escaped symlink: {err}"
    );
    // Fail before the first write: destination untouched, no backup tree,
    // no manifest, no build/restart, and the outside file intact.
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(!stack.path().join("executor").exists());
    assert!(!root.path().join("backup").exists());
    assert!(!root.path().join(".provision-sync-backup.json").exists());
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
    assert_eq!(std::fs::read_to_string(&outside).unwrap(), "OUTSIDE\n");
}

#[test]
fn production_sync_names_the_health_deadline_and_rolls_back() {
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, false);
    seed_restorable_update_destination(stack.path());
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("did not become healthy within 0s") && err.contains("deadline hub-health"),
        "timeout must be named with the deadline: {err}"
    );
    assert!(
        err.contains("rollback restored"),
        "timeout must roll the promotion back: {err}"
    );
    // The build and the destination up did run; the promotion is
    // restored and the destination stack is brought up again from the
    // restored files (restore-up named in the error).
    assert!(
        err.contains("restored up"),
        "restore up must be named: {err}"
    );
    assert_eq!(harness.build_calls.lock().unwrap().len(), 1);
    assert_eq!(harness.requests.lock().unwrap().len(), 2);
    assert!(!harness.health_calls.lock().unwrap().is_empty());
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        RESTORABLE_UPDATE_ENV
    );
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert!(!root.path().join(".provision-synced.json").exists());
}

#[test]
fn production_sync_merges_the_destination_env_and_ups_the_destination_stack() {
    // ENVU RED: the promoted .env keeps the destination ports, project
    // identity and existing secrets; the destination stack comes up under
    // its own project name, never the ephemeral validation one.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let dest_env = "COMPOSE_PROJECT_NAME=anime2\nNGINX_HTTP_PORT=80\nNGINX_ALT_PORT=32560\nNAME_PREFIX=anime2-\nHUB_EXECUTOR_NETWORK=anime2_media_net\nSONARR_BASE=http://anime.example:32560\nMEDIA_NET_SUBNET=172.21.0.0/16\nPLAYER_TOKEN=dest-secret-token\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\n";
    write_fixture_file(&stack.path().join(".env"), dest_env);
    write_fixture_file(
        &root.path().join(".env"),
        "COMPOSE_PROJECT_NAME=media-stack-42\nNGINX_HTTP_PORT=18080\nNGINX_ALT_PORT=18081\nNAME_PREFIX=media-stack-42-\nHUB_EXECUTOR_NETWORK=media-stack-42_media_net\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\nPLAYER=1\nVPN=none\nMEDIA_DIR=/run/media\n",
    );

    // ANTES: destination identity is its own; run artifacts are ephemeral.
    assert_eq!(
        read_run_env(&stack.path().join(".env")).unwrap()["NGINX_HTTP_PORT"],
        "80"
    );

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DEPOIS (positivo): merged .env.
    let promoted_raw = std::fs::read_to_string(stack.path().join(".env")).unwrap();
    let promoted = read_run_env(&stack.path().join(".env")).unwrap();
    assert_eq!(promoted["NGINX_HTTP_PORT"], "80");
    assert_eq!(promoted["NGINX_ALT_PORT"], "32560");
    assert_eq!(promoted["COMPOSE_PROJECT_NAME"], "anime2");
    assert_eq!(promoted["NAME_PREFIX"], "anime2-");
    assert_eq!(promoted["HUB_EXECUTOR_NETWORK"], "anime2_media_net");
    assert_eq!(promoted["SONARR_BASE"], "http://anime.example:32560");
    assert_eq!(promoted["MEDIA_NET_SUBNET"], "172.21.0.0/16");
    assert_eq!(promoted["PLAYER_TOKEN"], "dest-secret-token");
    assert_eq!(promoted["PLAYER"], "1");
    assert_eq!(promoted["VPN"], "none");
    assert_eq!(promoted["MEDIA_DIR"], "/run/media");
    assert_eq!(
        promoted["HUB_SCRIPTS_DIR"],
        stack
            .path()
            .join("executor/scripts")
            .to_string_lossy()
            .into_owned()
    );
    // DEPOIS (negativo): no ephemeral identity leaks into the destination.
    assert!(
        !promoted_raw.contains("18080"),
        "ephemeral http port leaked: {promoted_raw}"
    );
    assert!(
        !promoted_raw.contains("18081"),
        "ephemeral alt port leaked: {promoted_raw}"
    );
    assert!(
        !promoted_raw.contains("media-stack-42"),
        "ephemeral project leaked: {promoted_raw}"
    );
    // The replaced destination .env is backed up byte for byte.
    let manifest = read_manifest(root.path());
    let backup_dir = PathBuf::from(manifest["backup_dir"].as_str().unwrap());
    assert_eq!(
        std::fs::read_to_string(backup_dir.join(".env")).unwrap(),
        dest_env
    );
    // DURANTE: one full up of the destination stack under its own name.
    {
        let requests = harness.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "exactly the destination up");
        assert_eq!(requests[0].workspace_host, stack.path());
        assert_eq!(requests[0].project_name, "anime2");
        assert_eq!(requests[0].args, ["up", "-d", "--force-recreate"]);
    }
    assert_eq!(
        *harness.health_calls.lock().unwrap(),
        ["anime2-hub".to_string()]
    );
}

#[test]
fn production_sync_replaces_empty_destination_directories_with_promoted_files() {
    // Fix (A) RED: a destination path the daemon created as an empty
    // directory (missing file bind source on a previous `up`) must not
    // refuse the promotion — only a proven-empty directory is removed,
    // generically for every promoted file (events.json here plus the
    // nginx conf, the run5 second failure).
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    for rel in ["events.json", "nginx/nginx.generated.conf"] {
        let path = stack.path().join(rel);
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        // ANTES: empty directory where a regular file belongs.
        assert!(path.is_dir(), "{rel} precondition must be a directory");
        assert_eq!(std::fs::read_dir(&path).unwrap().count(), 0);
    }

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DEPOIS: promoted regular files in place of the empty directories.
    assert_eq!(
        std::fs::read_to_string(stack.path().join("events.json")).unwrap(),
        "NEW-EVENTS\n"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("nginx/nginx.generated.conf")).unwrap(),
        "NEW-NGINX\n"
    );
    // Treated as absent before the sync: no backup, no pre-sync hash.
    let manifest = read_manifest(root.path());
    let files = manifest["files"].as_array().expect("files array");
    for rel in ["events.json", "nginx/nginx.generated.conf"] {
        let entry = files
            .iter()
            .find(|entry| entry["path"] == rel)
            .unwrap_or_else(|| panic!("manifest missing {rel}"));
        assert_eq!(entry["existed_before"], false, "{rel} must start absent");
        assert_eq!(entry["backup"], serde_json::Value::Null);
        assert_eq!(entry["sha256_before"], serde_json::Value::Null);
    }
    assert_eq!(harness.requests.lock().unwrap().len(), 1);
}

#[test]
fn production_sync_refuses_a_nonempty_destination_directory_without_writing() {
    // Fix (A) negative lock: a NON-empty destination directory is a named
    // refusal and nothing is written — the helper removes only proven
    // empty directories.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let events = stack.path().join("events.json");
    std::fs::remove_file(&events).unwrap();
    std::fs::create_dir(&events).unwrap();
    write_fixture_file(&events.join("keep-me.txt"), "DO-NOT-DELETE\n");

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("events.json") && err.contains("directory"),
        "refusal must name the destination directory: {err}"
    );
    // Destination untouched: inner file intact, nothing promoted,
    // no backup tree, no build/up calls.
    assert_eq!(
        std::fs::read_to_string(events.join("keep-me.txt")).unwrap(),
        "DO-NOT-DELETE\n"
    );
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert!(!root.path().join("backup").exists());
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
    assert!(!root.path().join(".provision-synced.json").exists());
}

#[test]
fn production_sync_creates_an_absent_nested_destination_on_first_install() {
    // DEST-1: a named environment whose declared stack_dir does not
    // exist yet (first installation) must be created by the sync
    // (mkdir -p of the declared path itself) instead of failing at
    // canonicalization.
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = recording_ctx(root.path(), seed_stack.path(), true);
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("nested").join("media-stack-teste");
    // ANTES: neither the destination nor its parents exist, no up yet.
    assert!(!parent.path().join("nested").exists());
    assert!(!stack.exists());
    assert!(calls.lock().unwrap().is_empty());
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    ctx.transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.clone(),
        watch: vec![PathBuf::from("events.json")],
    });

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DEPOIS: destination created as a directory, promoted file
    // byte-equal to the run-root source, seed-only file absent.
    assert!(stack.is_dir());
    let source = std::fs::read(root.path().join("events.json")).unwrap();
    assert_eq!(std::fs::read(stack.join("events.json")).unwrap(), source);
    assert!(
        !stack.join("keep.txt").exists(),
        "seed-only file must not travel to the created destination"
    );
    assert!(root.path().join(".provision-synced.json").is_file());

    // DURANTE: at the single up call the destination already existed and
    // events.json was already the promoted regular file — creation and
    // promotion precede the transport, never the reverse.
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "only the destination up compose call");
    assert_eq!(calls[0].request.args, ["up", "-d", "--force-recreate"]);
    assert_eq!(
        calls[0].request.workspace_host,
        stack.canonicalize().unwrap(),
        "up must run at the canonical destination"
    );
    let (kind, bytes) = &calls[0].binds[&PathBuf::from("events.json")];
    assert_eq!(kind, "file");
    assert_eq!(bytes.as_deref(), Some(source.as_slice()));
}

#[test]
fn production_sync_refuses_a_regular_file_as_the_destination_without_up() {
    // DEST-1 negative pin: an existing regular file at the declared
    // stack_dir stays a named refusal with zero build/up calls.
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), seed_stack.path(), 0, true);
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("media-stack-teste");
    std::fs::write(&stack, "NOT-A-DIRECTORY\n").unwrap();
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    // ANTES: the destination path exists as a regular file.
    assert!(stack.is_file());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(&stack.to_string_lossy().into_owned()),
        "refusal must name the destination path: {err}"
    );

    // DEPOIS: file untouched, nothing promoted, nothing built or
    // brought up, no backup tree, no sync marker.
    assert_eq!(
        std::fs::read_to_string(&stack).unwrap(),
        "NOT-A-DIRECTORY\n"
    );
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
    assert!(!root.path().join("backup").exists());
    assert!(!root.path().join(".provision-synced.json").exists());
}

#[test]
fn production_sync_promotes_executor_context_to_an_absent_destination() {
    // DEST-2: a destination that is not a full checkout has no executor
    // build context unless the sync promotes Dockerfile + runner.py
    // (the sole COPY source) before the hub-executor rebuild.
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), seed_stack.path(), 0, true);
    let dockerfile = "FROM python:3.12-slim\nCOPY runner.py /runner.py\n";
    let runner_py = "# executor runner (new)\n";
    write_fixture_file(&root.path().join("executor/Dockerfile"), dockerfile);
    write_fixture_file(&root.path().join("executor/runner.py"), runner_py);
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("nested").join("media-stack-teste");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    ctx.sibling_runner = Some(Arc::new(ExecutorContextBuildRunner {
        calls: Arc::clone(&calls),
        snapshots: Arc::clone(&snapshots),
    }));
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    // ANTES: destination absent, no build context anywhere in it.
    assert!(!stack.exists());
    assert!(!stack.join("executor/Dockerfile").exists());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: the build call saw a regular Dockerfile and a byte-equal
    // runner.py in the destination context, with the historical argv.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "exactly the hub-executor rebuild");
        assert_eq!(
            calls[0].argv,
            [
                "build".to_string(),
                "-t".to_string(),
                "hub-executor:local".to_string(),
                stack.join("executor").to_string_lossy().into_owned(),
            ]
        );
    }
    {
        let snapshots = snapshots.lock().unwrap();
        assert_eq!(snapshots.len(), 1, "exactly one build context snapshot");
        let (kind, bytes) = &snapshots[0][&PathBuf::from("Dockerfile")];
        assert_eq!(
            kind, "file",
            "build context must carry a regular Dockerfile"
        );
        assert_eq!(bytes.as_deref(), Some(dockerfile.as_bytes()));
        let (kind, bytes) = &snapshots[0][&PathBuf::from("runner.py")];
        assert_eq!(kind, "file");
        assert_eq!(bytes.as_deref(), Some(runner_py.as_bytes()));
    }

    // DEPOIS: both files promoted byte-equal, scripts still promoted, the
    // destination up ran once at the canonical destination, marker present.
    assert_eq!(
        std::fs::read_to_string(stack.join("executor/Dockerfile")).unwrap(),
        dockerfile
    );
    assert_eq!(
        std::fs::read_to_string(stack.join("executor/runner.py")).unwrap(),
        runner_py
    );
    assert_eq!(
        std::fs::read_to_string(stack.join("executor/scripts/run.sh")).unwrap(),
        "new run\n"
    );
    let manifest = read_manifest(root.path());
    let files = manifest["files"].as_array().expect("files array");
    for rel in ["executor/Dockerfile", "executor/runner.py"] {
        let entry = files
            .iter()
            .find(|entry| entry["path"] == rel)
            .unwrap_or_else(|| panic!("manifest missing {rel}"));
        assert_eq!(
            entry["existed_before"], false,
            "{rel} starts absent at a new destination"
        );
        assert_eq!(entry["backup"], serde_json::Value::Null);
    }
    {
        let requests = harness.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "only the destination up compose call");
        assert_eq!(requests[0].args, ["up", "-d", "--force-recreate"]);
        assert_eq!(
            requests[0].workspace_host.canonicalize().unwrap(),
            stack.canonicalize().unwrap(),
            "up must run at the canonical destination"
        );
    }
    assert!(root.path().join(".provision-synced.json").is_file());
}

#[test]
fn production_sync_promotes_executor_context_updates_an_existing_destination() {
    // DEST-2 update path: an existing checkout destination receives the
    // new Dockerfile/runner.py like every promoted file, with the OLD
    // bytes in the backup tree.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let dockerfile_new = "FROM python:3.12-slim\nCOPY runner.py /runner.py\n# new\n";
    let runner_new = "# executor runner (new)\n";
    let dockerfile_old = "FROM python:3.11-slim\n# old\n";
    let runner_old = "# executor runner (old)\n";
    write_fixture_file(&root.path().join("executor/Dockerfile"), dockerfile_new);
    write_fixture_file(&root.path().join("executor/runner.py"), runner_new);
    write_fixture_file(&stack.path().join("executor/Dockerfile"), dockerfile_old);
    write_fixture_file(&stack.path().join("executor/runner.py"), runner_old);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    ctx.sibling_runner = Some(Arc::new(ExecutorContextBuildRunner {
        calls: Arc::clone(&calls),
        snapshots: Arc::clone(&snapshots),
    }));

    // ANTES: the destination checkout carries the OLD context files.
    assert_eq!(
        std::fs::read_to_string(stack.path().join("executor/Dockerfile")).unwrap(),
        dockerfile_old
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("executor/runner.py")).unwrap(),
        runner_old
    );

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: the build call saw the NEW bytes in the destination
    // context, under the historical rebuild argv.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "exactly the hub-executor rebuild");
        assert_eq!(
            calls[0].argv,
            [
                "build".to_string(),
                "-t".to_string(),
                "hub-executor:local".to_string(),
                stack.path().join("executor").to_string_lossy().into_owned(),
            ]
        );
    }
    {
        let snapshots = snapshots.lock().unwrap();
        assert_eq!(snapshots.len(), 1, "exactly one build context snapshot");
        let (kind, bytes) = &snapshots[0][&PathBuf::from("Dockerfile")];
        assert_eq!(kind, "file");
        assert_eq!(bytes.as_deref(), Some(dockerfile_new.as_bytes()));
        let (kind, bytes) = &snapshots[0][&PathBuf::from("runner.py")];
        assert_eq!(kind, "file");
        assert_eq!(bytes.as_deref(), Some(runner_new.as_bytes()));
    }

    // DEPOIS: destination carries the NEW bytes; the backup tree and the
    // manifest keep the OLD ones (existed_before), and scripts/compose
    // promotion is unchanged.
    assert_eq!(
        std::fs::read_to_string(stack.path().join("executor/Dockerfile")).unwrap(),
        dockerfile_new
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("executor/runner.py")).unwrap(),
        runner_new
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("executor/scripts/run.sh")).unwrap(),
        "new run\n"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("docker-compose.hub.yml")).unwrap(),
        "new hub compose\n"
    );
    let manifest = read_manifest(root.path());
    let backup_dir = PathBuf::from(manifest["backup_dir"].as_str().unwrap());
    assert_eq!(
        std::fs::read_to_string(backup_dir.join("executor/Dockerfile")).unwrap(),
        dockerfile_old
    );
    assert_eq!(
        std::fs::read_to_string(backup_dir.join("executor/runner.py")).unwrap(),
        runner_old
    );
    let files = manifest["files"].as_array().expect("files array");
    for rel in ["executor/Dockerfile", "executor/runner.py"] {
        let entry = files
            .iter()
            .find(|entry| entry["path"] == rel)
            .unwrap_or_else(|| panic!("manifest missing {rel}"));
        assert_eq!(
            entry["existed_before"], true,
            "{rel} existed at the checkout destination before the sync"
        );
    }
    assert_eq!(harness.requests.lock().unwrap().len(), 1);
    assert!(root.path().join(".provision-synced.json").is_file());
}

#[test]
fn production_sync_without_executor_context_keeps_the_named_rebuild_failure() {
    // DEST-2 compat pin: a run root without executor/Dockerfile +
    // runner.py gets no new plan refusal — the promotion proceeds and
    // the rebuild fails by name, then rollback restores everything.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    ctx.sibling_runner = Some(Arc::new(ExecutorContextBuildRunner {
        calls: Arc::clone(&calls),
        snapshots: Arc::clone(&snapshots),
    }));

    // ANTES: the seed carries no build context in the run root.
    assert!(!root.path().join("executor/Dockerfile").exists());
    assert!(!root.path().join("executor/runner.py").exists());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("hub-executor:local") && err.contains("exited 1"),
        "error must name the failed rebuild: {err}"
    );
    assert!(
        err.contains("failed to read dockerfile"),
        "the rebuild failure must stay named: {err}"
    );
    assert!(
        err.contains("rollback restored"),
        "error must report the rollback outcome: {err}"
    );
    assert!(
        !err.contains("production sync requires"),
        "no new plan refusal may appear: {err}"
    );

    // DURANTE: the build ran once and saw the absent context.
    {
        let snapshots = snapshots.lock().unwrap();
        assert_eq!(snapshots.len(), 1, "exactly one build context snapshot");
        assert_eq!(snapshots[0][&PathBuf::from("Dockerfile")].0, "absent");
        assert_eq!(snapshots[0][&PathBuf::from("runner.py")].0, "absent");
    }

    // DEPOIS: rollback removed the promoted scripts, the replaced files
    // are back to their pre-sync bytes, and no up/marker/Dockerfile landed.
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert!(!stack.path().join("executor/Dockerfile").exists());
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(harness.requests.lock().unwrap().is_empty());
    assert!(!root.path().join(".provision-synced.json").exists());
}

#[test]
fn production_sync_seeds_fresh_destination_compose_fileset_and_binds() {
    // DEST-3 (a): a destination absent before the sync is created empty
    // (DEST-1) and the up then fails naming the missing
    // docker-compose.yml (run 68). The sync must seed the run tree,
    // minus the runtime exclusions, before rebuild/up.
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, _seed_calls) = recording_ctx(root.path(), seed_stack.path(), true);
    let dockerfile = "FROM python:3.12-slim\nCOPY runner.py /runner.py\n";
    let runner_py = "# executor runner (new)\n";
    write_fixture_file(
        &root.path().join("docker-compose.yml"),
        "NEW-MAIN-COMPOSE\n",
    );
    write_fixture_file(
        &root.path().join("docker-compose.headless.yml"),
        "NEW-HEADLESS-COMPOSE\n",
    );
    write_fixture_file(
        &root.path().join("translator/Dockerfile"),
        "FROM python:3.12-slim\n# translator\n",
    );
    write_fixture_file(
        &root.path().join("translator/app/main.py"),
        "# translator app\n",
    );
    write_fixture_file(&root.path().join("proxy.json"), "{\"new\":true}\n");
    write_fixture_file(
        &root.path().join("transmission/on-torrent-done.sh"),
        "#!/bin/sh\n# new hook\n",
    );
    write_fixture_file(&root.path().join("executor/Dockerfile"), dockerfile);
    write_fixture_file(&root.path().join("executor/runner.py"), runner_py);
    write_fixture_file(
        &root.path().join(".git/config"),
        "[core]\nrepositoryformatversion=0\n",
    );
    write_fixture_file(
        &root.path().join("hub-data/nervature.db"),
        "FAKE-DB-BYTES\n",
    );
    write_fixture_file(
        &root.path().join("hub-data/events.json"),
        "HUB-DATA-EVENTS\n",
    );
    write_fixture_file(&root.path().join("hub-data/proxy.json"), "{\"hub\":true}\n");
    write_fixture_file(
        &root.path().join("anime-data/tracker-state.json"),
        "{\"state\":1}\n",
    );
    write_fixture_file(
        &root.path().join("backup/20990101T000000Z/.env"),
        "OLD-BACKUP\n",
    );
    write_fixture_file(
        &root.path().join("node_modules/pkg/index.js"),
        "module.exports = {};\n",
    );
    write_fixture_file(&root.path().join("target/debug/nervature"), "BINARY\n");
    write_fixture_file(&root.path().join("translator/__pycache__/app.pyc"), "PYC\n");
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("nested").join("media-stack-teste");
    let watch: Vec<PathBuf> = vec![
        PathBuf::from("docker-compose.yml"),
        PathBuf::from("docker-compose.headless.yml"),
        PathBuf::from("translator/Dockerfile"),
        PathBuf::from("proxy.json"),
        PathBuf::from("transmission/on-torrent-done.sh"),
        PathBuf::from("executor/Dockerfile"),
        PathBuf::from("hub-data/events.json"),
        PathBuf::from("hub-data/proxy.json"),
    ];
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.clone(),
        watch: watch.clone(),
    });
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    // ANTES: destination absent (the run 68 shape), no up yet.
    assert!(!stack.exists());
    assert!(calls.lock().unwrap().is_empty());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: at the single up, run at the canonical destination, every
    // seeded file is already a regular byte-equal file there.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        assert_eq!(calls[0].request.args, ["up", "-d", "--force-recreate"]);
        assert_eq!(
            calls[0].request.workspace_host.canonicalize().unwrap(),
            stack.canonicalize().unwrap(),
            "up must run at the canonical destination"
        );
        for rel in &watch {
            let (kind, bytes) = &calls[0].binds[rel];
            assert_eq!(
                kind,
                "file",
                "{} must be seeded before the up",
                rel.display()
            );
            let source = std::fs::read(root.path().join(rel)).unwrap();
            assert_eq!(
                bytes.as_deref(),
                Some(source.as_slice()),
                "{} must be byte-equal at the up",
                rel.display()
            );
        }
    }

    // DEPOIS: the whole stack tree is seeded byte-equal; the runtime
    // exclusions never travel; the hub-data regular underlays do.
    for rel in [
        "docker-compose.yml",
        "docker-compose.headless.yml",
        "docker-compose.hub.yml",
        "translator/Dockerfile",
        "translator/app/main.py",
        "proxy.json",
        "transmission/on-torrent-done.sh",
        "executor/Dockerfile",
        "executor/runner.py",
        "hub-data/events.json",
        "hub-data/proxy.json",
    ] {
        assert!(
            stack.join(rel).is_file(),
            "{rel} must be seeded as a regular file"
        );
        assert_eq!(
            std::fs::read(stack.join(rel)).unwrap(),
            std::fs::read(root.path().join(rel)).unwrap(),
            "{rel} must be byte-equal to the run root"
        );
    }
    for rel in [
        ".git/config",
        "hub-data/nervature.db",
        "anime-data/tracker-state.json",
        "node_modules/pkg/index.js",
        "target/debug/nervature",
        "translator/__pycache__/app.pyc",
    ] {
        assert!(
            !stack.join(rel).exists(),
            "excluded runtime file {rel} must never be seeded"
        );
    }
    assert!(!stack.join("backup").exists());
    let manifest = read_manifest(root.path());
    let files = manifest["files"].as_array().expect("files array");
    for rel in [
        "docker-compose.yml",
        "translator/Dockerfile",
        "executor/Dockerfile",
    ] {
        let entry = files
            .iter()
            .find(|entry| entry["path"] == rel)
            .unwrap_or_else(|| panic!("manifest missing {rel}"));
        assert_eq!(
            entry["existed_before"], false,
            "{rel} starts absent at a fresh destination"
        );
        assert_eq!(entry["backup"], serde_json::Value::Null);
    }
    assert!(root.path().join(".provision-synced.json").is_file());
}

#[test]
fn production_sync_precreates_source_dirs_at_fresh_destination_up() {
    // DEST-6 (a): a destination absent before the sync (install) must
    // already hold every source-tree directory at the up — the daemon
    // otherwise creates the missing bind dirs root-owned and the
    // uid-1000 app crash-loops writing its DB there (runs 72/73).
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, _seed_calls) = recording_ctx(root.path(), seed_stack.path(), true);
    write_fixture_file(
        &root.path().join("anime-data/tracker-state.json"),
        "{\"state\":1}\n",
    );
    write_fixture_file(
        &root.path().join("hub-data/nervature.db"),
        "FAKE-DB-BYTES\n",
    );
    std::fs::create_dir_all(root.path().join("sonarr/config")).unwrap();
    write_fixture_file(
        &root.path().join(".git/config"),
        "[core]\nrepositoryformatversion=0\n",
    );
    write_fixture_file(
        &root.path().join("backup/20990101T000000Z/.env"),
        "OLD-BACKUP\n",
    );
    write_fixture_file(
        &root.path().join("node_modules/pkg/index.js"),
        "module.exports = {};\n",
    );
    write_fixture_file(&root.path().join("target/debug/nervature"), "BINARY\n");
    write_fixture_file(&root.path().join("translator/__pycache__/app.pyc"), "PYC\n");
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("nested").join("media-stack-teste");
    let watch: Vec<PathBuf> = vec![
        PathBuf::from("anime-data"),
        PathBuf::from("hub-data"),
        PathBuf::from("sonarr/config"),
        PathBuf::from("transmission/config"),
        PathBuf::from(".git"),
        PathBuf::from("node_modules"),
        PathBuf::from("target"),
        PathBuf::from("backup"),
        PathBuf::from("translator/__pycache__"),
    ];
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.clone(),
        watch: watch.clone(),
    });
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    // ANTES: destination absent, excluded-content dirs not seeded yet.
    assert!(!stack.exists());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: at the single up every source dir is already a directory
    // in the destination; the pruned trees stay absent.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        for rel in [
            "anime-data",
            "hub-data",
            "sonarr/config",
            "transmission/config",
        ] {
            assert_eq!(
                calls[0].binds[&PathBuf::from(rel)].0,
                "dir",
                "{rel} must exist as a directory at the up"
            );
        }
        for rel in [
            ".git",
            "node_modules",
            "target",
            "backup",
            "translator/__pycache__",
        ] {
            assert_eq!(
                calls[0].binds[&PathBuf::from(rel)].0,
                "absent",
                "pruned {rel} must never be pre-created"
            );
        }
    }

    // DEPOIS: pre-created dirs are empty containers — excluded content
    // never travels — and the log names what was created.
    assert!(stack.join("anime-data").is_dir());
    assert!(
        !stack.join("anime-data/tracker-state.json").exists(),
        "excluded runtime content must never be seeded"
    );
    assert!(!stack.join("hub-data/nervature.db").exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(stack.join("anime-data"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o755,
            "pre-created dirs must land 0755 as the hub user"
        );
    }
    assert!(
        outcome.output.contains("pre-created") && outcome.output.contains("anime-data"),
        "sync parts must name the pre-created dirs: {}",
        outcome.output
    );
    assert!(root.path().join(".provision-synced.json").is_file());
}

#[test]
fn production_sync_precreates_missing_dirs_at_existing_destination() {
    // DEST-6 (b): an existing (selective) destination missing bind dirs
    // — e.g. the partial tree a rolled-back first attempt leaves
    // behind — gets them pre-created too; dirs and files already there
    // stay byte- and mode-untouched.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    write_fixture_file(
        &root.path().join("anime-data/tracker-state.json"),
        "{\"state\":1}\n",
    );
    write_fixture_file(
        &root.path().join("hub-data/nervature.db"),
        "FAKE-DB-BYTES\n",
    );
    std::fs::create_dir_all(root.path().join("sonarr/config")).unwrap();
    std::fs::create_dir_all(stack.path().join("hub-data")).unwrap();
    write_fixture_file(&stack.path().join("hub-data/marker.txt"), "MARKER\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            stack.path().join("hub-data"),
            std::fs::Permissions::from_mode(0o700),
        )
        .unwrap();
    }
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.path().to_path_buf(),
        watch: vec![
            PathBuf::from("anime-data"),
            PathBuf::from("hub-data"),
            PathBuf::from("sonarr/config"),
        ],
    });
    // ANTES: anime-data/sonarr absent at the destination, keep+marker in.
    assert!(!stack.path().join("anime-data").exists());
    assert!(!stack.path().join("sonarr").exists());
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: the missing dirs exist at the up.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        for rel in ["anime-data", "hub-data", "sonarr/config"] {
            assert_eq!(
                calls[0].binds[&PathBuf::from(rel)].0,
                "dir",
                "{rel} must exist as a directory at the up"
            );
        }
    }

    // DEPOIS: excluded content absent, pre-existing dest content and
    // modes untouched (no chmod/chown over an existing tree).
    assert!(!stack.path().join("anime-data/tracker-state.json").exists());
    assert!(!stack.path().join("hub-data/nervature.db").exists());
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("hub-data/marker.txt")).unwrap(),
        "MARKER\n"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(stack.path().join("hub-data"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700,
            "an existing destination dir must be preserved untouched"
        );
        assert_eq!(
            std::fs::metadata(stack.path().join("anime-data"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o755,
            "a newly pre-created dir must land 0755"
        );
    }
    assert!(outcome.output.contains("pre-created"));
    assert!(root.path().join(".provision-synced.json").is_file());
}

#[test]
fn production_sync_refuses_a_regular_file_at_a_precreate_dir_path() {
    // DEST-6 negative: a regular file sitting where a source dir must
    // be pre-created is a named refusal before any write or up.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    write_fixture_file(
        &root.path().join("anime-data/tracker-state.json"),
        "{\"state\":1}\n",
    );
    write_fixture_file(&stack.path().join("anime-data"), "NOT-A-DIR\n");
    assert_eq!(
        std::fs::read_to_string(stack.path().join("events.json")).unwrap(),
        "OLD-EVENTS\n"
    );

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("anime-data") && err.contains("not a directory"),
        "named refusal expected: {err}"
    );
    assert!(
        harness.requests.lock().unwrap().is_empty(),
        "no up may run after the refusal"
    );
    assert!(
        harness.build_calls.lock().unwrap().is_empty(),
        "no rebuild may run after the refusal"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("events.json")).unwrap(),
        "OLD-EVENTS\n",
        "no write may land before the refusal"
    );
    assert!(!root.path().join(".provision-synced.json").exists());
}

#[test]
fn production_sync_refuses_a_dir_symlink_escaping_the_destination() {
    // DEST-6 negative: a destination dir symlink escaping the canonical
    // stack dir is a named refusal; nothing is created outside.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    std::fs::create_dir_all(root.path().join("sonarr/config")).unwrap();
    std::os::unix::fs::symlink(outside.path(), stack.path().join("sonarr")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("sonarr") && err.contains("escapes"),
        "named escape refusal expected: {err}"
    );
    assert!(
        harness.requests.lock().unwrap().is_empty(),
        "no up may run after the refusal"
    );
    assert!(
        !outside.path().join("config").exists(),
        "nothing may be created outside the destination"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("events.json")).unwrap(),
        "OLD-EVENTS\n",
        "no write may land before the refusal"
    );
    assert!(!root.path().join(".provision-synced.json").exists());
}

#[test]
fn production_sync_partial_destination_gets_compose_and_file_binds() {
    // DEST-3 (b): an existing but partial destination (no compose files
    // besides the hub override, no file-bind sources) receives the
    // root compose files and file-bind sources, and nothing else is
    // touched.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    write_fixture_file(
        &root.path().join("docker-compose.yml"),
        "NEW-MAIN-COMPOSE\n",
    );
    write_fixture_file(
        &root.path().join("docker-compose.headless.yml"),
        "NEW-HEADLESS-COMPOSE\n",
    );
    write_fixture_file(&root.path().join("proxy.json"), "{\"new\":true}\n");
    write_fixture_file(
        &root.path().join("transmission/on-torrent-done.sh"),
        "#!/bin/sh\n# new hook\n",
    );
    let watch: Vec<PathBuf> = vec![
        PathBuf::from("docker-compose.yml"),
        PathBuf::from("proxy.json"),
        PathBuf::from("transmission/on-torrent-done.sh"),
    ];
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.path().to_path_buf(),
        watch: watch.clone(),
    });

    // ANTES: partial destination — no compose file other than the hub
    // override, no file-bind sources; keep.txt present.
    assert!(!stack.path().join("docker-compose.yml").exists());
    assert!(!stack.path().join("docker-compose.headless.yml").exists());
    assert!(!stack.path().join("proxy.json").exists());
    assert!(!stack
        .path()
        .join("transmission/on-torrent-done.sh")
        .exists());
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: the up already sees the promoted compose/binds.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        for rel in &watch {
            let (kind, bytes) = &calls[0].binds[rel];
            assert_eq!(
                kind,
                "file",
                "{} must be promoted before the up",
                rel.display()
            );
            let source = std::fs::read(root.path().join(rel)).unwrap();
            assert_eq!(bytes.as_deref(), Some(source.as_slice()));
        }
    }

    // DEPOIS: compose + file-binds promoted byte-equal, the rest of the
    // partial destination untouched, selective plan preserved.
    for rel in [
        "docker-compose.yml",
        "docker-compose.headless.yml",
        "proxy.json",
        "transmission/on-torrent-done.sh",
    ] {
        assert_eq!(
            std::fs::read(stack.path().join(rel)).unwrap(),
            std::fs::read(root.path().join(rel)).unwrap(),
            "{rel} must be byte-equal to the run root"
        );
    }
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n",
        "keep.txt must stay untouched"
    );
    assert!(
        !stack.path().join("notes.txt").exists(),
        "an existing destination keeps the selective plan"
    );
    let manifest = read_manifest(root.path());
    let files = manifest["files"].as_array().expect("files array");
    for rel in [
        "docker-compose.yml",
        "docker-compose.headless.yml",
        "proxy.json",
        "transmission/on-torrent-done.sh",
    ] {
        let entry = files
            .iter()
            .find(|entry| entry["path"] == rel)
            .unwrap_or_else(|| panic!("manifest missing {rel}"));
        assert_eq!(
            entry["existed_before"], false,
            "{rel} was absent at the partial destination"
        );
    }
    assert!(root.path().join(".provision-synced.json").is_file());
}

#[test]
fn production_sync_updates_existing_compose_files_with_backup() {
    // DEST-3 (c): an existing destination with old compose/bind bytes
    // receives the new root bytes, with the old bytes preserved in the
    // backup tree and named in the manifest.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    write_fixture_file(
        &root.path().join("docker-compose.yml"),
        "NEW-MAIN-COMPOSE\n",
    );
    write_fixture_file(
        &root.path().join("docker-compose.headless.yml"),
        "NEW-HEADLESS-COMPOSE\n",
    );
    write_fixture_file(&root.path().join("proxy.json"), "{\"new\":true}\n");
    write_fixture_file(
        &root.path().join("transmission/on-torrent-done.sh"),
        "#!/bin/sh\n# new hook\n",
    );
    write_fixture_file(
        &stack.path().join("docker-compose.yml"),
        "OLD-MAIN-COMPOSE\n",
    );
    write_fixture_file(
        &stack.path().join("docker-compose.headless.yml"),
        "OLD-HEADLESS-COMPOSE\n",
    );
    write_fixture_file(&stack.path().join("proxy.json"), "{\"old\":true}\n");
    write_fixture_file(
        &stack.path().join("transmission/on-torrent-done.sh"),
        "#!/bin/sh\n# old hook\n",
    );
    let watch: Vec<PathBuf> = vec![
        PathBuf::from("docker-compose.yml"),
        PathBuf::from("docker-compose.headless.yml"),
        PathBuf::from("proxy.json"),
        PathBuf::from("transmission/on-torrent-done.sh"),
    ];
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.path().to_path_buf(),
        watch: watch.clone(),
    });

    // ANTES: destination carries the OLD compose/bind bytes.
    assert_eq!(
        std::fs::read_to_string(stack.path().join("docker-compose.yml")).unwrap(),
        "OLD-MAIN-COMPOSE\n"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("proxy.json")).unwrap(),
        "{\"old\":true}\n"
    );

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: at the up, the promoted NEW compose/bind bytes are
    // already regular files in the destination (never the OLD bytes).
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        for rel in &watch {
            let (kind, bytes) = &calls[0].binds[rel];
            assert_eq!(
                kind,
                "file",
                "{} must be promoted before the up",
                rel.display()
            );
            let source = std::fs::read(root.path().join(rel)).unwrap();
            assert_eq!(bytes.as_deref(), Some(source.as_slice()));
        }
    }

    // DEPOIS: new bytes in place, old bytes in the backup tree, the
    // manifest records existed_before, keep.txt untouched.
    for rel in [
        "docker-compose.yml",
        "docker-compose.headless.yml",
        "proxy.json",
        "transmission/on-torrent-done.sh",
    ] {
        assert_eq!(
            std::fs::read(stack.path().join(rel)).unwrap(),
            std::fs::read(root.path().join(rel)).unwrap(),
            "{rel} must be updated byte-equal"
        );
    }
    let manifest = read_manifest(root.path());
    let backup_dir = PathBuf::from(manifest["backup_dir"].as_str().unwrap());
    for (rel, old) in [
        ("docker-compose.yml", "OLD-MAIN-COMPOSE\n"),
        ("docker-compose.headless.yml", "OLD-HEADLESS-COMPOSE\n"),
        ("proxy.json", "{\"old\":true}\n"),
        ("transmission/on-torrent-done.sh", "#!/bin/sh\n# old hook\n"),
    ] {
        assert_eq!(
            std::fs::read_to_string(backup_dir.join(rel)).unwrap(),
            old,
            "backup of {rel} must keep the old bytes"
        );
        let files = manifest["files"].as_array().expect("files array");
        let entry = files
            .iter()
            .find(|entry| entry["path"] == rel)
            .unwrap_or_else(|| panic!("manifest missing {rel}"));
        assert_eq!(
            entry["existed_before"], true,
            "{rel} existed at the destination before the sync"
        );
    }
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );
}

#[test]
fn production_sync_seeding_refuses_a_symlink_that_escapes_the_run_root() {
    // DEST-3 negative: a symlink escaping the run root inside the
    // seeded tree is a named refusal before any write — the absent
    // destination is not even created.
    let outer = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), seed_stack.path(), 0, true);
    let outside = outer.path().join("outside-secret.txt");
    write_fixture_file(&outside, "OUTSIDE\n");
    write_fixture_file(
        &root.path().join("translator/Dockerfile"),
        "FROM python:3.12-slim\n# translator\n",
    );
    std::os::unix::fs::symlink(&outside, root.path().join("translator/escape-link")).unwrap();
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("media-stack-teste");
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );

    // ANTES: destination absent; the escaping symlink sits in the tree
    // that seeding would copy.
    assert!(!stack.exists());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("escapes the source root") && err.contains("escape-link"),
        "error must name the escaped symlink: {err}"
    );

    // DEPOIS: nothing written — no destination created, no backup, no
    // manifest, no build/up, outside file intact.
    assert!(!stack.exists());
    assert!(!root.path().join("backup").exists());
    assert!(!root.path().join(".provision-sync-backup.json").exists());
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
    assert_eq!(std::fs::read_to_string(&outside).unwrap(), "OUTSIDE\n");
}

#[test]
fn production_sync_seeding_refuses_a_symlink_alias_to_an_excluded_file() {
    // DEST-3 review B1: a symlink at an included path whose target
    // resolves into an excluded runtime tree must not smuggle runtime
    // bytes into the fresh destination under the alias name — named
    // refusal before any write, like an escaping symlink.
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), seed_stack.path(), 0, true);
    write_fixture_file(&root.path().join("hub-data/nervature.db"), "RUNTIME-DB\n");
    write_fixture_file(&root.path().join("notes/readme.txt"), "NOTES\n");
    std::os::unix::fs::symlink(
        root.path().join("hub-data/nervature.db"),
        root.path().join("notes/link"),
    )
    .unwrap();
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("media-stack-teste");
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );

    // ANTES: destination absent; the alias sits at an included path
    // but resolves into the excluded hub-data tree.
    assert!(!stack.exists());
    assert!(root.path().join("notes/link").exists());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("notes/link")
            && err.contains("hub-data/nervature.db")
            && err.contains("excluded"),
        "error must name the alias and its excluded target: {err}"
    );

    // DEPOIS: clean snapshot — no destination created (no runtime bytes
    // under any name), no backup, no manifest, no build/up.
    assert!(!stack.exists());
    assert!(!root.path().join("backup").exists());
    assert!(!root.path().join(".provision-sync-backup.json").exists());
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
}

#[test]
fn production_sync_rolls_back_seeded_files_when_a_later_step_fails() {
    // DEST-3 negative: a failure after seeding/up (hub health deadline)
    // rolls the seeded creations back — existed_before=false files are
    // removed and only manifest/rollback telemetry remains. First install
    // has no previous stack: the rollback must not call restore-up (the
    // fake fails if docker-compose.yml is absent, like real compose).
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, _seed_calls) = recording_ctx(root.path(), seed_stack.path(), false);
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());
    ctx.env.insert(
        "ENVIRONMENT_PROJECT_NAME".to_string(),
        "seed-project".to_string(),
    );
    write_fixture_file(
        &root.path().join("docker-compose.yml"),
        "NEW-MAIN-COMPOSE\n",
    );
    write_fixture_file(
        &root.path().join("translator/Dockerfile"),
        "FROM python:3.12-slim\n# translator\n",
    );
    write_fixture_file(
        &root.path().join("executor/Dockerfile"),
        "FROM python:3.12-slim\nCOPY runner.py /runner.py\n",
    );
    write_fixture_file(&root.path().join("executor/runner.py"), "# runner\n");
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("media-stack-teste");
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(ComposeFileRequiredTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.clone(),
        required: PathBuf::from("docker-compose.yml"),
        watch: vec![
            PathBuf::from("docker-compose.yml"),
            PathBuf::from("executor/Dockerfile"),
        ],
    });
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    assert!(!stack.exists());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("rollback restored"),
        "the failure must roll the seeding back: {err}"
    );
    assert!(
        err.contains("did not become healthy within 0s") && err.contains("deadline hub-health"),
        "the original health cause must be preserved: {err}"
    );
    assert!(
        err.contains("no previous destination stack to restore"),
        "the skip must be named: {err}"
    );
    assert!(
        !err.contains("restore up failed"),
        "no failed restore-up may mask the original cause: {err}"
    );

    // DURANTE: exactly one transport call (the original up); no restore-up
    // against the empty destination and never the ephemeral project.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the original failed-health up");
        assert_eq!(calls[0].request.args, ["up", "-d", "--force-recreate"]);
        assert_eq!(calls[0].request.project_name, "seed-project");
        assert_ne!(
            calls[0].request.project_name, "media-stack-42",
            "no ephemeral project may reach restore-up"
        );
        let (kind, bytes) = &calls[0].binds[&PathBuf::from("docker-compose.yml")];
        assert_eq!(kind, "file", "the first up must see the seeded compose");
        assert_eq!(bytes.as_deref(), Some(b"NEW-MAIN-COMPOSE\n".as_slice()));
    }

    // DEPOIS: seeded creations removed (existed_before=false), no marker.
    assert!(!stack.join("docker-compose.yml").exists());
    assert!(!stack.join("translator/Dockerfile").exists());
    assert!(!stack.join("executor/Dockerfile").exists());
    assert!(!stack.join(".env").exists());
    assert!(!root.path().join(".provision-synced.json").exists());
    let manifest = read_manifest(root.path());
    let files = manifest["files"].as_array().expect("files array");
    let entry = files
        .iter()
        .find(|entry| entry["path"] == "docker-compose.yml")
        .expect("manifest must record the seeded compose");
    assert_eq!(entry["existed_before"], false);
    assert_eq!(entry["backup"], serde_json::Value::Null);
}

#[test]
fn production_sync_first_install_failure_skips_restore_up_without_previous_stack() {
    // First install into an absent destination: the seed writes the full
    // tree, up succeeds and hub health fails. The rollback removes the
    // created files and must not call restore-up: the fake fails when
    // docker-compose.yml is missing, like real compose on an empty dir.
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, _harness) = production_sync_ctx(root.path(), seed_stack.path(), 0, false);
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());
    ctx.env.insert(
        "ENVIRONMENT_PROJECT_NAME".to_string(),
        "clean-install-proj".to_string(),
    );
    write_fixture_file(
        &root.path().join("docker-compose.yml"),
        "NEW-MAIN-COMPOSE\n",
    );
    write_fixture_file(
        &root.path().join("executor/Dockerfile"),
        "FROM python:3.12-slim\nCOPY runner.py /runner.py\n",
    );
    write_fixture_file(&root.path().join("executor/runner.py"), "# runner\n");
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("media-stack-new");
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(ComposeFileRequiredTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.clone(),
        required: PathBuf::from("docker-compose.yml"),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("docker-compose.yml"),
            PathBuf::from("executor/Dockerfile"),
        ],
    });
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    // ANTES: destination absent, no calls.
    assert!(!stack.exists());
    assert!(calls.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    // O erro preserva a causa original e registra a nota nomeada de skip.
    assert!(
        err.contains("did not become healthy within 0s") && err.contains("deadline hub-health"),
        "original health cause must survive: {err}"
    );
    assert!(err.contains("rollback restored"), "{err}");
    assert!(
        err.contains("no previous destination stack to restore"),
        "skip note must be named: {err}"
    );
    assert!(
        !err.contains("restore up failed"),
        "no failed restore-up may mask the cause: {err}"
    );
    // DURANTE: exactly one call (the original up that failed health); no
    // restore-up call and no ephemeral project in any call.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(
            calls.len(),
            1,
            "only the original up may reach the transport: {:?}",
            calls
                .iter()
                .map(|call| (&call.request.project_name, &call.request.files))
                .collect::<Vec<_>>()
        );
        assert_eq!(calls[0].request.args, ["up", "-d", "--force-recreate"]);
        assert_eq!(calls[0].request.project_name, "clean-install-proj");
        assert!(
            calls
                .iter()
                .all(|call| call.request.project_name != "media-stack-42"),
            "ephemeral project never reaches restore-up"
        );
        let (kind, bytes) = &calls[0].binds[&PathBuf::from("docker-compose.yml")];
        assert_eq!(kind, "file");
        assert_eq!(bytes.as_deref(), Some(b"NEW-MAIN-COMPOSE\n".as_slice()));
    }
    // DEPOIS: files created by the seed are gone, no sync marker.
    assert!(!stack.join(".env").exists());
    assert!(!stack.join("docker-compose.yml").exists());
    assert!(!stack.join("executor/Dockerfile").exists());
    assert!(!stack.join("executor/scripts/run.sh").exists());
    assert!(!root.path().join(".provision-synced.json").exists());
    let manifest = read_manifest(root.path());
    let files = manifest["files"].as_array().expect("files array");
    let entry = files
        .iter()
        .find(|entry| entry["path"] == "docker-compose.yml")
        .expect("manifest must record the seeded compose");
    assert_eq!(entry["existed_before"], false);
    assert_eq!(entry["backup"], serde_json::Value::Null);
}

#[test]
fn production_sync_partial_destination_without_env_skips_restore_up() {
    // First install over an existing partial directory without `.env`:
    // the seed restores previous bytes and removes created files, but the
    // rollback must not call restore-up and must keep the original cause.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, false);
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());
    ctx.env.insert(
        "ENVIRONMENT_PROJECT_NAME".to_string(),
        "partial-project".to_string(),
    );
    write_fixture_file(
        &root.path().join("docker-compose.yml"),
        "NEW-MAIN-COMPOSE\n",
    );
    // Partial destination: no `.env` before the sync; some previous files
    // must be restored, others (created by the seed) removed.
    std::fs::remove_file(stack.path().join(".env")).unwrap();
    std::fs::remove_file(stack.path().join("nginx/nginx.generated.conf")).unwrap();
    std::fs::remove_file(stack.path().join("transmission/config/settings.json")).unwrap();
    write_fixture_file(&stack.path().join("events.json"), "PREV-EVENTS\n");
    write_fixture_file(&stack.path().join("docker-compose.hub.yml"), "PREV-HUB\n");
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(ComposeFileRequiredTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.path().to_path_buf(),
        required: PathBuf::from("docker-compose.yml"),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("docker-compose.yml"),
            PathBuf::from("events.json"),
            PathBuf::from("docker-compose.hub.yml"),
        ],
    });
    // ANTES: partial destination without `.env`; previous bytes present,
    // compose/seed-only files absent.
    assert!(!stack.path().join(".env").exists());
    assert!(!stack.path().join("docker-compose.yml").exists());
    assert_eq!(
        std::fs::read_to_string(stack.path().join("events.json")).unwrap(),
        "PREV-EVENTS\n"
    );

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("did not become healthy within 0s") && err.contains("deadline hub-health"),
        "original health cause must be preserved: {err}"
    );
    assert!(err.contains("rollback restored"), "{err}");
    assert!(
        err.contains("no previous destination stack to restore"),
        "skip must be named: {err}"
    );
    assert!(
        !err.contains("restore up failed"),
        "no restore-up failure may mask the cause: {err}"
    );
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the original up, no restore-up");
        assert_eq!(calls[0].request.args, ["up", "-d", "--force-recreate"]);
        assert_eq!(calls[0].request.project_name, "partial-project");
        assert!(
            calls
                .iter()
                .all(|call| call.request.project_name != "media-stack-42"),
            "ephemeral project never reaches a call"
        );
    }
    // DEPOIS: previous bytes restored, created files removed.
    assert_eq!(
        std::fs::read_to_string(stack.path().join("events.json")).unwrap(),
        "PREV-EVENTS\n"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("docker-compose.hub.yml")).unwrap(),
        "PREV-HUB\n"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );
    assert!(!stack.path().join(".env").exists());
    assert!(!stack.path().join("docker-compose.yml").exists());
    assert!(!stack.path().join("nginx/nginx.generated.conf").exists());
    assert!(!stack
        .path()
        .join("transmission/config/settings.json")
        .exists());
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert!(!root.path().join(".provision-synced.json").exists());
    let manifest = read_manifest(root.path());
    let files = manifest["files"].as_array().expect("files array");
    let entry = files
        .iter()
        .find(|entry| entry["path"] == "events.json")
        .expect("manifest must record the previous events");
    assert_eq!(entry["existed_before"], true);
    let created = files
        .iter()
        .find(|entry| entry["path"] == "docker-compose.yml")
        .expect("manifest must record the created compose");
    assert_eq!(created["existed_before"], false);
    assert_eq!(created["backup"], serde_json::Value::Null);
}

#[test]
fn production_sync_seeding_skips_a_directory_at_a_hub_data_underlay_path() {
    // DEST-3 negative: hub-data/events.json present as a directory in
    // the run root is not seeded as a file; the regular proxy.json
    // underlay still is, and the database never travels.
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let (mut ctx, _harness) = production_sync_ctx(root.path(), seed_stack.path(), 0, true);
    write_fixture_file(
        &root.path().join("hub-data/events.json/nested.txt"),
        "NESTED\n",
    );
    write_fixture_file(&root.path().join("hub-data/proxy.json"), "{\"hub\":true}\n");
    write_fixture_file(
        &root.path().join("hub-data/nervature.db"),
        "FAKE-DB-BYTES\n",
    );
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("media-stack-teste");
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    assert!(root.path().join("hub-data/events.json").is_dir());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    assert_eq!(
        std::fs::read_to_string(stack.join("hub-data/proxy.json")).unwrap(),
        "{\"hub\":true}\n",
        "the regular proxy.json underlay must be seeded"
    );
    // DEST-6 pre-creates the directory itself (0755) like every
    // source dir, but it is never seeded as a file and its content
    // never travels.
    assert!(
        !stack.join("hub-data/events.json").is_file(),
        "a directory at the underlay path must not be seeded as a file"
    );
    assert!(!stack.join("hub-data/events.json/nested.txt").exists());
    assert!(!stack.join("hub-data/nervature.db").exists());
}

/// Bind-type snapshot taken inside the fake transport at call time:
/// `(kind, bytes)` per watched relative path. The byte content is the
/// (B2) lock: a guarantee that only creates empty placeholders fails
/// these assertions.
struct RecordedCall {
    request: ComposeRequest,
    binds: BTreeMap<PathBuf, (String, Option<Vec<u8>>)>,
}

fn bind_snapshot(path: &Path) -> (String, Option<Vec<u8>>) {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => ("symlink".to_string(), None),
        Ok(metadata) if metadata.is_dir() => ("dir".to_string(), None),
        Ok(metadata) if metadata.is_file() => ("file".to_string(), std::fs::read(path).ok()),
        Ok(_) => ("other".to_string(), None),
        Err(_) => ("absent".to_string(), None),
    }
}

/// Fake Docker daemon on a unix socket answering `GET /networks` with
/// the given subnets (the DEST-4 allocation probes the daemon through
/// bollard exactly like production; no real daemon is involved).
fn start_fake_docker_networks(dir: &Path, subnets: &[&str]) -> PathBuf {
    let socket = dir.join("fake-docker.sock");
    let listener =
        std::os::unix::net::UnixListener::bind(&socket).expect("bind fake docker networks");
    let networks: Vec<String> = subnets
        .iter()
        .enumerate()
        .map(|(index, subnet)| {
            format!(
                "{{\"Name\":\"net-{index}\",\"Id\":\"id-{index}\",\"IPAM\":{{\"Driver\":\"default\",\"Config\":[{{\"Subnet\":\"{subnet}\"}}]}}}}"
            )
        })
        .collect();
    let body = format!("[{}]", networks.join(","));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let body = body.clone();
            std::thread::spawn(move || {
                use std::io::{BufRead, BufReader, Write};
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(10)));
                let _ = stream.set_write_timeout(Some(std::time::Duration::from_secs(10)));
                let mut reader = BufReader::new(match stream.try_clone() {
                    Ok(clone) => clone,
                    Err(_) => return,
                });
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).is_err() {
                    return;
                }
                loop {
                    let mut line = String::new();
                    match reader.read_line(&mut line) {
                        Ok(0) | Err(_) => return,
                        Ok(_) => {}
                    }
                    if line.trim().is_empty() {
                        break;
                    }
                }
                let header = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(header.as_bytes());
                let _ = stream.write_all(body.as_bytes());
                let _ = stream.flush();
            });
        }
    });
    socket
}

const DEST_EPHEMERAL_ENV: &str = "COMPOSE_PROJECT_NAME=media-stack-42\nNGINX_HTTP_PORT=18080\nNGINX_ALT_PORT=18081\nNAME_PREFIX=media-stack-42-\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\nMEDIA_NET_SUBNET=172.16.0.0/16\nWHITELIST=127.0.0.1,::1,172.16.*\n";
const DEST_EPHEMERAL_SETTINGS: &str = "{\"rpc-whitelist\":\"127.0.0.1,::1,172.16.*\"}\n";
const DEST_ALLOCATED_SUBNET: &str = "172.17.0.0/16";
const DEST_ALLOCATED_WHITELIST: &str = "127.0.0.1,::1,172.17.*";

fn destination_subnet_ctx(
    root: &Path,
    stack: &Path,
    seed_stack: &Path,
    watch_stack: &Path,
    docker_socket: &str,
) -> (
    BuiltinCtx,
    ProductionSyncHarness,
    Arc<Mutex<Vec<RecordedCall>>>,
) {
    let (mut ctx, harness) = production_sync_ctx(root, seed_stack, 0, true);
    write_fixture_file(&root.join(".env"), DEST_EPHEMERAL_ENV);
    write_fixture_file(
        &root.join("transmission/config/settings.json"),
        DEST_EPHEMERAL_SETTINGS,
    );
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    ctx.env
        .insert("DOCKER_SOCKET".to_string(), docker_socket.to_string());
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        stack_dir: watch_stack.to_path_buf(),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("transmission/config/settings.json"),
        ],
    });
    (ctx, harness, calls)
}

#[test]
fn production_sync_allocates_destination_subnet_for_fresh_destination() {
    // DEST-4 (a): absent destination — today the promoted .env carries
    // the ephemeral allocation (172.16.0.0/16), still occupied by the
    // validation stack at the destination up (run 69 Pool overlaps).
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let docker_dir = tempfile::tempdir().unwrap();
    let socket = start_fake_docker_networks(docker_dir.path(), &["172.16.0.0/16"]);
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("nested").join("media-stack-teste");
    let (ctx, harness, calls) = destination_subnet_ctx(
        root.path(),
        &stack,
        seed_stack.path(),
        &stack,
        &socket.to_string_lossy(),
    );
    // ANTES: destination absent, generated artifacts carry the ephemeral
    // subnet/whitelist prefix, no up yet.
    assert!(!stack.exists());
    assert!(calls.lock().unwrap().is_empty());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: at the single up, the destination .env/settings already
    // carry the newly allocated subnet, never the ephemeral one.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        assert_eq!(calls[0].request.args, ["up", "-d", "--force-recreate"]);
        let env_bytes = calls[0].binds[&PathBuf::from(".env")]
            .1
            .as_deref()
            .expect("promoted .env at the up");
        let env_text = String::from_utf8(env_bytes.to_vec()).unwrap();
        assert!(
            env_text.contains(&format!("MEDIA_NET_SUBNET={DEST_ALLOCATED_SUBNET}")),
            "allocated subnet must be in the values at the up: {env_text}"
        );
        assert!(
            !env_text.contains("172.16.0.0/16"),
            "ephemeral subnet must not reach the up: {env_text}"
        );
        let settings_bytes = calls[0].binds[&PathBuf::from("transmission/config/settings.json")]
            .1
            .as_deref()
            .expect("promoted settings at the up");
        let settings_text = String::from_utf8(settings_bytes.to_vec()).unwrap();
        assert!(
            settings_text.contains(DEST_ALLOCATED_WHITELIST),
            "allocated whitelist prefix must be in settings at the up: {settings_text}"
        );
        assert!(
            !settings_text.contains("172.16.*"),
            "ephemeral whitelist prefix must not reach the up: {settings_text}"
        );
    }

    // DEPOIS: promoted .env/settings stamped with the allocated subnet.
    let promoted = read_run_env(&stack.join(".env")).unwrap();
    assert_eq!(promoted["MEDIA_NET_SUBNET"], DEST_ALLOCATED_SUBNET);
    assert_eq!(promoted["WHITELIST"], DEST_ALLOCATED_WHITELIST);
    let settings =
        std::fs::read_to_string(stack.join("transmission/config/settings.json")).unwrap();
    assert_eq!(settings, "{\"rpc-whitelist\":\"127.0.0.1,::1,172.17.*\"}\n");
    assert_eq!(harness.build_calls.lock().unwrap().len(), 1);
    assert_eq!(
        *harness.health_calls.lock().unwrap(),
        ["media-stack-42-hub".to_string()]
    );
    assert!(root.path().join(".provision-synced.json").is_file());
}

#[test]
fn production_sync_allocates_destination_subnet_when_dest_env_lacks_it() {
    // DEST-4 (b): existing destination whose .env has no MEDIA_NET_SUBNET
    // — today the ephemeral allocation wins the merge unchanged.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let docker_dir = tempfile::tempdir().unwrap();
    let socket = start_fake_docker_networks(docker_dir.path(), &["172.16.0.0/16"]);
    let (ctx, harness, calls) = destination_subnet_ctx(
        root.path(),
        stack.path(),
        stack.path(),
        stack.path(),
        &socket.to_string_lossy(),
    );
    let dest_env = "COMPOSE_PROJECT_NAME=anime2\nNGINX_HTTP_PORT=80\nNGINX_ALT_PORT=32560\nNAME_PREFIX=anime2-\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\n";
    write_fixture_file(&stack.path().join(".env"), dest_env);
    // ANTES: destination identity is its own and carries no subnet.
    let before = read_run_env(&stack.path().join(".env")).unwrap();
    assert_eq!(before["COMPOSE_PROJECT_NAME"], "anime2");
    assert!(!before.contains_key("MEDIA_NET_SUBNET"));
    assert_eq!(
        std::fs::read_to_string(stack.path().join("transmission/config/settings.json")).unwrap(),
        "OLD-SETTINGS\n"
    );

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: the up already runs on the stamped artifacts under the
    // destination project.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        assert_eq!(calls[0].request.project_name, "anime2");
        let env_bytes = calls[0].binds[&PathBuf::from(".env")]
            .1
            .as_deref()
            .expect("promoted .env at the up");
        let env_text = String::from_utf8(env_bytes.to_vec()).unwrap();
        assert!(
            env_text.contains(&format!("MEDIA_NET_SUBNET={DEST_ALLOCATED_SUBNET}")),
            "allocated subnet must be in the values at the up: {env_text}"
        );
        assert!(
            !env_text.contains("172.16.0.0/16"),
            "ephemeral subnet must not reach the up: {env_text}"
        );
        let settings_bytes = calls[0].binds[&PathBuf::from("transmission/config/settings.json")]
            .1
            .as_deref()
            .expect("promoted settings at the up");
        let settings_text = String::from_utf8(settings_bytes.to_vec()).unwrap();
        assert!(
            settings_text.contains(DEST_ALLOCATED_WHITELIST),
            "allocated whitelist prefix must be in settings at the up: {settings_text}"
        );
        assert!(
            !settings_text.contains("172.16.*"),
            "ephemeral whitelist prefix must not reach the up: {settings_text}"
        );
    }

    // DEPOIS: allocated subnet stamped, destination identity preserved,
    // previous bytes backed up byte for byte.
    let promoted = read_run_env(&stack.path().join(".env")).unwrap();
    assert_eq!(promoted["MEDIA_NET_SUBNET"], DEST_ALLOCATED_SUBNET);
    assert_eq!(promoted["WHITELIST"], DEST_ALLOCATED_WHITELIST);
    assert_eq!(promoted["COMPOSE_PROJECT_NAME"], "anime2");
    assert_eq!(promoted["NGINX_HTTP_PORT"], "80");
    let settings =
        std::fs::read_to_string(stack.path().join("transmission/config/settings.json")).unwrap();
    assert_eq!(settings, "{\"rpc-whitelist\":\"127.0.0.1,::1,172.17.*\"}\n");
    let manifest = read_manifest(root.path());
    let backup_dir = PathBuf::from(manifest["backup_dir"].as_str().unwrap());
    assert_eq!(
        std::fs::read_to_string(backup_dir.join(".env")).unwrap(),
        dest_env
    );
    assert_eq!(
        std::fs::read_to_string(backup_dir.join("transmission/config/settings.json")).unwrap(),
        "OLD-SETTINGS\n"
    );
    assert_eq!(
        *harness.health_calls.lock().unwrap(),
        ["anime2-hub".to_string()]
    );
}

#[test]
fn production_sync_preserves_destination_subnet_and_skips_allocation() {
    // DEST-4 (c) compat pin: a destination with its own MEDIA_NET_SUBNET
    // keeps today's bytes exactly and never lists Docker networks — the
    // socket path does not exist, so any listing would fail closed.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let docker_dir = tempfile::tempdir().unwrap();
    let missing_socket = docker_dir.path().join("no-such.sock");
    let (ctx, harness, calls) = destination_subnet_ctx(
        root.path(),
        stack.path(),
        stack.path(),
        stack.path(),
        &missing_socket.to_string_lossy(),
    );
    let dest_env = "COMPOSE_PROJECT_NAME=anime2\nNGINX_HTTP_PORT=80\nNGINX_ALT_PORT=32560\nNAME_PREFIX=anime2-\nMEDIA_NET_SUBNET=172.21.0.0/16\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\n";
    write_fixture_file(&stack.path().join(".env"), dest_env);
    // ANTES: destination .env carries its own subnet byte for byte,
    // settings still the OLD bytes, no up yet.
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        dest_env
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("transmission/config/settings.json")).unwrap(),
        "OLD-SETTINGS\n"
    );
    assert!(calls.lock().unwrap().is_empty());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: at the up, the promoted artifacts already carry the
    // preserved destination subnet and the untouched generated
    // whitelist/settings — no stamp, no allocation.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        assert_eq!(calls[0].request.args, ["up", "-d", "--force-recreate"]);
        assert_eq!(calls[0].request.project_name, "anime2");
        let env_bytes = calls[0].binds[&PathBuf::from(".env")]
            .1
            .as_deref()
            .expect("promoted .env at the up");
        let env_text = String::from_utf8(env_bytes.to_vec()).unwrap();
        assert!(
            env_text.contains("MEDIA_NET_SUBNET=172.21.0.0/16"),
            "preserved subnet must be in the values at the up: {env_text}"
        );
        assert!(
            env_text.contains("WHITELIST=127.0.0.1,::1,172.16.*"),
            "generated whitelist must reach the up unstamped: {env_text}"
        );
        assert!(
            !env_text.contains("172.17"),
            "no allocated subnet may appear at the up: {env_text}"
        );
        let settings_bytes = calls[0].binds[&PathBuf::from("transmission/config/settings.json")]
            .1
            .as_deref()
            .expect("promoted settings at the up");
        let settings_text = String::from_utf8(settings_bytes.to_vec()).unwrap();
        assert_eq!(
            settings_text, DEST_EPHEMERAL_SETTINGS,
            "settings must reach the up unstamped"
        );
    }

    // DEPOIS: subnet preserved; whitelist/settings byte-identical to the
    // generated artifacts, exactly as today.
    let promoted = read_run_env(&stack.path().join(".env")).unwrap();
    assert_eq!(promoted["MEDIA_NET_SUBNET"], "172.21.0.0/16");
    assert_eq!(promoted["WHITELIST"], "127.0.0.1,::1,172.16.*");
    assert_eq!(
        std::fs::read_to_string(stack.path().join("transmission/config/settings.json")).unwrap(),
        DEST_EPHEMERAL_SETTINGS
    );
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert_eq!(
        *harness.health_calls.lock().unwrap(),
        ["anime2-hub".to_string()]
    );
}

#[test]
fn production_sync_destination_subnet_listing_failure_writes_nothing() {
    // DEST-4 negative: the destination needs a new subnet but listing
    // Docker networks fails — named fail-closed error before any write.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let docker_dir = tempfile::tempdir().unwrap();
    let missing_socket = docker_dir.path().join("no-such.sock");
    let (ctx, harness, calls) = destination_subnet_ctx(
        root.path(),
        stack.path(),
        stack.path(),
        stack.path(),
        &missing_socket.to_string_lossy(),
    );
    let dest_env = "COMPOSE_PROJECT_NAME=anime2\nNGINX_HTTP_PORT=80\nNGINX_ALT_PORT=32560\nNAME_PREFIX=anime2-\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\n";
    write_fixture_file(&stack.path().join(".env"), dest_env);

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("destination") && err.contains("MEDIA_NET_SUBNET"),
        "error must name the destination subnet allocation: {err}"
    );
    assert!(
        err.contains("failing closed"),
        "error must say fail-closed: {err}"
    );
    // Zero destination writes: previous bytes intact, nothing promoted,
    // no backup tree, no build/up calls, no sync marker.
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        dest_env
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("transmission/config/settings.json")).unwrap(),
        "OLD-SETTINGS\n"
    );
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert!(!root.path().join("backup").exists());
    assert!(calls.lock().unwrap().is_empty());
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.health_calls.lock().unwrap().is_empty());
    assert!(!root.path().join(".provision-synced.json").exists());
}

const DEST_PORTS_EPHEMERAL_ENV: &str = "COMPOSE_PROJECT_NAME=media-stack-42\nNGINX_HTTP_PORT=18080\nNGINX_ALT_PORT=18081\nNAME_PREFIX=media-stack-42-\nSONARR_BASE=http://127.0.0.1:18081\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\n";
const DEST_PORTS_EPHEMERAL_HTTP: u16 = 18080;
const DEST_PORTS_EPHEMERAL_ALT: u16 = 18081;

fn destination_ports_ctx(
    root: &Path,
    stack: &Path,
    seed_stack: &Path,
    watch_stack: &Path,
    published_ports: BTreeSet<u16>,
) -> (
    BuiltinCtx,
    ProductionSyncHarness,
    Arc<Mutex<Vec<RecordedCall>>>,
) {
    let (mut ctx, harness) = production_sync_ctx(root, seed_stack, 0, true);
    write_fixture_file(&root.join(".env"), DEST_PORTS_EPHEMERAL_ENV);
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.to_string_lossy().into_owned(),
    );
    ctx.published_ports = published_ports;
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        stack_dir: watch_stack.to_path_buf(),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("nginx/nginx.conf"),
            PathBuf::from("docker-compose.hub.yml"),
        ],
    });
    (ctx, harness, calls)
}

fn dest_ports_promoted(stack: &Path) -> (u16, u16) {
    let promoted = read_run_env(&stack.join(".env")).unwrap();
    (
        promoted["NGINX_HTTP_PORT"].parse().unwrap(),
        promoted["NGINX_ALT_PORT"].parse().unwrap(),
    )
}

#[test]
fn production_sync_allocates_destination_ports_for_fresh_destination() {
    // DEST-5 (a): absent destination — today the promoted .env carries
    // the ephemeral ports (18080/18081), still published by the live
    // validation stack at the destination up (run 70 bind collision).
    let root = tempfile::tempdir().unwrap();
    let seed_stack = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let stack = parent.path().join("nested").join("media-stack-teste");
    let (ctx, harness, calls) = destination_ports_ctx(
        root.path(),
        &stack,
        seed_stack.path(),
        &stack,
        BTreeSet::from([DEST_PORTS_EPHEMERAL_HTTP, DEST_PORTS_EPHEMERAL_ALT]),
    );
    // ANTES: destination absent, generated artifacts carry the ephemeral
    // ports published by the live validation stack, no up yet.
    assert!(!stack.exists());
    assert!(calls.lock().unwrap().is_empty());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DEPOIS (ports): allocated destination ports, distinct from the
    // ephemeral published ones and from each other; the loopback
    // SONARR_BASE follows the allocated ALT.
    let (http_port, alt_port) = dest_ports_promoted(&stack);
    assert_ne!(http_port, DEST_PORTS_EPHEMERAL_HTTP);
    assert_ne!(alt_port, DEST_PORTS_EPHEMERAL_ALT);
    assert_ne!(http_port, alt_port);
    let promoted = read_run_env(&stack.join(".env")).unwrap();
    assert_eq!(
        promoted["SONARR_BASE"],
        format!("http://127.0.0.1:{alt_port}")
    );

    // DURANTE: at the single up, the destination .env already carries
    // the allocated ports/base — never the ephemeral ones.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        assert_eq!(calls[0].request.args, ["up", "-d", "--force-recreate"]);
        let env_bytes = calls[0].binds[&PathBuf::from(".env")]
            .1
            .as_deref()
            .expect("promoted .env at the up");
        let env_text = String::from_utf8(env_bytes.to_vec()).unwrap();
        assert!(
            env_text.contains(&format!("NGINX_HTTP_PORT={http_port}")),
            "allocated http port must be in the values at the up: {env_text}"
        );
        assert!(
            env_text.contains(&format!("NGINX_ALT_PORT={alt_port}")),
            "allocated alt port must be in the values at the up: {env_text}"
        );
        assert!(
            env_text.contains(&format!("SONARR_BASE=http://127.0.0.1:{alt_port}")),
            "loopback SONARR_BASE must carry the allocated alt at the up: {env_text}"
        );
        assert!(
            !env_text.contains(&format!("NGINX_HTTP_PORT={DEST_PORTS_EPHEMERAL_HTTP}")),
            "ephemeral http port must not reach the up: {env_text}"
        );
        assert!(
            !env_text.contains(&format!("NGINX_ALT_PORT={DEST_PORTS_EPHEMERAL_ALT}")),
            "ephemeral alt port must not reach the up: {env_text}"
        );
        assert!(
            !env_text.contains(&format!("127.0.0.1:{DEST_PORTS_EPHEMERAL_ALT}")),
            "ephemeral SONARR_BASE port must not reach the up: {env_text}"
        );
    }
    assert_eq!(harness.build_calls.lock().unwrap().len(), 1);
    assert!(root.path().join(".provision-synced.json").is_file());
}

#[test]
fn production_sync_destination_ports_reseed_when_dest_env_absent() {
    // DEST-5 (b): partial destination left by a rolled-back attempt —
    // the directory exists but has no .env, so today the selective plan
    // runs and never re-seeds nginx/nginx.conf (the underlay of the
    // nested nginx mount), and the up dies at the mountpoint (run 70).
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness, calls) = destination_ports_ctx(
        root.path(),
        stack.path(),
        stack.path(),
        stack.path(),
        BTreeSet::from([DEST_PORTS_EPHEMERAL_HTTP, DEST_PORTS_EPHEMERAL_ALT]),
    );
    std::fs::remove_file(stack.path().join(".env")).unwrap();
    // ANTES: the destination directory exists (partial) with no .env
    // and no nginx/nginx.conf; the run root carries the conf to seed.
    assert!(stack.path().is_dir());
    assert!(!stack.path().join(".env").exists());
    assert!(!stack.path().join("nginx/nginx.conf").exists());
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );
    assert!(calls.lock().unwrap().is_empty());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: at the single up, nginx/nginx.conf and the compose file
    // are already regular seeded files in the destination.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        for rel in ["nginx/nginx.conf", "docker-compose.hub.yml"] {
            let (kind, bytes) = &calls[0].binds[&PathBuf::from(rel)];
            assert_eq!(kind, "file", "{rel} must be a regular file at the up");
            let source = std::fs::read(root.path().join(rel)).unwrap();
            assert_eq!(
                bytes.as_deref(),
                Some(source.as_slice()),
                "{rel} must be byte-equal at the up"
            );
        }
    }

    // DEPOIS: seeded conf/compose byte-equal, allocated ports stamped
    // (no .env at the start), and the partial destination's own
    // keep.txt untouched by the seed.
    assert_eq!(
        std::fs::read_to_string(stack.path().join("nginx/nginx.conf")).unwrap(),
        std::fs::read_to_string(root.path().join("nginx/nginx.conf")).unwrap()
    );
    let (http_port, alt_port) = dest_ports_promoted(stack.path());
    assert_ne!(http_port, DEST_PORTS_EPHEMERAL_HTTP);
    assert_ne!(alt_port, DEST_PORTS_EPHEMERAL_ALT);
    assert_ne!(http_port, alt_port);
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );
    assert_eq!(harness.build_calls.lock().unwrap().len(), 1);
    assert!(root.path().join(".provision-synced.json").is_file());
}

#[test]
fn production_sync_preserves_complete_destination_ports_without_allocating() {
    // DEST-5 (c) compat pin: a destination whose .env carries its own
    // NGINX_HTTP_PORT/NGINX_ALT_PORT keeps them (and its SONARR_BASE)
    // byte-identical, with no allocation against the published view —
    // the ctx publishes the ephemeral ports, so any allocation would
    // move the generated values, never the preserved ones.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness, calls) = destination_ports_ctx(
        root.path(),
        stack.path(),
        stack.path(),
        stack.path(),
        BTreeSet::from([DEST_PORTS_EPHEMERAL_HTTP, DEST_PORTS_EPHEMERAL_ALT]),
    );
    let dest_env = "COMPOSE_PROJECT_NAME=anime2\nNGINX_HTTP_PORT=80\nNGINX_ALT_PORT=32560\nNAME_PREFIX=anime2-\nSONARR_BASE=http://anime.example:32560\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\n";
    write_fixture_file(&stack.path().join(".env"), dest_env);
    // ANTES: destination .env carries its own ports/base byte for byte
    // and no nginx/nginx.conf (a complete checkout would carry one;
    // its absence proves the selective plan below does not seed).
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        dest_env
    );
    assert!(!stack.path().join("nginx/nginx.conf").exists());
    assert!(calls.lock().unwrap().is_empty());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // DURANTE: at the up, the preserved ports/base are already in the
    // promoted values — never the ephemeral ones.
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "only the destination up compose call");
        let env_bytes = calls[0].binds[&PathBuf::from(".env")]
            .1
            .as_deref()
            .expect("promoted .env at the up");
        let env_text = String::from_utf8(env_bytes.to_vec()).unwrap();
        assert!(
            env_text.contains("NGINX_HTTP_PORT=80"),
            "preserved http port must be in the values at the up: {env_text}"
        );
        assert!(
            env_text.contains("NGINX_ALT_PORT=32560"),
            "preserved alt port must be in the values at the up: {env_text}"
        );
        assert!(
            env_text.contains("SONARR_BASE=http://anime.example:32560"),
            "preserved SONARR_BASE must be in the values at the up: {env_text}"
        );
        assert!(
            !env_text.contains(&format!("NGINX_HTTP_PORT={DEST_PORTS_EPHEMERAL_HTTP}")),
            "ephemeral http port must not reach the up: {env_text}"
        );
        assert!(
            !env_text.contains(&format!("NGINX_ALT_PORT={DEST_PORTS_EPHEMERAL_ALT}")),
            "ephemeral alt port must not reach the up: {env_text}"
        );
        assert!(
            !env_text.contains("127.0.0.1"),
            "no loopback base may replace the preserved one: {env_text}"
        );
    }

    // DEPOIS: preserved values unchanged; with a .env present at the
    // start the selective plan still does not seed nginx/nginx.conf.
    let promoted = read_run_env(&stack.path().join(".env")).unwrap();
    assert_eq!(promoted["NGINX_HTTP_PORT"], "80");
    assert_eq!(promoted["NGINX_ALT_PORT"], "32560");
    assert_eq!(promoted["SONARR_BASE"], "http://anime.example:32560");
    assert!(!stack.path().join("nginx/nginx.conf").exists());
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert_eq!(
        *harness.health_calls.lock().unwrap(),
        ["anime2-hub".to_string()]
    );
}

#[test]
fn production_sync_destination_ports_exhaustion_writes_nothing() {
    // DEST-5 negative: the destination needs new ports but the
    // published view leaves none at/above the preference — named
    // fail-closed exhaustion before any write, build or up.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let saturated: BTreeSet<u16> = (DEST_PORTS_EPHEMERAL_HTTP..=65534).collect();
    let (ctx, harness, calls) = destination_ports_ctx(
        root.path(),
        stack.path(),
        stack.path(),
        stack.path(),
        saturated,
    );
    let dest_env = "COMPOSE_PROJECT_NAME=anime2\nNAME_PREFIX=anime2-\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\n";
    write_fixture_file(&stack.path().join(".env"), dest_env);

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("destination") && err.contains("NGINX_HTTP_PORT"),
        "error must name the destination port allocation: {err}"
    );
    assert!(
        err.contains("failing closed"),
        "error must say fail-closed: {err}"
    );
    // Zero destination writes: previous bytes intact, nothing promoted
    // beyond the seeded destination fixtures, no backup tree, no
    // build/up calls, no sync marker.
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        dest_env
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("transmission/config/settings.json")).unwrap(),
        "OLD-SETTINGS\n"
    );
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert!(!root.path().join("backup").exists());
    assert!(calls.lock().unwrap().is_empty());
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.health_calls.lock().unwrap().is_empty());
    assert!(!root.path().join(".provision-synced.json").exists());
}

struct RecordingTransport {
    calls: Arc<Mutex<Vec<RecordedCall>>>,
    stack_dir: PathBuf,
    watch: Vec<PathBuf>,
}

impl ComposeTransport for RecordingTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        let binds = self
            .watch
            .iter()
            .map(|rel| (rel.clone(), bind_snapshot(&self.stack_dir.join(rel))))
            .collect();
        self.calls.lock().unwrap().push(RecordedCall {
            request: req.clone(),
            binds,
        });
        Ok(ComposeOutput {
            exit_code: 0,
            stdout: String::new(),
            stderr: String::new(),
        })
    }
}

/// Transport that models the real compose requirement: a call fails when
/// the required compose file is absent at call time (the empty-destination
/// restore-up from the first-install bug). Every call is recorded before
/// the check so an improper call is visible even when it fails.
struct ComposeFileRequiredTransport {
    calls: Arc<Mutex<Vec<RecordedCall>>>,
    stack_dir: PathBuf,
    required: PathBuf,
    watch: Vec<PathBuf>,
}

impl ComposeTransport for ComposeFileRequiredTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        let binds = self
            .watch
            .iter()
            .map(|rel| (rel.clone(), bind_snapshot(&self.stack_dir.join(rel))))
            .collect();
        self.calls.lock().unwrap().push(RecordedCall {
            request: req.clone(),
            binds,
        });
        let required = self.stack_dir.join(&self.required);
        if !required.is_file() {
            return Ok(ComposeOutput {
                exit_code: 1,
                stdout: String::new(),
                stderr: format!("open {}: no such file or directory", required.display()),
            });
        }
        Ok(ComposeOutput {
            exit_code: 0,
            stdout: String::new(),
            stderr: String::new(),
        })
    }
}

/// Destination that already had a restorable stack before the sync: a
/// regular `.env` naming its own project and compose files, plus those
/// compose files on disk.
const RESTORABLE_UPDATE_ENV: &str = "COMPOSE_PROJECT_NAME=anime2\nCOMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\nOLD-ENV\n";

fn seed_restorable_update_destination(stack: &Path) {
    write_fixture_file(&stack.join("docker-compose.yml"), "OLD-MAIN-COMPOSE\n");
    write_fixture_file(&stack.join(".env"), RESTORABLE_UPDATE_ENV);
}

/// Sibling runner whose rebuild step mutates one destination bind path
/// before the up runs (external actor between promotion and up).
enum BindSwap {
    RemoveFile,
    MakeEmptyDir,
    MakeNonEmptyDir,
    MakeSymlinkToKeep,
    /// Copy `saved` back into the run root at `target_rel` during the
    /// rebuild (source file appearing after the sync plan was made).
    RestoreRunRootFile {
        saved: PathBuf,
    },
}

struct SwapOnBuildRunner {
    calls: Arc<Mutex<Vec<CommandRequest>>>,
    stack_dir: PathBuf,
    run_root: PathBuf,
    target_rel: PathBuf,
    swap: BindSwap,
}

impl nervature::docker_adapter::SiblingCommandRunner for SwapOnBuildRunner {
    fn run(&self, request: &CommandRequest) -> anyhow::Result<ComposeOutput> {
        self.calls.lock().unwrap().push(request.clone());
        let target = self.stack_dir.join(&self.target_rel);
        match &self.swap {
            BindSwap::RemoveFile => {
                let _ = std::fs::remove_file(&target);
            }
            BindSwap::MakeEmptyDir => {
                let _ = std::fs::remove_file(&target);
                std::fs::create_dir(&target).unwrap();
            }
            BindSwap::MakeNonEmptyDir => {
                let _ = std::fs::remove_file(&target);
                std::fs::create_dir(&target).unwrap();
                std::fs::write(target.join("keep-me.txt"), "DO-NOT-DELETE\n").unwrap();
            }
            BindSwap::MakeSymlinkToKeep => {
                let _ = std::fs::remove_file(&target);
                std::os::unix::fs::symlink(self.stack_dir.join("keep.txt"), &target).unwrap();
            }
            BindSwap::RestoreRunRootFile { saved } => {
                std::fs::copy(saved, self.run_root.join(&self.target_rel)).unwrap();
            }
        }
        Ok(ComposeOutput {
            exit_code: 0,
            stdout: String::new(),
            stderr: String::new(),
        })
    }
}

fn recording_ctx(
    root: &Path,
    stack: &Path,
    healthy: bool,
) -> (BuiltinCtx, Arc<Mutex<Vec<RecordedCall>>>) {
    let (mut ctx, _harness) = production_sync_ctx(root, stack, 0, healthy);
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.to_path_buf(),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("events.json"),
            PathBuf::from("nginx/nginx.generated.conf"),
        ],
    });
    (ctx, calls)
}

fn install_swap(
    ctx: &mut BuiltinCtx,
    stack: &Path,
    swap: BindSwap,
) -> Arc<Mutex<Vec<CommandRequest>>> {
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.sibling_runner = Some(Arc::new(SwapOnBuildRunner {
        calls: Arc::clone(&calls),
        stack_dir: stack.to_path_buf(),
        run_root: ctx.workspace.host_root.clone(),
        target_rel: PathBuf::from("events.json"),
        swap,
    }));
    calls
}

#[test]
fn production_sync_restore_up_sees_promoted_bind_content_after_rollback_removed_it() {
    // (B2) T1 RED/GREEN: existed_before=false binds are deleted by the
    // rollback (backup None); the restore-up must observe regular files
    // with the run-root promoted bytes — never absent, never daemon
    // directories, never empty placeholders. The .env exclusion is
    // proven by the restore call seeing the OLD backup bytes.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = recording_ctx(root.path(), stack.path(), false);
    seed_restorable_update_destination(stack.path());
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());
    // Destination starts without the two binds (absent-before cohort).
    std::fs::remove_file(stack.path().join("events.json")).unwrap();
    std::fs::remove_file(stack.path().join("nginx/nginx.generated.conf")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("restored up"), "restore up named: {err}");

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "update up + restore up");
    for (index, call) in calls.iter().enumerate() {
        assert_eq!(call.request.args, ["up", "-d", "--force-recreate"]);
        assert_eq!(call.request.workspace_host, stack.path());
        for rel in ["events.json", "nginx/nginx.generated.conf"] {
            let (kind, bytes) = &call.binds[&PathBuf::from(rel)];
            assert_eq!(kind, "file", "call {index} {rel} must be a regular file");
            let run_root_bytes = std::fs::read(root.path().join(rel)).unwrap();
            assert_eq!(
                bytes.as_deref(),
                Some(run_root_bytes.as_slice()),
                "call {index} {rel} must be byte-equal to the run-root copy"
            );
        }
    }
    // .env exclusion: call 1 promotes the merged .env, call 2 (restore)
    // sees the OLD backup bytes, never the ephemeral run-root copy.
    let (kind0, env0) = &calls[0].binds[&PathBuf::from(".env")];
    assert_eq!(kind0, "file");
    assert!(
        String::from_utf8_lossy(env0.as_ref().unwrap()).contains("COMPOSE_PROJECT_NAME=anime2"),
        "first up must see the promoted merged .env"
    );
    let (kind1, env1) = &calls[1].binds[&PathBuf::from(".env")];
    assert_eq!(kind1, "file");
    assert_eq!(env1.as_deref(), Some(RESTORABLE_UPDATE_ENV.as_bytes()));
}

#[test]
fn production_sync_first_up_recreates_a_bind_deleted_after_promotion() {
    // (B2) T2: an external actor deletes a promoted bind between
    // promotion and the first up (here: during the executor rebuild,
    // which runs immediately before the up). The guarantee at the top
    // of the up path re-creates it byte-equal before the transport.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = recording_ctx(root.path(), stack.path(), true);
    let _builds = install_swap(&mut ctx, stack.path(), BindSwap::RemoveFile);

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let (kind, bytes) = &calls[0].binds[&PathBuf::from("events.json")];
    assert_eq!(kind, "file");
    assert_eq!(bytes.as_deref(), Some(b"NEW-EVENTS\n".as_slice()));
}

#[test]
fn production_sync_bails_before_any_up_on_a_nonempty_bind_directory() {
    // (B2) T3 negative: a non-empty directory at a promoted bind is a
    // named bail BEFORE any up transport call (first up and restore
    // both refuse), primary error preserved, content untouched.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = recording_ctx(root.path(), stack.path(), true);
    seed_restorable_update_destination(stack.path());
    let _builds = install_swap(&mut ctx, stack.path(), BindSwap::MakeNonEmptyDir);

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("events.json") && err.contains("non-empty directory"),
        "named bail on the non-empty bind directory: {err}"
    );
    assert!(
        err.contains("restore up failed"),
        "restore refusal must be named in the note: {err}"
    );
    assert_eq!(
        calls.lock().unwrap().len(),
        0,
        "no up transport call may happen with a non-empty bind directory"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("events.json/keep-me.txt")).unwrap(),
        "DO-NOT-DELETE\n"
    );
}

#[test]
fn production_sync_bails_before_up_on_a_symlink_bind() {
    // (B2) T4 negative (first up): a symlink at a promoted bind is a
    // non-regular type — named bail before the transport. The rollback
    // then removes the symlink (backup None, absent-seed cohort), so
    // the restore-up guarantee re-creates the regular promoted file
    // and the single transport call observes only a regular
    // byte-equal bind; the symlink target is never written through.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = recording_ctx(root.path(), stack.path(), true);
    seed_restorable_update_destination(stack.path());
    std::fs::remove_file(stack.path().join("events.json")).unwrap();
    let _builds = install_swap(&mut ctx, stack.path(), BindSwap::MakeSymlinkToKeep);

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("events.json") && err.contains("not a regular file"),
        "named bail on the non-regular bind: {err}"
    );
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "only the restore-up reaches the transport");
    let (kind, bytes) = &calls[0].binds[&PathBuf::from("events.json")];
    assert_eq!(
        kind, "file",
        "no transport call may observe the symlink bind"
    );
    assert_eq!(bytes.as_deref(), Some(b"NEW-EVENTS\n".as_slice()));
    assert!(err.contains("restored up"), "restore outcome named: {err}");
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n",
        "the symlink target must never be written through"
    );
}

#[test]
fn production_sync_bind2_keeps_a_regular_hub_underlay_untouched() {
    // BIND-2: destination `hub-data/events.json` is a regular underlay
    // (the live hub's normal state) — the guarantee verifies it without
    // rewriting, and the transport sees those exact bytes at create.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    write_fixture_file(&root.path().join("hub-data/events.json"), "RUN-EVENTS\n");
    write_fixture_file(&stack.path().join("hub-data/events.json"), "LIVE-EVENTS\n");
    ctx.transport = Arc::new(DaemonSimTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.path().to_path_buf(),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("events.json"),
            PathBuf::from("hub-data/events.json"),
        ],
        delete_on_call: Vec::new(),
        delete_first_call: Vec::new(),
        first_call_seen: Arc::new(Mutex::new(false)),
    });

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let underlay = stack.path().join("hub-data/events.json");
    assert!(
        outcome.output.contains(&format!(
            "destination bind {}: verified-regular",
            underlay.display()
        )),
        "underlay guarantee telemetry missing: {}",
        outcome.output
    );
    let calls = calls.lock().unwrap();
    let (kind, bytes) = &calls[0].binds[&PathBuf::from("hub-data/events.json")];
    assert_eq!(kind, "file");
    assert_eq!(bytes.as_deref(), Some(b"LIVE-EVENTS\n".as_slice()));
    assert_eq!(
        std::fs::read_to_string(stack.path().join("hub-data/events.json")).unwrap(),
        "LIVE-EVENTS\n"
    );
}

#[test]
fn production_sync_bind2_removes_an_empty_underlay_directory_and_recreates_it() {
    // BIND-2: an empty daemon-created directory at the nested hub
    // underlay is removed and recreated byte-equal from the valid
    // run-root source before the transport up.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    write_fixture_file(&root.path().join("hub-data/events.json"), "RUN-EVENTS\n");
    std::fs::create_dir_all(stack.path().join("hub-data/events.json")).unwrap();
    ctx.transport = Arc::new(DaemonSimTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.path().to_path_buf(),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("events.json"),
            PathBuf::from("hub-data/events.json"),
        ],
        delete_on_call: Vec::new(),
        delete_first_call: Vec::new(),
        first_call_seen: Arc::new(Mutex::new(false)),
    });

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let underlay = stack.path().join("hub-data/events.json");
    assert!(
        outcome.output.contains(&format!(
            "destination bind {}: removed-empty-dir+recreated-byte-equal-from-run-root",
            underlay.display()
        )),
        "underlay recreated telemetry missing: {}",
        outcome.output
    );
    let calls = calls.lock().unwrap();
    let (kind, bytes) = &calls[0].binds[&PathBuf::from("hub-data/events.json")];
    assert_eq!(kind, "file");
    assert_eq!(bytes.as_deref(), Some(b"RUN-EVENTS\n".as_slice()));
    assert_eq!(
        std::fs::read_to_string(stack.path().join("hub-data/events.json")).unwrap(),
        "RUN-EVENTS\n"
    );
}

#[test]
fn production_sync_bind2_recreates_absent_hub_underlays_from_valid_sources() {
    // BIND-2: absent `hub-data/events.json` and `hub-data/proxy.json`
    // are recreated byte-equal when the run root carries valid regular
    // sources; the transport create sees regular files.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    write_fixture_file(&root.path().join("hub-data/events.json"), "RUN-EVENTS\n");
    write_fixture_file(&root.path().join("hub-data/proxy.json"), "{\"proxy\":true}\n");
    ctx.transport = Arc::new(DaemonSimTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.path().to_path_buf(),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("events.json"),
            PathBuf::from("hub-data/events.json"),
            PathBuf::from("hub-data/proxy.json"),
        ],
        delete_on_call: Vec::new(),
        delete_first_call: Vec::new(),
        first_call_seen: Arc::new(Mutex::new(false)),
    });

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    for (rel, content) in [
        ("hub-data/events.json", "RUN-EVENTS\n"),
        ("hub-data/proxy.json", "{\"proxy\":true}\n"),
    ] {
        let underlay = stack.path().join(rel);
        assert!(
            outcome.output.contains(&format!(
                "destination bind {}: recreated-byte-equal-from-run-root",
                underlay.display()
            )),
            "absent underlay telemetry missing for {rel}: {}",
            outcome.output
        );
        let calls = calls.lock().unwrap();
        let (kind, bytes) = &calls[0].binds[&PathBuf::from(rel)];
        assert_eq!(kind, "file", "{rel} must be regular at create");
        assert_eq!(bytes.as_deref(), Some(content.as_bytes()));
        assert_eq!(std::fs::read_to_string(stack.path().join(rel)).unwrap(), content);
    }
}

#[test]
fn production_sync_bind2_bails_before_up_on_a_nonempty_underlay_directory() {
    // BIND-2 negative: a non-empty directory at the nested underlay is
    // a named bail with zero transport up calls; its content stays.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    write_fixture_file(&root.path().join("hub-data/events.json"), "RUN-EVENTS\n");
    write_fixture_file(
        &stack.path().join("hub-data/events.json/keep-me.txt"),
        "DO-NOT-DELETE\n",
    );

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    let underlay = stack.path().join("hub-data/events.json");
    assert!(
        err.contains(&underlay.display().to_string()) && err.contains("non-empty directory"),
        "named underlay bail missing: {err}"
    );
    assert_eq!(
        calls.lock().unwrap().len(),
        0,
        "no up transport call may happen with a non-empty underlay directory"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("hub-data/events.json/keep-me.txt")).unwrap(),
        "DO-NOT-DELETE\n"
    );
}

#[test]
fn production_sync_bind2_bails_before_up_on_a_symlink_underlay() {
    // BIND-2 negative: another existing type (symlink) at the underlay
    // is a named bail with zero transport calls and no write through it.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    write_fixture_file(&root.path().join("hub-data/events.json"), "RUN-EVENTS\n");
    write_fixture_file(&stack.path().join("keep.txt"), "KEEP\n");
    std::fs::create_dir_all(stack.path().join("hub-data")).unwrap();
    std::os::unix::fs::symlink(stack.path().join("keep.txt"), stack.path().join("hub-data/events.json")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("hub-data/events.json") && err.contains("not a regular file"),
        "named underlay bail missing: {err}"
    );
    assert_eq!(calls.lock().unwrap().len(), 0, "no up on a symlink underlay");
    assert_eq!(
        std::fs::read_to_string(stack.path().join("keep.txt")).unwrap(),
        "KEEP\n"
    );
}

#[test]
fn production_sync_bind2_does_not_fabricate_an_absent_underlay_without_source() {
    // BIND-2: absent destination underlay with no valid run-root source
    // stays absent (no placeholder invented) and the sync succeeds.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    // Watch list from daemon_sim_ctx does not include underlays here.

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(!stack.path().join("hub-data/events.json").exists());
    assert!(!stack.path().join("hub-data/proxy.json").exists());
    assert_eq!(calls.lock().unwrap().len(), 1);
}

/// Resolve the host bind path for a watched rel the way compose would:
/// `events.json` goes through `${HUB_EVENTS:-./events.json}` read from
/// the destination `.env`; every other rel is stack-relative.
fn resolved_bind_path(stack_dir: &Path, rel: &Path) -> PathBuf {
    if rel == Path::new("events.json") {
        if let Ok(text) = std::fs::read_to_string(stack_dir.join(".env")) {
            for line in text.lines() {
                if let Some(value) = line.trim().strip_prefix("HUB_EVENTS=") {
                    let value = value.trim().trim_matches('"');
                    if !value.is_empty() {
                        let path = PathBuf::from(value);
                        return if path.is_absolute() {
                            path
                        } else {
                            stack_dir.join(path)
                        };
                    }
                }
            }
        }
    }
    stack_dir.join(rel)
}

/// Daemon-simulating transport: at create time an absent bind source
/// becomes a directory (and a file bind on a directory fails the
/// mount), mirroring real docker behavior the recording fake cannot
/// show. Snapshots are taken AFTER the simulated create step, so the
/// assertions prove the bind state at create, not just at call time.
struct DaemonSimTransport {
    calls: Arc<Mutex<Vec<RecordedCall>>>,
    stack_dir: PathBuf,
    watch: Vec<PathBuf>,
    /// Rels deleted at the start of every call, simulating an external
    /// actor removing the bind between the engine guarantee and the
    /// daemon create.
    delete_on_call: Vec<PathBuf>,
    /// Rels deleted only at the start of the first call.
    delete_first_call: Vec<PathBuf>,
    first_call_seen: Arc<Mutex<bool>>,
}

impl ComposeTransport for DaemonSimTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        {
            let mut seen = self.first_call_seen.lock().unwrap();
            if !*seen {
                *seen = true;
                for rel in &self.delete_first_call {
                    let _ = std::fs::remove_file(resolved_bind_path(&self.stack_dir, rel));
                }
            }
        }
        for rel in &self.delete_on_call {
            let _ = std::fs::remove_file(resolved_bind_path(&self.stack_dir, rel));
        }
        let mut mount_fail: Option<PathBuf> = None;
        for rel in &self.watch {
            let bind_path = resolved_bind_path(&self.stack_dir, rel);
            match std::fs::symlink_metadata(&bind_path) {
                Err(_) => {
                    if let Some(parent) = bind_path.parent() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                    let _ = std::fs::create_dir(&bind_path);
                    if mount_fail.is_none() {
                        mount_fail = Some(bind_path.clone());
                    }
                }
                Ok(metadata) if metadata.is_dir() => {
                    if mount_fail.is_none() {
                        mount_fail = Some(bind_path.clone());
                    }
                }
                Ok(metadata) if metadata.is_file() => {}
                Ok(_) => {
                    if mount_fail.is_none() {
                        mount_fail = Some(bind_path.clone());
                    }
                }
            }
        }
        let binds = self
            .watch
            .iter()
            .map(|rel| {
                (
                    rel.clone(),
                    bind_snapshot(&resolved_bind_path(&self.stack_dir, rel)),
                )
            })
            .collect();
        self.calls.lock().unwrap().push(RecordedCall {
            request: req.clone(),
            binds,
        });
        match mount_fail {
            Some(path) => Ok(ComposeOutput {
                exit_code: 1,
                stdout: String::new(),
                stderr: format!(
                    "mount {}: path is a directory or not a regular file",
                    path.display()
                ),
            }),
            None => Ok(ComposeOutput {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            }),
        }
    }
}

fn daemon_sim_ctx(
    root: &Path,
    stack: &Path,
    healthy: bool,
) -> (BuiltinCtx, Arc<Mutex<Vec<RecordedCall>>>) {
    let (mut ctx, _harness) = production_sync_ctx(root, stack, 0, healthy);
    let calls = Arc::new(Mutex::new(Vec::new()));
    ctx.transport = Arc::new(DaemonSimTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.to_path_buf(),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("events.json"),
            PathBuf::from("nginx/nginx.generated.conf"),
        ],
        delete_on_call: Vec::new(),
        delete_first_call: Vec::new(),
        first_call_seen: Arc::new(Mutex::new(false)),
    });
    (ctx, calls)
}

#[test]
fn production_sync_restore_up_sees_regular_binds_at_daemon_create() {
    // (B3) T1' RED/GREEN under daemon semantics: rollback deletes the
    // promoted binds (absent-before cohort); the restore-up create must
    // observe regular files with the run-root bytes, and the failure
    // summary tail must carry the BIND-1 telemetry lines per bind.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), false);
    seed_restorable_update_destination(stack.path());
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());
    std::fs::remove_file(stack.path().join("events.json")).unwrap();
    std::fs::remove_file(stack.path().join("nginx/nginx.generated.conf")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("restored up"), "restore up named: {err}");

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "update up + restore up");
    for (index, call) in calls.iter().enumerate() {
        for rel in ["events.json", "nginx/nginx.generated.conf"] {
            let (kind, bytes) = &call.binds[&PathBuf::from(rel)];
            assert_eq!(kind, "file", "call {index} {rel} regular at create");
            let run_root_bytes = std::fs::read(root.path().join(rel)).unwrap();
            assert_eq!(bytes.as_deref(), Some(run_root_bytes.as_slice()));
        }
    }
    // .env exclusion holds at create too: restore sees the old backup.
    let (_, env1) = &calls[1].binds[&PathBuf::from(".env")];
    assert_eq!(env1.as_deref(), Some(RESTORABLE_UPDATE_ENV.as_bytes()));
    // BIND-1 telemetry: summary tail carries per-bind state lines.
    let summary: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(root.path().join(".provision-failure.json")).unwrap(),
    )
    .unwrap();
    let tail = summary["tail"].as_str().unwrap();
    let events_abs = stack.path().join("events.json");
    assert!(
        tail.contains(&format!(
            "destination bind {}: verified-regular",
            events_abs.display()
        )),
        "first-up telemetry missing: {tail}"
    );
    assert!(
        tail.contains(&format!(
            "destination bind {}: recreated-byte-equal-from-run-root",
            events_abs.display()
        )),
        "restore-up telemetry missing: {tail}"
    );
}

#[test]
fn production_sync_first_up_recreates_a_deleted_bind_at_daemon_create() {
    // (B3) T2': external deletion between promotion and the first up
    // (rebuild hook) must be healed by the guarantee before the daemon
    // create — absent bind at create would become a directory and fail
    // the mount under the simulator.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    let _builds = install_swap(&mut ctx, stack.path(), BindSwap::RemoveFile);

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let (kind, bytes) = &calls[0].binds[&PathBuf::from("events.json")];
    assert_eq!(kind, "file");
    assert_eq!(bytes.as_deref(), Some(b"NEW-EVENTS\n".as_slice()));
    assert!(
        outcome.output.contains("destination bind ")
            && outcome
                .output
                .contains("recreated-byte-equal-from-run-root"),
        "telemetry for the recreated bind missing: {}",
        outcome.output
    );
}

#[test]
fn production_sync_guarantee_list_includes_binds_missing_from_writes() {
    // (B3) independence lock: events.json is absent from the run root at
    // plan time (never promoted this sync, so absent from writes) and
    // reappears in the run root during the rebuild. The guarantee list
    // derived from the run root at guarantee time must still heal the
    // destination bind byte-equal before the daemon create.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    let saved = root.path().join("events.saved.json");
    std::fs::copy(root.path().join("events.json"), &saved).unwrap();
    std::fs::remove_file(root.path().join("events.json")).unwrap();
    std::fs::remove_file(stack.path().join("events.json")).unwrap();
    let _builds = install_swap(
        &mut ctx,
        stack.path(),
        BindSwap::RestoreRunRootFile { saved },
    );

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let (kind, bytes) = &calls[0].binds[&PathBuf::from("events.json")];
    assert_eq!(kind, "file");
    assert_eq!(bytes.as_deref(), Some(b"NEW-EVENTS\n".as_slice()));
}

#[test]
fn production_sync_telemetry_names_the_removed_empty_bind_directory() {
    // (B3) T7/BIND-1: an empty daemon directory recreated at a promoted
    // bind between promotion and the up (rebuild hook replaces the
    // promoted file with an empty dir) is removed and recreated
    // byte-equal by the guarantee; the act output names both the
    // resolved path and the removed-empty-dir state for that bind.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    let events = stack.path().join("events.json");
    let _builds = install_swap(&mut ctx, stack.path(), BindSwap::MakeEmptyDir);

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(
        outcome.output.contains(&format!(
            "destination bind {}: removed-empty-dir",
            events.display()
        )),
        "removed-empty-dir telemetry missing: {}",
        outcome.output
    );
    let calls = calls.lock().unwrap();
    let (kind, bytes) = &calls[0].binds[&PathBuf::from("events.json")];
    assert_eq!(kind, "file");
    assert_eq!(bytes.as_deref(), Some(b"NEW-EVENTS\n".as_slice()));
}

#[test]
fn production_sync_error_carries_bind_telemetry_when_bind_vanishes_before_create() {
    // (B3-g2) T8' RED/GREEN: the simulator deletes events.json between
    // the guarantee and the daemon create on EVERY call (absent ->
    // directory -> mount fail, as in run11). The sync error string
    // itself must carry the per-bind guarantee lines folded in plus
    // the post-failure re-stat captured before the rollback — today
    // the error contains neither (parts are lost on the error path).
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    seed_restorable_update_destination(stack.path());
    ctx.transport = Arc::new(DaemonSimTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.path().to_path_buf(),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("events.json"),
            PathBuf::from("nginx/nginx.generated.conf"),
        ],
        delete_on_call: vec![PathBuf::from("events.json")],
        delete_first_call: Vec::new(),
        first_call_seen: Arc::new(Mutex::new(false)),
    });

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    let events_abs = stack.path().join("events.json");
    assert!(
        err.contains(&format!(
            "destination bind {}: verified-regular",
            events_abs.display()
        )),
        "guarantee telemetry must survive in the error: {err}"
    );
    assert!(
        err.contains(&format!(
            "destination bind {}: post-failure=empty-directory",
            events_abs.display()
        )),
        "post-failure re-stat must survive in the error: {err}"
    );
    assert!(
        err.contains(&format!(
            "destination bind {}: post-up=empty-directory",
            events_abs.display()
        )),
        "post-up re-stat must survive in the error: {err}"
    );
    assert_eq!(
        calls.lock().unwrap().len(),
        2,
        "first up and restore up both reached the transport"
    );
}

#[test]
fn production_sync_post_up_telemetry_distinguishes_first_and_restore_up_states() {
    // (B3-g3) T10': the bind vanishes only before the first create
    // (simulator deletes it, daemon creates a directory, mount
    // fails); the restore-up guarantee re-creates it byte-equal and
    // the second create mounts the regular file. The folded error
    // must carry post-up state per call — empty-directory on the
    // first up, regular-file on the restore-up.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, calls) = daemon_sim_ctx(root.path(), stack.path(), true);
    seed_restorable_update_destination(stack.path());
    ctx.transport = Arc::new(DaemonSimTransport {
        calls: Arc::clone(&calls),
        stack_dir: stack.path().to_path_buf(),
        watch: vec![
            PathBuf::from(".env"),
            PathBuf::from("events.json"),
            PathBuf::from("nginx/nginx.generated.conf"),
        ],
        delete_on_call: Vec::new(),
        delete_first_call: vec![PathBuf::from("events.json")],
        first_call_seen: Arc::new(Mutex::new(false)),
    });

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    let events_abs = stack.path().join("events.json");
    assert!(
        err.contains(&format!(
            "destination bind {}: post-up=empty-directory",
            events_abs.display()
        )),
        "first-up post-up state missing from the error: {err}"
    );
    assert!(
        err.contains(&format!(
            "destination bind {}: post-up=regular-file",
            events_abs.display()
        )),
        "restore-up post-up state missing from the error: {err}"
    );
    assert!(err.contains("restored up"), "restore outcome named: {err}");
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "first up + restore up");
    let (kind0, _) = &calls[0].binds[&PathBuf::from("events.json")];
    assert_eq!(kind0, "dir", "first create saw the daemon directory");
    let (kind1, bytes1) = &calls[1].binds[&PathBuf::from("events.json")];
    assert_eq!(kind1, "file", "restore create saw a regular file");
    assert_eq!(bytes1.as_deref(), Some(b"NEW-EVENTS\n".as_slice()));
}

#[test]
fn production_sync_marker_failure_error_carries_bind_telemetry() {
    // (B3-g2) T9': the marker-write failure return folds the same
    // per-bind telemetry into its error string (both sync error
    // returns carry it, not only the finish-failure one).
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, _calls) = recording_ctx(root.path(), stack.path(), true);
    std::fs::create_dir(root.path().join(".provision-synced.json")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    let events_abs = stack.path().join("events.json");
    assert!(
        err.contains(&format!(
            "destination bind {}: verified-regular",
            events_abs.display()
        )),
        "marker-failure error must carry bind telemetry: {err}"
    );
    assert!(
        err.contains("post-failure=regular-file"),
        "marker-failure error must carry post-failure state: {err}"
    );
}

#[test]
fn production_sync_rolls_back_and_restores_the_destination_up_after_a_failed_up() {
    // ENVU RED: when the destination up was attempted and a later gate
    // fails, the files roll back AND the destination stack is brought up
    // again from the restored files (restore up named in the error).
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, false);
    seed_restorable_update_destination(stack.path());
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("rollback restored"),
        "files must roll back: {err}"
    );
    assert!(
        err.contains("restored up"),
        "restore up must be named: {err}"
    );
    // DURANTE: update up attempted, then restore up after the rollback,
    // both with the restored destination project (never the ephemeral one).
    {
        let requests = harness.requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "update up + restore up: {requests:?}");
        for request in requests.iter() {
            assert_eq!(request.workspace_host, stack.path());
            assert_eq!(request.project_name, "anime2");
            assert_ne!(request.project_name, "media-stack-42");
            assert_eq!(request.args, ["up", "-d", "--force-recreate"]);
        }
    }
    // DEPOIS: destination files are the pre-sync bytes again.
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        RESTORABLE_UPDATE_ENV
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("docker-compose.yml")).unwrap(),
        "OLD-MAIN-COMPOSE\n"
    );
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert!(!root.path().join(".provision-synced.json").exists());
}

#[test]
fn production_sync_restore_up_uses_environment_project_when_restored_env_lacks_project() {
    // Update of an existing destination whose restored `.env` carries no
    // COMPOSE_PROJECT_NAME: the restore-up project comes from
    // ENVIRONMENT_PROJECT_NAME, never the ephemeral run project.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, false);
    seed_restorable_update_destination(stack.path());
    write_fixture_file(
        &stack.path().join(".env"),
        "COMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\nOLD-ENV\n",
    );
    write_fixture_file(
        &root.path().join("docker-compose.yml"),
        "NEW-MAIN-COMPOSE\n",
    );
    ctx.env.insert(
        "ENVIRONMENT_PROJECT_NAME".to_string(),
        "env-project".to_string(),
    );
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("did not become healthy within 0s") && err.contains("deadline hub-health"),
        "original health cause must be preserved: {err}"
    );
    assert!(err.contains("restored up"), "restore up named: {err}");
    {
        let requests = harness.requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "update up + restore up");
        for request in requests.iter() {
            assert_eq!(request.project_name, "env-project");
            assert_ne!(request.project_name, "media-stack-42");
            assert_eq!(
                request.files,
                [
                    PathBuf::from("docker-compose.yml"),
                    PathBuf::from("docker-compose.hub.yml"),
                ]
            );
        }
    }
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "COMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\nOLD-ENV\n"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join("docker-compose.yml")).unwrap(),
        "OLD-MAIN-COMPOSE\n"
    );
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
}

#[test]
fn production_sync_existing_destination_without_restorable_project_skips_restore_up() {
    // Restored `.env` with no COMPOSE_PROJECT_NAME and no
    // ENVIRONMENT_PROJECT_NAME: no restorable project, so restore-up is
    // skipped with a named note and never falls back to the ephemeral one.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, false);
    seed_restorable_update_destination(stack.path());
    write_fixture_file(
        &stack.path().join(".env"),
        "COMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\nOLD-ENV\n",
    );
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("did not become healthy within 0s") && err.contains("deadline hub-health"),
        "original health cause must be preserved: {err}"
    );
    assert!(err.contains("rollback restored"), "{err}");
    assert!(
        err.contains("no restorable destination project"),
        "skip must be named: {err}"
    );
    assert!(
        !err.contains("restore up failed"),
        "skip must not be reported as a failed restore-up: {err}"
    );
    let requests = harness.requests.lock().unwrap();
    assert_eq!(
        requests.len(),
        1,
        "only the original up reached the transport"
    );
    assert_eq!(requests[0].args, ["up", "-d", "--force-recreate"]);
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "COMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\nOLD-ENV\n"
    );
}

#[test]
fn production_sync_existing_destination_missing_compose_files_skips_restore_up() {
    // Restored `.env` names compose files, but one is absent at the
    // destination after rollback: no transport call, named skip.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, false);
    seed_restorable_update_destination(stack.path());
    std::fs::remove_file(stack.path().join("docker-compose.yml")).unwrap();
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("did not become healthy within 0s") && err.contains("deadline hub-health"),
        "original health cause must be preserved: {err}"
    );
    assert!(err.contains("rollback restored"), "{err}");
    assert!(
        err.contains("required compose files missing"),
        "skip must name the missing compose files: {err}"
    );
    assert!(
        !err.contains("restore up failed"),
        "skip must not be reported as a failed restore-up: {err}"
    );
    let requests = harness.requests.lock().unwrap();
    assert_eq!(
        requests.len(),
        1,
        "only the original up reached the transport"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        RESTORABLE_UPDATE_ENV
    );
    assert!(!stack.path().join("docker-compose.yml").exists());
}

#[test]
fn verify_reads_ports_from_the_destination_env_in_a_production_environment() {
    // ENVU RED: with a production environment selected, verify probes the
    // destination .env ports/project, never the ephemeral run ones.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert(
        "ENVIRONMENT_STACK_DIR".to_string(),
        stack.path().to_string_lossy().into_owned(),
    );
    let mut run_values = BTreeMap::new();
    run_values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    run_values.insert("NGINX_HTTP_PORT".to_string(), "18080".to_string());
    run_values.insert("NGINX_ALT_PORT".to_string(), "18081".to_string());
    write_run_env(root.path(), &run_values).unwrap();
    write_fixture_file(
        &stack.path().join(".env"),
        "COMPOSE_PROJECT_NAME=anime2\nNGINX_HTTP_PORT=80\nNGINX_ALT_PORT=32560\n",
    );

    let urls = Arc::new(Mutex::new(Vec::new()));
    let prober = FakeProber {
        urls: Arc::clone(&urls),
        healthy: true,
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        *urls.lock().unwrap(),
        [
            "http://127.0.0.1:80/".to_string(),
            "http://127.0.0.1:32560/".to_string()
        ]
    );
    assert!(
        !outcome.output.contains("18080") && !outcome.output.contains("18081"),
        "ephemeral ports must not be verified: {}",
        outcome.output
    );
}

#[test]
fn production_sync_refuses_a_hub_compose_symlink_that_escapes() {
    let outer = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let outside = outer.path().join("outside-compose.yml");
    write_fixture_file(&outside, "OUTSIDE-COMPOSE\n");
    std::fs::remove_file(root.path().join("docker-compose.hub.yml")).unwrap();
    std::os::unix::fs::symlink(&outside, root.path().join("docker-compose.hub.yml")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("escapes the source root") && err.contains("docker-compose.hub.yml"),
        "the hub compose symlink must be refused by name: {err}"
    );
    // Before any read/write: destination untouched, no backup, no seams.
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(!root.path().join("backup").exists());
    assert!(!root.path().join(".provision-sync-backup.json").exists());
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
}

#[test]
fn production_sync_preserves_file_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    // The destination .env is restricted: the promotion must keep 0600
    // instead of the umask default.
    std::fs::set_permissions(stack.path().join(".env"), std::fs::Permissions::from_mode(0o600))
        .unwrap();
    // A new destination inherits the source permissions (0640).
    std::fs::remove_file(stack.path().join("nginx/nginx.generated.conf")).unwrap();
    std::fs::set_permissions(
        root.path().join("nginx/nginx.generated.conf"),
        std::fs::Permissions::from_mode(0o640),
    )
    .unwrap();

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(
        mode(&stack.path().join(".env")),
        0o600,
        "the restricted destination .env must keep its mode"
    );
    assert_eq!(
        mode(&stack.path().join("nginx/nginx.generated.conf")),
        0o640,
        "a new destination inherits the source mode"
    );
    // Negative: nothing leaked to the umask default (no world/group bits).
    assert_eq!(mode(&stack.path().join(".env")) & 0o077, 0);
}

#[test]
fn production_sync_rolls_back_when_a_later_source_read_fails() {
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    // run.sh is collected after nested/lib.sh. The source is turned into a
    // DIRECTORY between the first write and the second read: the read then
    // fails with EISDIR for every user, root included (mode 0000 does not
    // stop root), so the failure does not depend on the test runner's UID.
    let unreadable = root.path().join("executor/scripts/run.sh");
    let source_path = unreadable.clone();
    let swapped = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&swapped);
    ctx.before_rename = Some(Arc::new(move |destination: &Path| {
        if destination.ends_with("executor/scripts/nested/lib.sh") && !*flag.lock().unwrap() {
            *flag.lock().unwrap() = true;
            std::fs::remove_file(&source_path).unwrap();
            std::fs::create_dir(&source_path).unwrap();
        }
    }));

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("run.sh") && err.contains("sync aborted at"),
        "error must name the failed source: {err}"
    );
    // Precondition proven after the run: the swapped source is a directory
    // whose read fails even for root, so the fixture is UID-independent.
    assert!(unreadable.is_dir());
    assert!(
        std::fs::read(&unreadable).is_err(),
        "precondition: the swapped source must be unreadable for this user"
    );
    // The first write (created nested/lib.sh) is rolled back; nothing from
    // this sync remains and the old destination is intact.
    assert!(!stack.path().join("executor/scripts/nested/lib.sh").exists());
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
}

#[test]
fn production_sync_rolls_back_when_the_marker_write_fails() {
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    seed_restorable_update_destination(stack.path());
    // A directory at the marker path makes the final write fail.
    std::fs::create_dir(root.path().join(".provision-synced.json")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("sync marker") && err.contains("rollback restored"),
        "marker failure must name itself and the rollback: {err}"
    );
    // Everything after the writes is undone: replaced restored, created
    // removed; build and destination up did run before the marker, and
    // the rollback brings the destination up again (second compose call).
    assert!(
        err.contains("restored up"),
        "restore up must be named: {err}"
    );
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        RESTORABLE_UPDATE_ENV
    );
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert_eq!(harness.build_calls.lock().unwrap().len(), 1);
    assert_eq!(harness.requests.lock().unwrap().len(), 2);
}

#[test]
fn production_sync_refuses_a_destination_dir_symlink_that_escapes() {
    let outer = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    // Replace the destination nginx dir with a symlink to an outside dir.
    std::fs::remove_dir_all(stack.path().join("nginx")).unwrap();
    std::os::unix::fs::symlink(outer.path(), stack.path().join("nginx")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("escapes the stack dir"),
        "a destination dir symlink must be refused by name: {err}"
    );
    // Nothing was written through the symlink, and the writes applied
    // before it (.env included) were rolled back.
    assert!(!outer.path().join("nginx.generated.conf").exists());
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
}

#[test]
fn production_sync_aborts_on_drift_named_by_file() {
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    // events.json is an alias of .env: .env is promoted first, so the
    // recheck of events.json sees a different hash than the snapshot.
    std::fs::remove_file(stack.path().join("events.json")).unwrap();
    std::os::unix::fs::symlink(".env", stack.path().join("events.json")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("drift detected for events.json"),
        "drift must abort naming the file: {err}"
    );
    // The drifted target was not overwritten and the earlier writes were
    // rolled back.
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(!stack.path().join("executor/scripts/run.sh").exists());
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
}

#[test]
fn production_sync_checks_destination_containment_before_reading() {
    let outer = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    // The outside target behind the symlinked directory is a DIRECTORY: the
    // read fails with EISDIR for every user, root included, so a snapshot
    // read before the containment gate would surface that I/O error instead
    // of the named containment refusal.
    let outside = outer.path().join("nginx.generated.conf");
    std::fs::create_dir(&outside).unwrap();
    std::fs::remove_dir_all(stack.path().join("nginx")).unwrap();
    std::os::unix::fs::symlink(outer.path(), stack.path().join("nginx")).unwrap();

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("escapes the stack dir"),
        "the containment refusal must come first: {err}"
    );
    assert!(
        !err.to_lowercase().contains("is a directory"),
        "the external target must never be opened: {err}"
    );
    // Nothing was written on either side: the snapshot gate runs before the
    // first write, so no backup tree, no created files, untouched stack.
    assert!(!root.path().join("backup").exists());
    assert!(!stack.path().join("executor").exists());
    assert_eq!(
        std::fs::read_to_string(stack.path().join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
    // The outside path is still the untouched empty directory: nothing was
    // written through the symlinked parent.
    assert!(outside.is_dir());
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
}

#[test]
fn production_sync_detects_parent_escape_after_the_pre_rename_gate() {
    let outer = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let stack_path = stack.path().to_path_buf();
    let outer_path = outer.path().to_path_buf();
    // The escaped write needs a tmp with the deterministic name on the far
    // side; create it together with the redirect.
    std::fs::write(
        outer_path.join(".nginx.generated.conf.provision-tmp"),
        "NEW-NGINX\n",
    )
    .unwrap();
    let redirected = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&redirected);
    let hook_stack = stack_path.clone();
    let hook_outer = outer_path.clone();
    ctx.before_rename = Some(Arc::new(move |destination: &Path| {
        if destination.ends_with("nginx/nginx.generated.conf") {
            let mut redirected = flag.lock().unwrap();
            if !*redirected {
                *redirected = true;
                std::fs::remove_dir_all(hook_stack.join("nginx")).unwrap();
                std::os::unix::fs::symlink(&hook_outer, hook_stack.join("nginx")).unwrap();
            }
        }
    }));

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("drift detected for nginx/nginx.generated.conf after writing")
            && err.contains("escaped the stack dir"),
        "the post-rename containment must be named: {err}"
    );
    // The rename did land outside (that is the detected window), and the
    // rollback refused to touch it: the escaped file is still there.
    assert!(outer_path.join("nginx.generated.conf").is_file());
    assert!(
        err.contains("cleanup skipped"),
        "the rollback must report the skipped cleanup: {err}"
    );
    // The contained writes were restored normally.
    assert_eq!(
        std::fs::read_to_string(stack_path.join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(harness.build_calls.lock().unwrap().is_empty());
    assert!(harness.requests.lock().unwrap().is_empty());
}

#[test]
fn rollback_skips_a_redirected_parent_and_keeps_the_primary_error() {
    let outer = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    // Build fails after the promotion: the rollback runs.
    let (mut ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 1, true);
    let stack_path = stack.path().to_path_buf();
    let outer_path = outer.path().to_path_buf();
    let decoy = outer_path.join("nginx.generated.conf");
    std::fs::write(&decoy, "EXTERNAL-DECOY\n").unwrap();
    let decoy_mtime = std::fs::metadata(&decoy).unwrap().modified().unwrap();
    let redirected = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&redirected);
    let hook_stack = stack_path.clone();
    let hook_outer = outer_path.clone();
    ctx.before_rename = Some(Arc::new(move |destination: &Path| {
        if destination.ends_with("transmission/config/settings.json") {
            let mut redirected = flag.lock().unwrap();
            if !*redirected {
                *redirected = true;
                std::fs::remove_dir_all(hook_stack.join("nginx")).unwrap();
                std::os::unix::fs::symlink(&hook_outer, hook_stack.join("nginx")).unwrap();
            }
        }
    }));

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    // Primary error preserved; the skipped cleanup is a named secondary.
    assert!(
        err.contains("hub-executor:local") && err.contains("exited 1"),
        "primary error must survive: {err}"
    );
    assert!(
        err.contains("cleanup skipped") && err.contains("nginx.generated.conf"),
        "the skipped cleanup must be named: {err}"
    );
    // The redirected parent was never touched: decoy content and mtime kept.
    assert_eq!(
        std::fs::read_to_string(&decoy).unwrap(),
        "EXTERNAL-DECOY\n"
    );
    assert_eq!(
        std::fs::metadata(&decoy).unwrap().modified().unwrap(),
        decoy_mtime
    );
    // Contained restores still happened.
    assert_eq!(
        std::fs::read_to_string(stack_path.join(".env")).unwrap(),
        "OLD-ENV\n"
    );
    assert!(!stack_path.join("executor/scripts/run.sh").exists());
}

struct FakeServiceHealthProbe {
    calls: Arc<Mutex<Vec<String>>>,
    healthy: bool,
    fail_first: usize,
    unhealthy_services: Vec<String>,
}

impl ServiceHealthProbe for FakeServiceHealthProbe {
    fn healthy(&self, container: &str) -> bool {
        let mut calls = self.calls.lock().unwrap();
        let prior = calls.iter().filter(|n| n.as_str() == container).count();
        calls.push(container.to_string());
        self.healthy
            && prior >= self.fail_first
            && !self
                .unhealthy_services
                .iter()
                .any(|svc| container.contains(svc.as_str()))
    }
}

struct FailRecreateTransport {
    requests: Arc<Mutex<Vec<ComposeRequest>>>,
}

impl ComposeTransport for FailRecreateTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        self.requests.lock().unwrap().push(req.clone());
        if req.args.iter().any(|a| a == "--force-recreate") {
            return Ok(ComposeOutput {
                exit_code: 3,
                stdout: String::new(),
                stderr: "recreate boom".to_string(),
            });
        }
        Ok(ComposeOutput {
            exit_code: 0,
            stdout: "ok\n".to_string(),
            stderr: String::new(),
        })
    }
}

#[test]
fn provision_recreates_nginx_once_after_app_healthy() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: "ok\n".to_string(),
        },
    });
    let probe_calls = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.service_health = Some(Arc::new(FakeServiceHealthProbe {
        calls: Arc::clone(&probe_calls),
        healthy: true,
        fail_first: 0,
        unhealthy_services: Vec::new(),
    }));

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();

    assert_eq!(outcome.code, Some(0));
    let recorded = requests.lock().unwrap();
    let argv: Vec<Vec<String>> = recorded.iter().map(|r| r.args.clone()).collect();
    assert_eq!(
        argv,
        [
            vec!["config", "--quiet"],
            vec!["up", "-d", "vpn"],
            vec!["up", "-d"],
            vec!["up", "-d", "--no-deps", "--force-recreate", "nginx"],
        ]
    );
    assert!(
        outcome.output.contains("nginx recreated"),
        "output must name the normalization: {}",
        outcome.output
    );
    let probes = probe_calls.lock().unwrap();
    assert!(!probes.is_empty());
    assert!(
        probes[0].contains("vpn"),
        "primeiro probe e' o tunnel: {probes:?}"
    );
    assert!(
        probes.iter().any(|n| n.contains("anideck")),
        "o app e' sondado antes do recreate: {probes:?}"
    );
    assert!(
        probes.iter().any(|n| n.contains("nginx")),
        "pos-recreate sonda o nginx: {probes:?}"
    );
}

#[test]
fn provision_app_never_healthy_fails_named_without_recreate() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: "ok\n".to_string(),
        },
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.service_health = Some(Arc::new(FakeServiceHealthProbe {
        calls: Arc::new(Mutex::new(Vec::new())),
        healthy: true,
        fail_first: 0,
        unhealthy_services: vec!["anideck".to_string()],
    }));
    ctx.env.insert(
        "NGINX_NORMALIZE_TIMEOUT_SECS".to_string(),
        "1".to_string(),
    );

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();

    assert!(err.contains("anideck"), "error must name the service: {err}");
    assert!(
        err.contains("deadline nginx-normalize"),
        "error must name the deadline: {err}"
    );
    let recorded = requests.lock().unwrap();
    let argv: Vec<Vec<String>> = recorded.iter().map(|r| r.args.clone()).collect();
    assert_eq!(
        argv,
        [
            vec!["config", "--quiet"],
            vec!["up", "-d", "vpn"],
            vec!["up", "-d"],
        ]
    );
    assert!(root.path().join(".provision-failure.json").exists());
}

#[test]
fn provision_nginx_recreate_failure_is_named_fail() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FailRecreateTransport {
        requests: Arc::clone(&requests),
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.service_health = Some(Arc::new(FakeServiceHealthProbe {
        calls: Arc::new(Mutex::new(Vec::new())),
        healthy: true,
        fail_first: 0,
        unhealthy_services: Vec::new(),
    }));

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();

    assert_eq!(outcome.code, Some(3));
    assert!(outcome.summary_path.is_some());
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    assert_eq!(
        recorded[3].args,
        ["up", "-d", "--no-deps", "--force-recreate", "nginx"]
    );
}

#[test]
fn builder_player_input_zero_and_one_reach_generated_env() {
    for (input, expected_line) in [("0", "\nPLAYER=0\n"), ("1", "\nPLAYER=1\n")] {
        let root = tempfile::tempdir().unwrap();
        let (fake, requests) = capturing_fake();
        let mut ctx = make_ctx(
            root.path().to_path_buf(),
            fake as Arc<dyn ComposeTransport>,
            None,
        );
        ctx.env
            .insert("EVENT_HUB_INPUT_PLAYER".to_string(), input.to_string());

        let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
        assert_eq!(outcome.code, Some(0));

        let generated = std::fs::read_to_string(root.path().join(".env")).unwrap();
        assert!(
            generated.contains(expected_line),
            "generated .env must carry PLAYER={input}: {generated}"
        );
        // A derivacao no compose (`PLAYER_ENABLED` a partir de `PLAYER`) e'
        // do repo consumidor; aqui o builder so' prova a chave no .env e no
        // env do pedido de config.
        let recorded = requests.lock().unwrap();
        assert_eq!(
            recorded[0].env.get("PLAYER").map(String::as_str),
            Some(input),
            "config request must carry PLAYER={input}"
        );
    }
}

#[test]
fn builder_player_input_absent_defaults_on_for_anime_profile() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    let generated = std::fs::read_to_string(root.path().join(".env")).unwrap();
    assert!(
        generated.contains("\nPLAYER=1\n") || generated.starts_with("PLAYER=1\n"),
        "absent PLAYER input defaults on for the anime profile: {generated}"
    );
    assert!(
        generated.contains("\nPLAYER_TOKEN="),
        "generated player token must land in .env: {generated}"
    );
}

#[test]
fn builder_player_input_invalid_fails_named_before_any_compose() {
    let root = tempfile::tempdir().unwrap();
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("EVENT_HUB_INPUT_PLAYER".to_string(), "2".to_string());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("PLAYER must be 0 or 1"),
        "error must name the validation: {err}"
    );
    assert!(requests.lock().unwrap().is_empty());
    assert!(!root.path().join(".env").exists());
}

#[test]
fn builder_declared_env_survives_up_and_recreate_invocation() {
    let root = tempfile::tempdir().unwrap();
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("EVENT_HUB_INPUT_PLAYER".to_string(), "0".to_string());
    ctx.env.insert(
        "EVENT_HUB_INPUT_ANIME_IMAGE".to_string(),
        "ghcr.io/example/custom-image:v1".to_string(),
    );

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    for req in recorded.iter() {
        assert_eq!(
            req.env.get("PLAYER").map(String::as_str),
            Some("0"),
            "every compose invocation must carry the generated PLAYER: {:?}",
            req.args
        );
        assert_eq!(
            req.env.get("ANIME_IMAGE").map(String::as_str),
            Some("ghcr.io/example/custom-image:v1"),
            "generic declared neighbor must survive too: {:?}",
            req.args
        );
    }
}

#[test]
fn vpn_healthy_first_starts_vpn_then_full_up_without_remediation() {
    let root = tempfile::tempdir().unwrap();
    let (fake, requests) = capturing_fake();
    let probe_calls = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.service_health = Some(Arc::new(FakeServiceHealthProbe {
        calls: Arc::clone(&probe_calls),
        healthy: true,
        fail_first: 0,
        unhealthy_services: Vec::new(),
    }));

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    let recorded = requests.lock().unwrap();
    let argv: Vec<Vec<String>> = recorded.iter().map(|r| r.args.clone()).collect();
    assert_eq!(
        argv,
        [
            vec!["config", "--quiet"],
            vec!["up", "-d", "vpn"],
            vec!["up", "-d"],
            vec!["up", "-d", "--no-deps", "--force-recreate", "nginx"],
        ]
    );
    let probes = probe_calls.lock().unwrap();
    assert!(
        probes[0].contains("vpn"),
        "first internal probe must be the vpn service: {probes:?}"
    );
}

#[test]
fn vpn_transient_unhealthy_is_cured_by_the_named_wait() {
    let root = tempfile::tempdir().unwrap();
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.service_health = Some(Arc::new(FakeServiceHealthProbe {
        calls: Arc::new(Mutex::new(Vec::new())),
        healthy: true,
        fail_first: 3,
        unhealthy_services: Vec::new(),
    }));

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    let recorded = requests.lock().unwrap();
    let argv: Vec<Vec<String>> = recorded.iter().map(|r| r.args.clone()).collect();
    assert_eq!(
        argv.iter()
            .filter(|args| args.iter().any(|a| a == "vpn"))
            .count(),
        1,
        "exactly one pre-up vpn start, no remediation cycle: {argv:?}"
    );
    let vpn_healthy_at = outcome
        .output
        .lines()
        .position(|l| l.contains("vpn") && l.contains("healthy"))
        .expect("vpn healthy line");
    let recreated_at = outcome
        .output
        .lines()
        .position(|l| l.contains("nginx recreated"))
        .expect("nginx recreated line");
    assert!(vpn_healthy_at < recreated_at);
}

#[test]
fn vpn_never_healthy_fails_named_without_full_up() {
    let root = tempfile::tempdir().unwrap();
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.service_health = Some(Arc::new(FakeServiceHealthProbe {
        calls: Arc::new(Mutex::new(Vec::new())),
        healthy: false,
        fail_first: 0,
        unhealthy_services: Vec::new(),
    }));
    ctx.env
        .insert("VPN_HEALTH_TIMEOUT_SECS".to_string(), "1".to_string());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("vpn did not become healthy within 1s (deadline vpn-health)"),
        "error must name the vpn deadline: {err}"
    );
    let recorded = requests.lock().unwrap();
    let argv: Vec<Vec<String>> = recorded.iter().map(|r| r.args.clone()).collect();
    assert_eq!(
        argv,
        [
            vec!["config", "--quiet"],
            vec!["up", "-d", "vpn"],
        ]
    );
    assert!(root.path().join(".provision-failure.json").exists());
}

#[test]
fn declared_vpn_conf_input_reaches_custom_plan() {
    let root = tempfile::tempdir().unwrap();
    let source_conf = root.path().join("custom-wg.conf");
    std::fs::write(&source_conf, "synthetic-peer-conf\n").unwrap();
    let (fake, _requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert(
        "EVENT_HUB_INPUT_VPN_CONF".to_string(),
        source_conf.to_string_lossy().into_owned(),
    );

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &mut ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    // O ramo custom copia o sintetico p/ o dest e retorna antes do
    // registro fresco: o disco tem o conteudo do source, nao o do runner.
    assert_eq!(
        std::fs::read_to_string(root.path().join("vpn/warp.conf")).unwrap(),
        "synthetic-peer-conf\n"
    );
    let generated = std::fs::read_to_string(root.path().join(".env")).unwrap();
    assert!(
        generated.contains(&format!("VPN_CONF={}\n", source_conf.display())),
        "generated .env must carry the custom VPN_CONF path: {generated}"
    );
}

#[test]
fn wg_mock_dir_present_inserts_and_absent_omits() {
    let root = tempfile::tempdir().unwrap();
    let (fake, _requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("EVENT_HUB_INPUT_WG_MOCK_DIR".to_string(), "/tmp/mockdir".to_string());

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let generated = std::fs::read_to_string(root.path().join(".env")).unwrap();
    assert!(generated.contains("\nWG_MOCK_DIR=/tmp/mockdir\n"), "{generated}");

    let root2 = tempfile::tempdir().unwrap();
    let fake2 = succeed_transport();
    let ctx2 = make_ctx(
        root2.path().to_path_buf(),
        fake2 as Arc<dyn ComposeTransport>,
        None,
    );
    let outcome2 = execute_builtin(BuiltinAction::ProvisionStack, &ctx2).unwrap();
    assert_eq!(outcome2.code, Some(0));
    let generated2 = std::fs::read_to_string(root2.path().join(".env")).unwrap();
    assert!(
        !generated2.contains("WG_MOCK_DIR="),
        "absent input must not invent the key: {generated2}"
    );
}

#[test]
fn extra_compose_files_declared_append_before_nginx_conf() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("docker-compose.vpn-mock.yml"),
        "services: {}\n",
    )
    .unwrap();
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert(
        "EVENT_HUB_INPUT_EXTRA_COMPOSE_FILES".to_string(),
        "docker-compose.vpn-mock.yml".to_string(),
    );

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    let recorded = requests.lock().unwrap();
    let files = &recorded[0].files;
    let mock_at = files
        .iter()
        .position(|f| f == &PathBuf::from("docker-compose.vpn-mock.yml"))
        .expect("extra overlay must be in the fileset");
    assert_eq!(
        files.last().unwrap(),
        &PathBuf::from("docker-compose.nginx-conf.yml"),
        "nginx-conf stays last: {files:?}"
    );
    assert_eq!(mock_at, files.len() - 2, "extra overlay before nginx-conf: {files:?}");
}

#[test]
fn extra_compose_files_missing_in_clone_fails_named_before_compose() {
    let root = tempfile::tempdir().unwrap();
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert(
        "EVENT_HUB_INPUT_EXTRA_COMPOSE_FILES".to_string(),
        "docker-compose.nao-existe.yml".to_string(),
    );

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("docker-compose.nao-existe.yml"),
        "error must name the missing overlay: {err}"
    );
    assert!(requests.lock().unwrap().is_empty());
}

#[test]
fn vpn_preup_carries_declared_dependencies_without_no_deps() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("docker-compose.vpn-mock.yml"),
        "services:\n  wg-mock:\n    image: alpine:latest\n",
    )
    .unwrap();
    let (fake, requests) = capturing_fake();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert(
        "EVENT_HUB_INPUT_EXTRA_COMPOSE_FILES".to_string(),
        "docker-compose.vpn-mock.yml".to_string(),
    );

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    let recorded = requests.lock().unwrap();
    // O pre-up nao exclui dependencias: o compose traz o par declarado
    // na mesma invocacao, e o healthy e' esperado sobre esse par.
    assert_eq!(recorded[1].args, ["up", "-d", "vpn"]);
    assert!(
        recorded[1]
            .files
            .contains(&PathBuf::from("docker-compose.vpn-mock.yml")),
        "pre-up fileset must carry the declared dependency overlay: {:?}",
        recorded[1].files
    );
    assert_eq!(
        recorded
            .iter()
            .filter(|r| r.args.last().is_some_and(|a| a == "vpn"))
            .count(),
        1,
        "exactly one tunnel pre-up invocation: {:?}",
        recorded.iter().map(|r| r.args.clone()).collect::<Vec<_>>()
    );
}

/// PRE-1 fake: records every image-presence query and compose call so a
/// test can prove the sibling image is consulted exactly once and that
/// an absent image refuses before any compose invocation.
struct SiblingImageTransport {
    requests: Arc<Mutex<Vec<ComposeRequest>>>,
    queries: Arc<Mutex<Vec<String>>>,
    present: bool,
    query_error: Option<String>,
}

impl ComposeTransport for SiblingImageTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        self.requests.lock().unwrap().push(req.clone());
        Ok(ComposeOutput {
            exit_code: 0,
            stdout: "ok\n".to_string(),
            stderr: String::new(),
        })
    }

    fn image_present(&self, image: &str) -> anyhow::Result<bool> {
        self.queries.lock().unwrap().push(image.to_string());
        if let Some(message) = &self.query_error {
            return Err(anyhow::anyhow!("{message}"));
        }
        Ok(self.present)
    }
}

#[test]
fn provision_preflight_refuses_named_before_any_compose_when_sibling_image_absent() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: false,
        query_error: None,
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    // ANTES: no failure summary, no image query and no compose call yet.
    assert!(!root.path().join(".provision-failure.json").exists());
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();

    // DURANTE: exactly one presence query, for the sibling image.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()],
        "preflight must query the sibling image exactly once"
    );
    // DEPOIS (positive): named refusal naming the image and the pull
    // next step, persisted in the failure summary.
    assert!(
        err.contains(SIBLING_IMAGE),
        "refusal must name the missing sibling image: {err}"
    );
    assert!(
        err.contains("pull"),
        "refusal must name the next step (pull): {err}"
    );
    let text = std::fs::read_to_string(root.path().join(".provision-failure.json"))
        .expect("failure summary must be persisted");
    assert!(
        text.contains(SIBLING_IMAGE) && text.contains("pull"),
        "summary must name the image and the pull step: {text}"
    );
    // DEPOIS (negative): zero compose calls, and the act never started
    // its pre-up artifacts (no rendered events.json).
    assert!(
        requests.lock().unwrap().is_empty(),
        "absent sibling image must refuse before any compose call"
    );
    assert!(
        !root.path().join("events.json").exists(),
        "preflight refusal must happen before the act artifacts"
    );
}

#[test]
fn provision_preflight_follows_current_flow_when_sibling_image_present() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: true,
        query_error: None,
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    // ANTES: no query and no compose call yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();

    // DEPOIS (positive): one presence query, the current act sequence
    // unchanged (config, tunnel pre-up, up, single nginx recreate) and
    // the preflight line in the output.
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()],
        "preflight must query the sibling image exactly once"
    );
    assert!(
        outcome.output.contains(SIBLING_IMAGE),
        "output must record the sibling image preflight: {}",
        outcome.output
    );
    let recorded = requests.lock().unwrap();
    let argv: Vec<Vec<String>> = recorded.iter().map(|r| r.args.clone()).collect();
    assert_eq!(
        argv,
        [
            vec!["config", "--quiet"],
            vec!["up", "-d", "vpn"],
            vec!["up", "-d"],
            vec!["up", "-d", "--no-deps", "--force-recreate", "nginx"],
        ]
    );
    // DEPOIS (negative): no failure summary on the unchanged flow.
    assert!(!root.path().join(".provision-failure.json").exists());
}

#[test]
fn provision_without_preflight_section_refuses_before_compose_when_sibling_image_absent() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: false,
        query_error: None,
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    // Caller-provided sections without a `preflight` label: the check
    // must still land at the earliest point of the act arm.
    ctx.sections = vec!["act".to_string(), "verify".to_string()];

    // ANTES: no query and no compose call yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();

    // DEPOIS (positive): named refusal after exactly one query.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    assert!(
        err.contains(SIBLING_IMAGE) && err.contains("pull"),
        "fallback refusal must name the image and the pull step: {err}"
    );
    // DEPOIS (negative): still zero compose calls.
    assert!(
        requests.lock().unwrap().is_empty(),
        "absent sibling image must refuse before any compose call"
    );
}

/// Recursive (relative path -> bytes) snapshot of a fixture tree, used
/// to prove a refused sync wrote nothing at all.
fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(dir: &Path, root: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                walk(&path, root, out);
            } else if path.is_file() {
                out.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    std::fs::read(&path).unwrap(),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

/// After-state of a refused sync: the tree is byte-identical to the
/// before snapshot (the persisted failure summary aside) and the sync
/// marker was never written.
fn assert_no_sync_writes(before: &BTreeMap<PathBuf, Vec<u8>>, root: &Path) {
    let mut after = snapshot_tree(root);
    after.remove(Path::new(".provision-failure.json"));
    assert_eq!(after, *before, "refusal must not write any sync artifact");
    assert!(
        !root.join(".provision-synced.json").exists(),
        "sync marker must not be written on refusal"
    );
}

#[test]
fn sync_preflight_refuses_named_before_any_compose_when_sibling_image_absent() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: false,
        query_error: None,
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    // ANTES: no query, no compose call and no sync write yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());
    let before = snapshot_tree(root.path());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();

    // DEPOIS (positive): exactly one query and a named refusal (image +
    // pull) before the sync act writes or rebuilds anything.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    assert!(
        err.contains(SIBLING_IMAGE) && err.contains("pull"),
        "sync refusal must name the image and the pull step: {err}"
    );
    // DEPOIS (negative): zero compose calls and zero sync writes.
    assert!(
        requests.lock().unwrap().is_empty(),
        "absent sibling image must refuse the sync before any compose call"
    );
    assert_no_sync_writes(&before, root.path());
}

#[test]
fn sync_without_preflight_section_refuses_before_writes_when_sibling_image_absent() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: false,
        query_error: None,
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.sections = vec!["act".to_string(), "verify".to_string()];

    // ANTES: no query, no compose call and no sync write yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());
    let before = snapshot_tree(root.path());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();

    // DEPOIS (positive): the act-arm fallback queried once and refused
    // by name before sync_act could write or rebuild.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    assert!(
        err.contains(SIBLING_IMAGE) && err.contains("pull"),
        "sync fallback refusal must name the image and the pull step: {err}"
    );
    // DEPOIS (negative): zero compose calls and zero sync writes.
    assert!(
        requests.lock().unwrap().is_empty(),
        "absent sibling image must refuse the sync before any compose call"
    );
    assert_no_sync_writes(&before, root.path());
}

#[test]
fn provision_no_act_section_refuses_before_compose_when_sibling_image_absent() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: false,
        query_error: None,
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    // No `preflight` and no `act` label: the not-acted fallback is the
    // only point left before its single config call.
    ctx.sections = vec!["verify".to_string()];

    // ANTES: no query and no compose call yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();

    // DEPOIS (positive): exactly one query, named refusal.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    assert!(
        err.contains(SIBLING_IMAGE) && err.contains("pull"),
        "fallback refusal must name the image and the pull step: {err}"
    );
    // DEPOIS (negative): zero compose calls.
    assert!(
        requests.lock().unwrap().is_empty(),
        "absent sibling image must refuse before the fallback compose call"
    );
}

#[test]
fn sync_no_act_section_refuses_before_compose_when_sibling_image_absent() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: false,
        query_error: None,
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    // No `preflight` and no `act` label: the not-acted fallback is the
    // only point left before sync_act, its writes and its rebuild.
    ctx.sections = vec!["verify".to_string()];

    // ANTES: no query, no compose call and no sync write yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());
    let before = snapshot_tree(root.path());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();

    // DEPOIS (positive): exactly one query, named refusal.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    assert!(
        err.contains(SIBLING_IMAGE) && err.contains("pull"),
        "sync fallback refusal must name the image and the pull step: {err}"
    );
    // DEPOIS (negative): zero compose calls and zero sync writes.
    assert!(
        requests.lock().unwrap().is_empty(),
        "absent sibling image must refuse the sync before any compose call"
    );
    assert_no_sync_writes(&before, root.path());
}

#[test]
fn provision_preflight_names_cause_when_image_query_fails() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: true,
        query_error: Some("daemon unreachable at /var/run/docker.sock".to_string()),
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    // ANTES: no query and no compose call yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();

    // DEPOIS (positive): any query error refuses naming the image, the
    // underlying cause and the pull next step.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    assert!(
        err.contains(SIBLING_IMAGE),
        "query failure must name the sibling image: {err}"
    );
    assert!(
        err.contains("daemon unreachable"),
        "query failure must name the cause: {err}"
    );
    assert!(
        err.contains("pull"),
        "query failure must name the next step (pull): {err}"
    );
    // DEPOIS (negative): zero compose calls on an unconfirmable image.
    assert!(
        requests.lock().unwrap().is_empty(),
        "unconfirmable sibling image must refuse before any compose call"
    );
}

#[test]
fn sync_preflight_names_cause_when_image_query_fails() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: true,
        query_error: Some("daemon unreachable at /var/run/docker.sock".to_string()),
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    // ANTES: no query, no compose call and no sync write yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());
    let before = snapshot_tree(root.path());

    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();

    // DURANTE: exactly one query, for the sibling image.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    // DEPOIS (positive): refusal names image, cause and pull step.
    assert!(
        err.contains(SIBLING_IMAGE),
        "sync query failure must name the sibling image: {err}"
    );
    assert!(
        err.contains("daemon unreachable"),
        "sync query failure must name the cause: {err}"
    );
    assert!(
        err.contains("pull"),
        "sync query failure must name the next step (pull): {err}"
    );
    // DEPOIS (negative): zero compose calls and zero sync writes.
    assert!(
        requests.lock().unwrap().is_empty(),
        "unconfirmable sibling image must refuse the sync before any compose call"
    );
    assert_no_sync_writes(&before, root.path());
}

#[test]
fn sync_present_follows_current_flow_when_sibling_image_present() {
    let root = tempfile::tempdir().unwrap();
    // Seed the generated .env the sync act validates (same fixture the
    // existing sync happy-path tests use).
    let mut generated = BTreeMap::new();
    generated.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    generated.insert("NGINX_HTTP_PORT".to_string(), "8080".to_string());
    generated.insert("NGINX_ALT_PORT".to_string(), "8081".to_string());
    write_run_env(root.path(), &generated).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: true,
        query_error: None,
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    // ANTES: no query and no compose call yet, no sync marker.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());
    assert!(!root.path().join(".provision-synced.json").exists());

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();

    // DEPOIS (positive): one query, the current sync flow unchanged (one
    // config validation through the sibling, then the sync marker).
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    assert!(
        outcome.output.contains(SIBLING_IMAGE),
        "output must record the sibling image preflight: {}",
        outcome.output
    );
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].args, ["config", "--quiet"]);
    assert!(
        root.path().join(".provision-synced.json").is_file(),
        "present image must keep the current sync marker write"
    );
}

#[test]
fn verify_preflight_refuses_named_before_any_compose_when_sibling_image_absent() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: false,
        query_error: None,
    });
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );

    // ANTES: no query and no compose call yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::VerifyStack, &ctx)
        .unwrap_err()
        .to_string();

    // DURANTE: exactly one presence query.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    // DEPOIS (positive): named refusal with image and pull step.
    assert!(
        err.contains(SIBLING_IMAGE) && err.contains("pull"),
        "verify refusal must name the image and the pull step: {err}"
    );
    // DEPOIS (negative): zero compose calls.
    assert!(
        requests.lock().unwrap().is_empty(),
        "absent sibling image must refuse the verify before any compose call"
    );
}

#[test]
fn verify_without_preflight_section_refuses_before_compose_when_sibling_image_absent() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: false,
        query_error: None,
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.sections = vec!["act".to_string(), "verify".to_string()];

    // ANTES: no query and no compose call yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::VerifyStack, &ctx)
        .unwrap_err()
        .to_string();

    // DEPOIS (positive): the act-arm fallback queried once and refused
    // by name before the verify config call.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    assert!(
        err.contains(SIBLING_IMAGE) && err.contains("pull"),
        "verify fallback refusal must name the image and the pull step: {err}"
    );
    // DEPOIS (negative): zero compose calls.
    assert!(
        requests.lock().unwrap().is_empty(),
        "absent sibling image must refuse the verify before any compose call"
    );
}

#[test]
fn verify_present_follows_current_flow_when_sibling_image_present() {
    let root = tempfile::tempdir().unwrap();
    let http_port = closed_port();
    let mut alt_port = closed_port();
    while alt_port == http_port {
        alt_port = closed_port();
    }
    let mut generated = BTreeMap::new();
    generated.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    generated.insert("NGINX_HTTP_PORT".to_string(), http_port.to_string());
    generated.insert("NGINX_ALT_PORT".to_string(), alt_port.to_string());
    write_run_env(root.path(), &generated).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: true,
        query_error: None,
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env
        .insert("VERIFY_TIMEOUT_SECS".to_string(), "0".to_string());

    // ANTES: no query and no compose call yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let outcome = execute_builtin(BuiltinAction::VerifyStack, &ctx).unwrap();

    // DEPOIS (positive): one query, then the current verify flow
    // unchanged (one config call; closed ports keep the unhealthy
    // outcome code 1 of the existing verify tests).
    assert_eq!(outcome.code, Some(1));
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].args, ["config", "--quiet"]);
}

#[test]
fn verify_no_act_section_refuses_before_compose_when_sibling_image_absent() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: false,
        query_error: None,
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    // No `preflight` and no `act` label (and no `verify` label, whose
    // probe would return before the fallback): the not-acted fallback
    // is the only point left before its single config call.
    ctx.sections = vec!["plan".to_string()];

    // ANTES: no query and no compose call yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::VerifyStack, &ctx)
        .unwrap_err()
        .to_string();

    // DURANTE: exactly one presence query.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    // DEPOIS (positive): named refusal with image and pull step.
    assert!(
        err.contains(SIBLING_IMAGE) && err.contains("pull"),
        "verify fallback refusal must name the image and the pull step: {err}"
    );
    // DEPOIS (negative): zero compose calls.
    assert!(
        requests.lock().unwrap().is_empty(),
        "absent sibling image must refuse the verify before any compose call"
    );
}

#[test]
fn verify_no_act_section_names_cause_when_image_query_fails() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let queries = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(SiblingImageTransport {
        requests: Arc::clone(&requests),
        queries: Arc::clone(&queries),
        present: true,
        query_error: Some("daemon unreachable at /var/run/docker.sock".to_string()),
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.sections = vec!["plan".to_string()];

    // ANTES: no query and no compose call yet.
    assert!(queries.lock().unwrap().is_empty());
    assert!(requests.lock().unwrap().is_empty());

    let err = execute_builtin(BuiltinAction::VerifyStack, &ctx)
        .unwrap_err()
        .to_string();

    // DURANTE: exactly one presence query.
    assert_eq!(
        queries.lock().unwrap().as_slice(),
        [SIBLING_IMAGE.to_string()]
    );
    // DEPOIS (positive): refusal names image, cause and pull step.
    assert!(
        err.contains(SIBLING_IMAGE),
        "verify query failure must name the sibling image: {err}"
    );
    assert!(
        err.contains("daemon unreachable"),
        "verify query failure must name the cause: {err}"
    );
    assert!(
        err.contains("pull"),
        "verify query failure must name the next step (pull): {err}"
    );
    // DEPOIS (negative): zero compose calls.
    assert!(
        requests.lock().unwrap().is_empty(),
        "unconfirmable sibling image must refuse the verify before any compose call"
    );
}

// --- TEL-1 telemetry timeline (RED first, spec/24 aceites 1-4) ---

fn telemetry_snapshot(
    project: &str,
    service: &str,
    container_id: &str,
    started_at: &str,
    restart_count: i64,
    ip: &str,
) -> ContainerSnapshot {
    ContainerSnapshot {
        name: format!("{project}-{service}-1"),
        container_id: Some(container_id.to_string()),
        service: Some(service.to_string()),
        project: Some(project.to_string()),
        started_at: Some(started_at.to_string()),
        restart_count: Some(restart_count),
        running: Some(true),
        health_status: Some("healthy".to_string()),
        networks: BTreeMap::from([(
            "media-stack-42_media-network".to_string(),
            NetworkSnapshot {
                ip_address: Some(ip.to_string()),
                ipv6_address: None,
                gateway: Some("10.99.0.1".to_string()),
                ipv6_gateway: None,
            },
        )]),
    }
}

/// Stateful TEL-1 probe fake: snapshots flip to the new nginx identity
/// once the recorded transport has seen the `--force-recreate nginx`
/// argv, mirroring a real recreate driven by the act itself.
struct FakeTelemetryProbe {
    requests: Arc<Mutex<Vec<ComposeRequest>>>,
    unhealthy_services: Vec<String>,
    omit_nginx_before_recreate: bool,
}

impl FakeTelemetryProbe {
    fn nginx_recreated(&self) -> bool {
        self.requests.lock().unwrap().iter().any(|req| {
            req.args.iter().any(|arg| arg == "--force-recreate")
                && req.args.iter().any(|arg| arg == "nginx")
        })
    }

    fn nginx_snapshot(&self, project: &str) -> ContainerSnapshot {
        if self.nginx_recreated() {
            telemetry_snapshot(
                project,
                "nginx",
                "nginx-new",
                "2026-12-16T03:10:00.000Z",
                0,
                "10.99.0.9",
            )
        } else {
            telemetry_snapshot(
                project,
                "nginx",
                "nginx-old",
                "2026-12-16T03:00:00.000Z",
                0,
                "10.99.0.4",
            )
        }
    }

    fn project_set(&self, project: &str) -> Vec<ContainerSnapshot> {
        let mut set = vec![
            telemetry_snapshot(
                project,
                "vpn",
                "vpn-id",
                "2026-12-16T03:00:01.000Z",
                0,
                "10.99.0.2",
            ),
            telemetry_snapshot(
                project,
                "anideck",
                "anideck-id",
                "2026-12-16T03:05:00.000Z",
                0,
                "10.99.0.3",
            ),
            telemetry_snapshot(
                project,
                "transmission",
                "transmission-id",
                "2026-12-16T03:05:02.000Z",
                1,
                "10.99.0.6",
            ),
        ];
        if !self.omit_nginx_before_recreate || self.nginx_recreated() {
            set.push(self.nginx_snapshot(project));
        }
        set
    }
}

impl ServiceHealthProbe for FakeTelemetryProbe {
    fn healthy(&self, container: &str) -> bool {
        !self
            .unhealthy_services
            .iter()
            .any(|svc| container.contains(svc.as_str()))
    }

    fn snapshot(&self, container: &str) -> Option<ContainerSnapshot> {
        // The sweep identity (project) is not threaded through the
        // single-container read; service routing keys off the name.
        let project = "media-stack-42";
        if container.contains("vpn") {
            Some(telemetry_snapshot(
                project,
                "vpn",
                "vpn-id",
                "2026-12-16T03:00:01.000Z",
                0,
                "10.99.0.2",
            ))
        } else if container.contains("anideck") {
            Some(telemetry_snapshot(
                project,
                "anideck",
                "anideck-id",
                "2026-12-16T03:05:00.000Z",
                0,
                "10.99.0.3",
            ))
        } else if container.contains("nginx") {
            Some(self.nginx_snapshot(project))
        } else {
            None
        }
    }

    fn project_snapshots(&self, project: &str) -> Vec<ContainerSnapshot> {
        self.project_set(project)
    }
}

fn telemetry_ctx(
    root: &std::path::Path,
    requests: Arc<Mutex<Vec<ComposeRequest>>>,
    probe: FakeTelemetryProbe,
) -> BuiltinCtx {
    let fake = Arc::new(FakeTransport {
        requests,
        behavior: Behavior::Succeed {
            stdout: "ok\n".to_string(),
        },
    });
    let mut ctx = make_ctx(root.to_path_buf(), fake as Arc<dyn ComposeTransport>, None);
    ctx.service_health = Some(Arc::new(probe));
    ctx
}

fn events_of<'a>(
    events: &'a [ContainerTelemetryEvent],
    kind: &str,
    service: &str,
) -> Vec<&'a ContainerTelemetryEvent> {
    events
        .iter()
        .filter(|event| event.kind == kind && event.service == service)
        .collect()
}

#[test]
fn provision_telemetry_records_healthy_sweeps_and_nginx_recreate() {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let ctx = telemetry_ctx(
        root.path(),
        Arc::clone(&requests),
        FakeTelemetryProbe {
            requests: Arc::clone(&requests),
            unhealthy_services: Vec::new(),
            omit_nginx_before_recreate: false,
        },
    );

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));

    // Healthy timeline per waited service, with inspect data (positive).
    for service in ["vpn", "anideck", "nginx"] {
        let healthy = events_of(&outcome.telemetry, "healthy", service);
        assert_eq!(healthy.len(), 1, "one healthy event for {service}");
        let event = healthy[0];
        assert!(event.healthy_at.is_some(), "{service} healthy_at recorded");
        assert!(event.started_at.is_some(), "{service} StartedAt recorded");
        assert!(
            event.networks.values().next().is_some_and(|net| {
                net.ip_address
                    .as_deref()
                    .is_some_and(|ip| ip.starts_with("10.99."))
            }),
            "{service} network IP recorded"
        );
    }
    let vpn = events_of(&outcome.telemetry, "healthy", "vpn")[0];
    assert_eq!(vpn.started_at.as_deref(), Some("2026-12-16T03:00:01.000Z"));
    assert_eq!(vpn.container_id.as_deref(), Some("vpn-id"));

    // Recreate do nginx provado por diff antes/depois (positive) e
    // nenhum recreate inventado para os demais (negative).
    let recreated = events_of(&outcome.telemetry, "recreated", "nginx");
    assert_eq!(recreated.len(), 1, "nginx recreated exactly once");
    assert_eq!(
        recreated[0].before_container_id.as_deref(),
        Some("nginx-old")
    );
    assert_eq!(recreated[0].container_id.as_deref(), Some("nginx-new"));
    for service in ["vpn", "anideck", "transmission"] {
        assert!(
            events_of(&outcome.telemetry, "recreated", service).is_empty(),
            "no recreated invented for {service}"
        );
        assert!(
            events_of(&outcome.telemetry, "restarted", service).is_empty(),
            "no restarted invented for {service}"
        );
    }

    // Sweep final: transmission nunca espera, so snapshot (positive),
    // sem healthy_at inventado (negative).
    let swept = events_of(&outcome.telemetry, "snapshot", "transmission");
    assert!(!swept.is_empty(), "transmission swept as snapshot");
    assert_eq!(
        swept[0].started_at.as_deref(),
        Some("2026-12-16T03:05:02.000Z")
    );
    assert!(
        events_of(&outcome.telemetry, "healthy", "transmission").is_empty(),
        "transmission never waited: no healthy invented"
    );

    // Dreno no wrapper: o coletor do ctx sai vazio apos o Ok.
    assert!(ctx.telemetry.lock().unwrap().events().is_empty());
}

#[test]
fn provision_telemetry_before_absent_never_invents_recreate() {
    // D3 negative: sem snapshot before do nginx, o recreate nao pode ser
    // provado — healthy pos-recreate existe, evento recreated nao.
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let ctx = telemetry_ctx(
        root.path(),
        Arc::clone(&requests),
        FakeTelemetryProbe {
            requests: Arc::clone(&requests),
            unhealthy_services: Vec::new(),
            omit_nginx_before_recreate: true,
        },
    );

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        events_of(&outcome.telemetry, "healthy", "nginx").len(),
        1,
        "post-recreate healthy still recorded"
    );
    assert!(
        events_of(&outcome.telemetry, "recreated", "nginx").is_empty(),
        "no before snapshot: no recreated invented"
    );
    assert!(
        !events_of(&outcome.telemetry, "snapshot", "nginx").is_empty(),
        "final sweep still snapshots nginx"
    );
}

#[test]
fn provision_telemetry_without_snapshot_invents_no_fields() {
    // Condicao (d): probe legado sem snapshot => healthy_at com nulls
    // explicitos; nenhum campo de inspect, sweep ou mutacao inventado.
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeTransport {
        requests: Arc::clone(&requests),
        behavior: Behavior::Succeed {
            stdout: "ok\n".to_string(),
        },
    });
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.service_health = Some(Arc::new(FakeServiceHealthProbe {
        calls: Arc::new(Mutex::new(Vec::new())),
        healthy: true,
        fail_first: 0,
        unhealthy_services: Vec::new(),
    }));

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    for service in ["vpn", "anideck", "nginx"] {
        let healthy = events_of(&outcome.telemetry, "healthy", service);
        assert_eq!(healthy.len(), 1, "healthy still observed for {service}");
        assert!(healthy[0].healthy_at.is_some(), "{service} healthy_at");
    }
    assert!(
        outcome
            .telemetry
            .iter()
            .all(|event| event.started_at.is_none()
                && event.container_id.is_none()
                && event.networks.is_empty()),
        "no inspect field invented without snapshot: {:?}",
        outcome.telemetry
    );
    assert!(
        outcome
            .telemetry
            .iter()
            .all(|event| event.kind == "healthy"),
        "no sweep/mutation event invented without snapshots"
    );
}

#[test]
fn provision_telemetry_retained_on_failure_for_seam_drain() {
    // ANTES/DURANTE/DEPOIS da falha: vpn healthy foi observado antes do
    // timeout do app; no Err o coletor retem a timeline para a seam
    // drenar (prova ate o banco e' do M3), sem healthy do app (negative).
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = telemetry_ctx(
        root.path(),
        Arc::clone(&requests),
        FakeTelemetryProbe {
            requests: Arc::clone(&requests),
            unhealthy_services: vec!["anideck".to_string()],
            omit_nginx_before_recreate: false,
        },
    );
    ctx.env
        .insert("NGINX_NORMALIZE_TIMEOUT_SECS".to_string(), "1".to_string());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("anideck"), "named failure: {err}");

    let collector = ctx.telemetry.lock().unwrap();
    let retained = collector.events();
    let vpn = events_of(retained, "healthy", "vpn");
    assert_eq!(vpn.len(), 1, "vpn healthy retained across the failure");
    assert_eq!(
        vpn[0].started_at.as_deref(),
        Some("2026-12-16T03:00:01.000Z")
    );
    assert!(
        events_of(retained, "healthy", "anideck").is_empty(),
        "negative: unhealthy app gets no healthy event"
    );
    assert!(
        events_of(retained, "recreated", "nginx").is_empty(),
        "negative: recreate never attempted"
    );
}

#[test]
fn telemetry_diff_classifies_recreate_restart_and_absence() {
    let project = "media-stack-42";
    let before = vec![
        telemetry_snapshot(
            project,
            "nginx",
            "n1",
            "2026-12-16T03:00:00.000Z",
            0,
            "10.99.0.4",
        ),
        telemetry_snapshot(
            project,
            "vpn",
            "v1",
            "2026-12-16T03:00:01.000Z",
            1,
            "10.99.0.2",
        ),
        telemetry_snapshot(
            project,
            "anideck",
            "a1",
            "2026-12-16T03:01:00.000Z",
            0,
            "10.99.0.3",
        ),
    ];
    let after = vec![
        telemetry_snapshot(
            project,
            "nginx",
            "n2",
            "2026-12-16T03:10:00.000Z",
            0,
            "10.99.0.9",
        ),
        telemetry_snapshot(
            project,
            "vpn",
            "v1",
            "2026-12-16T03:00:01.000Z",
            2,
            "10.99.0.2",
        ),
        telemetry_snapshot(
            project,
            "transmission",
            "t1",
            "2026-12-16T03:11:00.000Z",
            0,
            "10.99.0.6",
        ),
    ];
    let mut collector = TelemetryCollector::new();
    collector.record_diff("test-site", &before, &after);
    // Dedup de mutacao: repetir o mesmo diff nao duplica eventos.
    collector.record_diff("test-site", &before, &after);

    let recreated = events_of(collector.events(), "recreated", "nginx");
    assert_eq!(recreated.len(), 1);
    assert_eq!(recreated[0].before_container_id.as_deref(), Some("n1"));
    assert_eq!(recreated[0].container_id.as_deref(), Some("n2"));

    let restarted = events_of(collector.events(), "restarted", "vpn");
    assert_eq!(restarted.len(), 1);
    assert_eq!(restarted[0].container_id.as_deref(), Some("v1"));
    assert_eq!(restarted[0].before_restart_count, Some(1));
    assert_eq!(restarted[0].restart_count, Some(2));

    // Negatives: sem before nao prova mutacao; sumido nao prova nada;
    // o diff puro nao emite snapshot/healthy.
    assert_eq!(collector.events().len(), 2);
    assert!(events_of(collector.events(), "recreated", "transmission").is_empty());
    assert!(events_of(collector.events(), "restarted", "anideck").is_empty());
}

#[test]
fn telemetry_collector_dedups_snapshots_by_observed_instant() {
    // D2: mesmo instante de observacao colapsa; instantes distintos
    // (sweeps sucessivos) ficam os dois.
    let snap = telemetry_snapshot(
        "media-stack-42",
        "transmission",
        "t1",
        "2026-12-16T03:05:02.000Z",
        1,
        "10.99.0.6",
    );
    let mut collector = TelemetryCollector::new();
    let first =
        ContainerTelemetryEvent::from_snapshot("sweep-a", &snap, "2026-12-16T03:20:00.000Z");
    let same_instant =
        ContainerTelemetryEvent::from_snapshot("sweep-b", &snap, "2026-12-16T03:20:00.000Z");
    let later =
        ContainerTelemetryEvent::from_snapshot("sweep-c", &snap, "2026-12-16T03:21:00.000Z");
    collector.record(first);
    collector.record(same_instant);
    collector.record(later);
    assert_eq!(collector.events().len(), 2);
    assert_eq!(collector.events()[0].source, "sweep-a");
    assert_eq!(
        collector.events()[1].observed_at,
        "2026-12-16T03:21:00.000Z"
    );
}

// -----------------------------------------------------------------------------
// FB-1 Task 1 — generic granular progress (provision/sync/verify)
// -----------------------------------------------------------------------------

use nervature::provision_engine::{ProgressCollector, ProgressSnapshot, SharedProgress};

struct ProgressCaptureTransport {
    progress: SharedProgress,
    snapshots: Arc<Mutex<Vec<(String, Option<ProgressSnapshot>)>>>,
    stdout: String,
}

impl ComposeTransport for ProgressCaptureTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        let snap = self
            .progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .snapshot();
        self.snapshots
            .lock()
            .unwrap()
            .push((req.args.join(" "), snap));
        Ok(ComposeOutput {
            exit_code: 0,
            stdout: self.stdout.clone(),
            stderr: String::new(),
        })
    }
}

struct ProgressProbe {
    progress: SharedProgress,
    snapshots: Arc<Mutex<Vec<(String, Option<ProgressSnapshot>)>>>,
    healthy: bool,
}

impl ServiceHealthProbe for ProgressProbe {
    fn healthy(&self, container: &str) -> bool {
        let snap = self
            .progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .snapshot();
        self.snapshots
            .lock()
            .unwrap()
            .push((container.to_string(), snap));
        self.healthy
    }
}

struct ProgressSiblingRunner {
    progress: SharedProgress,
    snapshots: Arc<Mutex<Vec<(String, Option<ProgressSnapshot>)>>>,
    exit_code: i64,
}

impl SiblingCommandRunner for ProgressSiblingRunner {
    fn run(&self, _request: &CommandRequest) -> anyhow::Result<ComposeOutput> {
        let snap = self
            .progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .snapshot();
        self.snapshots
            .lock()
            .unwrap()
            .push(("rebuild hub executor".to_string(), snap));
        Ok(ComposeOutput {
            exit_code: self.exit_code,
            stdout: "built".to_string(),
            stderr: String::new(),
        })
    }
}

struct ProgressExitTransport {
    progress: SharedProgress,
    snapshots: Arc<Mutex<Vec<(String, Option<ProgressSnapshot>)>>>,
    exit_code: i64,
    stderr: String,
}

impl ComposeTransport for ProgressExitTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        let snap = self
            .progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .snapshot();
        self.snapshots
            .lock()
            .unwrap()
            .push((req.args.join(" "), snap));
        Ok(ComposeOutput {
            exit_code: self.exit_code,
            stdout: String::new(),
            stderr: self.stderr.clone(),
        })
    }
}

fn write_local_sync_env(root: &Path) {
    let mut generated = BTreeMap::new();
    generated.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        "media-stack-42".to_string(),
    );
    generated.insert("NGINX_HTTP_PORT".to_string(), "18080".to_string());
    generated.insert("NGINX_ALT_PORT".to_string(), "18081".to_string());
    write_run_env(root, &generated).unwrap();
}

fn snapshot_at<'a>(
    snapshots: &'a [(String, Option<ProgressSnapshot>)],
    label: &str,
) -> &'a ProgressSnapshot {
    &snapshots
        .iter()
        .find(|(entry, _)| entry == label)
        .unwrap_or_else(|| {
            panic!(
                "snapshot for {label} missing: {:?}",
                snapshots.iter().map(|(l, _)| l).collect::<Vec<_>>()
            )
        })
        .1
        .as_ref()
        .expect("progress snapshot present")
}

#[test]
fn provision_progress_advances_exactly_and_waiting_phase_keeps_percent() {
    let root = tempfile::tempdir().unwrap();
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = make_ctx(root.path().to_path_buf(), succeed_transport(), None);
    // ANTES: no plan declared yet -> progress absent.
    assert_eq!(ctx.progress.lock().unwrap().snapshot(), None);
    ctx.transport = Arc::new(ProgressCaptureTransport {
        progress: Arc::clone(&ctx.progress),
        snapshots: Arc::clone(&snapshots),
        stdout: "ok\n".to_string(),
    });
    ctx.service_health = Some(Arc::new(ProgressProbe {
        progress: Arc::clone(&ctx.progress),
        snapshots: Arc::clone(&snapshots),
        healthy: true,
    }));

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = snapshots.lock().unwrap();

    // DURANTE cada chamada real: completed/percent exatos (total 13 com vpn+anime).
    let config = snapshot_at(&recorded, "config --quiet");
    assert_eq!(
        (config.total, config.completed, config.percent),
        (13, 6, Some(46))
    );
    assert_eq!(
        config.current.as_ref().map(|c| c.name.as_str()),
        Some("compose config")
    );
    assert!(!config.done);

    let vpn_up = snapshot_at(&recorded, "up -d vpn");
    assert_eq!((vpn_up.completed, vpn_up.percent), (7, Some(53)));
    assert_eq!(
        vpn_up.current.as_ref().map(|c| c.name.as_str()),
        Some("vpn up")
    );

    let stack_up = snapshot_at(&recorded, "up -d");
    assert_eq!((stack_up.completed, stack_up.percent), (9, Some(69)));
    assert_eq!(
        stack_up.current.as_ref().map(|c| c.name.as_str()),
        Some("stack up")
    );

    let nginx_recreate = snapshot_at(&recorded, "up -d --no-deps --force-recreate nginx");
    assert_eq!(
        (nginx_recreate.completed, nginx_recreate.percent),
        (11, Some(84))
    );
    assert_eq!(
        nginx_recreate.current.as_ref().map(|c| c.name.as_str()),
        Some("nginx recreate")
    );

    // DURANTE esperas longas: fase nomeada, waiting=true, teto real, percentual inalterado.
    let vpn_wait = snapshot_at(&recorded, "media-stack-42-vpn");
    assert_eq!((vpn_wait.completed, vpn_wait.percent), (8, Some(61)));
    let vpn_current = vpn_wait.current.as_ref().expect("vpn current");
    assert_eq!(vpn_current.name, "vpn healthy");
    assert!(vpn_current.waiting);
    assert_eq!(vpn_current.timeout_secs, Some(600));
    assert_eq!(vpn_wait.last_completed.as_deref(), Some("vpn up"));
    assert!(vpn_wait.failed.is_none());

    let app_wait = snapshot_at(&recorded, "media-stack-42-anideck");
    assert_eq!((app_wait.completed, app_wait.percent), (10, Some(76)));
    let app_current = app_wait.current.as_ref().expect("app current");
    assert_eq!(app_current.name, "app healthy");
    assert!(app_current.waiting);
    assert_eq!(app_current.timeout_secs, Some(180));

    let nginx_wait = snapshot_at(&recorded, "media-stack-42-nginx");
    assert_eq!((nginx_wait.completed, nginx_wait.percent), (12, Some(92)));
    let nginx_current = nginx_wait.current.as_ref().expect("nginx current");
    assert_eq!(nginx_current.name, "nginx healthy");
    assert!(nginx_current.waiting);
    assert_eq!(nginx_current.timeout_secs, Some(180));

    // DEPOIS: done somente ao concluir todo o plano; current some; último nomeado.
    let final_snapshot = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("final snapshot");
    assert_eq!(
        (
            final_snapshot.total,
            final_snapshot.completed,
            final_snapshot.percent
        ),
        (13, 13, Some(100))
    );
    assert!(final_snapshot.done);
    assert!(final_snapshot.current.is_none());
    assert!(final_snapshot.failed.is_none());
    assert_eq!(
        final_snapshot.last_completed.as_deref(),
        Some("nginx healthy")
    );
}

#[test]
fn progress_conditional_plans_only_count_substeps_that_execute() {
    let cases = [
        (true, true, 13usize, "nginx healthy"),
        (false, true, 10, "nginx healthy"),
        (true, false, 10, "stack up"),
        (false, false, 7, "stack up"),
    ];
    for (vpn, anime, expected_total, expected_last) in cases {
        let root = tempfile::tempdir().unwrap();
        let mut ctx = make_ctx(root.path().to_path_buf(), succeed_transport(), None);
        if !vpn {
            ctx.env.remove("VPN");
        }
        ctx.profile.anime = anime;
        let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
        assert_eq!(outcome.code, Some(0), "vpn={vpn} anime={anime}");
        let snap = ctx
            .progress
            .lock()
            .unwrap()
            .snapshot()
            .expect("progress snapshot");
        assert_eq!(snap.total, expected_total, "vpn={vpn} anime={anime}");
        assert_eq!(snap.completed, expected_total);
        assert_eq!(snap.percent, Some(100));
        assert!(snap.done);
        assert!(
            snap.current.is_none(),
            "negative: current absent after done"
        );
        assert!(snap.failed.is_none(), "negative: no failure on success");
        assert_eq!(snap.last_completed.as_deref(), Some(expected_last));
    }
}

#[test]
fn progress_failure_preserves_last_completed_names_substep_and_redacts_cause() {
    let root = tempfile::tempdir().unwrap();
    let mut ctx = make_ctx(root.path().to_path_buf(), succeed_transport(), None);
    ctx.service_health = Some(Arc::new(FakeServiceHealthProbe {
        calls: Arc::new(Mutex::new(Vec::new())),
        healthy: false,
        fail_first: 0,
        unhealthy_services: Vec::new(),
    }));
    ctx.env
        .insert("VPN_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());
    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("vpn did not become healthy within 0s"),
        "err: {err}"
    );
    let snap = ctx.progress.lock().unwrap().snapshot().expect("snapshot");
    assert_eq!(
        (snap.total, snap.completed, snap.percent),
        (13, 8, Some(61))
    );
    assert_eq!(snap.last_completed.as_deref(), Some("vpn up"));
    assert!(!snap.done);
    let current = snap.current.as_ref().expect("failing wait kept current");
    assert_eq!(current.name, "vpn healthy");
    assert!(current.waiting);
    assert_eq!(current.timeout_secs, Some(0));
    let failed = snap.failed.as_ref().expect("failed set");
    assert_eq!(failed.substep, "vpn healthy");
    assert!(
        failed.cause.contains("did not become healthy within 0s"),
        "cause: {}",
        failed.cause
    );

    // Falha de transport no meio do act: red ação do segredo na causa, último concluído preservado.
    let root2 = tempfile::tempdir().unwrap();
    let fake = Arc::new(FakeTransport {
        requests: Arc::new(Mutex::new(Vec::new())),
        behavior: Behavior::Fail {
            message: "boom token=claim-secret".to_string(),
        },
    });
    let ctx2 = make_ctx(
        root2.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let err2 = execute_builtin(BuiltinAction::ProvisionStack, &ctx2)
        .unwrap_err()
        .to_string();
    assert!(err2.contains("boom"));
    assert!(!err2.contains("claim-secret"));
    let snap2 = ctx2.progress.lock().unwrap().snapshot().expect("snapshot2");
    assert_eq!((snap2.completed, snap2.percent), (6, Some(46)));
    assert_eq!(snap2.last_completed.as_deref(), Some("run env"));
    let failed2 = snap2.failed.as_ref().expect("failed2");
    assert_eq!(failed2.substep, "compose config");
    assert!(
        !failed2.cause.contains("claim-secret"),
        "cause leaked: {}",
        failed2.cause
    );
    assert!(
        failed2.cause.contains("***"),
        "cause must redact: {}",
        failed2.cause
    );
    assert!(!snap2.done);
}

#[test]
fn progress_sync_production_plan_success_failure_and_wait_timeout() {
    // Sucesso: os 5 substeps reais do sync de produção, done ao final.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let snap = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("sync snapshot");
    assert_eq!(
        (snap.total, snap.completed, snap.percent),
        (5, 5, Some(100))
    );
    assert!(snap.done);
    assert!(snap.current.is_none());
    assert!(snap.failed.is_none());
    assert_eq!(snap.last_completed.as_deref(), Some("hub healthy"));

    // Falha no rebuild: último concluído promovido, substep atual nomeado.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 1, true);
    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("rebuilding"), "err: {err}");
    let snap = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("rebuild fail snapshot");
    assert_eq!((snap.total, snap.completed, snap.percent), (5, 2, Some(40)));
    assert_eq!(snap.last_completed.as_deref(), Some("promote sync files"));
    assert_eq!(
        snap.current.as_ref().map(|c| c.name.as_str()),
        Some("rebuild hub executor")
    );
    let failed = snap.failed.as_ref().expect("failed");
    assert_eq!(failed.substep, "rebuild hub executor");
    assert!(!snap.done);

    // Timeout na espera do hub healthy: preserva destination up e nomeia causa.
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, false);
    ctx.env
        .insert("HUB_HEALTH_TIMEOUT_SECS".to_string(), "0".to_string());
    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("did not become healthy within 0s"),
        "err: {err}"
    );
    let snap = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("hub timeout snapshot");
    assert_eq!((snap.total, snap.completed, snap.percent), (5, 4, Some(80)));
    assert_eq!(snap.last_completed.as_deref(), Some("destination up"));
    let current = snap.current.as_ref().expect("hub wait current");
    assert_eq!(current.name, "hub healthy");
    assert!(current.waiting);
    assert_eq!(current.timeout_secs, Some(0));
    let failed = snap.failed.as_ref().expect("failed");
    assert_eq!(failed.substep, "hub healthy");
    assert!(
        failed.cause.contains("did not become healthy within 0s"),
        "cause: {}",
        failed.cause
    );
    assert!(!snap.done);
}

struct ProgressUrlProber {
    progress: SharedProgress,
    healthy_urls: BTreeSet<String>,
    fail_first: BTreeMap<String, usize>,
    counts: Arc<Mutex<BTreeMap<String, usize>>>,
    snapshots: Arc<Mutex<Vec<(String, Option<ProgressSnapshot>)>>>,
}

impl HealthProber for ProgressUrlProber {
    fn healthy(&self, url: &str) -> bool {
        let snap = self
            .progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .snapshot();
        self.snapshots.lock().unwrap().push((url.to_string(), snap));
        let mut counts = self.counts.lock().unwrap();
        let seen = counts.entry(url.to_string()).or_insert(0);
        *seen += 1;
        let count = *seen;
        self.healthy_urls.contains(url) && count > self.fail_first.get(url).copied().unwrap_or(0)
    }
}

#[test]
fn progress_verify_plan_probes_settle_individually_and_timeout_names_pending() {
    // Sucesso: cada URL é um substep; enquanto uma falta, a espera nomeia só a pendente.
    let root = tempfile::tempdir().unwrap();
    let ctx = verify_ctx_with_ports(root.path());
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let http_url = "http://127.0.0.1:18080/".to_string();
    let alt_url = "http://127.0.0.1:18081/".to_string();
    let prober = ProgressUrlProber {
        progress: Arc::clone(&ctx.progress),
        healthy_urls: BTreeSet::from([http_url.clone(), alt_url.clone()]),
        fail_first: BTreeMap::from([(alt_url.clone(), 3)]),
        counts: Arc::new(Mutex::new(BTreeMap::new())),
        snapshots: Arc::clone(&snapshots),
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = snapshots.lock().unwrap();
    // Primeiro probe: espera nomeia as duas URLs pendentes com o deadline real.
    let first = recorded[0].1.as_ref().expect("first snapshot");
    assert_eq!(
        (first.total, first.completed, first.percent),
        (2, 0, Some(0))
    );
    let first_current = first.current.as_ref().expect("waiting current");
    assert!(first_current.waiting);
    assert!(
        first_current.name.contains(&http_url),
        "name: {}",
        first_current.name
    );
    assert!(
        first_current.name.contains(&alt_url),
        "name: {}",
        first_current.name
    );
    assert_eq!(first_current.timeout_secs, Some(180));
    // Após http assentar, o probe seguinte mostra 50% e só a URL pendente nomeada.
    let second = recorded[1].1.as_ref().expect("second snapshot");
    assert_eq!(second.completed, 1);
    assert_eq!(second.percent, Some(50));
    let second_current = second.current.as_ref().expect("pending current");
    assert_eq!(second_current.name, format!("probe {alt_url}"));
    assert!(second_current.waiting);
    assert_eq!(
        second.last_completed.as_deref(),
        Some(format!("probe {http_url}").as_str())
    );
    assert!(second.failed.is_none());
    let final_snapshot = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("verify final");
    assert_eq!(
        (
            final_snapshot.total,
            final_snapshot.completed,
            final_snapshot.percent
        ),
        (2, 2, Some(100))
    );
    assert!(final_snapshot.done);
    assert!(final_snapshot.current.is_none());
    assert_eq!(
        final_snapshot.last_completed.as_deref(),
        Some(format!("probe {alt_url}").as_str())
    );

    // Timeout: preserva o probe já concluído e nomeia substep/causa do pendente.
    let root = tempfile::tempdir().unwrap();
    let mut ctx = verify_ctx_with_ports(root.path());
    ctx.env
        .insert("VERIFY_TIMEOUT_SECS".to_string(), "0".to_string());
    let prober = ProgressUrlProber {
        progress: Arc::clone(&ctx.progress),
        healthy_urls: BTreeSet::from([http_url.clone()]),
        fail_first: BTreeMap::new(),
        counts: Arc::new(Mutex::new(BTreeMap::new())),
        snapshots: Arc::new(Mutex::new(Vec::new())),
    };
    let outcome = verify_stack_with(&ctx, &prober).unwrap();
    assert_eq!(outcome.code, Some(1));
    let snap = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("verify timeout");
    assert_eq!((snap.total, snap.completed, snap.percent), (2, 1, Some(50)));
    assert_eq!(
        snap.last_completed.as_deref(),
        Some(format!("probe {http_url}").as_str())
    );
    let current = snap.current.as_ref().expect("pending current");
    assert_eq!(current.name, format!("probe {alt_url}"));
    assert!(current.waiting);
    assert_eq!(current.timeout_secs, Some(0));
    let failed = snap.failed.as_ref().expect("failed");
    assert_eq!(failed.substep, format!("probe {alt_url}"));
    assert!(
        failed.cause.contains("verify timed out after 0s"),
        "cause: {}",
        failed.cause
    );
    assert!(
        failed.cause.contains(&alt_url),
        "cause names pending: {}",
        failed.cause
    );
    assert!(!snap.done);
}

#[test]
fn progress_sync_production_captures_transitions_at_each_fake_operation() {
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (mut ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    // ANTES: nenhum plano declarado -> progresso ausente.
    assert!(
        ctx.progress.lock().unwrap().snapshot().is_none(),
        "ANTES: sync ainda não declarou plano"
    );
    ctx.transport = Arc::new(ProgressCaptureTransport {
        progress: Arc::clone(&ctx.progress),
        snapshots: Arc::clone(&snapshots),
        stdout: String::new(),
    });
    ctx.sibling_runner = Some(Arc::new(ProgressSiblingRunner {
        progress: Arc::clone(&ctx.progress),
        snapshots: Arc::clone(&snapshots),
        exit_code: 0,
    }));
    ctx.service_health = Some(Arc::new(ProgressProbe {
        progress: Arc::clone(&ctx.progress),
        snapshots: Arc::clone(&snapshots),
        healthy: true,
    }));

    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = snapshots.lock().unwrap();
    let labels: Vec<&str> = recorded.iter().map(|(label, _)| label.as_str()).collect();
    assert_eq!(
        labels,
        [
            "rebuild hub executor",
            "up -d --force-recreate",
            "media-stack-42-hub"
        ],
        "cada operação real do sync captura exatamente um snapshot, em ordem"
    );

    // DURANTE rebuild: promote já concluído (40%), rebuild ativo, ainda não done.
    let rebuild = snapshot_at(&recorded, "rebuild hub executor");
    assert_eq!(
        (rebuild.total, rebuild.completed, rebuild.percent),
        (5, 2, Some(40))
    );
    assert_eq!(
        rebuild.last_completed.as_deref(),
        Some("promote sync files")
    );
    let rebuild_current = rebuild.current.as_ref().expect("rebuild current");
    assert_eq!(rebuild_current.name, "rebuild hub executor");
    assert!(!rebuild_current.waiting);
    assert!(rebuild.failed.is_none(), "negativo: sem falha no meio");
    assert!(!rebuild.done, "negativo: plano ainda não terminou");
    assert!(
        !rebuild
            .current
            .as_ref()
            .is_some_and(|current| current.name == "destination up"),
        "negativo: fase futura ainda não aparece"
    );

    // DURANTE destination up: rebuild concluído (60%), up ativo, hub healthy ainda ausente.
    let up = snapshot_at(&recorded, "up -d --force-recreate");
    assert_eq!((up.total, up.completed, up.percent), (5, 3, Some(60)));
    assert_eq!(up.last_completed.as_deref(), Some("rebuild hub executor"));
    let up_current = up.current.as_ref().expect("destination up current");
    assert_eq!(up_current.name, "destination up");
    assert!(!up_current.waiting);
    assert!(up.failed.is_none());
    assert!(!up.done);
    assert!(
        !up.current
            .as_ref()
            .is_some_and(|current| current.name == "hub healthy"),
        "negativo: hub healthy ainda não é a fase durante o up"
    );

    // DURANTE hub healthy: destination up concluído (80%), espera nomeada com teto real.
    let healthy = snapshot_at(&recorded, "media-stack-42-hub");
    assert_eq!(
        (healthy.total, healthy.completed, healthy.percent),
        (5, 4, Some(80))
    );
    assert_eq!(healthy.last_completed.as_deref(), Some("destination up"));
    let healthy_current = healthy.current.as_ref().expect("hub healthy current");
    assert_eq!(healthy_current.name, "hub healthy");
    assert!(healthy_current.waiting);
    assert_eq!(healthy_current.timeout_secs, Some(120));
    assert!(healthy.failed.is_none());
    assert!(!healthy.done);
    assert!(
        healthy.percent != Some(100),
        "negativo: espera do hub não antecipa 100%"
    );
    drop(recorded);

    // DEPOIS: plano inteiro concluído, current/failed ausentes.
    let final_snapshot = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("sync final snapshot");
    assert_eq!(
        (
            final_snapshot.total,
            final_snapshot.completed,
            final_snapshot.percent
        ),
        (5, 5, Some(100))
    );
    assert!(final_snapshot.done);
    assert!(final_snapshot.current.is_none());
    assert!(final_snapshot.failed.is_none());
    assert_eq!(
        final_snapshot.last_completed.as_deref(),
        Some("hub healthy")
    );
}

#[test]
fn progress_sync_local_success_and_failure() {
    // Sucesso local: plano de 1 substep real (validate sync artifacts).
    let root = tempfile::tempdir().unwrap();
    write_local_sync_env(root.path());
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = make_ctx(root.path().to_path_buf(), succeed_transport(), None);
    assert!(
        ctx.progress.lock().unwrap().snapshot().is_none(),
        "ANTES: sync local ainda sem plano"
    );
    ctx.transport = Arc::new(ProgressCaptureTransport {
        progress: Arc::clone(&ctx.progress),
        snapshots: Arc::clone(&snapshots),
        stdout: "ok\n".to_string(),
    });
    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = snapshots.lock().unwrap();
    assert_eq!(recorded.len(), 1, "uma chamada real de validação");
    let during = snapshot_at(&recorded, "config --quiet");
    assert_eq!(
        (during.total, during.completed, during.percent),
        (1, 0, Some(0))
    );
    let current = during.current.as_ref().expect("validate current");
    assert_eq!(current.name, "validate sync artifacts");
    assert!(!current.waiting);
    assert!(during.last_completed.is_none());
    assert!(
        during.failed.is_none(),
        "negativo: sem falha durante validação"
    );
    assert!(!during.done, "negativo: ainda não concluído durante config");
    drop(recorded);
    assert!(
        root.path().join(".provision-synced.json").is_file(),
        "sucesso local grava o marcador"
    );
    let final_snapshot = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("local success snapshot");
    assert_eq!(
        (
            final_snapshot.total,
            final_snapshot.completed,
            final_snapshot.percent
        ),
        (1, 1, Some(100))
    );
    assert!(final_snapshot.done);
    assert!(final_snapshot.current.is_none());
    assert!(final_snapshot.failed.is_none());
    assert_eq!(
        final_snapshot.last_completed.as_deref(),
        Some("validate sync artifacts")
    );

    // Falha local: exit não-zero do transporte nomeia o substep e preserva 0%.
    let root = tempfile::tempdir().unwrap();
    write_local_sync_env(root.path());
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = make_ctx(root.path().to_path_buf(), succeed_transport(), None);
    ctx.transport = Arc::new(ProgressExitTransport {
        progress: Arc::clone(&ctx.progress),
        snapshots: Arc::clone(&snapshots),
        exit_code: 2,
        stderr: "bad compose".to_string(),
    });
    let outcome = execute_builtin(BuiltinAction::SyncStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(2));
    let recorded = snapshots.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    let during = snapshot_at(&recorded, "config --quiet");
    assert_eq!(
        (during.total, during.completed, during.percent),
        (1, 0, Some(0))
    );
    assert_eq!(
        during.current.as_ref().map(|c| c.name.as_str()),
        Some("validate sync artifacts")
    );
    assert!(during.failed.is_none());
    assert!(!during.done);
    drop(recorded);
    assert!(
        !root.path().join(".provision-synced.json").exists(),
        "negativo: falha local não grava marcador"
    );
    let snap = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("local failure snapshot");
    assert_eq!((snap.total, snap.completed, snap.percent), (1, 0, Some(0)));
    assert!(snap.last_completed.is_none());
    assert_eq!(
        snap.current.as_ref().map(|c| c.name.as_str()),
        Some("validate sync artifacts")
    );
    let failed = snap.failed.as_ref().expect("local failure named");
    assert_eq!(failed.substep, "validate sync artifacts");
    assert!(
        failed.cause.contains("step exited 2: bad compose"),
        "cause: {}",
        failed.cause
    );
    assert!(!snap.done);
    assert!(
        snap.completed != 1 && snap.percent != Some(100),
        "negativo: falha não avança o substep"
    );
}

#[test]
fn progress_sync_production_marker_write_failure_names_step_not_last_substep() {
    let root = tempfile::tempdir().unwrap();
    let stack = tempfile::tempdir().unwrap();
    let (ctx, _harness) = production_sync_ctx(root.path(), stack.path(), 0, true);
    // Diretório no lugar do marcador: a escrita final falha depois de 5/5.
    let marker = root.path().join(".provision-synced.json");
    std::fs::create_dir(&marker).unwrap();
    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("writing sync marker"), "err: {err}");
    let snap = ctx
        .progress
        .lock()
        .unwrap()
        .snapshot()
        .expect("marker failure snapshot");
    assert_eq!(
        (snap.total, snap.completed, snap.percent),
        (5, 5, Some(100))
    );
    assert_eq!(snap.last_completed.as_deref(), Some("hub healthy"));
    assert!(snap.current.is_none());
    let failed = snap.failed.as_ref().expect("post-step failure named");
    assert_eq!(
        failed.substep, "step",
        "negativo: último substep concluído não é culpado pelo pós-passo"
    );
    assert!(
        failed.cause.contains("writing sync marker"),
        "cause: {}",
        failed.cause
    );
    assert!(!snap.done, "falha pós-passo impede done");
    assert!(marker.is_dir(), "marcador continua não gravado");
}

#[test]
fn progress_collector_ignores_unknown_and_duplicate_completions_and_records_fail_substep() {
    let mut collector = ProgressCollector::new();
    collector.declare_plan(vec!["a".to_string(), "b".to_string()]);
    collector.start_substep("a");
    collector.complete_substep("unknown");
    let snap = collector.snapshot().expect("declared snapshot");
    assert_eq!((snap.total, snap.completed, snap.percent), (2, 0, Some(0)));
    assert!(snap.last_completed.is_none(), "desconhecido não completa");
    assert_eq!(
        snap.current.as_ref().map(|c| c.name.as_str()),
        Some("a"),
        "desconhecido não derruba o substep ativo"
    );
    assert!(snap.failed.is_none());
    assert!(!snap.done);

    collector.complete_substep("a");
    collector.complete_substep("a");
    let snap = collector.snapshot().expect("after duplicate");
    assert_eq!((snap.total, snap.completed, snap.percent), (2, 1, Some(50)));
    assert_eq!(snap.last_completed.as_deref(), Some("a"));
    assert!(snap.current.is_none());
    assert!(snap.failed.is_none());
    assert!(!snap.done, "duplicada não completa o plano");

    collector.start_substep("b");
    collector.fail_substep("b", "boom token=claim-secret");
    let snap = collector.snapshot().expect("after fail_substep");
    assert_eq!((snap.completed, snap.percent), (1, Some(50)));
    let failed = snap.failed.as_ref().expect("fail_substep recorded");
    assert_eq!(failed.substep, "b");
    assert_eq!(failed.cause, "boom token=claim-secret");
    assert_eq!(snap.last_completed.as_deref(), Some("a"));
    assert!(!snap.done);
}

#[test]
fn progress_fail_step_after_plan_completed_names_step_not_last_completed() {
    let mut collector = ProgressCollector::new();
    collector.declare_plan(vec!["a".to_string()]);
    collector.start_substep("a");
    collector.complete_substep("a");
    assert!(collector.snapshot().expect("done snapshot").done);
    collector.fail_step("marker write failed");
    let snap = collector.snapshot().expect("failed snapshot");
    let failed = snap.failed.as_ref().expect("failed set");
    assert_eq!(failed.substep, "step");
    assert_eq!(failed.cause, "marker write failed");
    assert_eq!(snap.last_completed.as_deref(), Some("a"));
    assert_eq!((snap.completed, snap.percent), (1, Some(100)));
    assert!(snap.current.is_none());
    assert!(!snap.done, "done exige failed ausente");
}
