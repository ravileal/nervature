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

/// Pre-seed an existing AniDeck checkout so provision semantics never
/// invoke the real cloner in tests.
fn seed_checkout(root: &std::path::Path) {
    std::fs::create_dir_all(root.join("anideck/.git")).unwrap();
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
    seed_checkout(root.path());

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

    seed_checkout(root.path());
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
        seed_checkout(root.path());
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
    seed_checkout(&first.host_root);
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
    build_anideck_env, checkout_anideck, derive_whitelist, plan_anideck, read_run_env,
    verify_stack_with, write_run_env, AniDeckCloner, HealthProber, WHITELIST_FALLBACK,
};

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
    seed_checkout(root.path());
    // ANTES: fresh workspace has no .env.
    assert!(!root.path().join(".env").exists());
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert("GITHUB_TOKEN".to_string(), "tok-must-not-leak".to_string());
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
    assert!(values["ANIME_DIR"].ends_with("anideck"));
    assert!(values["WHITELIST"].starts_with("127.0.0.1,::1,172.*"));
    assert!(!root.path().join(".env.tmp").exists());
    // Negative: the token never lands in the env file or the output.
    let raw = std::fs::read_to_string(root.path().join(".env")).unwrap();
    assert!(!raw.contains("tok-must-not-leak"));
    assert!(!outcome.output.contains("tok-must-not-leak"));
    // VPN default warp is recorded; no credential file is fabricated.
    assert_eq!(values["VPN"], "gluetun");
    assert_eq!(values["VPN_CONF"], "vpn/warp.conf");
    assert!(!root.path().join("vpn/warp.conf").exists());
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
        "ANIME_DIR",
        "COMPOSE_FILE",
        "HUB_EXECUTOR_NETWORK",
        "NAME_PREFIX",
    ] {
        assert!(!values[key].is_empty(), "missing required env key {key}");
    }
    // Optionals stay absent instead of being written empty/unbound.
    assert!(!values.contains_key("ANIME_INDEXERS"));
    assert!(!values.contains_key("MEDIA_DIR"));
    assert!(!values.contains_key("LAN_DOMAIN"));
    assert!(!values.contains_key("GITHUB_TOKEN"));

    let path = write_run_env(root.path(), &values).unwrap();
    let reread = read_run_env(&path).unwrap();
    assert_eq!(reread, values);
}

#[test]
fn plex_execution_is_refused_by_name_before_side_effects() {
    let root = tempfile::tempdir().unwrap();
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx.env.insert("PRODUCT".to_string(), "plex".to_string());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("profile not yet migrated"), "must name the refusal: {err}");
    assert!(err.contains("plex"), "must name the profile: {err}");
    // Negative: nothing was started — no env, no checkout, no transport.
    assert!(!root.path().join(".env").exists());
    assert!(!root.path().join("anideck").exists());
    assert!(fake.requests.lock().unwrap().is_empty());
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
    ctx.env.insert(
        "STACK_DIR".to_string(),
        "/opt/stacks/anime2".to_string(),
    );
    let err = execute_builtin(BuiltinAction::SyncStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("production"), "must name production: {err}");
    assert!(fake.requests.lock().unwrap().is_empty());

    // Positive control: sync without a target stays inside the run root.
    let ok_fake = succeed_transport();
    let ok_ctx = make_ctx(
        root.path().to_path_buf(),
        ok_fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    let outcome = execute_builtin(BuiltinAction::SyncStack, &ok_ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(ok_fake.requests.lock().unwrap().len(), 1);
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
        derive_whitelist("eth0\t0001A8C0\t00000000\t0001\n", Some("192.168.1.10".parse().unwrap())),
        WHITELIST_FALLBACK
    );
    // No proven LAN address -> fallback.
    assert_eq!(derive_whitelist(with_default, None), WHITELIST_FALLBACK);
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

#[test]
fn verify_reads_ports_from_generated_env() {
    let root = tempfile::tempdir().unwrap();
    let mut values = BTreeMap::new();
    values.insert("COMPOSE_PROJECT_NAME".to_string(), "media-stack-99".to_string());
    values.insert("NGINX_HTTP_PORT".to_string(), "18080".to_string());
    values.insert("NGINX_ALT_PORT".to_string(), "18081".to_string());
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
    assert!(text.contains("18080") && text.contains("18081"), "summary ports: {text}");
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
    assert!(err.contains(".env"), "error must name the missing env: {err}");
}

struct FakeCloner {
    calls: Arc<Mutex<Vec<(String, PathBuf, BTreeMap<String, String>)>>>,
}

impl AniDeckCloner for FakeCloner {
    fn clone(
        &self,
        repo: &str,
        dest: &std::path::Path,
        credential_env: &BTreeMap<String, String>,
    ) -> anyhow::Result<()> {
        self.calls.lock().unwrap().push((
            repo.to_string(),
            dest.to_path_buf(),
            credential_env.clone(),
        ));
        std::fs::create_dir_all(dest.join(".git"))?;
        Ok(())
    }
}

#[test]
fn checkout_clones_missing_and_preserves_existing() {
    let root = tempfile::tempdir().unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let cloner = FakeCloner {
        calls: Arc::clone(&calls),
    };
    let mut creds = BTreeMap::new();
    creds.insert("GIT_TERMINAL_PROMPT".to_string(), "0".to_string());

    // Missing checkout -> cloned exactly once, into the run root.
    let dest = checkout_anideck(&cloner, root.path(), "https://example.invalid/AniDeck.git", &creds).unwrap();
    assert_eq!(dest, root.path().join("anideck"));
    assert_eq!(calls.lock().unwrap().len(), 1);

    // Existing checkout -> preserved untouched, cloner never called again.
    calls.lock().unwrap().clear();
    std::fs::write(dest.join("sentinel.txt"), "keep me\n").unwrap();
    let again = checkout_anideck(&cloner, root.path(), "https://example.invalid/AniDeck.git", &creds).unwrap();
    assert_eq!(again, dest);
    assert!(calls.lock().unwrap().is_empty());
    assert_eq!(std::fs::read_to_string(dest.join("sentinel.txt")).unwrap(), "keep me\n");

    // Non-empty foreign directory without .git -> named refusal.
    let other = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(other.path().join("anideck")).unwrap();
    std::fs::write(other.path().join("anideck/file.txt"), "foreign\n").unwrap();
    assert!(checkout_anideck(&cloner, other.path(), "repo", &creds).is_err());
}

#[test]
fn existing_vpn_conf_is_preserved_by_provision() {
    let root = tempfile::tempdir().unwrap();
    seed_checkout(root.path());
    std::fs::create_dir_all(root.path().join("vpn")).unwrap();
    std::fs::write(root.path().join("vpn/warp.conf"), "private-key-material\n").unwrap();
    let fake = succeed_transport();
    let ctx = make_ctx(
        root.path().to_path_buf(),
        fake as Arc<dyn ComposeTransport>,
        None,
    );
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(
        std::fs::read_to_string(root.path().join("vpn/warp.conf")).unwrap(),
        "private-key-material\n"
    );
}

#[test]
fn anideck_fileset_ends_with_nginx_conf_overlay() {
    use nervature::provision_engine::anideck_compose_files;
    let expected = |names: &[&str]| -> Vec<PathBuf> {
        names.iter().map(PathBuf::from).collect()
    };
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
    seed_checkout(root.path());
    let fake = succeed_transport();
    let mut ctx = make_ctx(
        root.path().to_path_buf(),
        fake.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    // Both set: the pipeline input (plex) must win over the generic env.
    ctx.env.insert("PRODUCT".to_string(), "anideck".to_string());
    ctx.env.insert("EVENT_HUB_INPUT_PRODUCT".to_string(), "plex".to_string());
    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("profile not yet migrated"), "input must win: {err}");
    assert!(fake.requests.lock().unwrap().is_empty());

    // Inverse: input anideck wins over a generic plex and execution runs.
    let fake2 = succeed_transport();
    let mut ctx2 = make_ctx(
        root.path().to_path_buf(),
        fake2.clone() as Arc<dyn ComposeTransport>,
        None,
    );
    ctx2.env.insert("PRODUCT".to_string(), "plex".to_string());
    ctx2.env.insert("EVENT_HUB_INPUT_PRODUCT".to_string(), "anideck".to_string());
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx2).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(fake2.requests.lock().unwrap().len(), 1);
}

struct FailingCloner;

impl AniDeckCloner for FailingCloner {
    fn clone(
        &self,
        _repo: &str,
        dest: &std::path::Path,
        _credential_env: &BTreeMap<String, String>,
    ) -> anyhow::Result<()> {
        std::fs::create_dir_all(dest)?;
        std::fs::write(dest.join("partial.txt"), "half a clone\n")?;
        Err(anyhow::anyhow!("clone boom"))
    }
}

#[test]
fn failed_clone_leaves_no_destination_and_no_staging() {
    let root = tempfile::tempdir().unwrap();
    let creds = BTreeMap::new();
    let err = checkout_anideck(&FailingCloner, root.path(), "https://example.invalid/AniDeck.git", &creds)
        .unwrap_err()
        .to_string();
    assert!(err.contains("clone boom"), "error must propagate: {err}");
    assert!(
        root.path().join("anideck").symlink_metadata().is_err(),
        "partial destination must never appear"
    );
    assert!(
        root.path().join("anideck.cloning").symlink_metadata().is_err(),
        "staging dir must be cleaned on failure"
    );
}

#[test]
fn compose_request_never_carries_the_git_credential() {
    let root = tempfile::tempdir().unwrap();
    seed_checkout(root.path());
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
    ctx.env.insert("GITHUB_TOKEN".to_string(), "tok-for-compose".to_string());

    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    let req = &recorded[0];
    assert!(!req.env.contains_key("GITHUB_TOKEN"));
    assert!(
        !req.env.values().any(|value| value.contains("tok-for-compose")),
        "credential leaked into compose env: {:?}",
        req.env.keys().collect::<Vec<_>>()
    );
    // The request carries the generated values instead.
    assert_eq!(req.env.get("COMPOSE_PROJECT_NAME").map(String::as_str), Some("media-stack-42"));
    assert_eq!(req.env.get("NGINX_HTTP_PORT").map(String::as_str), Some("8080"));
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

fn secret_ctx(
    root: &std::path::Path,
    transport: Arc<dyn ComposeTransport>,
) -> BuiltinCtx {
    let mut ctx = make_ctx(root.to_path_buf(), transport, None);
    ctx.env.insert("GITHUB_TOKEN".to_string(), "tok-sync-verify-secret".to_string());
    ctx.env.insert("OTHER_SECRET".to_string(), "other-secret-value".to_string());
    ctx.env.insert("EXAMPLE".to_string(), "legit-1".to_string());
    ctx
}

fn assert_request_sanitized(req: &ComposeRequest, secrets: &[&str]) {
    assert!(!req.env.contains_key("GITHUB_TOKEN"), "GITHUB_TOKEN reached compose: {:?}", req.env.keys().collect::<Vec<_>>());
    assert!(!req.env.contains_key("OTHER_SECRET"), "OTHER_SECRET reached compose");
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
    assert_eq!(recorded[0].env.get("EXAMPLE").map(String::as_str), Some("legit-1"));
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
    assert!(err.contains(".env"), "verify must name the missing env: {err}");
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_request_sanitized(
        &recorded[0],
        &["tok-sync-verify-secret", "other-secret-value"],
    );
    assert_eq!(recorded[0].env.get("EXAMPLE").map(String::as_str), Some("legit-1"));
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
    values.insert("COMPOSE_PROJECT_NAME".to_string(), "media-stack-42".to_string());
    values.insert("NGINX_HTTP_PORT".to_string(), http_port.to_string());
    values.insert("NGINX_ALT_PORT".to_string(), alt_port.to_string());
    values.insert("GITHUB_TOKEN".to_string(), "planted-in-env-file".to_string());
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
            &["tok-sync-verify-secret", "other-secret-value", "planted-in-env-file"],
        );
        assert_eq!(
            recorded[0].env.get("COMPOSE_PROJECT_NAME").map(String::as_str),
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
    let ctx2 = secret_ctx(root.path(), fake2 as Arc<dyn ComposeTransport>);
    let outcome = execute_builtin(BuiltinAction::VerifyStack, &ctx2).unwrap();
    assert_eq!(outcome.code, Some(1));
    let recorded = requests2.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_request_sanitized(
        &recorded[0],
        &["tok-sync-verify-secret", "other-secret-value", "planted-in-env-file"],
    );
    assert_eq!(
        recorded[0].env.get("NGINX_ALT_PORT").map(String::as_str),
        Some(alt_port.to_string().as_str())
    );
}
