//! Simulated end-to-end provision flow (no real Docker, no network):
//! canonical manifest parse → input resolution → per-run workspace → fake
//! AniDeck clone → structured `.env` → fake compose (`config` + `up -d`) →
//! sync marker → verify from the generated `.env` → teardown.
//!
//! This proves the engine's integration contracts only. It does NOT prove
//! the real Docker daemon, the real sibling container, or the real
//! media-stack compose fileset — that remains the real run of the rollout
//! checklist. Everything writes only under the test's tempdirs.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use nervature::destinations::command::LiveSink;
use nervature::docker_adapter::{
    ComposeOutput, ComposeRequest, ComposeTransport, PortAllocator, StackInspector,
};
use nervature::provision_engine::{
    execute_builtin, load_seam_plan, read_run_env, write_run_env, AniDeckCloner, BuiltinAction,
    BuiltinCtx, SeamPlan,
};
use nervature::provision_spec::{ProvisionSpec, TeardownPolicy};
use nervature::run_workspace::RunWorkspace;

const SECRET: &str = "sim-secret-value";
const RUN_ID: i64 = 99;

/// Essential faithful subset of the canonical media-stack `provision.yaml`
/// (same schema, inputs, profiles, execution, environments and stages).
const MANIFEST_YAML: &str = r#"schema: provision/v1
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
  jellyfin:
    media_server: jellyfin
    anime: false
execution:
  isolation: per-run
  project_name: media-stack-{run_id}
  ports:
    http:
      preferred: 80
      fallback: next-free
    alt:
      preferred: 32560
      fallback: next-free
  teardown:
    enabled: true
    scope: per-run
environments:
  local:
    stack_dir: null
    project_name: null
  anime2:
    stack_dir: /opt/stacks/anime2
    project_name: anime2
stages:
  - name: provision
    action: provision_stack
    timeout_ms: 1800000
  - name: sync-stack
    action: sync_stack
    timeout_ms: 900000
  - name: verify
    action: verify_stack
    timeout_ms: 300000
"#;

struct SimCloner;

impl AniDeckCloner for SimCloner {
    fn clone(
        &self,
        _repo: &str,
        dest: &Path,
        _credential_env: &BTreeMap<String, String>,
    ) -> anyhow::Result<()> {
        std::fs::create_dir_all(dest.join(".git"))?;
        std::fs::write(dest.join("README.sim"), "stub anideck checkout\n")?;
        Ok(())
    }
}

struct SimTransport {
    requests: Arc<Mutex<Vec<ComposeRequest>>>,
    fail_on_up: bool,
    /// Sync marker path observed at the instant of each compose call
    /// (parallel to `requests`): proves the marker is absent while the
    /// sync `config` validation is running, not just before/after.
    marker_path: Option<PathBuf>,
    marker_seen_at_call: Arc<Mutex<Vec<bool>>>,
}

impl ComposeTransport for SimTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        if let Some(marker) = &self.marker_path {
            self.marker_seen_at_call
                .lock()
                .unwrap()
                .push(marker.exists());
        }
        self.requests.lock().unwrap().push(req.clone());
        if self.fail_on_up && req.args.iter().any(|arg| arg == "up") {
            return Err(anyhow::anyhow!("up boom token={SECRET}"));
        }
        Ok(ComposeOutput {
            exit_code: 0,
            stdout: "ok".to_string(),
            stderr: String::new(),
        })
    }
}

struct SimInspector {
    calls: Arc<Mutex<Vec<(String, u16)>>>,
}

impl StackInspector for SimInspector {
    fn port_running(&self, project: &str, host_port: u16) -> bool {
        self.calls
            .lock()
            .unwrap()
            .push((project.to_string(), host_port));
        true
    }
}

fn setup_source(parent: &Path) -> (PathBuf, PathBuf, SeamPlan, u16, u16) {
    let source = parent.join("source");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("provision.yaml"), MANIFEST_YAML).unwrap();
    let media_dir = parent.join("media");
    std::fs::create_dir_all(&media_dir).unwrap();

    // Manifest + inputs -> seam plan (project, preferences, media, product).
    let mut inputs = BTreeMap::new();
    inputs.insert(
        "MEDIA_DIR".to_string(),
        media_dir.to_string_lossy().into_owned(),
    );
    inputs.insert("LAN_DOMAIN".to_string(), String::new());
    let spec = ProvisionSpec::parse(MANIFEST_YAML).unwrap();
    let _ = &spec;
    let plan = load_seam_plan(&source, None, RUN_ID, &inputs).unwrap();

    // Ports allocated exactly like the seam does: manifest preferences
    // against the local probe (values are dynamic, never assumed).
    let mut allocator = PortAllocator::new();
    let http_port = allocator.allocate(plan.http_preference).unwrap();
    let alt_port = allocator.allocate(plan.alt_preference).unwrap();
    (source, media_dir, plan, http_port, alt_port)
}

fn sim_ctx(
    workspace: RunWorkspace,
    transport: Arc<dyn ComposeTransport>,
    live: Option<LiveSink>,
    plan: &SeamPlan,
    media_dir: &Path,
    http_port: u16,
    alt_port: u16,
    inspector: Option<Arc<dyn StackInspector>>,
    teardown: Option<TeardownPolicy>,
) -> BuiltinCtx {
    let mut env = BTreeMap::new();
    env.insert(
        "MEDIA_DIR".to_string(),
        media_dir.to_string_lossy().into_owned(),
    );
    env.insert("PRODUCT".to_string(), plan.product.as_str().to_string());
    env.insert("GITHUB_TOKEN".to_string(), SECRET.to_string());
    BuiltinCtx {
        run_id: RUN_ID,
        project_name: plan.project_name.clone(),
        workspace,
        transport,
        live,
        redactions: vec![SECRET.to_string()],
        http_port,
        alt_port,
        sections: Vec::new(),
        compose_files: Vec::new(),
        env,
        published_ports: BTreeSet::new(),
        stack_inspector: inspector,
        cloner: Some(Arc::new(SimCloner)),
        teardown,
    }
}

fn arg_sets(requests: &[ComposeRequest]) -> Vec<Vec<String>> {
    requests.iter().map(|req| req.args.clone()).collect()
}

fn assert_no_secret_in_requests(requests: &[ComposeRequest]) {
    for req in requests {
        assert!(
            !req.env.contains_key("GITHUB_TOKEN"),
            "token key reached compose"
        );
        assert!(
            !req.env.values().any(|value| value.contains(SECRET)),
            "secret value reached compose env"
        );
        assert!(
            !req.args.iter().any(|arg| arg.contains(SECRET)),
            "secret reached compose argv"
        );
    }
}

fn assert_no_secret_in_run_files(root: &Path) {
    fn walk(dir: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                walk(&path, found);
            } else if entry.file_type().unwrap().is_file() {
                found.push(path);
            }
        }
    }
    let mut files = Vec::new();
    walk(root, &mut files);
    assert!(
        !files.is_empty(),
        "run root must contain generated files to scan"
    );
    for file in &files {
        let bytes = std::fs::read(file).unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(
            !text.contains(SECRET),
            "secret leaked into run file {}",
            file.display()
        );
    }
}

#[test]
fn simulated_full_flow_provision_sync_verify_teardown() {
    let parent = tempfile::tempdir().unwrap();
    let base = parent.path().join("base");
    let (source, media_dir, plan, http_port, alt_port) = setup_source(parent.path());
    assert_eq!(plan.project_name, "media-stack-99");
    assert_ne!(http_port, alt_port);

    let workspace = RunWorkspace::prepare(&source, &base, RUN_ID, &plan.project_name).unwrap();
    let root = workspace.host_root.clone();
    assert_eq!(root, base.join("runs/99-media-stack-99"));

    let requests = Arc::new(Mutex::new(Vec::new()));
    let marker_seen = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn ComposeTransport> = Arc::new(SimTransport {
        requests: Arc::clone(&requests),
        fail_on_up: false,
        marker_path: Some(root.join(".provision-synced.json")),
        marker_seen_at_call: Arc::clone(&marker_seen),
    });
    let inspector_calls = Arc::new(Mutex::new(Vec::new()));
    let inspector: Arc<dyn StackInspector> = Arc::new(SimInspector {
        calls: Arc::clone(&inspector_calls),
    });
    let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(64);

    // ANTES: fresh workspace — no env, no summary, no sync marker, no calls.
    assert!(!root.join(".env").exists());
    assert!(!root.join(".provision-failure.json").exists());
    assert!(!root.join(".provision-synced.json").exists());
    assert!(requests.lock().unwrap().is_empty());
    assert!(root.join("provision.yaml").exists(), "source was copied in");

    // PROVISION
    let ctx = sim_ctx(
        workspace.clone(),
        Arc::clone(&transport),
        Some(tx),
        &plan,
        &media_dir,
        http_port,
        alt_port,
        Some(Arc::clone(&inspector)),
        plan.teardown.clone(),
    );
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(outcome.summary_path, None);
    assert!(!outcome.output.contains(SECRET));

    // DURANTE/DEPOIS do provision: progress, checkout, structured env.
    let progress: Vec<String> = {
        let mut lines = Vec::new();
        while let Ok(line) = rx.try_recv() {
            lines.push(line);
        }
        lines
    };
    assert_eq!(
        progress,
        [
            "PROGRESS 1/4 preflight",
            "PROGRESS 2/4 plan",
            "PROGRESS 3/4 act",
            "PROGRESS 4/4 verify"
        ]
    );
    assert!(
        root.join("anideck/.git").exists(),
        "fake clone landed in the run root"
    );
    assert!(
        !root.join("anideck.cloning").exists(),
        "staging was promoted away"
    );
    let values = read_run_env(&root.join(".env")).unwrap();
    assert_eq!(values["COMPOSE_PROJECT_NAME"], "media-stack-99");
    assert_eq!(
        values["MEDIA_DIR"],
        media_dir.to_string_lossy().into_owned()
    );
    assert_eq!(
        values["DOWNLOAD_DIR"],
        media_dir.join("downloads").to_string_lossy().into_owned()
    );
    assert_eq!(values["NGINX_HTTP_PORT"], http_port.to_string());
    assert_eq!(values["NGINX_ALT_PORT"], alt_port.to_string());
    assert_eq!(
        values["SONARR_BASE"],
        format!("http://127.0.0.1:{alt_port}")
    );
    assert_eq!(values["ANIME"], "1");
    assert!(values["WHITELIST"].starts_with("127.0.0.1,::1,172.*"));
    assert!(!values.contains_key("GITHUB_TOKEN"));
    {
        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(
            recorded[0].files.last().unwrap(),
            &PathBuf::from("docker-compose.nginx-conf.yml"),
            "nginx-conf overlay is last in the profile fileset"
        );
        assert_no_secret_in_requests(&recorded);
    }
    // Still no sync marker and no summary after provision alone.
    assert!(!root.join(".provision-synced.json").exists());
    assert!(!root.join(".provision-failure.json").exists());

    // SYNC (same workspace root, same transport log)
    let sync_ctx = sim_ctx(
        workspace.clone(),
        Arc::clone(&transport),
        None,
        &plan,
        &media_dir,
        http_port,
        alt_port,
        Some(Arc::clone(&inspector)),
        plan.teardown.clone(),
    );
    let outcome = execute_builtin(BuiltinAction::SyncStack, &sync_ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    // At the instant of every compose call so far — provision config/up
    // and, critically, the sync `config` validation (index 2) — the
    // marker did not exist yet; it appears only after sync returns.
    assert_eq!(
        *marker_seen.lock().unwrap(),
        [false, false, false],
        "sync marker must not exist during compose validation"
    );
    assert!(
        root.join(".provision-synced.json").exists(),
        "marker after validation"
    );
    {
        let recorded = requests.lock().unwrap();
        assert_eq!(
            recorded.len(),
            3,
            "sync adds exactly its config validation, no down yet"
        );
        assert_no_secret_in_requests(&recorded);
    }

    // Rewrite the generated ports to sentinels distinct from the allocated
    // ones: verify must read them from the .env file, never from the ctx.
    let sentinel_pool = [19080u16, 19081, 19082, 19083];
    let sentinel_http = *sentinel_pool
        .iter()
        .find(|port| **port != http_port && **port != alt_port)
        .unwrap();
    let sentinel_alt = *sentinel_pool
        .iter()
        .find(|port| **port != http_port && **port != alt_port && **port != sentinel_http)
        .unwrap();
    let mut edited = read_run_env(&root.join(".env")).unwrap();
    edited.insert("NGINX_HTTP_PORT".to_string(), sentinel_http.to_string());
    edited.insert("NGINX_ALT_PORT".to_string(), sentinel_alt.to_string());
    write_run_env(&root, &edited).unwrap();

    // VERIFY (inspector reads the generated project/ports) + teardown down once.
    let verify_ctx = sim_ctx(
        workspace,
        Arc::clone(&transport),
        None,
        &plan,
        &media_dir,
        http_port,
        alt_port,
        Some(Arc::clone(&inspector)),
        plan.teardown.clone(),
    );
    let outcome = execute_builtin(BuiltinAction::VerifyStack, &verify_ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert!(
        outcome.output.contains("teardown down ok"),
        "output: {}",
        outcome.output
    );
    assert_eq!(
        *inspector_calls.lock().unwrap(),
        [
            ("media-stack-99".to_string(), sentinel_http),
            ("media-stack-99".to_string(), sentinel_alt),
        ],
        "verify must use the ports written in the .env, not the ctx ports"
    );

    // DEPOIS (global): exact argv sequence across the whole flow, secret-free.
    let recorded = requests.lock().unwrap();
    assert_eq!(
        arg_sets(&recorded),
        [
            vec!["config".to_string(), "--quiet".to_string()],
            vec!["up".to_string(), "-d".to_string()],
            vec!["config".to_string(), "--quiet".to_string()],
            vec!["config".to_string(), "--quiet".to_string()],
            vec!["down".to_string(), "--remove-orphans".to_string()],
        ]
    );
    assert_no_secret_in_requests(&recorded);
    assert!(!root.join(".provision-failure.json").exists());
    assert_no_secret_in_run_files(&root);
    // The immutable source never gained run artifacts.
    assert!(!source.join(".env").exists());
    assert!(!source.join("anideck").exists());
}

#[test]
fn simulated_up_failure_writes_summary_and_tears_down_once() {
    let parent = tempfile::tempdir().unwrap();
    let base = parent.path().join("base");
    let (source, media_dir, plan, http_port, alt_port) = setup_source(parent.path());

    let workspace = RunWorkspace::prepare(&source, &base, RUN_ID, &plan.project_name).unwrap();
    let root = workspace.host_root.clone();

    let requests = Arc::new(Mutex::new(Vec::new()));
    let marker_seen = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn ComposeTransport> = Arc::new(SimTransport {
        requests: Arc::clone(&requests),
        fail_on_up: true,
        marker_path: Some(root.join(".provision-synced.json")),
        marker_seen_at_call: Arc::clone(&marker_seen),
    });
    // Failure policy for this simulation: containers_only drains on failure.
    let teardown = Some(TeardownPolicy {
        enabled: true,
        scope: Some("containers_only".to_string()),
    });
    let ctx = sim_ctx(
        workspace,
        Arc::clone(&transport),
        None,
        &plan,
        &media_dir,
        http_port,
        alt_port,
        None,
        teardown,
    );

    // ANTES: no env yet in the fresh workspace.
    assert!(!root.join(".env").exists());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("up boom"), "primary error preserved: {err}");
    assert!(!err.contains(SECRET), "error leaked the secret: {err}");

    // DURANTE/DEPOIS da falha: env + checkout existiam, up falhou, summary
    // persistiu com seção/ação/projeto/portas e cauda redigida.
    assert!(root.join(".env").exists(), "env was written before up ran");
    assert!(
        root.join("anideck/.git").exists(),
        "clone succeeded before up"
    );
    assert!(!root.join("anideck.cloning").exists());
    assert!(!root.join(".provision-synced.json").exists());
    let text = std::fs::read_to_string(root.join(".provision-failure.json"))
        .expect("failure summary must be persisted");
    assert!(!text.contains(SECRET), "summary leaked the secret: {text}");
    let summary: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(summary["run_id"], RUN_ID);
    assert_eq!(summary["section"], "act");
    assert_eq!(summary["action"], "provision_stack");
    assert_eq!(summary["project_name"], "media-stack-99");
    assert_eq!(summary["http_port"], http_port);
    assert_eq!(summary["alt_port"], alt_port);
    let tail = summary["tail"].as_str().unwrap();
    assert!(tail.contains("up boom"), "tail carries the failure: {tail}");
    assert!(tail.contains("***"), "tail is redacted: {tail}");

    // Exactly one teardown down, after the failed up; nothing else ran.
    let recorded = requests.lock().unwrap();
    assert_eq!(
        arg_sets(&recorded),
        [
            vec!["config".to_string(), "--quiet".to_string()],
            vec!["up".to_string(), "-d".to_string()],
            vec!["down".to_string(), "--remove-orphans".to_string()],
        ]
    );
    assert_no_secret_in_requests(&recorded);
    assert!(
        marker_seen.lock().unwrap().iter().all(|seen| !seen),
        "sync marker must never exist on the failure path"
    );
    assert_no_secret_in_run_files(&root);
}
