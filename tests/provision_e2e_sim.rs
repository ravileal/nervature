//! Simulated end-to-end provision flow (no real Docker, no network):
//! canonical manifest parse → input resolution → per-run workspace →
//! published app image resolved into a structured `.env` → fake compose
//! (`config` + `up -d`) → sync marker → verify from the generated `.env` →
//! teardown.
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
    CidrV4, ComposeOutput, ComposeRequest, ComposeTransport, PortAllocator, ServiceHealthProbe,
    StackInspector,
};
use nervature::provision_engine::{
    execute_builtin, load_seam_plan, read_run_env, write_run_env, ArgvOutput, ArgvRunner,
    BuiltinAction, BuiltinCtx, SeamPlan,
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
    image: ghcr.io/ravileal/anideck-api:latest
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

/// Fake pre-`up` argv runner: on invocation it creates the artifacts the
/// real scripts would — a regular `events.json` for the render and a stub
/// `vpn/warp.conf` for the WARP registration. `fail_render` makes the
/// render exit non-zero without creating anything.
struct SimArgvRunner {
    calls: Arc<Mutex<Vec<(String, Vec<String>, PathBuf)>>>,
    fail_render: bool,
    fail_headless: bool,
}

impl SimArgvRunner {
    fn succeeding() -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            fail_render: false,
            fail_headless: false,
        }
    }
}

impl ArgvRunner for SimArgvRunner {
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
            .push((program.to_string(), args.to_vec(), cwd.to_path_buf()));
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
            std::fs::create_dir_all(cwd.join("vpn"))?;
            std::fs::write(cwd.join("vpn/warp.conf"), "STUB-WARP-CONF\n")?;
            return Ok(ok("registered\n"));
        }
        if args.iter().any(|arg| arg.contains("-render-conf.py")) {
            if self.fail_headless
                && args.iter().any(|arg| arg.contains("headless-render-conf.py"))
            {
                return Ok(ArgvOutput {
                    exit_code: 1,
                    stdout: String::new(),
                    stderr: "headless boom".to_string(),
                });
            }
            // Player/lan/headless renders: copy input conf to the output
            // path (args[1] -> args[2]), stubbing the upstream line when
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

/// Pre-`up` artifact kinds observed at the instant of the `up` call:
/// the transport asserts the setup-shell artifacts already exist with
/// the right kinds before the stack comes up, not just after it returns.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UpSnapshot {
    events_is_file: bool,
    hub_data_is_dir: bool,
    anime_data_is_dir: bool,
    proxy_is_file: bool,
    warp_conf_is_file: bool,
    nginx_upstream_vpn: bool,
    settings_without_placeholders: bool,
    settings_has_whitelist: bool,
    media_dir_is_dir: bool,
    download_dir_is_dir: bool,
    download_complete_is_dir: bool,
    download_incomplete_is_dir: bool,
}

impl UpSnapshot {
    fn all_ready() -> Self {
        Self {
            events_is_file: true,
            hub_data_is_dir: true,
            anime_data_is_dir: true,
            proxy_is_file: true,
            warp_conf_is_file: true,
            nginx_upstream_vpn: true,
            settings_without_placeholders: true,
            settings_has_whitelist: true,
            media_dir_is_dir: true,
            download_dir_is_dir: true,
            download_complete_is_dir: true,
            download_incomplete_is_dir: true,
        }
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
    /// Artifact snapshot taken at each `up` call (parallel to its requests).
    up_snapshots: Arc<Mutex<Vec<UpSnapshot>>>,
}

impl ComposeTransport for SimTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        if let Some(marker) = &self.marker_path {
            self.marker_seen_at_call
                .lock()
                .unwrap()
                .push(marker.exists());
        }
        if req.args.iter().any(|arg| arg == "up") {
            let root = &req.workspace_host;
            let nginx_text =
                std::fs::read_to_string(root.join("nginx/nginx.generated.conf")).unwrap_or_default();
            let settings_text =
                std::fs::read_to_string(root.join("transmission/config/settings.json"))
                    .unwrap_or_default();
            let env_text = std::fs::read_to_string(root.join(".env")).unwrap_or_default();
            let whitelist = env_text
                .lines()
                .find_map(|line| line.strip_prefix("WHITELIST="))
                .unwrap_or("")
                .to_string();
            let env_dir_is_dir = |key: &str| {
                let raw = env_text
                    .lines()
                    .find_map(|line| line.strip_prefix(&format!("{key}=")))
                    .unwrap_or("");
                let path = Path::new(raw);
                let resolved = if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    root.join(path)
                };
                !raw.is_empty() && resolved.is_dir()
            };
            let env_dir_child_is_dir = |key: &str, child: &str| {
                let raw = env_text
                    .lines()
                    .find_map(|line| line.strip_prefix(&format!("{key}=")))
                    .unwrap_or("");
                let path = Path::new(raw);
                let resolved = if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    root.join(path)
                };
                !raw.is_empty() && resolved.join(child).is_dir()
            };
            self.up_snapshots.lock().unwrap().push(UpSnapshot {
                events_is_file: root.join("events.json").is_file(),
                hub_data_is_dir: root.join("hub-data").is_dir(),
                anime_data_is_dir: env_dir_is_dir("ANIME_DATA"),
                proxy_is_file: root.join("proxy.json").is_file(),
                warp_conf_is_file: root.join("vpn/warp.conf").is_file(),
                nginx_upstream_vpn: nginx_text.contains("set $tr_upstream vpn:9091;")
                    && !nginx_text.contains("set $tr_upstream transmission:9091;"),
                settings_without_placeholders: !settings_text.is_empty()
                    && !settings_text.contains("__LAN_WHITELIST__")
                    && !settings_text.contains("__VPN_PROXY__"),
                settings_has_whitelist: !whitelist.is_empty()
                    && settings_text.contains(&whitelist),
                media_dir_is_dir: env_dir_is_dir("MEDIA_DIR"),
                download_dir_is_dir: env_dir_is_dir("DOWNLOAD_DIR"),
                download_complete_is_dir: env_dir_child_is_dir("DOWNLOAD_DIR", "complete"),
                download_incomplete_is_dir: env_dir_child_is_dir("DOWNLOAD_DIR", "incomplete"),
            });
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
    setup_source_with(parent, MANIFEST_YAML, &[], None, None)
}

/// Build the source tree from an explicit manifest and seed the extra
/// files it names (nginx bases). Same fixtures as the canonical manifest.
fn setup_source_with(
    parent: &Path,
    manifest: &str,
    extra_files: &[(&str, &str)],
    product: Option<&str>,
    claim: Option<&str>,
) -> (PathBuf, PathBuf, SeamPlan, u16, u16) {
    let source = parent.join("source");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("provision.yaml"), manifest).unwrap();
    for (rel, content) in extra_files {
        let path = source.join(rel);
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::fs::write(path, content).unwrap();
    }
    // Real workspaces carry the executor scripts tree cloned from the repo.
    std::fs::create_dir_all(source.join("executor/scripts")).unwrap();
    // Media-stack inputs the pre-up artifacts render from (copied into
    // the run workspace by prepare, like the real clone would carry).
    std::fs::create_dir_all(source.join("transmission")).unwrap();
    std::fs::write(
        source.join("transmission/settings.template.json"),
        "{\"rpc-whitelist\": \"__LAN_WHITELIST__\", \"proxy_url\": \"__VPN_PROXY__\"}\n",
    )
    .unwrap();
    std::fs::create_dir_all(source.join("nginx")).unwrap();
    std::fs::write(
        source.join("nginx/nginx.conf"),
        "set $tr_upstream transmission:9091;\n",
    )
    .unwrap();
    let media_dir = parent.join("media");
    std::fs::create_dir_all(&media_dir).unwrap();

    // Manifest + inputs -> seam plan (project, preferences, media, product).
    let mut inputs = BTreeMap::new();
    inputs.insert(
        "MEDIA_DIR".to_string(),
        media_dir.to_string_lossy().into_owned(),
    );
    inputs.insert("LAN_DOMAIN".to_string(), String::new());
    if let Some(product) = product {
        inputs.insert("product".to_string(), product.to_string());
    }
    if let Some(claim) = claim {
        inputs.insert("plex_claim".to_string(), claim.to_string());
    }
    let spec = ProvisionSpec::parse(manifest).unwrap();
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
    // Fixture opts into gluetun explicit (engine default is now none).
    env.insert("VPN".to_string(), "gluetun".to_string());
    env.insert("GITHUB_TOKEN".to_string(), SECRET.to_string());
    // Existing executor-bootstrap dir inside the run root (pre-checked
    // before up, never created by the engine).
    let bootstrap_dir = workspace.host_root.join("executor-bootstrap");
    std::fs::create_dir_all(&bootstrap_dir).unwrap();
    std::fs::create_dir_all(workspace.host_root.join("executor/scripts")).unwrap();
    env.insert(
        "HUB_EXECUTOR_BOOTSTRAP_DIR".to_string(),
        bootstrap_dir.to_string_lossy().into_owned(),
    );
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
        profile: plan.profile.clone(),
        env,
        published_ports: BTreeSet::new(),
        media_net_subnet: Some(CidrV4::parse("172.19.0.0/16").unwrap()),
        stack_inspector: inspector,
        argv_runner: Some(Arc::new(SimArgvRunner::succeeding())),
        teardown,
        sibling_runner: None,
        service_health: Some(Arc::new(SimServiceHealthProbe { healthy: true })),
        telemetry: nervature::provision_engine::new_shared_telemetry(),
        progress: nervature::provision_engine::new_shared_progress(),
        before_rename: None,
    }
}

struct SimServiceHealthProbe {
    healthy: bool,
}

impl ServiceHealthProbe for SimServiceHealthProbe {
    fn healthy(&self, _container: &str) -> bool {
        self.healthy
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
    let up_snapshots = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn ComposeTransport> = Arc::new(SimTransport {
        requests: Arc::clone(&requests),
        fail_on_up: false,
        marker_path: Some(root.join(".provision-synced.json")),
        marker_seen_at_call: Arc::clone(&marker_seen),
        up_snapshots: Arc::clone(&up_snapshots),
    });
    let inspector_calls = Arc::new(Mutex::new(Vec::new()));
    let inspector: Arc<dyn StackInspector> = Arc::new(SimInspector {
        calls: Arc::clone(&inspector_calls),
    });
    let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(64);

    // ANTES: fresh workspace — no env, no summary, no sync marker, no calls,
    // and none of the pre-up artifacts the setup shell used to generate.
    assert!(!root.join(".env").exists());
    assert!(!root.join(".provision-failure.json").exists());
    assert!(!root.join(".provision-synced.json").exists());
    assert!(!root.join("events.json").exists());
    assert!(!root.join("hub-data").exists());
    assert!(!root.join("vpn/warp.conf").exists());
    assert!(requests.lock().unwrap().is_empty());
    assert!(root.join("provision.yaml").exists(), "source was copied in");
    // The engine must create the resolved MEDIA_DIR itself before up:
    // remove the fixture dir so the snapshot at up time proves creation.
    std::fs::remove_dir(&media_dir).unwrap();

    // PROVISION
    let runner_calls = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = sim_ctx(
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
    ctx.argv_runner = Some(Arc::new(SimArgvRunner {
        calls: Arc::clone(&runner_calls),
        fail_render: false,
        fail_headless: false,
    }));
    // Custom relative ANIME_DATA: resolved against the run root and
    // created before up (asserted via the snapshot + the env value).
    ctx.env
        .insert("ANIME_DATA".to_string(), "custom-anime-data".to_string());
    let outcome = execute_builtin(BuiltinAction::ProvisionStack, &ctx).unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(outcome.summary_path, None);
    assert!(!outcome.output.contains(SECRET));

    // DURANTE o `up`: the transport snapshot taken at the up call proves
    // the pre-up artifacts already existed with the right kinds then.
    assert_eq!(
        *up_snapshots.lock().unwrap(),
        [
            UpSnapshot::all_ready(),
            UpSnapshot::all_ready(),
            UpSnapshot::all_ready()
        ],
        "artifacts must exist at the tunnel pre-up, the initial up and the nginx recreate"
    );
    {
        let calls = runner_calls.lock().unwrap();
        let render = calls
            .iter()
            .find(|(_, args, _)| args.iter().any(|arg| arg.contains("events-render.py")))
            .expect("events render must run through the argv runner");
        assert_eq!(render.0, "python3");
        assert_eq!(render.2, root, "render runs with cwd at the run root");
        for expected in ["--stack", "headless", "--anime"] {
            assert!(
                render.1.iter().any(|arg| arg == expected),
                "render argv must carry {expected}: {:?}",
                render.1
            );
        }
        assert!(
            calls
                .iter()
                .any(|(_, args, _)| args.iter().any(|arg| arg.contains("warp-register.py"))),
            "WARP registration must run through the argv runner when no conf exists"
        );
    }
    assert!(root.join("events.json").is_file());
    assert!(root.join("hub-data").is_dir());
    // ANIME_DATA is custom here: the resolved custom dir is created, the
    // run-root default is not.
    assert!(root.join("custom-anime-data").is_dir());
    assert!(!root.join("anime-data").exists());
    assert_eq!(
        std::fs::read_to_string(root.join("proxy.json")).unwrap(),
        "{}"
    );
    assert!(root.join("vpn/warp.conf").is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(root.join("hub-data"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o755, "bind-source dirs are created 0755");
        for child in ["complete", "incomplete"] {
            let dir = media_dir.join("downloads").join(child);
            assert!(dir.is_dir(), "transmission {} dir must exist", child);
            let mode = std::fs::metadata(&dir).unwrap().permissions().mode();
            assert_eq!(
                mode & 0o777,
                0o755,
                "transmission {} dir must be 0755",
                child
            );
        }
    }

    // DURANTE/DEPOIS do provision: progress, published image, structured env.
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
    assert_no_checkout(&root);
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
    assert_eq!(
        values["ANIME_IMAGE"], "ghcr.io/ravileal/anideck-api:latest",
        "the env carries the image the manifest declares, never a local build"
    );
    assert!(!values.contains_key("ANIME_DIR"));
    assert!(!values.contains_key("ANIME_REPO"));
    assert_eq!(values["ANIME_DATA"], "custom-anime-data");
    assert!(root.join("custom-anime-data").is_dir());
    assert_eq!(values["MEDIA_NET_SUBNET"], "172.19.0.0/16");
    assert!(
        values["WHITELIST"].starts_with("127.0.0.1,::1,172.19.*"),
        "allocated subnet prefix must replace the generic 172.*: {}",
        values["WHITELIST"]
    );
    assert!(
        !values["WHITELIST"].contains(",172.*"),
        "generic 172.* must not survive an allocated subnet: {}",
        values["WHITELIST"]
    );
    assert!(!values.contains_key("GITHUB_TOKEN"));
    // Transmission settings + generated nginx conf exist before up, fully
    // substituted (no placeholders, generated whitelist, vpn upstream).
    let settings =
        std::fs::read_to_string(root.join("transmission/config/settings.json")).unwrap();
    assert!(!settings.contains("__LAN_WHITELIST__"), "settings placeholders remain: {settings}");
    assert!(!settings.contains("__VPN_PROXY__"), "settings placeholders remain: {settings}");
    assert!(
        settings.contains(&values["WHITELIST"]),
        "settings must carry the derived whitelist: {settings}"
    );
    assert!(settings.contains("\"proxy_url\": \"\""), "gluetun netns empties the proxy: {settings}");
    let generated_nginx =
        std::fs::read_to_string(root.join("nginx/nginx.generated.conf")).unwrap();
    assert!(
        generated_nginx.contains("set $tr_upstream vpn:9091;"),
        "generated conf must point upstream at vpn: {generated_nginx}"
    );
    assert!(
        !generated_nginx.contains("set $tr_upstream transmission:9091;"),
        "generated conf must not keep the transmission upstream: {generated_nginx}"
    );
    {
        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 4);
        assert_eq!(
            recorded[0].files.last().unwrap(),
            &PathBuf::from("docker-compose.nginx-conf.yml"),
            "nginx-conf overlay is last in the profile fileset"
        );
        for request in recorded.iter() {
            assert_eq!(
                request.env.get("MEDIA_NET_SUBNET").map(String::as_str),
                Some("172.19.0.0/16"),
                "compose requests must carry the allocated subnet"
            );
        }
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
    // At the instant of every compose call so far — provision config,
    // tunnel pre-up, up, the nginx recreate, and critically the sync
    // `config` validation (index 4) — the marker did not exist yet.
    assert_eq!(
        *marker_seen.lock().unwrap(),
        [false, false, false, false, false],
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
            5,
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
    let up_snapshots = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn ComposeTransport> = Arc::new(SimTransport {
        requests: Arc::clone(&requests),
        fail_on_up: true,
        marker_path: Some(root.join(".provision-synced.json")),
        marker_seen_at_call: Arc::clone(&marker_seen),
        up_snapshots: Arc::clone(&up_snapshots),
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

    // DURANTE/DEPOIS da falha: env existia, up falhou, summary persistiu
    // com seção/ação/projeto/portas e cauda redigida — e nenhum checkout
    // de app nasceu no caminho.
    assert!(root.join(".env").exists(), "env was written before up ran");
    assert_no_checkout(&root);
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

    // Exactly one teardown down, after the failed tunnel pre-up; nothing else ran.
    let recorded = requests.lock().unwrap();
    assert_eq!(
        arg_sets(&recorded),
        [
            vec!["config".to_string(), "--quiet".to_string()],
            vec![
                "up".to_string(),
                "-d".to_string(),
                "vpn".to_string(),
            ],
            vec!["down".to_string(), "--remove-orphans".to_string()],
        ]
    );
    assert_no_secret_in_requests(&recorded);
    assert!(
        marker_seen.lock().unwrap().iter().all(|seen| !seen),
        "sync marker must never exist on the failure path"
    );
    // Even on the up-failure path the artifacts existed at up time.
    assert_eq!(*up_snapshots.lock().unwrap(), [UpSnapshot::all_ready()]);
    assert_no_secret_in_run_files(&root);
}

#[test]
fn simulated_render_failure_never_reaches_up() {
    let parent = tempfile::tempdir().unwrap();
    let base = parent.path().join("base");
    let (source, media_dir, plan, http_port, alt_port) = setup_source(parent.path());

    let workspace = RunWorkspace::prepare(&source, &base, RUN_ID, &plan.project_name).unwrap();
    let root = workspace.host_root.clone();

    let requests = Arc::new(Mutex::new(Vec::new()));
    let up_snapshots = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn ComposeTransport> = Arc::new(SimTransport {
        requests: Arc::clone(&requests),
        fail_on_up: false,
        marker_path: None,
        marker_seen_at_call: Arc::new(Mutex::new(Vec::new())),
        up_snapshots: Arc::clone(&up_snapshots),
    });
    let mut ctx = sim_ctx(
        workspace,
        Arc::clone(&transport),
        None,
        &plan,
        &media_dir,
        http_port,
        alt_port,
        None,
        None,
    );
    ctx.argv_runner = Some(Arc::new(SimArgvRunner {
        calls: Arc::new(Mutex::new(Vec::new())),
        fail_render: true,
        fail_headless: false,
    }));

    // ANTES: no rendered events yet.
    assert!(!root.join("events.json").exists());

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("rendering events.json"),
        "failure must name the render step: {err}"
    );
    assert!(
        err.contains("events-render.py"),
        "failure must name the render script: {err}"
    );

    // DEPOIS: no compose call at all (no config, no up), no snapshot, and
    // the named failure summary was persisted.
    assert!(
        requests.lock().unwrap().is_empty(),
        "render failure must abort before any compose call"
    );
    assert!(up_snapshots.lock().unwrap().is_empty());
    assert!(!root.join("events.json").is_file());
    let text = std::fs::read_to_string(root.join(".provision-failure.json"))
        .expect("failure summary must be persisted");
    assert!(
        text.contains("rendering events.json"),
        "summary must name the render failure: {text}"
    );
    let summary: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(summary["action"], "provision_stack");
    assert_eq!(summary["section"], "act");
}

const CUSTOM_CONF_CONTENT: &str = "CUSTOM-VPN-CONF-CONTENT-SECRET\n";

/// Run one provision against a fresh workspace with the given transport
/// and a ctx tweaked by `customize`; returns (root, media_dir, plan,
/// outcome-result string). Shared scaffolding for the VPN_CONF scenarios.
fn provision_scenario(
    parent: &Path,
    transport: Arc<dyn ComposeTransport>,
    customize: impl FnOnce(&mut BuiltinCtx, &Path),
) -> (
    PathBuf,
    PathBuf,
    SeamPlan,
    Result<nervature::provision_engine::ActionOutcome, String>,
) {
    let base = parent.join("base");
    let (source, media_dir, plan, http_port, alt_port) = setup_source(parent);
    let workspace = RunWorkspace::prepare(&source, &base, RUN_ID, &plan.project_name).unwrap();
    let root = workspace.host_root.clone();
    let mut ctx = sim_ctx(
        workspace, transport, None, &plan, &media_dir, http_port, alt_port, None, None,
    );
    customize(&mut ctx, &root);
    let result =
        execute_builtin(BuiltinAction::ProvisionStack, &ctx).map_err(|err| err.to_string());
    (root, media_dir, plan, result)
}

fn sim_transport_succeeding(
    requests: Arc<Mutex<Vec<ComposeRequest>>>,
) -> Arc<dyn ComposeTransport> {
    Arc::new(SimTransport {
        requests,
        fail_on_up: false,
        marker_path: None,
        marker_seen_at_call: Arc::new(Mutex::new(Vec::new())),
        up_snapshots: Arc::new(Mutex::new(Vec::new())),
    })
}

#[test]
fn simulated_custom_vpn_conf_is_copied_without_leaking_content() {
    let parent = tempfile::tempdir().unwrap();
    let custom_source = parent.path().join("proton.conf");
    std::fs::write(&custom_source, CUSTOM_CONF_CONTENT).unwrap();

    let requests = Arc::new(Mutex::new(Vec::new()));
    let transport = sim_transport_succeeding(Arc::clone(&requests));
    let runner_calls = Arc::new(Mutex::new(Vec::new()));

    let (root, _media_dir, _plan, result) =
        provision_scenario(parent.path(), transport, |ctx, _root| {
            ctx.env.insert(
                "VPN_CONF".to_string(),
                custom_source.to_string_lossy().into_owned(),
            );
            ctx.argv_runner = Some(Arc::new(SimArgvRunner {
                calls: Arc::clone(&runner_calls),
                fail_render: false,
                fail_headless: false,
            }));
        });
    let outcome = result.unwrap();
    assert_eq!(outcome.code, Some(0));

    // The copy landed at vpn/warp.conf with the source content; the
    // source file itself is untouched.
    assert_eq!(
        std::fs::read_to_string(root.join("vpn/warp.conf")).unwrap(),
        CUSTOM_CONF_CONTENT
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(root.join("vpn/warp.conf"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "copied VPN conf must be mode 0600");
    }
    assert_eq!(
        std::fs::read_to_string(&custom_source).unwrap(),
        CUSTOM_CONF_CONTENT
    );
    // No WARP registration ran: the custom conf path copies instead.
    assert!(
        !runner_calls
            .lock()
            .unwrap()
            .iter()
            .any(|(_, args, _)| args.iter().any(|arg| arg.contains("warp-register.py"))),
        "custom VPN_CONF must copy, never register"
    );

    // The content leaked nowhere else: not in the outcome, not in any
    // compose request, not in .env, and vpn/warp.conf is the only run
    // file carrying it.
    assert!(!outcome.output.contains("CUSTOM-VPN-CONF-CONTENT-SECRET"));
    {
        let recorded = requests.lock().unwrap();
        assert!(!recorded.is_empty(), "provision must have reached compose");
        for req in recorded.iter() {
            assert!(
                !req.args.iter().any(|arg| arg.contains("CUSTOM-VPN-CONF")),
                "conf content leaked into compose argv"
            );
            assert!(
                !req.env
                    .values()
                    .any(|value| value.contains("CUSTOM-VPN-CONF")),
                "conf content leaked into compose env"
            );
        }
    }
    assert!(
        !std::fs::read_to_string(root.join(".env"))
            .unwrap()
            .contains("CUSTOM-VPN-CONF"),
        "conf content leaked into the generated .env"
    );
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
    walk(&root, &mut files);
    let carriers: Vec<&PathBuf> = files
        .iter()
        .filter(|file| {
            std::fs::read_to_string(file)
                .unwrap_or_default()
                .contains("CUSTOM-VPN-CONF-CONTENT-SECRET")
        })
        .collect();
    assert_eq!(
        carriers.len(),
        1,
        "exactly one run file may carry the custom conf content: {carriers:?}"
    );
    assert!(
        *carriers[0] == root.join("vpn/warp.conf"),
        "vpn/warp.conf must be the only run file carrying the custom conf content"
    );
}

#[test]
fn simulated_divergent_custom_vpn_conf_fails_without_overwriting() {
    let parent = tempfile::tempdir().unwrap();
    let custom_source = parent.path().join("other.conf");
    std::fs::write(&custom_source, "OTHER-CONF\n").unwrap();

    let requests = Arc::new(Mutex::new(Vec::new()));
    let transport = sim_transport_succeeding(Arc::clone(&requests));

    // Divergent: the custom source differs from the existing warp.conf —
    // provision must abort by name, preserve the file, and never reach
    // compose (mirrors setup.sh's "outro arquivo" refusal).
    let (root, _media_dir, _plan, result) =
        provision_scenario(parent.path(), transport, |ctx, root| {
            std::fs::create_dir_all(root.join("vpn")).unwrap();
            std::fs::write(root.join("vpn/warp.conf"), "ORIGINAL-WARP-CONF\n").unwrap();
            ctx.env.insert(
                "VPN_CONF".to_string(),
                custom_source.to_string_lossy().into_owned(),
            );
        });
    let err = result.unwrap_err();
    assert!(
        err.contains("diverge"),
        "failure must name the divergence: {err}"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("vpn/warp.conf")).unwrap(),
        "ORIGINAL-WARP-CONF\n",
        "a divergent existing .conf must never be overwritten"
    );
    assert!(
        requests.lock().unwrap().is_empty(),
        "divergent VPN_CONF must abort before any compose call"
    );
    assert!(root.join(".provision-failure.json").exists());

    // Identical content proceeds: seed warp.conf with the custom content
    // itself and the same scenario succeeds, file untouched.
    let requests2 = Arc::new(Mutex::new(Vec::new()));
    let transport2 = sim_transport_succeeding(Arc::clone(&requests2));
    let (root2, _media_dir2, _plan2, result2) =
        provision_scenario(parent.path(), transport2, |ctx, root| {
            std::fs::create_dir_all(root.join("vpn")).unwrap();
            std::fs::write(root.join("vpn/warp.conf"), "OTHER-CONF\n").unwrap();
            ctx.env.insert(
                "VPN_CONF".to_string(),
                custom_source.to_string_lossy().into_owned(),
            );
        });
    let outcome = result2.unwrap();
    assert_eq!(outcome.code, Some(0));
    assert_eq!(root2, root, "same run reuses the same workspace root");
    assert_eq!(
        std::fs::read_to_string(root2.join("vpn/warp.conf")).unwrap(),
        "OTHER-CONF\n"
    );
}

#[test]
fn simulated_missing_custom_vpn_conf_fails_before_up() {
    let parent = tempfile::tempdir().unwrap();
    let missing = parent.path().join("does-not-exist.conf");

    let requests = Arc::new(Mutex::new(Vec::new()));
    let transport = sim_transport_succeeding(Arc::clone(&requests));

    let (root, _media_dir, _plan, result) =
        provision_scenario(parent.path(), transport, |ctx, _root| {
            ctx.env.insert(
                "VPN_CONF".to_string(),
                missing.to_string_lossy().into_owned(),
            );
        });
    let err = result.unwrap_err();
    assert!(
        err.contains("VPN_CONF") && err.contains("does not exist"),
        "failure must name the missing custom conf: {err}"
    );
    assert!(
        requests.lock().unwrap().is_empty(),
        "missing custom conf must abort before any compose call"
    );
    assert!(!root.join("vpn/warp.conf").exists());
    assert!(root.join(".provision-failure.json").exists());
}

#[test]
fn simulated_missing_bootstrap_dir_aborts_before_compose() {
    let parent = tempfile::tempdir().unwrap();
    let missing_bootstrap = parent.path().join("no-such-bootstrap-dir");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let transport = sim_transport_succeeding(Arc::clone(&requests));

    let (root, _media_dir, _plan, result) =
        provision_scenario(parent.path(), transport, |ctx, _root| {
            ctx.env.insert(
                "HUB_EXECUTOR_BOOTSTRAP_DIR".to_string(),
                missing_bootstrap.to_string_lossy().into_owned(),
            );
        });
    let err = result.unwrap_err();
    assert!(
        err.contains("executor bootstrap") && err.contains("does not exist"),
        "failure must name the missing bootstrap dir: {err}"
    );
    assert!(
        requests.lock().unwrap().is_empty(),
        "missing bootstrap dir must abort before any compose call or allocation use"
    );
    assert!(!root.join(".env").exists(), "env is written only after artifacts pass");
    assert!(root.join(".provision-failure.json").exists());
}

#[test]
fn simulated_headless_render_failure_aborts_before_up_with_summary() {
    let parent = tempfile::tempdir().unwrap();
    let base = parent.path().join("base");
    let (source, media_dir, plan, http_port, alt_port) = setup_source(parent.path());
    let workspace =
        RunWorkspace::prepare(&source, &base, RUN_ID, &plan.project_name).unwrap();
    let root = workspace.host_root.clone();

    let requests = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn ComposeTransport> = Arc::new(SimTransport {
        requests: Arc::clone(&requests),
        fail_on_up: false,
        marker_path: Some(root.join(".provision-synced.json")),
        marker_seen_at_call: Arc::new(Mutex::new(Vec::new())),
        up_snapshots: Arc::new(Mutex::new(Vec::new())),
    });
    let mut ctx = sim_ctx(
        workspace,
        Arc::clone(&transport),
        None,
        &plan,
        &media_dir,
        http_port,
        alt_port,
        None,
        None,
    );
    ctx.argv_runner = Some(Arc::new(SimArgvRunner {
        calls: Arc::new(Mutex::new(Vec::new())),
        fail_render: false,
        fail_headless: true,
    }));

    let err = execute_builtin(BuiltinAction::ProvisionStack, &ctx)
        .unwrap_err()
        .to_string();
    assert!(err.contains("headless"), "failure must name the headless render: {err}");
    assert!(err.contains("headless boom"), "failure must carry the render error: {err}");
    // Pre-up failure: zero compose calls, no generated nginx conf, no .env
    // (artifacts run before the structured env is written), summary saved.
    assert!(
        requests.lock().unwrap().is_empty(),
        "render failure must abort before config/up"
    );
    assert!(!root.join("nginx/nginx.generated.conf").exists());
    assert!(!root.join(".env").exists());
    let text = std::fs::read_to_string(root.join(".provision-failure.json"))
        .expect("headless failure must persist a summary");
    assert!(text.contains("headless"), "summary must name the step: {text}");
    assert!(text.contains("provision_stack"), "summary action: {text}");
}

// ---------------------------------------------------------------------------
// Per-profile simulation (plex / jellyfin run from manifest data only)
// ---------------------------------------------------------------------------

/// Same canonical shape, with the per-profile execution triple declared
/// for plex and jellyfin; AniDeck keeps its fields absent to exercise the
/// engine's historical fallback.
const PROFILE_MANIFEST_YAML: &str = r#"schema: provision/v1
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
    image: ghcr.io/ravileal/anideck-api:latest
  plex:
    media_server: plex
    anime: false
    requires_secret: plex_claim
    # setup.sh flavor plex: COMPOSE_F="-f docker-compose.yml" mais o
    # overlay do hub (HUB=1); nenhum overlay de media server.
    compose_files:
      - docker-compose.yml
      - docker-compose.hub.yml
    stack_flavor: plex
    nginx_base: nginx/nginx.plex.conf
  jellyfin:
    media_server: jellyfin
    anime: false
    # setup.sh flavor jellyfin: o base REPLACE o default
    # (COMPOSE_F="-f docker-compose.jellyfin.yml"), nunca soma com ele;
    # docker-compose.hub.yml entra como no plex.
    compose_files:
      - docker-compose.jellyfin.yml
      - docker-compose.hub.yml
    stack_flavor: jellyfin
    nginx_base: nginx/nginx.conf.jellyfin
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

const PLEX_CLAIM: &str = "claim-plex-profile-secret";

struct ProfileRun {
    root: PathBuf,
    plan: SeamPlan,
    requests: Vec<ComposeRequest>,
    argv: Vec<(String, Vec<String>, PathBuf)>,
    status: Result<nervature::provision_engine::ActionOutcome, String>,
}

/// One provision of a non-anideck profile from the manifest alone: seam
/// plan resolution (product + declared profile), workspace prepare, fake
/// compose, fake argv runner. No Docker, no network, no real clone.
fn run_profile(parent: &Path, profile: &str) -> ProfileRun {
    let extra_files: Vec<(&str, &str)> = match profile {
        "plex" => vec![("nginx/nginx.plex.conf", "plex-base-conf\n")],
        "jellyfin" => vec![("nginx/nginx.conf.jellyfin", "jellyfin-base-conf\n")],
        other => panic!("unexpected profile {other}"),
    };
    let claim = (profile == "plex").then_some(PLEX_CLAIM);
    let (source, media_dir, plan, http_port, alt_port) = setup_source_with(
        parent,
        PROFILE_MANIFEST_YAML,
        &extra_files,
        Some(profile),
        claim,
    );
    let base = parent.join("base");
    let workspace = RunWorkspace::prepare(&source, &base, RUN_ID, &plan.project_name).unwrap();
    let root = workspace.host_root.clone();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn ComposeTransport> = Arc::new(SimTransport {
        requests: Arc::clone(&requests),
        fail_on_up: false,
        marker_path: None,
        marker_seen_at_call: Arc::new(Mutex::new(Vec::new())),
        up_snapshots: Arc::new(Mutex::new(Vec::new())),
    });
    let argv = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = sim_ctx(
        workspace, transport, None, &plan, &media_dir, http_port, alt_port, None, None,
    );
    ctx.argv_runner = Some(Arc::new(SimArgvRunner {
        calls: Arc::clone(&argv),
        fail_render: false,
        fail_headless: false,
    }));
    if let Some(claim) = claim {
        // The seam exposes declared inputs as EVENT_HUB_INPUT_* (stage_env);
        // the bare name is covered by the engine unit test.
        ctx.env
            .insert("EVENT_HUB_INPUT_PLEX_CLAIM".to_string(), claim.to_string());
    }
    let status =
        execute_builtin(BuiltinAction::ProvisionStack, &ctx).map_err(|err| err.to_string());
    let requests = requests.lock().unwrap().clone();
    let argv = argv.lock().unwrap().clone();
    ProfileRun {
        root,
        plan,
        requests,
        argv,
        status,
    }
}

fn assert_no_checkout(root: &Path) {
    assert!(
        !root.join("anideck").exists(),
        "the anideck checkout must not exist for a non-anime profile"
    );
    assert!(
        !root.join("anideck.cloning").exists(),
        "no clone staging may be left behind"
    );
}

fn events_render_args(argv: &[(String, Vec<String>, PathBuf)]) -> Vec<String> {
    argv
        .iter()
        .find(|(_, args, _)| args.iter().any(|arg| arg.contains("events-render.py")))
        .map(|(_, args, _)| args.clone())
        .expect("events render must run through the argv runner")
}

#[test]
fn simulated_plex_profile_runs_from_manifest_data_without_checkout() {
    let parent = tempfile::tempdir().unwrap();
    let ProfileRun {
        root,
        plan,
        requests,
        argv,
        status,
    } = run_profile(parent.path(), "plex");
    let outcome = status.expect("plex provision must succeed");
    assert_eq!(outcome.code, Some(0));
    assert_eq!(plan.product, nervature::provision_spec::Product::Plex);
    assert_no_checkout(&root);

    // Events: manifest flavor, no anime block, no headless nginx render.
    let render = events_render_args(&argv);
    let stack_index = render.iter().position(|arg| arg == "--stack").unwrap();
    assert_eq!(render[stack_index + 1], "plex");
    assert!(!render.iter().any(|arg| arg == "--anime"));
    assert!(!render.iter().any(|arg| arg == "--without"));
    assert!(
        !argv.iter().any(|(_, args, _)| args
            .iter()
            .any(|arg| arg.contains("headless-render-conf.py"))),
        "plex must not run the headless nginx render"
    );

    // Exact fileset at every compose call: declared base, vpn overlays
    // (the default VPN is gluetun), nginx-conf last.
    assert_eq!(requests.len(), 3);
    for request in &requests {
        assert_eq!(
            request.files,
            [
                PathBuf::from("docker-compose.yml"),
                PathBuf::from("docker-compose.hub.yml"),
                PathBuf::from("docker-compose.vpn-gluetun.yml"),
                PathBuf::from("docker-compose.vpn-netns.yml"),
                PathBuf::from("docker-compose.nginx-conf.yml"),
            ]
        );
    }

    // The claim lands in the run .env only.
    let values = read_run_env(&root.join(".env")).unwrap();
    assert_eq!(values["PLEX_TOKEN"], PLEX_CLAIM);
    assert!(!values.contains_key("ANIME"));
    assert!(!values.contains_key("ANIME_DATA"));
    for request in &requests {
        assert!(
            !request.env.contains_key("PLEX_TOKEN"),
            "the claim must not travel in the compose process env"
        );
        assert!(!request.env.values().any(|value| value.contains(PLEX_CLAIM)));
        assert!(!request.args.iter().any(|arg| arg.contains(PLEX_CLAIM)));
    }
    assert!(!outcome.output.contains(PLEX_CLAIM));
    // Scan every generated file: only the run .env may carry the claim.
    let mut carriers: Vec<PathBuf> = Vec::new();
    fn walk(dir: &Path, carriers: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                walk(&path, carriers);
            } else if entry.file_type().unwrap().is_file()
                && std::fs::read_to_string(&path)
                    .unwrap_or_default()
                    .contains(PLEX_CLAIM)
            {
                carriers.push(path);
            }
        }
    }
    walk(&root, &mut carriers);
    assert_eq!(carriers, [root.join(".env")]);

    // nginx conf: the manifest base, no headless derivative.
    assert_eq!(
        std::fs::read_to_string(root.join("nginx/nginx.generated.conf")).unwrap(),
        "plex-base-conf\n"
    );
    assert!(!root.join("nginx/nginx.headless.conf").exists());
    assert!(!root.join(".provision-failure.json").exists());
}

#[test]
fn simulated_jellyfin_profile_runs_from_manifest_data_without_checkout() {
    let parent = tempfile::tempdir().unwrap();
    let ProfileRun {
        root,
        plan,
        requests,
        argv,
        status,
    } = run_profile(parent.path(), "jellyfin");
    let outcome = status.expect("jellyfin provision must succeed");
    assert_eq!(outcome.code, Some(0));
    assert_eq!(plan.product, nervature::provision_spec::Product::Jellyfin);
    assert_no_checkout(&root);

    let render = events_render_args(&argv);
    let stack_index = render.iter().position(|arg| arg == "--stack").unwrap();
    assert_eq!(render[stack_index + 1], "jellyfin");
    assert!(!render.iter().any(|arg| arg == "--anime"));

    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests[0].files,
        [
            PathBuf::from("docker-compose.jellyfin.yml"),
            PathBuf::from("docker-compose.hub.yml"),
            PathBuf::from("docker-compose.vpn-gluetun.yml"),
            PathBuf::from("docker-compose.vpn-netns.yml"),
            PathBuf::from("docker-compose.nginx-conf.yml"),
        ],
        "the jellyfin base replaces the default compose file (setup.sh), it never sums with it"
    );
    assert!(
        !requests[0]
            .files
            .contains(&PathBuf::from("docker-compose.yml")),
        "adding the plex base would start plex and jellyfin together"
    );
    assert!(
        !requests[0]
            .files
            .contains(&PathBuf::from("docker-compose.headless.yml")),
        "jellyfin never carries the headless overlay"
    );

    let values = read_run_env(&root.join(".env")).unwrap();
    assert!(!values.contains_key("PLEX_TOKEN"));
    assert!(!values.contains_key("ANIME"));
    assert_eq!(
        std::fs::read_to_string(root.join("nginx/nginx.generated.conf")).unwrap(),
        "jellyfin-base-conf\n"
    );
    assert!(!root.join(".provision-failure.json").exists());
}
