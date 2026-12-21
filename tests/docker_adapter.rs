//! Task 3 contract: port allocation matrix and the sibling compose spec
//! built from a typed request. No Docker daemon is contacted: transport
//! behavior is pinned through a recording fake and the pure spec builder.
//! Written in the no-compile round — executed only after the operator
//! releases CPU (see `.superpowers/sdd/provision-engine-runtime/report.md`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use nervature::docker_adapter::{
    allocate_media_subnet, build_command_sibling_config, build_sibling_config,
    collect_host_ports, container_publishes_port, container_publishes_port_with_labels,
    host_port_free, CidrV4, CommandRequest, ComposeOutput, ComposeRequest, ComposeTransport,
    ContainerSnapshot, DockerComposeTransport, PortAllocator, ServiceHealthProbe, DOCKER_SOCKET,
};

/// A definitely-free ephemeral port (probe-verified before use).
fn free_port() -> u16 {
    for _ in 0..64 {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        if host_port_free(port) {
            return port;
        }
    }
    panic!("could not find a free port to test with");
}

#[test]
fn allocate_returns_preferred_when_free() {
    let preferred = free_port();
    let mut allocator = PortAllocator::new();
    assert_eq!(allocator.allocate(preferred).unwrap(), preferred);
    // Negative: the allocation is remembered as taken.
    assert!(allocator.taken.contains(&preferred));
}

#[test]
fn allocate_skips_taken_preferred_to_next_free() {
    let preferred = free_port();
    // Ensure the next port up is also free before demanding it.
    let preferred = if host_port_free(preferred + 1) {
        preferred
    } else {
        free_port()
    };
    let mut allocator = PortAllocator::with_taken(BTreeSet::from([preferred]));
    assert_eq!(allocator.allocate(preferred).unwrap(), preferred + 1);
}

#[test]
fn two_allocations_are_never_equal() {
    let preferred = free_port();
    let mut allocator = PortAllocator::new();
    let first = allocator.allocate(preferred).unwrap();
    let second = allocator.allocate(preferred).unwrap();
    assert_ne!(first, second);
    // http/alt pattern: distinct preferences stay distinct too.
    let third = allocator.allocate(preferred + 2).unwrap();
    assert_ne!(third, first);
    assert_ne!(third, second);
}

#[test]
fn allocate_errors_on_exhaustion_and_zero() {
    // Everything from 65534 up is taken/out of range: no next-free exists.
    let mut allocator = PortAllocator::with_taken(BTreeSet::from([65534u16]));
    let err = allocator.allocate(65534).unwrap_err().to_string();
    assert!(
        err.contains("65534"),
        "error must name the search start: {err}"
    );

    let mut allocator = PortAllocator::new();
    assert!(allocator.allocate(0).is_err());
}

#[test]
fn host_port_free_detects_bound_and_free_ports() {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let occupied = listener.local_addr().unwrap().port();
    // DURANTE: while bound, the probe reports not-free (negative).
    assert!(!host_port_free(occupied));
    drop(listener);
    // DEPOIS: once released, the same port probes free (positive).
    assert!(host_port_free(occupied));
}

/// Recording fake behind the trait seam.
struct RecordingTransport {
    requests: Arc<Mutex<Vec<ComposeRequest>>>,
    output: ComposeOutput,
}

impl ComposeTransport for RecordingTransport {
    fn run_compose(&self, req: &ComposeRequest) -> anyhow::Result<ComposeOutput> {
        self.requests.lock().unwrap().push(req.clone());
        Ok(self.output.clone())
    }
}

fn request(workspace_host: PathBuf) -> ComposeRequest {
    let mut env = BTreeMap::new();
    env.insert("EXAMPLE".to_string(), "1".to_string());
    ComposeRequest {
        workspace_host,
        project_name: "media-stack-7".to_string(),
        files: vec![PathBuf::from("docker-compose.yml")],
        args: vec!["config".to_string(), "--quiet".to_string()],
        env,
    }
}

#[test]
fn fake_transport_records_typed_request_without_shell() {
    let workspace = PathBuf::from("/tmp/base/runs/media-stack-7");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let transport = RecordingTransport {
        requests: Arc::clone(&requests),
        output: ComposeOutput {
            exit_code: 0,
            stdout: "ok".to_string(),
            stderr: String::new(),
        },
    };
    let output = transport.run_compose(&request(workspace.clone())).unwrap();
    assert_eq!(output.exit_code, 0);

    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    let req = &recorded[0];
    // The request carries only host paths and argv pieces — no shell.
    assert_eq!(req.workspace_host, workspace);
    assert!(req.workspace_host.is_absolute());
    assert!(!req.workspace_host.starts_with("/work"));
    assert!(!req.args.iter().any(|arg| arg == "sh" || arg == "-c"));
    assert_eq!(req.project_name, "media-stack-7");

    // The sibling spec built from the captured request identity-binds the
    // run root (source == target == host root) with the host root as
    // working directory — never a divergent `/work` target, so relative
    // compose binds resolve to host paths in the daemon.
    let config = build_sibling_config(req, Path::new(DOCKER_SOCKET)).expect("valid capture");
    let workspace_str = workspace.to_str().unwrap();
    assert_eq!(config.working_dir.as_deref(), Some(workspace_str));
    let mounts = config
        .host_config
        .expect("host config")
        .mounts
        .expect("mounts");
    assert!(mounts.iter().any(|mount| {
        mount.source.as_deref() == Some(workspace_str)
            && mount.target.as_deref() == Some(workspace_str)
    }));
    assert!(!mounts.iter().any(|mount| {
        mount.target.as_deref() == Some("/work")
            && mount.source.as_deref() != mount.target.as_deref()
    }));
}

#[test]
fn sibling_spec_binds_only_host_paths_and_runs_argv() {
    let workspace = PathBuf::from("/tmp/base/runs/media-stack-7");
    let config = build_sibling_config(&request(workspace.clone()), Path::new(DOCKER_SOCKET))
        .expect("valid request must build a sibling spec");

    assert_eq!(config.image.as_deref(), Some("docker:27-cli"));
    let workspace_str = workspace.to_str().unwrap();
    // Identity form: the sibling sees the run root at the same absolute
    // path as the host, and that is its working directory.
    assert_eq!(config.working_dir.as_deref(), Some(workspace_str));

    // cmd is pure argv: docker compose with project/files translated to
    // the same absolute paths, resolved against the host root.
    let cmd = config.cmd.clone().expect("cmd argv");
    assert_eq!(cmd[0], "docker");
    assert_eq!(cmd[1], "compose");
    let project_dir = cmd
        .iter()
        .position(|arg| arg == "--project-directory")
        .map(|pos| cmd[pos + 1].as_str());
    assert_eq!(project_dir, Some(workspace_str));
    assert!(cmd.iter().any(|arg| arg == "-p"));
    assert!(cmd.iter().any(|arg| arg == "media-stack-7"));
    assert!(cmd
        .iter()
        .any(|arg| arg == &format!("{workspace_str}/docker-compose.yml")));
    assert!(!cmd
        .iter()
        .any(|arg| arg == "/work" || arg.starts_with("/work/")));
    assert!(cmd.iter().any(|arg| arg == "config"));
    // Negative: no shell anywhere in argv.
    assert!(!cmd
        .iter()
        .any(|arg| arg == "sh" || arg == "-c" || arg.contains("&&")));

    // Mounts: workspace host path identity-bound (source == target ==
    // host root), socket -> socket. No mount source is a container path
    // and no bind targets `/work` with a divergent source.
    let host = config.host_config.expect("host config");
    let mounts = host.mounts.expect("mounts");
    assert_eq!(mounts.len(), 2);
    let sources: Vec<&str> = mounts
        .iter()
        .filter_map(|mount| mount.source.as_deref())
        .collect();
    assert!(sources.contains(&workspace_str));
    assert!(sources.contains(&DOCKER_SOCKET));
    for mount in &mounts {
        let source = mount.source.as_deref().unwrap_or("");
        assert!(
            !source.starts_with("/work"),
            "bind source must be a host path, never /work: {source}"
        );
        assert_eq!(mount.typ, Some(bollard::models::MountTypeEnum::BIND));
        assert!(
            !(mount.target.as_deref() == Some("/work")
                && mount.source.as_deref() != mount.target.as_deref()),
            "no bind may target /work with a divergent source"
        );
    }
    let workspace_mount = mounts
        .iter()
        .find(|mount| mount.source.as_deref() == Some(workspace_str))
        .expect("workspace bind mount");
    assert_eq!(workspace_mount.target.as_deref(), Some(workspace_str));
    let targets: Vec<&str> = mounts
        .iter()
        .filter_map(|mount| mount.target.as_deref())
        .collect();
    assert!(targets.contains(&workspace_str));
    assert!(!targets.contains(&"/work"));
    assert!(targets.contains(&DOCKER_SOCKET));

    // Env travels as container env strings, not argv.
    let env = config.env.clone().expect("env strings");
    assert!(env.iter().any(|entry| entry == "EXAMPLE=1"));
}

#[test]
fn sibling_builder_rejects_container_paths_before_docker() {
    // Workspace itself given as a container path: rejected by translation.
    let container_request = request(PathBuf::from("/work/run"));
    assert!(build_sibling_config(&container_request, Path::new(DOCKER_SOCKET)).is_err());
    let transport = DockerComposeTransport::with_default_socket();
    assert!(transport.run_compose(&container_request).is_err());

    // Compose file given as a container path: rejected too.
    let mut bad_file = request(PathBuf::from("/tmp/base/runs/media-stack-7"));
    bad_file.files = vec![PathBuf::from("/work/docker-compose.yml")];
    assert!(build_sibling_config(&bad_file, Path::new(DOCKER_SOCKET)).is_err());
    assert!(transport.run_compose(&bad_file).is_err());
}

#[test]
fn allocate_skips_docker_published_ports() {
    let preferred = free_port();
    let preferred = if host_port_free(preferred + 1) {
        preferred
    } else {
        free_port()
    };
    let mut allocator = PortAllocator::new();
    // The daemon says another stack already published our preference (and
    // the next one): allocation must skip both even though the local
    // probe in this namespace would call them free.
    let published = BTreeSet::from([preferred, preferred + 1]);
    assert_eq!(
        allocator
            .allocate_with_published(preferred, &published)
            .unwrap(),
        preferred + 2
    );
    assert!(allocator.taken.contains(&(preferred + 2)));
}

#[test]
fn subnet_allocator_carves_free_slash_16_skipping_occupied() {
    // Fake daemon view: neighboring /16s occupied plus a 192.168/20 from
    // the real run-32 failure outside the pool.
    let occupied = vec![
        CidrV4::parse("172.16.0.0/16").unwrap(),
        CidrV4::parse("172.17.0.0/16").unwrap(),
        CidrV4::parse("192.168.48.0/20").unwrap(),
    ];
    let allocated = allocate_media_subnet(&occupied).unwrap();
    assert_eq!(allocated.to_string(), "172.18.0.0/16");
    // Positive/negative: the pick is in the pool and overlaps nothing.
    assert!(occupied.iter().all(|net| !net.overlaps(&allocated)));

    // A single /24 inside 172.18 still makes the whole /16 unavailable:
    // the allocator must skip to the next free /16, never offer 172.18.x.
    let mut with_partial = occupied.clone();
    with_partial.push(CidrV4::parse("172.18.5.0/24").unwrap());
    assert_eq!(
        allocate_media_subnet(&with_partial).unwrap().to_string(),
        "172.19.0.0/16"
    );

    // Subnets outside 172.16.0.0/12 never block the pool.
    let outside = vec![CidrV4::parse("172.32.0.0/16").unwrap()];
    assert_eq!(
        allocate_media_subnet(&outside).unwrap().to_string(),
        "172.16.0.0/16"
    );

    // Exhausting 172.16.0.0/12 falls back to 10.0.0.0/8, never fails yet.
    let full_172: Vec<CidrV4> = (16..=31)
        .map(|second| CidrV4::parse(&format!("172.{second}.0.0/16")).unwrap())
        .collect();
    assert_eq!(
        allocate_media_subnet(&full_172).unwrap().to_string(),
        "10.0.0.0/16"
    );
    // Negative: one /16 short of 172 exhaustion still allocates inside 172.
    let fifteen = &full_172[1..];
    assert_eq!(
        allocate_media_subnet(fifteen).unwrap().to_string(),
        "172.16.0.0/16"
    );
    // Total exhaustion only when every /16 of both pools is occupied.
    let full: Vec<CidrV4> = full_172
        .into_iter()
        .chain(
            (0..=255u8).map(|second| CidrV4::parse(&format!("10.{second}.0.0/16")).unwrap()),
        )
        .collect();
    let err = allocate_media_subnet(&full).unwrap_err().to_string();
    assert!(
        err.contains("/16")
            && err.contains("172.16.0.0/12")
            && err.contains("10.0.0.0/8")
            && err.contains("exhausted"),
        "total exhaustion must name both pools: {err}"
    );
}

#[test]
fn subnet_allocator_falls_back_to_ten_pool_skipping_occupied_and_partial_overlap() {
    // Every 172.x candidate taken; 10.0/16 taken whole and a /24 inside
    // 10.1 makes that whole /16 unavailable too (partial overlap).
    let mut occupied: Vec<CidrV4> = (16..=31)
        .map(|second| CidrV4::parse(&format!("172.{second}.0.0/16")).unwrap())
        .collect();
    occupied.push(CidrV4::parse("10.0.0.0/16").unwrap());
    occupied.push(CidrV4::parse("10.1.7.0/24").unwrap());
    let allocated = allocate_media_subnet(&occupied).unwrap();
    assert_eq!(allocated.to_string(), "10.2.0.0/16");
    // Positive/negative: first free 10.* candidate, no overlap with any.
    assert!(occupied.iter().all(|net| !net.overlaps(&allocated)));
    // The previous 172 picks are not blocked by 10.* entries.
    let with_ten = vec![CidrV4::parse("10.2.0.0/16").unwrap()];
    assert_eq!(
        allocate_media_subnet(&with_ten).unwrap().to_string(),
        "172.16.0.0/16"
    );
}

#[test]
fn cidr_parse_normalizes_and_overlap_is_bidirectional() {
    let host_bits = CidrV4::parse("172.28.5.7/24").unwrap();
    assert_eq!(host_bits.to_string(), "172.28.5.0/24");
    let wide = CidrV4::parse("172.28.0.0/16").unwrap();
    assert!(host_bits.overlaps(&wide));
    assert!(wide.overlaps(&host_bits));
    let outside = CidrV4::parse("192.168.48.0/20").unwrap();
    assert!(!host_bits.overlaps(&outside));
    assert!(CidrV4::parse("172.28.5.0").is_err());
}

#[test]
fn collect_host_ports_parses_bindings() {
    let collected = collect_host_ports([
        Some("8080"),
        None,
        Some("not-a-port"),
        Some(" 32560 "),
        Some("8080"),
    ]);
    assert_eq!(collected, BTreeSet::from([8080, 32560]));
}

#[test]
fn container_publishes_port_matches_project_running_and_port() {
    let names = vec!["/media-stack-7-nginx-1".to_string()];
    // Positive: right project, running, published port matches.
    assert!(container_publishes_port(
        &names,
        "media-stack-7",
        true,
        &[8080],
        8080
    ));
    // Negative: wrong port, stopped container, other project, no names.
    assert!(!container_publishes_port(
        &names,
        "media-stack-7",
        true,
        &[8080],
        9090
    ));
    assert!(!container_publishes_port(
        &names,
        "media-stack-7",
        false,
        &[8080],
        8080
    ));
    assert!(!container_publishes_port(
        &names,
        "anime2",
        true,
        &[8080],
        8080
    ));
    assert!(!container_publishes_port(
        &[],
        "media-stack-7",
        true,
        &[8080],
        8080
    ));
}

#[test]
fn container_publishes_port_with_labels_matches_custom_name_prefix() {
    // Inspector matcher (operator-approved additive permission): a
    // container whose NAME_PREFIX-derived name diverges from
    // /<project>-… still matches when its compose project label is
    // the probed project, the port is published and it is running.
    // Today (name-only matcher) the env2seed case is false at any
    // timing — the run17/19 discriminator shape.
    let names = vec!["/env2seed-nginx".to_string()];
    let labels: HashMap<String, String> = HashMap::from([(
        "com.docker.compose.project".to_string(),
        "env2-e2e-temp".to_string(),
    )]);
    assert!(container_publishes_port_with_labels(
        &names,
        Some(&labels),
        "env2-e2e-temp",
        true,
        &[18280, 18281],
        18280
    ));
    // Negative: wrong project label (and name does not match either).
    let wrong: HashMap<String, String> = HashMap::from([(
        "com.docker.compose.project".to_string(),
        "other-project".to_string(),
    )]);
    assert!(!container_publishes_port_with_labels(
        &names,
        Some(&wrong),
        "env2-e2e-temp",
        true,
        &[18280, 18281],
        18280
    ));
    // Negative: divergent published port.
    assert!(!container_publishes_port_with_labels(
        &names,
        Some(&labels),
        "env2-e2e-temp",
        true,
        &[18281],
        18280
    ));
    // Negative: not running.
    assert!(!container_publishes_port_with_labels(
        &names,
        Some(&labels),
        "env2-e2e-temp",
        false,
        &[18280, 18281],
        18280
    ));
    // Legacy by-name path preserved when labels are absent.
    assert!(container_publishes_port_with_labels(
        &["/media-stack-7-nginx-1".to_string()],
        None,
        "media-stack-7",
        true,
        &[8080],
        8080
    ));
}

#[test]
fn compose_request_debug_redacts_env_values() {
    let mut req = request(PathBuf::from("/tmp/base/runs/media-stack-7"));
    req.env
        .insert("PLEX_CLAIM".to_string(), "claim-must-not-print".to_string());
    let debug = format!("{req:?}");
    assert!(
        !debug.contains("claim-must-not-print"),
        "Debug leaked env: {debug}"
    );
    assert!(
        debug.contains("PLEX_CLAIM"),
        "Debug should show keys only: {debug}"
    );
}

#[test]
fn command_sibling_spec_binds_workdir_and_runs_argv_verbatim() {
    let workdir = PathBuf::from("/tmp/stacks/anime2");
    let request = CommandRequest {
        workdir: workdir.clone(),
        argv: vec![
            "build".to_string(),
            "-t".to_string(),
            "hub-executor:local".to_string(),
            workdir.join("executor").to_string_lossy().into_owned(),
        ],
        env: BTreeMap::from([("PIPELINE_DOCKER".to_string(), "docker".to_string())]),
    };
    let config =
        build_command_sibling_config(&request, Path::new(DOCKER_SOCKET)).expect("valid command");

    assert_eq!(config.image.as_deref(), Some("docker:27-cli"));
    let workdir_str = workdir.to_str().unwrap();
    assert_eq!(config.working_dir.as_deref(), Some(workdir_str));
    // argv verbatim, never a shell string.
    assert_eq!(config.cmd, Some(request.argv.clone()));
    assert!(!request.argv.iter().any(|arg| arg == "sh" || arg == "-c"));
    assert_eq!(
        config.env,
        Some(vec!["PIPELINE_DOCKER=docker".to_string()])
    );
    let mounts = config
        .host_config
        .expect("host config")
        .mounts
        .expect("mounts");
    assert!(
        mounts.iter().any(|mount| {
            mount.source.as_deref() == Some(workdir_str)
                && mount.target.as_deref() == Some(workdir_str)
        }),
        "the workdir must be an identity bind"
    );
    assert!(
        mounts.iter().any(|mount| {
            mount.source.as_deref() == Some(DOCKER_SOCKET)
                && mount.target.as_deref() == Some(DOCKER_SOCKET)
        }),
        "the sibling needs the docker socket"
    );

    // Forbidden transitions: relative workdir and empty argv are refused
    // before any Docker contact.
    let relative = CommandRequest {
        workdir: PathBuf::from("relative/dir"),
        ..request.clone()
    };
    assert!(build_command_sibling_config(&relative, Path::new(DOCKER_SOCKET)).is_err());
    let empty = CommandRequest {
        argv: Vec::new(),
        ..request
    };
    assert!(build_command_sibling_config(&empty, Path::new(DOCKER_SOCKET)).is_err());
}

// --- TEL-1 snapshot mapping (RED first: spec/24 aceite 2, pins D4) ---

fn inspect_from_wire(wire: serde_json::Value) -> bollard::models::ContainerInspectResponse {
    serde_json::from_value(wire).expect("fixture must parse as ContainerInspectResponse")
}

#[test]
fn snapshot_mapping_extracts_started_ips_labels_and_counts() {
    let info = inspect_from_wire(serde_json::json!({
        "Id": "abc123",
        "Name": "/media-stack-42-nginx-1",
        "RestartCount": 2,
        "State": {
            "Running": true,
            "StartedAt": "2026-12-16T03:00:00.123456789Z",
            "Health": { "Status": "healthy" }
        },
        "Config": { "Labels": {
            "com.docker.compose.service": "nginx",
            "com.docker.compose.project": "media-stack-42"
        }},
        "NetworkSettings": { "Networks": {
            "media-stack-42_media-network": {
                "IPAddress": "10.99.0.5",
                "GlobalIPv6Address": "fd00::5",
                "Gateway": "10.99.0.1",
                "IPv6Gateway": "fd00::1"
            },
            "bridge": { "IPAddress": "172.18.0.5", "GlobalIPv6Address": "" }
        }}
    }));
    let snap = ContainerSnapshot::from_inspect(&info);
    assert_eq!(snap.name, "media-stack-42-nginx-1");
    assert_eq!(snap.container_id.as_deref(), Some("abc123"));
    assert_eq!(snap.service.as_deref(), Some("nginx"));
    assert_eq!(snap.project.as_deref(), Some("media-stack-42"));
    assert_eq!(
        snap.started_at.as_deref(),
        Some("2026-12-16T03:00:00.123456789Z")
    );
    assert_eq!(snap.restart_count, Some(2));
    assert_eq!(snap.running, Some(true));
    assert_eq!(snap.health_status.as_deref(), Some("healthy"));
    // Positive: both networks the daemon reported, nothing invented.
    assert_eq!(snap.networks.len(), 2);
    let media = &snap.networks["media-stack-42_media-network"];
    assert_eq!(media.ip_address.as_deref(), Some("10.99.0.5"));
    assert_eq!(media.ipv6_address.as_deref(), Some("fd00::5"));
    assert_eq!(media.gateway.as_deref(), Some("10.99.0.1"));
    assert_eq!(media.ipv6_gateway.as_deref(), Some("fd00::1"));
    // Negative: the daemon's empty IPv6 string is absence, not a value.
    let bridge = &snap.networks["bridge"];
    assert_eq!(bridge.ip_address.as_deref(), Some("172.18.0.5"));
    assert_eq!(bridge.ipv6_address, None);
    assert!(!snap.networks.contains_key("host"));
}

#[test]
fn snapshot_mapping_normalizes_zero_time_and_empty_ips() {
    // D4: a never-started container reports Docker's zero time and empty
    // IP strings; both must become absence, never a phantom timeline.
    let info = inspect_from_wire(serde_json::json!({
        "Id": "never-started",
        "Name": "/media-stack-42-transmission-1",
        "State": {
            "Running": false,
            "StartedAt": "0001-01-01T00:00:00Z"
        },
        "NetworkSettings": { "Networks": {
            "media-stack-42_media-network": { "IPAddress": "", "GlobalIPv6Address": "" }
        }}
    }));
    let snap = ContainerSnapshot::from_inspect(&info);
    assert_eq!(snap.started_at, None);
    assert_eq!(snap.running, Some(false));
    assert_eq!(snap.restart_count, None);
    let net = &snap.networks["media-stack-42_media-network"];
    assert_eq!(net.ip_address, None);
    assert_eq!(net.ipv6_address, None);
    assert_eq!(net.gateway, None);
    // Negative: no phantom zero-time or empty-string value leaks through.
    assert_ne!(snap.started_at.as_deref(), Some("0001-01-01T00:00:00Z"));
}

struct MinimalProbe;

impl ServiceHealthProbe for MinimalProbe {
    fn healthy(&self, _container: &str) -> bool {
        true
    }
}

#[test]
fn probe_trait_defaults_absent_snapshot_for_legacy_impls() {
    // Legacy fakes implement only healthy(): the TEL-1 defaults must
    // report absence instead of breaking the impl or inventing data.
    let probe = MinimalProbe;
    assert_eq!(probe.snapshot("anything"), None);
    assert!(probe.project_snapshots("media-stack-42").is_empty());
    assert!(probe.healthy("anything"));
}
