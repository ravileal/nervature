//! Docker adapter for the provision engine (Task 3): host port allocation
//! and compose lifecycle through a typed sibling container.
//!
//! The sibling is a `docker:27-cli` container created via `bollard`; it
//! receives only argv (never a shell string), the run workspace bind
//! translated from a host path (`translate_for_bind`, Task 2), the Docker
//! socket, and the host root itself as working directory. The workspace
//! bind is an identity bind — source and target are the same absolute
//! host path — so the `docker compose` CLI inside the sibling resolves
//! relative compose binds against `--project-directory <host_root>` and
//! the daemon, which interprets those sources on the host, receives real
//! host paths (`<host_root>/...`) instead of container-only ones. Compose
//! files are passed at those same absolute paths, while every bind
//! source is a host path — a container path such as `/work/...` as a
//! bind source is rejected before any Docker contact.
//!
//! [`ComposeTransport`] is the sync seam the engine consumes; the real
//! transport runs the async bollard lifecycle on a dedicated thread with
//! its own runtime, so callers never need a runtime context to block on.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::net::{Ipv4Addr, TcpListener};
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Result};
use bollard::errors::Error as DockerError;
use bollard::models::{ContainerCreateBody, HostConfig, Mount, MountTypeEnum};
use bollard::query_parameters::{
    CreateContainerOptions, ListContainersOptionsBuilder, LogsOptionsBuilder,
    RemoveContainerOptionsBuilder, StartContainerOptions, WaitContainerOptions,
};
use bollard::Docker;
use futures_util::StreamExt;

use crate::run_workspace::{translate_for_bind, RunWorkspace, CONTAINER_ROOT};

/// Sibling image carrying the docker CLI + compose plugin.
pub const SIBLING_IMAGE: &str = "docker:27-cli";

/// Docker daemon socket inside the sibling container.
pub const DOCKER_SOCKET: &str = "/var/run/docker.sock";

/// Allocates distinct host ports. `taken` starts empty (or from a caller
/// supplied set) and every allocation is inserted, so http/alt can never
/// collide with each other.
#[derive(Debug, Clone, Default)]
pub struct PortAllocator {
    pub taken: BTreeSet<u16>,
}

impl PortAllocator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_taken(taken: BTreeSet<u16>) -> Self {
        Self { taken }
    }

    /// Return `preferred` when it is free on the host and not already
    /// taken, else the next higher free port below 65535. Errors when no
    /// port remains (exhaustion is a named failure, never a wrap-around).
    pub fn allocate(&mut self, preferred: u16) -> Result<u16> {
        self.allocate_with_published(preferred, &BTreeSet::new())
    }

    /// Like [`Self::allocate`], but also skips every port in `published`
    /// (host ports already published by other stacks, as reported by the
    /// Docker daemon). The hub may run in a container whose own network
    /// namespace cannot see those bindings, so the daemon is the second
    /// source of truth next to the local bind probe.
    pub fn allocate_with_published(
        &mut self,
        preferred: u16,
        published: &BTreeSet<u16>,
    ) -> Result<u16> {
        if preferred == 0 {
            bail!("port preference must be positive");
        }
        let mut candidate = preferred;
        while candidate < 65535 {
            if !self.taken.contains(&candidate)
                && !published.contains(&candidate)
                && host_port_free(candidate)
            {
                self.taken.insert(candidate);
                return Ok(candidate);
            }
            candidate += 1;
        }
        bail!("no free port at or above {preferred} below 65535 (exhausted)")
    }
}

/// Extract numeric host ports from Docker binding records (`None` and
/// unparseable entries are skipped).
pub fn collect_host_ports<'a>(
    host_ports: impl IntoIterator<Item = Option<&'a str>>,
) -> BTreeSet<u16> {
    host_ports
        .into_iter()
        .filter_map(|raw| raw.and_then(|raw| raw.trim().parse::<u16>().ok()))
        .collect()
}

/// Pure matcher for stack inspection: a container belongs to the project
/// when one of its names is `/<project>-…` (compose naming), is running,
/// and publishes the given host port.
pub fn container_publishes_port(
    names: &[String],
    project: &str,
    running: bool,
    host_ports: &[u16],
    port: u16,
) -> bool {
    container_publishes_port_with_labels(names, None, project, running, host_ports, port)
}

/// Matcher with compose labels: strictly additive over the name-only
/// criterion above — a container also matches when its
/// `com.docker.compose.project` label equals the probed project (the
/// canonical identity compose stamps at create, independent of any
/// custom `container_name`/`NAME_PREFIX` naming). Running state and
/// the published port are always required; no match the name-only
/// criterion accepts today can be lost.
pub fn container_publishes_port_with_labels(
    names: &[String],
    labels: Option<&HashMap<String, String>>,
    project: &str,
    running: bool,
    host_ports: &[u16],
    port: u16,
) -> bool {
    if !running {
        return false;
    }
    let prefix = format!("/{project}-");
    let by_name = names
        .iter()
        .any(|name| name == &format!("/{project}") || name.starts_with(&prefix));
    let by_label = labels
        .and_then(|labels| labels.get("com.docker.compose.project"))
        .is_some_and(|label_project| label_project == project);
    (by_name || by_label) && host_ports.contains(&port)
}

/// Source of host ports already published by any stack on this Docker
/// host. Injectable so allocation tests never need a daemon.
pub trait PublishedPortSource: Send + Sync {
    fn published_ports(&self) -> Result<BTreeSet<u16>>;
}

/// Real source: lists every container through bollard and collects the
/// host ports of its published bindings.
#[derive(Debug, Clone)]
pub struct DockerPublishedPorts {
    pub socket: PathBuf,
}

impl DockerPublishedPorts {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    pub fn with_default_socket() -> Self {
        Self::new(PathBuf::from(DOCKER_SOCKET))
    }
}

impl PublishedPortSource for DockerPublishedPorts {
    fn published_ports(&self) -> Result<BTreeSet<u16>> {
        let socket = self.socket.clone();
        block_on_in_thread(move || async move {
            let containers = list_all_containers(&socket).await?;
            let mut ports = BTreeSet::new();
            for container in &containers {
                if let Some(summary_ports) = &container.ports {
                    for entry in summary_ports {
                        if let Some(public_port) = entry.public_port {
                            ports.insert(public_port);
                        }
                    }
                }
            }
            Ok(ports)
        })
    }
}

/// Fixed pool the per-run media network subnet is carved from: sequential
/// /16 candidates across the Docker private range, skipping every candidate
/// that overlaps an existing Docker network. Docker assigns one /16 per
/// network, so the allocation unit is the /16 itself (a /24 inside a busy
/// /16 would always collide with the network that owns that /16).
pub const MEDIA_NET_SUBNET_POOL: &str = "172.16.0.0/12";
/// Fallback pool once [`MEDIA_NET_SUBNET_POOL`] is exhausted: /16
/// candidates across the 10.0.0.0/8 private range (second octet 0..=255).
pub const MEDIA_NET_SUBNET_FALLBACK_POOL: &str = "10.0.0.0/8";
/// Prefix length of every allocated per-run media network.
pub const MEDIA_NET_SUBNET_PREFIX: u8 = 16;

/// IPv4 CIDR block, normalized to its network address. Used to compare the
/// Docker networks already present on the host against the media pool and
/// to hand the allocated subnet to compose (`MEDIA_NET_SUBNET`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CidrV4 {
    addr: Ipv4Addr,
    prefix: u8,
}

impl CidrV4 {
    pub fn new(addr: Ipv4Addr, prefix: u8) -> Result<Self> {
        if prefix > 32 {
            bail!("IPv4 CIDR prefix must be between 0 and 32 (got {prefix})");
        }
        let mask = if prefix == 0 {
            0
        } else {
            u32::MAX << (32 - prefix)
        };
        let network = u32::from(addr) & mask;
        Ok(Self {
            addr: Ipv4Addr::from(network),
            prefix,
        })
    }

    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        let (addr, prefix) = trimmed
            .split_once('/')
            .ok_or_else(|| anyhow!("IPv4 CIDR {trimmed:?} is missing the /prefix"))?;
        let addr: Ipv4Addr = addr
            .parse()
            .map_err(|_| anyhow!("invalid IPv4 address in CIDR {trimmed:?}"))?;
        let prefix: u8 = prefix
            .parse()
            .map_err(|_| anyhow!("invalid prefix length in CIDR {trimmed:?}"))?;
        Self::new(addr, prefix)
    }

    pub fn addr(&self) -> Ipv4Addr {
        self.addr
    }

    pub fn prefix(&self) -> u8 {
        self.prefix
    }

    fn mask(&self) -> u32 {
        if self.prefix == 0 {
            0
        } else {
            u32::MAX << (32 - self.prefix)
        }
    }

    fn first_u32(&self) -> u32 {
        u32::from(self.addr) & self.mask()
    }

    fn last_u32(&self) -> u32 {
        self.first_u32() | !self.mask()
    }

    /// True when the two blocks share at least one IPv4 address.
    pub fn overlaps(&self, other: &CidrV4) -> bool {
        self.first_u32() <= other.last_u32() && other.first_u32() <= self.last_u32()
    }
}

impl fmt::Display for CidrV4 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.addr, self.prefix)
    }
}

/// Pick the first /16 inside [`MEDIA_NET_SUBNET_POOL`] (`172.16.0.0/12`,
/// second octet 16..=31) that does not overlap any occupied Docker
/// network; when that pool is exhausted, fall back to the first free /16
/// inside [`MEDIA_NET_SUBNET_FALLBACK_POOL`] (`10.0.0.0/8`, second octet
/// 0..=255) that overlaps nothing (a /24 inside a candidate takes the
/// whole /16 out). Exhaustion of both pools is a named error, never a
/// wrap-around or an overlapping allocation.
pub fn allocate_media_subnet(occupied: &[CidrV4]) -> Result<CidrV4> {
    for pool_raw in [MEDIA_NET_SUBNET_POOL, MEDIA_NET_SUBNET_FALLBACK_POOL] {
        let pool = CidrV4::parse(pool_raw)?;
        let octets = pool.addr().octets();
        for second in 0..=255u8 {
            let candidate = CidrV4::new(
                Ipv4Addr::new(octets[0], second, 0, 0),
                MEDIA_NET_SUBNET_PREFIX,
            )?;
            if !pool.overlaps(&candidate) {
                continue;
            }
            if !occupied.iter().any(|network| network.overlaps(&candidate)) {
                return Ok(candidate);
            }
        }
    }
    bail!(
        "no free /{MEDIA_NET_SUBNET_PREFIX} subnet remains in the media network pools {MEDIA_NET_SUBNET_POOL} and {MEDIA_NET_SUBNET_FALLBACK_POOL} (exhausted)"
    )
}

/// Source of the subnets already used by Docker networks on this host.
/// Injectable so allocation tests never need a daemon.
pub trait NetworkSubnetSource: Send + Sync {
    fn existing_subnets(&self) -> Result<Vec<CidrV4>>;
}

/// Real source: lists every Docker network through bollard and collects
/// the IPv4 subnets declared in each network's IPAM config.
#[derive(Debug, Clone)]
pub struct DockerNetworkSubnets {
    pub socket: PathBuf,
}

impl DockerNetworkSubnets {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    pub fn with_default_socket() -> Self {
        Self::new(PathBuf::from(DOCKER_SOCKET))
    }
}

impl NetworkSubnetSource for DockerNetworkSubnets {
    fn existing_subnets(&self) -> Result<Vec<CidrV4>> {
        let socket = self.socket.clone();
        block_on_in_thread(move || async move {
            let socket_str = socket.to_str().ok_or_else(|| {
                anyhow!(
                    "docker socket path is not valid UTF-8: {}",
                    socket.display()
                )
            })?;
            let docker = Docker::connect_with_socket(socket_str, 120, bollard::API_DEFAULT_VERSION)
                .map_err(|err| {
                    anyhow!("cannot connect to docker at {}: {err}", socket.display())
                })?;
            let networks = docker
                .list_networks(None::<bollard::query_parameters::ListNetworksOptions>)
                .await
                .map_err(|err| anyhow!("cannot list networks: {err}"))?;
            let mut subnets = Vec::new();
            for network in networks {
                let Some(ipam) = network.ipam else {
                    continue;
                };
                for config in ipam.config.unwrap_or_default() {
                    let Some(raw) = config.subnet else {
                        continue;
                    };
                    let trimmed = raw.trim();
                    if trimmed.is_empty() || trimmed.contains(':') {
                        // IPv6 blocks cannot collide with the IPv4 pool.
                        continue;
                    }
                    let cidr = CidrV4::parse(trimmed).map_err(|err| {
                        anyhow!("cannot parse Docker network subnet {trimmed:?}: {err}")
                    })?;
                    subnets.push(cidr);
                }
            }
            Ok(subnets)
        })
    }
}

/// Inspect a real stack through Docker: is the project's container with
/// the given published host port running?
pub trait StackInspector: Send + Sync {
    fn port_running(&self, project: &str, host_port: u16) -> bool;
}

/// Real inspector over bollard: lists containers and matches name,
/// running state and published bindings via [`container_publishes_port`].
#[derive(Debug, Clone)]
pub struct DockerStackInspector {
    pub socket: PathBuf,
}

impl DockerStackInspector {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    pub fn with_default_socket() -> Self {
        Self::new(PathBuf::from(DOCKER_SOCKET))
    }
}

impl StackInspector for DockerStackInspector {
    fn port_running(&self, project: &str, host_port: u16) -> bool {
        let socket = self.socket.clone();
        let project = project.to_string();
        let matched = block_on_in_thread(move || async move {
            let containers = list_all_containers(&socket).await?;
            for container in &containers {
                let names = container.names.clone().unwrap_or_default();
                let running = matches!(
                    container.state,
                    Some(bollard::models::ContainerSummaryStateEnum::RUNNING)
                ) || container
                    .status
                    .as_deref()
                    .is_some_and(|status| status.starts_with("Up"));
                let host_ports: Vec<u16> = container
                    .ports
                    .as_ref()
                    .map(|summary_ports| {
                        summary_ports
                            .iter()
                            .filter_map(|entry| entry.public_port)
                            .collect()
                    })
                    .unwrap_or_default();
                if container_publishes_port_with_labels(
                    &names,
                    container.labels.as_ref(),
                    &project,
                    running,
                    &host_ports,
                    host_port,
                ) {
                    return Ok(true);
                }
            }
            Ok(false)
        });
        matched.unwrap_or(false)
    }
}

async fn list_all_containers(socket: &Path) -> Result<Vec<bollard::models::ContainerSummary>> {
    let socket_str = socket.to_str().ok_or_else(|| {
        anyhow!(
            "docker socket path is not valid UTF-8: {}",
            socket.display()
        )
    })?;
    let docker = Docker::connect_with_socket(socket_str, 120, bollard::API_DEFAULT_VERSION)
        .map_err(|err| anyhow!("cannot connect to docker at {}: {err}", socket.display()))?;
    docker
        .list_containers(Some(
            ListContainersOptionsBuilder::default().all(true).build(),
        ))
        .await
        .map_err(|err| anyhow!("cannot list containers: {err}"))
}

/// Run a bollard future on a dedicated thread with its own runtime (the
/// sync trait surface blocks their callers; a nested `block_on` on the
/// caller's runtime would panic).
fn block_on_in_thread<T, Fut>(make_future: impl FnOnce() -> Fut + Send + 'static) -> Result<T>
where
    Fut: std::future::Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let handle = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| anyhow!("cannot build docker runtime: {err}"))?;
        runtime.block_on(make_future())
    });
    handle
        .join()
        .map_err(|_| anyhow!("docker inspection thread panicked"))?
}

/// Probe whether a host port can be bound right now.
pub fn host_port_free(port: u16) -> bool {
    TcpListener::bind(("0.0.0.0", port)).is_ok()
}

/// One compose invocation, fully typed: argv pieces only, never a shell
/// string. `env` values travel as container env, never as argv, and the
/// manual `Debug` below prints env keys only so a secret value cannot
/// leak through formatting.
#[derive(Clone, PartialEq, Eq)]
pub struct ComposeRequest {
    pub workspace_host: PathBuf,
    pub project_name: String,
    pub files: Vec<PathBuf>,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
}

impl fmt::Debug for ComposeRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComposeRequest")
            .field("workspace_host", &self.workspace_host)
            .field("project_name", &self.project_name)
            .field("files", &self.files)
            .field("args", &self.args)
            .field("env_keys", &self.env.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ComposeOutput {
    pub exit_code: i64,
    pub stdout: String,
    pub stderr: String,
}

pub trait ComposeTransport: Send + Sync {
    fn run_compose(&self, req: &ComposeRequest) -> Result<ComposeOutput>;

    /// Whether `image` is present in the Docker daemon. The default
    /// reports present so transports that cannot query a daemon (the
    /// existing fakes) keep their current behavior; the real transport
    /// answers from the daemon's image-inspect endpoint.
    fn image_present(&self, _image: &str) -> Result<bool> {
        Ok(true)
    }
}

fn workspace_for(req: &ComposeRequest) -> Result<RunWorkspace> {
    if !req.workspace_host.is_absolute() {
        bail!(
            "workspace_host {} must be an absolute host path",
            req.workspace_host.display()
        );
    }
    // `container_root` stays `/work` only as the rejected container-only
    // prefix for `translate_for_bind`; the sibling spec below never uses
    // it as a mount target or working directory (identity bind instead).
    let ws = RunWorkspace {
        host_root: req.workspace_host.clone(),
        container_root: PathBuf::from(CONTAINER_ROOT),
        project_name: req.project_name.clone(),
    };
    // Rejects a container-only path (e.g. /work/...) as the bind source.
    translate_for_bind(&req.workspace_host, &ws)?;
    Ok(ws)
}

/// Compose file argument inside the sibling: the same absolute path the
/// file has on the host (identity bind), never a `/work/...` rewrite.
/// Rejects files outside the workspace, like before.
fn sibling_file_arg(file: &Path, ws: &RunWorkspace) -> Result<String> {
    let host = translate_for_bind(file, ws)?;
    let relative = host.strip_prefix(&ws.host_root).map_err(|_| {
        anyhow!(
            "compose file {} is outside the workspace {}",
            file.display(),
            ws.host_root.display()
        )
    })?;
    if relative.as_os_str().is_empty() {
        bail!(
            "compose file {} is the workspace root itself",
            file.display()
        );
    }
    Ok(ws.host_root.join(relative).to_string_lossy().into_owned())
}

/// Build the sibling container config for one compose invocation. Pure:
/// no Docker contact, no filesystem access beyond pathname translation.
/// The resulting cmd is argv (`docker compose ...`), the workspace bind
/// is an identity bind (source == target == host root, also the working
/// directory and `--project-directory`), and no mount source is a
/// container path.
pub fn build_sibling_config(req: &ComposeRequest, socket: &Path) -> Result<ContainerCreateBody> {
    let ws = workspace_for(req)?;
    let host_root = ws.host_root.to_string_lossy().into_owned();
    let mut argv: Vec<String> = vec![
        "docker".to_string(),
        "compose".to_string(),
        "--project-directory".to_string(),
        host_root.clone(),
        "-p".to_string(),
        req.project_name.clone(),
    ];
    for file in &req.files {
        argv.push("-f".to_string());
        argv.push(sibling_file_arg(file, &ws)?);
    }
    argv.extend(req.args.iter().cloned());

    let env_strings: Vec<String> = req
        .env
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect();

    let mounts = vec![
        Mount {
            typ: Some(MountTypeEnum::BIND),
            source: Some(host_root.clone()),
            target: Some(host_root.clone()),
            read_only: Some(false),
            ..Default::default()
        },
        Mount {
            typ: Some(MountTypeEnum::BIND),
            source: Some(socket.to_string_lossy().into_owned()),
            target: Some(DOCKER_SOCKET.to_string()),
            read_only: Some(false),
            ..Default::default()
        },
    ];
    let host_config = HostConfig {
        auto_remove: Some(false),
        mounts: Some(mounts),
        ..Default::default()
    };

    Ok(ContainerCreateBody {
        image: Some(SIBLING_IMAGE.to_string()),
        cmd: Some(argv),
        env: Some(env_strings),
        working_dir: Some(host_root),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        host_config: Some(host_config),
        ..Default::default()
    })
}

/// One typed argv execution inside the CLI sibling (`docker:27-cli`):
/// identity bind of `workdir` plus the Docker socket, never a shell
/// string. The engine uses it for `docker build` (property: argv exact).
#[derive(Clone, PartialEq, Eq)]
pub struct CommandRequest {
    pub workdir: PathBuf,
    pub argv: Vec<String>,
    pub env: BTreeMap<String, String>,
}

impl fmt::Debug for CommandRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandRequest")
            .field("workdir", &self.workdir)
            .field("argv", &self.argv)
            .field("env_keys", &self.env.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// Seam for one typed command in the Docker CLI sibling.
pub trait SiblingCommandRunner: Send + Sync {
    fn run(&self, request: &CommandRequest) -> Result<ComposeOutput>;
}

/// Pure sibling config for a command: same identity bind and socket mount
/// as compose, argv passed verbatim as the container command.
pub fn build_command_sibling_config(
    req: &CommandRequest,
    socket: &Path,
) -> Result<ContainerCreateBody> {
    if !req.workdir.is_absolute() {
        bail!(
            "command workdir {} must be an absolute host path",
            req.workdir.display()
        );
    }
    if req.argv.is_empty() {
        bail!("sibling command argv must not be empty");
    }
    let workdir = req.workdir.to_string_lossy().into_owned();
    let env_strings: Vec<String> = req
        .env
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect();
    let mounts = vec![
        Mount {
            typ: Some(MountTypeEnum::BIND),
            source: Some(workdir.clone()),
            target: Some(workdir.clone()),
            read_only: Some(false),
            ..Default::default()
        },
        Mount {
            typ: Some(MountTypeEnum::BIND),
            source: Some(socket.to_string_lossy().into_owned()),
            target: Some(DOCKER_SOCKET.to_string()),
            read_only: Some(false),
            ..Default::default()
        },
    ];
    let host_config = HostConfig {
        auto_remove: Some(false),
        mounts: Some(mounts),
        ..Default::default()
    };
    Ok(ContainerCreateBody {
        image: Some(SIBLING_IMAGE.to_string()),
        cmd: Some(req.argv.clone()),
        env: Some(env_strings),
        working_dir: Some(workdir),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        host_config: Some(host_config),
        ..Default::default()
    })
}

/// Real command runner over bollard: same lifecycle as compose (create,
/// start, wait, logs, force-remove).
#[derive(Debug, Clone)]
pub struct DockerSiblingCommandRunner {
    pub socket: PathBuf,
}

impl DockerSiblingCommandRunner {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    pub fn with_default_socket() -> Self {
        Self::new(PathBuf::from(DOCKER_SOCKET))
    }
}

impl SiblingCommandRunner for DockerSiblingCommandRunner {
    fn run(&self, request: &CommandRequest) -> Result<ComposeOutput> {
        let config = build_command_sibling_config(request, &self.socket)?;
        let socket = self.socket.clone();
        let handle = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|err| anyhow!("cannot build sibling runtime: {err}"))?;
            runtime.block_on(run_sibling(socket, config))
        });
        handle
            .join()
            .map_err(|_| anyhow!("sibling command thread panicked"))?
    }
}

/// One network endpoint of a container at inspect time (TEL-1). Empty
/// daemon strings normalize to `None`: absence is recorded as absence,
/// never as a phantom empty value.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct NetworkSnapshot {
    pub ip_address: Option<String>,
    pub ipv6_address: Option<String>,
    pub gateway: Option<String>,
    pub ipv6_gateway: Option<String>,
}

/// Point-in-time container telemetry extracted from one bollard inspect
/// (TEL-1): identity, start instant, restart count and per-network IPs.
/// Only non-secret fields are carried — never env, labels beyond the
/// compose service/project identity, or image config.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ContainerSnapshot {
    pub name: String,
    pub container_id: Option<String>,
    pub service: Option<String>,
    pub project: Option<String>,
    pub started_at: Option<String>,
    pub restart_count: Option<i64>,
    pub running: Option<bool>,
    pub health_status: Option<String>,
    pub networks: BTreeMap<String, NetworkSnapshot>,
}

fn present_text(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

/// Docker reports a never-started container's `StartedAt` as the zero
/// time; normalize it (with or without fractional digits) to absence.
fn present_started_at(value: Option<String>) -> Option<String> {
    present_text(value).filter(|value| !value.starts_with("0001-01-01"))
}

impl ContainerSnapshot {
    /// Extract the TEL-1 snapshot from one inspect response. Pure
    /// mapping over the wire model so the extraction is testable
    /// without a daemon.
    pub fn from_inspect(info: &bollard::models::ContainerInspectResponse) -> Self {
        use bollard::models::HealthStatusEnum;
        let state = info.state.as_ref();
        let labels = info
            .config
            .as_ref()
            .and_then(|config| config.labels.as_ref());
        let label = |key: &str| {
            labels
                .and_then(|labels| labels.get(key))
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let mut networks = BTreeMap::new();
        if let Some(endpoints) = info
            .network_settings
            .as_ref()
            .and_then(|settings| settings.networks.as_ref())
        {
            for (name, endpoint) in endpoints {
                networks.insert(
                    name.clone(),
                    NetworkSnapshot {
                        ip_address: present_text(endpoint.ip_address.clone()),
                        ipv6_address: present_text(endpoint.global_ipv6_address.clone()),
                        gateway: present_text(endpoint.gateway.clone()),
                        ipv6_gateway: present_text(endpoint.ipv6_gateway.clone()),
                    },
                );
            }
        }
        Self {
            name: info
                .name
                .as_deref()
                .unwrap_or_default()
                .trim_start_matches('/')
                .to_string(),
            container_id: present_text(info.id.clone()),
            service: label("com.docker.compose.service"),
            project: label("com.docker.compose.project"),
            started_at: present_started_at(state.and_then(|state| state.started_at.clone())),
            restart_count: info.restart_count,
            running: state.and_then(|state| state.running),
            health_status: state
                .and_then(|state| state.health.as_ref())
                .and_then(|health| health.status.as_ref())
                .map(|status| match status {
                    HealthStatusEnum::HEALTHY => "healthy",
                    HealthStatusEnum::STARTING => "starting",
                    HealthStatusEnum::UNHEALTHY => "unhealthy",
                    HealthStatusEnum::NONE => "none",
                    HealthStatusEnum::EMPTY => "empty",
                })
                .map(str::to_string),
            networks,
        }
    }
}

/// Health of one container (the hub service after a restart): running and,
/// when the image declares a healthcheck, reporting `healthy`.
///
/// TEL-1 adds telemetry reads over the same inspect seam: `snapshot`
/// reports absence (`None`) by default so legacy fakes keep compiling
/// and nothing is invented, and `project_snapshots` sweeps one compose
/// project by label or `<project>-` name prefix.
pub trait ServiceHealthProbe: Send + Sync {
    fn healthy(&self, container: &str) -> bool;

    fn snapshot(&self, _container: &str) -> Option<ContainerSnapshot> {
        None
    }

    fn project_snapshots(&self, _project: &str) -> Vec<ContainerSnapshot> {
        Vec::new()
    }
}

/// Real probe over bollard `inspect_container`.
#[derive(Debug, Clone)]
pub struct DockerServiceHealthProbe {
    pub socket: PathBuf,
}

impl DockerServiceHealthProbe {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    pub fn with_default_socket() -> Self {
        Self::new(PathBuf::from(DOCKER_SOCKET))
    }
}

/// One bollard inspect over the daemon socket (the single seam the
/// health probe and the TEL-1 snapshots share).
async fn inspect_one(
    socket: &Path,
    container: &str,
) -> Result<bollard::models::ContainerInspectResponse> {
    use bollard::query_parameters::InspectContainerOptionsBuilder;
    let socket_str = socket.to_str().ok_or_else(|| {
        anyhow!(
            "docker socket path is not valid UTF-8: {}",
            socket.display()
        )
    })?;
    let docker = Docker::connect_with_socket(socket_str, 120, bollard::API_DEFAULT_VERSION)
        .map_err(|err| anyhow!("cannot connect to docker at {}: {err}", socket.display()))?;
    docker
        .inspect_container(
            container,
            Some(InspectContainerOptionsBuilder::new().build()),
        )
        .await
        .map_err(|err| anyhow!("cannot inspect container {container}: {err}"))
}

impl ServiceHealthProbe for DockerServiceHealthProbe {
    fn healthy(&self, container: &str) -> bool {
        use bollard::models::HealthStatusEnum;
        let socket = self.socket.clone();
        let container = container.to_string();
        let inspected = block_on_in_thread(move || async move {
            let info = inspect_one(&socket, &container).await?;
            let state = info.state.unwrap_or_default();
            let running = state.running.unwrap_or(false);
            // Mirrors the restart-hub check: a running container with no
            // healthcheck (or an explicit `none`) counts as healthy;
            // starting/unhealthy variants do not.
            let healthy = match state.health.and_then(|health| health.status) {
                Some(HealthStatusEnum::HEALTHY)
                | Some(HealthStatusEnum::NONE)
                | Some(HealthStatusEnum::EMPTY)
                | None => true,
                Some(_) => false,
            };
            Ok(running && healthy)
        });
        inspected.unwrap_or(false)
    }

    fn snapshot(&self, container: &str) -> Option<ContainerSnapshot> {
        let socket = self.socket.clone();
        let container = container.to_string();
        let inspected = block_on_in_thread(move || async move {
            let info = inspect_one(&socket, &container).await?;
            Ok(ContainerSnapshot::from_inspect(&info))
        });
        inspected.ok()
    }

    fn project_snapshots(&self, project: &str) -> Vec<ContainerSnapshot> {
        let socket = self.socket.clone();
        let project = project.to_string();
        let swept = block_on_in_thread(move || async move {
            let containers = list_all_containers(&socket).await?;
            let prefix = format!("{project}-");
            let mut snapshots = Vec::new();
            for container in &containers {
                let names: Vec<String> = container
                    .names
                    .clone()
                    .unwrap_or_default()
                    .iter()
                    .map(|name| name.trim_start_matches('/').to_string())
                    .collect();
                let labelled = container
                    .labels
                    .as_ref()
                    .and_then(|labels| labels.get("com.docker.compose.project"))
                    .is_some_and(|value| value.trim() == project);
                let named = names.iter().any(|name| name.starts_with(&prefix));
                if !labelled && !named {
                    continue;
                }
                let Some(target) = names.first().cloned().or_else(|| container.id.clone()) else {
                    continue;
                };
                // Best effort per container: one vanished container
                // never loses the rest of the sweep.
                if let Ok(info) = inspect_one(&socket, &target).await {
                    snapshots.push(ContainerSnapshot::from_inspect(&info));
                }
            }
            Ok(snapshots)
        });
        swept.unwrap_or_default()
    }
}

/// Real transport: creates the sibling container through bollard, waits
/// for it, captures its combined output and always removes it.
#[derive(Debug, Clone)]
pub struct DockerComposeTransport {
    pub socket: PathBuf,
}

impl DockerComposeTransport {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    pub fn with_default_socket() -> Self {
        Self::new(PathBuf::from(DOCKER_SOCKET))
    }
}

impl Default for DockerComposeTransport {
    fn default() -> Self {
        Self::with_default_socket()
    }
}

impl ComposeTransport for DockerComposeTransport {
    fn image_present(&self, image: &str) -> Result<bool> {
        let socket = self.socket.clone();
        let image = image.to_string();
        block_on_in_thread(move || async move {
            let socket_str = socket.to_str().ok_or_else(|| {
                anyhow!(
                    "docker socket path is not valid UTF-8: {}",
                    socket.display()
                )
            })?;
            let docker = Docker::connect_with_socket(socket_str, 120, bollard::API_DEFAULT_VERSION)
                .map_err(|err| {
                    anyhow!("cannot connect to docker at {}: {err}", socket.display())
                })?;
            match docker.inspect_image(&image).await {
                Ok(_) => Ok(true),
                Err(DockerError::DockerResponseServerError {
                    status_code: 404, ..
                }) => Ok(false),
                Err(err) => Err(anyhow!(
                    "cannot inspect image {image} in the Docker daemon: {err}"
                )),
            }
        })
    }

    fn run_compose(&self, req: &ComposeRequest) -> Result<ComposeOutput> {
        // Validation and argv construction happen before any Docker
        // contact, so a container path as bind source fails here.
        let config = build_sibling_config(req, &self.socket)?;
        let socket = self.socket.clone();
        let handle = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|err| anyhow!("cannot build sibling runtime: {err}"))?;
            runtime.block_on(run_sibling(socket, config))
        });
        let outcome = handle
            .join()
            .map_err(|_| anyhow!("sibling compose thread panicked"))?;
        outcome
    }
}

async fn run_sibling(socket: PathBuf, config: ContainerCreateBody) -> Result<ComposeOutput> {
    let socket_str = socket.to_str().ok_or_else(|| {
        anyhow!(
            "docker socket path is not valid UTF-8: {}",
            socket.display()
        )
    })?;
    let docker = Docker::connect_with_socket(socket_str, 120, bollard::API_DEFAULT_VERSION)
        .map_err(|err| anyhow!("cannot connect to docker at {}: {err}", socket.display()))?;
    let created = docker
        .create_container(None::<CreateContainerOptions>, config)
        .await
        .map_err(|err| anyhow!("cannot create sibling compose container: {err}"))?;
    let id = created.id;
    let result = run_sibling_inner(&docker, &id).await;
    let _ = docker
        .remove_container(
            &id,
            Some(RemoveContainerOptionsBuilder::new().force(true).build()),
        )
        .await;
    result
}

async fn run_sibling_inner(docker: &Docker, id: &str) -> Result<ComposeOutput> {
    docker
        .start_container(id, None::<StartContainerOptions>)
        .await
        .map_err(|err| anyhow!("cannot start sibling compose container: {err}"))?;
    let exit_code = {
        let mut stream = docker.wait_container(id, None::<WaitContainerOptions>);
        match stream.next().await {
            Some(Ok(response)) => response.status_code,
            Some(Err(DockerError::DockerContainerWaitError { code, .. })) => code,
            Some(Err(err)) => bail!("waiting on sibling compose container: {err}"),
            None => bail!("sibling compose container ended without a status"),
        }
    };
    let mut combined = String::new();
    let mut stream = docker.logs(
        id,
        Some(
            LogsOptionsBuilder::new()
                .stdout(true)
                .stderr(true)
                .tail("all")
                .build(),
        ),
    );
    while let Some(item) = stream.next().await {
        match item {
            Ok(bytes) => combined.push_str(&String::from_utf8_lossy(bytes.as_ref())),
            Err(err) => bail!("reading sibling compose logs: {err}"),
        }
    }
    Ok(ComposeOutput {
        exit_code,
        stdout: combined.clone(),
        stderr: String::new(),
    })
}
