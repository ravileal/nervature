use anyhow::Result;
use clap::Parser;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::{watch, Mutex};
use tracing::{debug, info, warn};
use tracing_subscriber::EnvFilter;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila;
use nervature::mdns::{self, AddressBackend, BackendKind, LegacyMdns, MdnsManager};
use nervature::routes::MdnsConfig;
use nervature::routes::EventsConfig;
use nervature::{
    agent_chat_config, backup, cleanup, db, dispatcher, gateway, pipelines, provision, proxy,
    proxy_server, retention, scheduler,
};
#[derive(Debug, Parser)]
#[command(name = "nervature", version, about = "Hub of events by webhook")]
struct Args {
    /// Port HTTP
    #[arg(long, default_value_t = 8095)]
    port: u16,

    /// Path of the banco SQLite
    #[arg(long, default_value = "./event-hub.db")]
    db: String,

    /// Secret global for exigir HMAC-SHA256 (X-Signature) in the POST /events
    #[arg(long)]
    hmac_secret: Option<String>,

    /// Days of retention of the deliveries (0 = disabled)
    #[arg(long, default_value_t = 30)]
    retention_days: i64,

    /// Chat nativo: teto de mensagens por canal
    #[arg(long, default_value_t = agent_chat_config::DEFAULT_MAX_MSGS)]
    agent_chat_max_msgs_por_canal: i64,

    /// Chat nativo: dias de retenção do histórico por canal
    #[arg(long, default_value_t = agent_chat_config::DEFAULT_RETENTION_DAYS)]
    agent_chat_retention_days: i64,

    /// Chat nativo: conexões máximas por canal
    #[arg(long, default_value_t = agent_chat_config::DEFAULT_MAX_CONNECTIONS)]
    agent_chat_max_connections_per_channel: usize,

    /// mDNS: backend de descoberta (none|avahi|bonjour)
    #[arg(long, default_value = "none")]
    mdns_backend: String,

    /// mDNS: nome anunciado (padrão: mesh.name ou hostname)
    #[arg(long)]
    mdns_name: Option<String>,

    /// Diretorio for backups periodicos of the SQLite (empty = disabled)
    /// Quantos lotes de entrega processar EM PARALELO.
    ///
    /// O trabalho de entrega e' I/O (HTTP + espera de script), nao CPU: paralelizar drena a fila
    /// sem exigir mais nucleo. O caso real medido: um season pack de 13 episodios, cada entrega
    /// levando ~100s em `prioritize-episodes` — sequencial, 20+ minutos; com 4 workers, ~4 rodadas.
    ///
    /// Nao suba sem criterio: cada worker pode segurar 1 conexao do pool SQLite (max 5) e cada
    /// comando em voo e' 1 container. `4` e' o padrao conservador.
    #[arg(long, default_value_t = dispatcher::WORKERS_PADRAO)]
    workers: usize,

    #[arg(long, default_value = "")]
    backup_dir: String,

    /// Quantas copias of backup keep in the rotacao
    #[arg(long, default_value_t = 7)]
    backup_keep: usize,

    /// Socket of the Docker for the deliveries by command
    #[arg(long, default_value_t = nervature::platform::docker_socket_default())]
    docker_socket: String,

    /// Habilita o plugin Nginx no modo `host-docker` (render + escrita do conf + recreate via
    /// Docker API). Default desligado: o container `anime2-hub` nunca ganha escrita no host.
    /// Só tem efeito junto com `--docker-socket` disponível (gate AND do `docker_plugin`).
    #[arg(long, default_value_t = false)]
    nginx_host_mode: bool,

    /// Imagem of the executor usada in the deliveries by command
    #[arg(long, default_value = "hub-executor:local")]
    executor_image: String,

    /// Rede of the container of the executor (empty = without network)
    #[arg(long, default_value = "")]
    executor_network: String,

    /// Directory of the HOST with the commands, mounted read-only at /scripts in the container
    /// of the executor (empty = nothing mounted: only what the image carries runs).
    ///
    /// It has to be an absolute path of the HOST, not of the hub container: the Docker API
    /// resolves the mount source on the daemon side, not inside this process.
    #[arg(long, default_value = "")]
    executor_scripts: String,

    /// Cache directory holding executor clones (see `executor_bootstrap`), a path that is
    /// IDENTICAL inside the hub container and on the host (shared volume wired by the
    /// deployment): the hub clones there and the daemon bind-mounts the clone's scripts
    /// directory read-only at /scripts. Empty falls back to HUB_EXECUTOR_BOOTSTRAP_DIR,
    /// then to `<parent of --db>/executor-bootstrap`; a pipeline declaring an executor
    /// source fails by name before any stage only when nothing is derivable.
    #[arg(long, default_value = "")]
    executor_bootstrap_dir: String,

    /// HOST directory of the compose stack, mounted read-only at /stack for subscribers that
    /// declare `docker: true` (empty = no mount).
    #[arg(long, default_value = "")]
    executor_stack_dir: String,

    /// Name of variavel of environment of the hub repassada to the container of the executor
    /// (repetivel; same contrato of `docker run -e NOME`)
    #[arg(long = "executor-env", value_name = "NAME")]
    executor_env: Vec<String>,

    /// Timeout default of the deliveries by command (ms)
    #[arg(long, default_value_t = 60000)]
    executor_timeout_ms: u64,

    /// Teto do `timeout_ms` de uma execução síncrona (`POST /run`), em ms.
    ///
    /// Um pedido acima do teto é limitado, não recusado. Run sem `timeout_ms` usa o menor entre
    /// este teto e `--executor-timeout-ms`.
    #[arg(long, default_value_t = 60000)]
    run_timeout_max_ms: u64,

    /// Limite de memória por container executor (MB). 0/desausente = sem limite.
    #[arg(long, default_value_t = 0)]
    executor_memory_mb: u64,

    /// Limite de CPU por container executor (ex.: 1.5 = 1 CPU e meia). 0 = sem limite.
    #[arg(long, default_value_t = 0.0)]
    executor_cpus: f64,

    /// Config of the fluxo of events: routes of the POST /ingest + secao `topics`, that the hub
    /// reconcilia in the boot (empty = routing and provisioning desligados)
    #[arg(long = "config", default_value = "")]
    routes: String,

    /// Nao writes nada: so relata the that the reconcile of the topologia faria (dry-run)
    #[arg(long, default_value_t = false)]
    config_dry_run: bool,

    /// Aposenta (`active = 0`) the subscriber that not is in the file. Explicito of proposito:
    /// never and automatico, and the typo in the file not can tirar delivery of the ar.
    #[arg(long, default_value_t = false)]
    config_prune: bool,

    /// Config do proxy transparente (E4): arquivo PROPRIO, separado do `--config`.
    /// Vazio = proxy desligado. A decisao do usuario foi "sempre ligado", entao em producao
    /// este arquivo sempre existe — a flag vazia serve para rodar o hub sem proxy (testes).
    #[arg(long = "proxy-config", default_value = "")]
    proxy_config: String,

    /// Gateway TPROXY (opcao B): lista JSON de alvos `[{vip,dport,backend_host,backend_port}]`.
    /// Vazio = gateway desligado e boot byte-identico ao hub sem essa feature.
    #[arg(long = "gateway-targets", default_value = "")]
    gateway_targets: String,

    /// Porta de escuta do TPROXY quando `--gateway-targets` esta definido.
    #[arg(long = "gateway-listen-port", default_value_t = 18081)]
    gateway_listen_port: u16,

    /// Captura east-west por IP real: JSON `[{ip,port}]` dos destinos a capturar.
    /// Vazio = captura desligada; valor nao vazio e' validado no boot.
    #[arg(long = "gateway-capture", default_value = "")]
    gateway_capture: String,

    /// Habilita OpenTelemetry (ou `NERVATURE_OTEL_POC=1`).
    #[arg(long, default_value_t = false)]
    otel_enabled: bool,

    /// Endpoint OTLP gRPC: vence `OTEL_EXPORTER_OTLP_ENDPOINT` e `NERVATURE_OTEL_ENDPOINT`.
    #[arg(long)]
    otel_endpoint: Option<String>,

    /// Razão do sampler head-based: vence `NERVATURE_OTEL_SAMPLE` (padrão 0.01).
    #[arg(long)]
    otel_sample: Option<String>,

    /// Mesh node name (enables mesh when set together with mesh identity settings).
    #[arg(long = "mesh-name", default_value = "")]
    mesh_name: String,

    /// Mesh namespace (defaults to slugified mesh name when omitted).
    #[arg(long = "mesh-namespace", default_value = "")]
    mesh_namespace: String,

    /// Mesh shared token (enables mesh when set).
    #[arg(long = "mesh-token", default_value = "")]
    mesh_token: String,

    /// Mesh peer base URL (repeatable).
    #[arg(long = "mesh-peer", value_name = "URL", action = clap::ArgAction::Append)]
    mesh_peer: Vec<String>,

    /// Public URL announced by this mesh node.
    #[arg(long = "mesh-public-url", default_value = "")]
    mesh_public_url: String,

    /// Local mesh registry file path.
    #[arg(long = "mesh-registry", default_value = "")]
    mesh_registry: String,

    /// Host group id (opt-in leader/member mode on one host; enables the group when set).
    #[arg(long = "mesh-host-group", default_value = "")]
    mesh_host_group: String,

    /// Election priority inside the host group (lower wins).
    #[arg(long = "mesh-group-priority", default_value_t = nervature::mesh::DEFAULT_GROUP_PRIORITY)]
    mesh_group_priority: i64,

    /// Seconds a woken member stays active before returning to idle.
    #[arg(long = "mesh-group-idle-timeout-secs", default_value_t = nervature::mesh::DEFAULT_GROUP_IDLE_TIMEOUT_SECS)]
    mesh_group_idle_timeout_secs: u64,

    /// Caminho do journal JSONL do stream ao vivo (vazio = desligado, nenhum arquivo criado)
    #[arg(long = "stream-journal-path", default_value = "")]
    stream_journal_path: String,
}

/// Resolve the local mesh token for boot: explicit flag wins untouched; otherwise the
/// `mesh-token` file beside `--db` is reused, or auto-provisioned (0600, parent created)
/// so a clean install needs no manual token. `no_auto_token` (opt-out env) neither reads
/// nor creates the file. Logs name the path only — never the value. Any read/write failure
/// warns by name and returns `None` (boot stays fail-closed, never crashes).
fn resolve_local_mesh_token(
    flag: &str,
    db_path: &std::path::Path,
    no_auto_token: bool,
) -> Option<String> {
    let flag = flag.trim();
    if !flag.is_empty() {
        return Some(flag.to_string());
    }
    if no_auto_token {
        return None;
    }

    // `--db event-hub.db` gives `parent() == Some("")` and `./event-hub.db`
    // gives `Some(".")`: pairing there would write the token into the process
    // cwd (the default DB path would litter every start). Only a real
    // directory enables the auto-provision.
    let parent = match db_path.parent() {
        Some(parent)
            if parent
                .components()
                .any(|c| !matches!(c, std::path::Component::CurDir)) =>
        {
            parent.to_path_buf()
        }
        _ => {
            debug!(
                db = %db_path.display(),
                "mesh token: --db has no directory; starting without auto token"
            );
            return None;
        }
    };
    let token_path = parent.join("mesh-token");

    match std::fs::read_to_string(&token_path) {
        Ok(contents) if !contents.trim().is_empty() => {
            info!(path = %token_path.display(), "mesh token: reusing local token file");
            return Some(contents.trim().to_string());
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            warn!(
                path = %token_path.display(),
                error = %err,
                "mesh token: failed to read local token file; starting without mesh token"
            );
            return None;
        }
    }

    let secret = nervature::mesh::generate_placeholder_secret();
    let write_result = (|| -> std::io::Result<()> {
        std::fs::create_dir_all(&parent)?;
        #[cfg(unix)]
        {
            use std::io::Write;
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&token_path)?;
            file.write_all(secret.as_bytes())?;
            file.write_all(b"\n")?;
            std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600))?;
        }
        #[cfg(not(unix))]
        {
            std::fs::write(&token_path, format!("{secret}\n"))?;
        }
        Ok(())
    })();
    match write_result {
        Ok(()) => {
            info!(path = %token_path.display(), "mesh token: generated local token file");
            Some(secret)
        }
        Err(err) => {
            warn!(
                path = %token_path.display(),
                error = %err,
                "mesh token: failed to write auto-provisioned token file; starting without mesh token"
            );
            None
        }
    }
}

/// Resolve mDNS config templates: ${HOSTNAME} -> actual hostname, "auto" address -> first non-loopback IPv4
fn resolve_mdns_config(mut config: MdnsConfig) -> MdnsConfig {
    if !config.enabled {
        return config;
    }

    // Resolve ${HOSTNAME} in domain
    if config.domain.contains("${HOSTNAME}") {
        let hostname = std::env::var("HOSTNAME")
            .ok()
            .or_else(|| std::env::var("COMPUTERNAME").ok()) // Windows fallback
            .or_else(|| {
                std::process::Command::new("hostname")
                    .output()
                    .ok()
                    .and_then(|o| String::from_utf8(o.stdout).ok())
                    .map(|s| s.trim().to_string())
            })
            .unwrap_or_else(|| "nervature".to_string());
        
        // Sanitize hostname for DNS label
        let sanitized = hostname
            .to_lowercase()
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '.')
            .collect::<String>();
        let sanitized = sanitized.trim_matches(|c| c == '.' || c == '-');
        
        config.domain = config.domain.replace("${HOSTNAME}", sanitized);
    }

    // Resolve "auto" address -> first non-loopback IPv4
    if config.address.trim().eq_ignore_ascii_case("auto") {
        config.address = get_first_lan_ipv4().unwrap_or_else(|| "127.0.0.1".to_string());
    }

    config
}

/// Expand mDNS names template with environments from pipelines.
/// Template syntax in names: {env} -> environment name
/// Returns expanded MdnsConfig with all combinations.
fn expand_mdns_names_with_envs(mut config: MdnsConfig, routes_config: &Option<EventsConfig>) -> MdnsConfig {
    if !config.enabled {
        return config;
    }

    // Collect all unique environments from all pipelines
    let mut envs = std::collections::BTreeSet::new();
    if let Some(routes) = routes_config {
        for pipeline in &routes.pipelines {
            for env_name in pipeline.environments.keys() {
                envs.insert(env_name.clone());
            }
        }
    }
    // Fallback: explicit environment name(s) from the deployment process env
    // (generic: NERVATURE_ENV, then docker-compose's COMPOSE_PROJECT_NAME).
    if envs.is_empty() {
        if let Ok(raw) = std::env::var("NERVATURE_ENV") {
            for part in raw.split(',') {
                let name = part.trim();
                if !name.is_empty() {
                    envs.insert(name.to_string());
                }
            }
        }
    }
    if envs.is_empty() {
        if let Ok(project) = std::env::var("COMPOSE_PROJECT_NAME") {
            let name = project.trim();
            if !name.is_empty() {
                envs.insert(name.to_string());
            }
        }
    }
    
    if envs.is_empty() {
        return config;
    }

    // If template is set, use it to generate names; otherwise fall back to {env} in names
    let Some(template) = config.template.as_ref() else {
        // Legacy names list expansion below
        let mut expanded_names = Vec::new();
        for name_template in &config.names {
            if name_template.contains("{env}") {
                for env in &envs {
                    expanded_names.push(name_template.replace("{env}", env));
                }
            } else {
                expanded_names.push(name_template.clone());
            }
        }
        config.names = expanded_names;
        return config;
    };
    if config.services.is_empty() {
        return config;
    }
    
    let mut expanded_names = Vec::new();
    // Hostname for {hostname}: explicit NERVATURE_HOSTNAME wins; otherwise use the
    // host part of the configured domain when it ends with ".local"; else the process
    // hostname (inside containers HOSTNAME is the container id, so the domain is safer).
    let domain = config.domain.trim().trim_start_matches('.');
    let hostname = std::env::var("NERVATURE_HOSTNAME")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            domain
                .strip_suffix(".local")
                .map(str::to_string)
                .filter(|value| !value.is_empty())
        })
        .or_else(|| std::env::var("HOSTNAME").ok())
        .or_else(|| std::env::var("COMPUTERNAME").ok())
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .and_then(|o| String::from_utf8(o.stdout).ok())
                .map(|s| s.trim().to_string())
        })
        .unwrap_or_else(|| "nervature".to_string());
    
    let sanitized_hostname = hostname
        .to_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '.')
        .collect::<String>();
    let sanitized_hostname = sanitized_hostname.trim_matches(|c| c == '.' || c == '-');
    let domain_suffix = format!(".{domain}");
    
    for service in &config.services {
        for env in &envs {
            let mut name = template.as_str()
                .replace("{service}", service.as_str())
                .replace("{env}", env.as_str())
                .replace("{hostname}", &sanitized_hostname)
                .replace("{domain}", config.domain.as_str());
            // The publisher appends ".<domain>" to every name: when the template already
            // spells the full FQDN, strip that suffix so we never double it.
            if !domain.is_empty() {
                if let Some(stripped) = name.strip_suffix(&domain_suffix) {
                    name = stripped.to_string();
                }
            }
            expanded_names.push(name);
        }
    }
    config.names = expanded_names;
    config
}

/// Get first non-loopback IPv4 address from network interfaces
fn get_first_lan_ipv4() -> Option<String> {
    use std::net::Ipv4Addr;
    
    let interfaces = netdev::get_interfaces();
    for interface in interfaces {
        if !interface.is_up() || interface.is_loopback() {
            continue;
        }
        for ip_net in interface.ipv4 {
            let addr: Ipv4Addr = ip_net.addr().into();
            if !addr.is_loopback() && !addr.is_link_local() {
                return Some(addr.to_string());
            }
        }
    }
    None
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    // Opt-in: flag vence env; sem opt-in o subscriber segue exatamente como hoje.
    let otel_enabled = nervature::otel::resolve_enabled(args.otel_enabled);
    let otel_endpoint = nervature::otel::resolve_endpoint(args.otel_endpoint.as_deref());
    let otel_sample = nervature::otel::resolve_sample(args.otel_sample.as_deref());
    let otel_guard = nervature::otel::configure(otel_enabled, otel_endpoint, otel_sample)?;
    if otel_guard.is_none() {
        tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
            )
            .init();
    }

    // Diretorio dos commands do executor: a flag vence e a variavel HUB_EXECUTOR_SCRIPTS e' o
    // canal do compose. O env existe por compatibilidade — uma image ANTIGA do hub nao conhece a
    // flag e recusaria o boot se o compose a passasse; variavel de ambiente desconhecida ela
    // simplesmente ignora (e segue servindo o que estiver na propria image).
    let executor_scripts = {
        let from_flag = args.executor_scripts.trim();
        if from_flag.is_empty() {
            std::env::var("HUB_EXECUTOR_SCRIPTS")
                .unwrap_or_default()
                .trim()
                .to_string()
        } else {
            from_flag.to_string()
        }
    };
    // Resolution (single owner: `executor_bootstrap::resolve_bootstrap_dir`): explicit flag
    // wins, then HUB_EXECUTOR_BOOTSTRAP_DIR, then derived from the --db parent directory so a
    // clean install needs no pre-configuration. Same flag-wins-over-env convention as the
    // scripts dir above: an old hub image ignores the unknown env var, an unknown flag would
    // refuse the boot.
    let executor_bootstrap_dir = match nervature::executor_bootstrap::resolve_bootstrap_dir(
        &args.executor_bootstrap_dir,
        std::env::var("HUB_EXECUTOR_BOOTSTRAP_DIR").ok().as_deref(),
        std::path::Path::new(&args.db),
    ) {
        Some(path) => {
            // Clean installs derive this path from --db: create it at boot so the
            // provision engine's pre-check and the destination compose identity mount
            // find an existing directory on the host without manual setup.
            match std::fs::create_dir_all(&path) {
                Ok(()) => info!("executor bootstrap dir: {}", path.display()),
                Err(err) => warn!(
                    path = %path.display(),
                    error = %err,
                    "executor bootstrap dir: could not create; pipelines may fail the bootstrap pre-check"
                ),
            }
            path.to_string_lossy().into_owned()
        }
        None => {
            warn!(
                "executor bootstrap dir: none derivable from --db {:?}; pipelines declaring \
                 an executor source will be refused by name",
                args.db
            );
            String::new()
        }
    };

    // Single owner of the local mesh token: `--mesh-token` wins untouched; opt-out
    // `NERVATURE_NO_AUTO_TOKEN=1` keeps the explicit-only boot; otherwise the token beside
    // `--db` is reused or auto-provisioned (path logged, value never).
    let no_auto_token = std::env::var("NERVATURE_NO_AUTO_TOKEN")
        .map(|value| value.trim() == "1")
        .unwrap_or(false);
    let resolved_mesh_token = resolve_local_mesh_token(
        &args.mesh_token,
        std::path::Path::new(&args.db),
        no_auto_token,
    );

    let mesh_config = nervature::mesh::MeshConfig {
        name: (!args.mesh_name.trim().is_empty()).then(|| args.mesh_name.trim().to_string()),
        namespace: (!args.mesh_namespace.trim().is_empty())
            .then(|| args.mesh_namespace.trim().to_string()),
        token: resolved_mesh_token,
        peers: args
            .mesh_peer
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        public_url: (!args.mesh_public_url.trim().is_empty())
            .then(|| args.mesh_public_url.trim().to_string()),
        registry_path: (!args.mesh_registry.trim().is_empty())
            .then(|| args.mesh_registry.trim().to_string()),
        group: nervature::mesh::MeshGroupConfig {
            group_id: (!args.mesh_host_group.trim().is_empty())
                .then(|| args.mesh_host_group.trim().to_string()),
            priority: args.mesh_group_priority,
            idle_timeout_secs: args.mesh_group_idle_timeout_secs,
            ..nervature::mesh::MeshGroupConfig::default()
        },
    };

    // A config declarativa é lida ANTES do mDNS: o bloco `mdns` é dono único dos registros A
    // quando habilitado, e o mesmo `EventsConfig` segue para o reconcile (uma única leitura).
    let routes_config = if args.routes.trim().is_empty() {
        info!("routing of /ingest disabled (without --routes)");
        None
    } else {
        let config = EventsConfig::load(PathBuf::from(&args.routes).as_path())?;
        // Recusa subir if the file citar topic that not exists in the secao `topics`.
        config.validate().map_err(anyhow::Error::msg)?;
        Some(config)
    };
    let mdns_config = routes_config
        .as_ref()
        .map(|config| config.mdns.clone())
        .unwrap_or_default();

    // Auto-resolve mDNS config templates (HOSTNAME, auto address)
    let mut mdns_config = mdns_config;
    if mdns_config.enabled {
        mdns_config = resolve_mdns_config(mdns_config);
        // Expand {env} template in names with environments from pipelines
        mdns_config = expand_mdns_names_with_envs(mdns_config, &routes_config);
    }
    let managed_mdns = mdns_config.enabled;
    if managed_mdns && (args.mdns_backend.trim() != "none" || args.mdns_name.is_some()) {
        warn!(
            backend = %args.mdns_backend,
            name = ?args.mdns_name,
            "mdns block enabled: legacy --mdns-backend/--mdns-name ignored (single owner)"
        );
    }

    // Erro de seleção/configuração do mDNS é determinístico: aborta o boot com 3 antes de abrir o
    // banco. Com o bloco ativo as flags legadas nem são interpretadas — nunca dois donos.
    let (mdns_kind, mdns_name) = if managed_mdns {
        (BackendKind::None, String::new())
    } else {
        let kind = match BackendKind::parse(&args.mdns_backend) {
            Ok(kind) => kind,
            Err(err) => {
                eprintln!("{err}");
                std::process::exit(3);
            }
        };
        let name = match mdns::resolve_name(args.mdns_name.as_deref(), mesh_config.name.as_deref())
        {
            Ok(name) => name,
            Err(err) => {
                eprintln!("{err}");
                std::process::exit(3);
            }
        };
        (kind, name)
    };

    #[cfg(feature = "mdns-fake")]
    let fake_fail = std::env::var("NERVATURE_MDNS_FAKE_FAIL")
        .map(|value| value == "1")
        .unwrap_or(false);
    #[cfg(not(feature = "mdns-fake"))]
    let fake_fail = false;
    // O bloco publica registros A (`avahi-publish -a -R`); as flags legadas mantêm o backend SRV.
    let mdns = Arc::new(if managed_mdns {
        MdnsManager::with_backend(Box::new(AddressBackend::new()))
    } else {
        match mdns::manager_from_kind(mdns_kind, fake_fail) {
            Ok(manager) => manager,
            Err(err) => {
                eprintln!("{err}");
                std::process::exit(3);
            }
        }
    });

    let pool = db::init(&args.db).await?;

    let mesh_identity = if mesh_config.enabled() {
        let name = mesh_config
            .name
            .clone()
            .unwrap_or_else(|| "event-hub".to_string());
        let namespace = mesh_config
            .namespace
            .clone()
            .unwrap_or_else(|| nervature::mesh::default_namespace(&name));
        let identity =
            db::mesh::ensure_node_identity(&pool, &name, &namespace, env!("CARGO_PKG_VERSION"))
                .await?;
        info!(
            node_id = %identity.node_id,
            name = %identity.name,
            namespace = %identity.namespace,
            schema_version = identity.schema_version,
            "mesh enabled"
        );
        Some(identity)
    } else {
        info!("mesh disabled");
        None
    };

    // Host group gate (opt-in): needs a mesh identity; without one the group
    // stays off and /mesh/group simply 404s with the rest of the mesh.
    let mesh_self_public_url = mesh_config
        .public_url
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("http://127.0.0.1:{}", args.port));
    let group_gate: Option<Arc<nervature::mesh_group::GroupGate>> = if mesh_config.group.enabled() {
        match &mesh_identity {
            Some(identity) => {
                let persisted = db::mesh::load_group_state(&pool)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let gate = Arc::new(nervature::mesh_group::GroupGate::new(
                    mesh_config.group.clone(),
                    identity.node_id.clone(),
                    identity.namespace.clone(),
                    persisted,
                ));
                gate.set_self(identity.name.clone(), mesh_self_public_url.clone());
                match nervature::db::mesh::list_pending(&pool).await {
                    Ok(rows) => {
                        let keys = rows
                            .into_iter()
                            .map(|r| nervature::mesh_group::PendingKey {
                                namespace: r.namespace,
                                revision_id: r.revision_id,
                                owner_node_id: r.owner_node_id,
                                since: Some(r.since),
                            })
                            .collect();
                        gate.replace_pending_keys(keys);
                    }
                    Err(e) => {
                        warn!(error = %e, "mesh host group: failed to load pending keys");
                    }
                }
                info!(
                    group_id = %mesh_config.group.group_id.as_deref().unwrap_or_default(),
                    priority = mesh_config.group.priority,
                    idle_timeout_secs = mesh_config.group.idle_timeout_secs,
                    "mesh host group enabled (idle gates active: idle members claim nothing until woken)"
                );
                Some(gate)
            }
            None => {
                warn!(
                    "--mesh-host-group ignored: mesh is disabled (needs --mesh-name/--mesh-token)"
                );
                None
            }
        }
    } else {
        None
    };

    // A topologia (secao `topics`, `activities`, `pipelines`) é reconciliada aqui; o bloco `mdns`
    // já foi consumido no boot do publisher e não entra no reconcile (ver `has_declarative_section`).
    let routes = if let Some(config) = routes_config {
        if config.has_declarative_section() {
            let summary =
                provision::aplicar(&pool, &config, args.config_dry_run, args.config_prune).await?;
            let declared: usize = config.topics.values().map(|t| t.subscribers.len()).sum();
            if !summary.mudou() {
                info!(
                    "topologia of file confere with o banco ({} topic(s), {} subscriber(s), {} pipeline(s) declared)",
                    config.topics.len(),
                    declared,
                    config.pipelines.len()
                );
            } else if args.config_dry_run {
                warn!(
                    "[dry_run] a topologia divergiria: {} topic(s) and {} subscriber(s) a create, {} a update, {} a aposentar, {} pipeline(s) a create, {} a update, {} a desabilitar — NADA was escrito",
                    summary.topics_criados,
                    summary.subscribers_criados,
                    summary.subscribers_atualizados,
                    summary.subscribers_pruned,
                    summary.pipelines_created,
                    summary.pipelines_updated,
                    summary.pipelines_disabled
                );
            } else {
                info!(
                    "topologia aplicada of file: {} topic(s) and {} subscriber(s) created(s), {} updated(s), {} retired(s), {} pipeline(s) created(s), {} updated(s), {} disabled(s)",
                    summary.topics_criados,
                    summary.subscribers_criados,
                    summary.subscribers_atualizados,
                    summary.subscribers_pruned,
                    summary.pipelines_created,
                    summary.pipelines_updated,
                    summary.pipelines_disabled
                );
            }
        }
        info!(
            "table loaded from {} ({} producer(es), {} topic(s))",
            args.routes,
            config.producers.len(),
            config.topics.len()
        );
        Some(Arc::new(config))
    } else {
        None
    };

    let recovered = db::recover_delivering(&pool).await?;
    if recovered > 0 {
        warn!(
            "boot: {} deliveries presas in 'delivering' returned para 'pending'",
            recovered
        );
    } else {
        info!("boot: no stuck delivery in 'delivering'");
    }

    // Pipeline runs left `running` by a crash are closed before the worker starts: they are NOT
    // resumed. Queued runs stay in the queue and are drained normally once the loop is up.
    let pipeline_recovered = pipelines::PipelineWorker::recover_on_boot(&pool).await;
    if pipeline_recovered > 0 {
        warn!("boot: {pipeline_recovered} pipeline run(s) stuck in 'running' interrupted");
    } else {
        info!("boot: no pipeline run stuck in 'running'");
    }

    // Activity runs left `running` by a crash lost their slot when `claim_due` cleared
    // `next_run_at`: close them as interrupted and hand the slot back before the scheduler
    // starts, or the activity would stay claimed forever.
    let activity_recovered = db::recover_orphaned_activity_runs(&pool).await?;
    if activity_recovered > 0 {
        warn!("boot: {activity_recovered} activity run(s) órfãs recuperadas");
    } else {
        info!("boot: no orphaned activity run in 'running'");
    }

    let cache = Arc::new(SubscriberCache::new());
    let total = cache.load(&pool).await?;
    tracing::info!("{} active subscribers loaded into cache", total);

    let (recarga_tx, recarga_rx) = watch::channel(0u64);
    let (encerrar_tx, encerrar_rx) = watch::channel(false);

    // Captura east-west (Task 1): as regras alimentam o gateway e as rotas de peer
    // que o executor injeta no proprio netns. `GATEWAY_PEER_ROUTES` e override manual.
    let capture_rules = if args.gateway_capture.trim().is_empty() {
        Vec::new()
    } else {
        gateway::GatewayConfig::parse_capture(&args.gateway_capture)
            .map_err(|erro| anyhow::anyhow!(erro))?
    };
    let peer_routes = gateway::peer_routes(
        &capture_rules,
        &gateway::hub_address(),
        std::env::var("GATEWAY_PEER_ROUTES").ok().as_deref(),
    );

    let executor = match bollard::Docker::connect_with_socket(
        &args.docker_socket,
        120,
        bollard::API_DEFAULT_VERSION,
    ) {
        Ok(docker) => {
            // Antes of any delivery: faxina of the containers of the executor that sobraram of the
            // hub that morreu in the meio. Roda here because and onde the conexao with the Docker exists.
            match cleanup::orphans(&docker).await {
                Ok(0) => info!("faxina: nenhum orphan executor"),
                Ok(n) => info!("faxina: {n} executor(es) orphan(s) removed(s)"),
                Err(e) => warn!("faxina of executors orphans falhou: {e}"),
            }
            // A image do executor e pre-requisito dos subscribers de `command`: sem ela cada
            // entrega morre no create do container (404) e o evento ja foi consumido. Avisa no
            // boot e segue — a entrega por webhook nao depende dela, e derrubar o hub seria pior.
            if !args.executor_image.trim().is_empty() {
                match docker.inspect_image(&args.executor_image).await {
                    Ok(_) => info!("executor: image '{}' disponivel", args.executor_image),
                    Err(_) => warn!(
                        "executor: image '{}' NAO encontrada — as entregas por `command` vao falhar \
                         (rode o setup ou: docker build -t {} ./executor)",
                        args.executor_image, args.executor_image
                    ),
                }
            }
            // O diretorio dos commands tambem e' pre-requisito: a image nao leva script nenhum, o
            // que vale e' o que esta montado em /scripts. A checagem aqui e' SO de forma: o path
            // e' do HOST e este processo nao o enxerga (o hub nao monta o diretorio). Quem valida
            // existencia e conteudo e' o deploy (setup.sh / pre-flight do sandbox); no run, um
            // path inexistente aparece no create do container, com o erro do daemon no output.
            if !executor_scripts.is_empty() {
                let dir = std::path::Path::new(&executor_scripts);
                if !dir.is_absolute() {
                    warn!(
                        "executor: scripts dir '{executor_scripts}' nao e' absoluto — a API do \
                         Docker resolve no HOST, nao aqui; as entregas por `command` vao falhar \
                         com 'unknown command'"
                    );
                } else {
                    info!(
                        "executor: scripts dir '{executor_scripts}' (path do host) montado em {}",
                        nervature::destinations::EXECUTOR_SCRIPTS_TARGET
                    );
                }
            } else {
                info!(
                    "executor: sem --executor-scripts — a image roda apenas o que ela carrega \
                     (nenhum command, se for a image oficial)"
                );
            }
            Executor::Docker(docker)
        }
        Err(e) => {
            warn!(
                "docker unavailable in {} ({}); deliveries by command falharao",
                args.docker_socket, e
            );
            Executor::Unavailable(e.to_string())
        }
    };

    // Um único canal ao vivo para o processo: o dispatcher publica o stdout de comandos com
    // output declarado e o `AppState` serve o SSE. Nada passa pelo banco.
    let (stream, journal_task, journal_close) = if args.stream_journal_path.trim().is_empty() {
        (nervature::stream::StreamHub::new(), None, None)
    } else {
        let path = PathBuf::from(&args.stream_journal_path);
        info!(path = %path.display(), "stream journal enabled");
        let (hub, writer) = nervature::stream::StreamHub::with_journal(path);
        // Clone usada só para fechar o canal no shutdown; o writer drena o que já está na fila.
        let journal_close = hub.clone();
        let journal_task = tokio::spawn(writer.run());
        (hub, Some(journal_task), Some(journal_close))
    };

    let ctx = Arc::new(DeliveryContext {
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?,
        executor,
        config: ExecutorConfig {
            socket: args.docker_socket.clone(),
            image: args.executor_image.clone(),
            network: args.executor_network.clone(),
            timeout_ms: args.executor_timeout_ms,
            env: args.executor_env.clone(),
            peer_routes: peer_routes.clone(),
            scripts: executor_scripts.clone(),
            bootstrap_dir: executor_bootstrap_dir.clone(),
            stack_dir: args.executor_stack_dir.clone(),
            writable_root: String::new(),
            run_timeout_max_ms: args.run_timeout_max_ms,
            limits: std::sync::Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits {
                    memory_mb: (args.executor_memory_mb > 0).then_some(args.executor_memory_mb),
                    cpus: (args.executor_cpus > 0.0).then_some(args.executor_cpus),
                },
            )),
        },
        stream: stream.clone(),
        group: group_gate.clone(),
    });
    // O `/run` usa o MESMO executor do dispatcher; o `Arc` é compartilhado antes de o contexto
    // ser movido para a task do dispatcher.
    let ctx_run = ctx.clone();

    let fila = fila::FilaAviso::nova();
    let fila_dispatcher = fila.clone();
    let workers = args.workers;

    let pool_dispatcher = pool.clone();
    let cache_dispatcher = cache.clone();
    // O scheduler e o worker desligam pelo MESMO canal do dispatcher. Os clones tem que sair
    // daqui, antes de o `encerrar_rx` ser movido para a task do dispatcher.
    let encerrar_rx_scheduler = encerrar_rx.clone();
    let encerrar_rx_mesh = encerrar_rx.clone();
    let encerrar_rx_group = encerrar_rx.clone();
    let encerrar_rx_pipelines = encerrar_rx.clone();
    let mut dispatcher_task = tokio::spawn(async move {
        dispatcher::run(
            pool_dispatcher,
            cache_dispatcher,
            ctx,
            recarga_rx,
            encerrar_rx,
            fila_dispatcher,
            workers,
        )
        .await;
    });

    // O coordenador de pipelines usa o MESMO pool, executor/contexto e StreamHub — nenhum segundo
    // cliente Docker, nenhum segundo pool. Task 4 expõe `request` ao scheduler e à API.
    let pipeline_events = Arc::new(nervature::pipeline_events::PipelineEventHub::default());
    {
        let retention = nervature::pipeline_events::retention_days_from_env();
        if let Err(err) = nervature::db::pipeline_events::purge_expired(&pool, &nervature::db::now(), retention).await {
            tracing::warn!(error = %err, "pipeline events: boot purge failed");
        }
    }
    let encerrar_rx_delivery = encerrar_tx.subscribe();
    let pipeline_delivery = nervature::pipeline_delivery::PipelineDeliveryWorker::spawn_with_options(
        pool.clone(),
        pipeline_events.clone(),
        nervature::api_agent_chat::hub_for_state_pool(&pool),
        reqwest::Client::new(),
        Some(encerrar_rx_delivery),
        nervature::pipeline_delivery::delivery_tick_from_env(),
    );
    let pipeline_worker = Arc::new(pipelines::PipelineWorker::spawn_with_shutdown_and_hub(
        pool.clone(),
        ctx_run.clone(),
        fila.clone(),
        pipelines::MAX_RUNS_PADRAO,
        encerrar_rx_pipelines,
        pipeline_events.clone(),
    ));
    pipeline_worker.notify();
    // One shared instance for the scheduler (activity triggers) and one for the HTTP API (manual
    // triggers). No second pool, no second executor, no second Docker client.
    let pipeline_worker_scheduler = pipeline_worker.clone();
    let pipeline_worker_api = pipeline_worker.clone();

    // Agendador das atividades: um tick por `scheduler::TICK`, no ar enquanto o processo viver.
    // Ele dispara `run_pipeline` pelo MESMO worker que atende a API manual.
    let pool_scheduler = pool.clone();
    let group_gate_scheduler = group_gate.clone();
    let mut scheduler_task = tokio::spawn(async move {
        scheduler::run_with_gate(
            pool_scheduler,
            Some(pipeline_worker_scheduler),
            encerrar_rx_scheduler,
            group_gate_scheduler,
        )
        .await;
    });
    info!(tick_secs = scheduler::TICK.as_secs(), "scheduler: enabled");

    let pool_retention = pool.clone();
    let days = args.retention_days;
    let retention_task = tokio::spawn(async move {
        retention::run(pool_retention, days).await;
    });

    // Env-only também precisa chegar ao loop: `current` mescla ambiente e flags.
    #[rustfmt::skip]
    let chat_retention_task =
        retention::spawn_agent_chat_retention(pool.clone(), *agent_chat_config::AgentChatConfig::current());

    let backup_task = if args.backup_dir.is_empty() {
        None
    } else {
        let pool_backup = pool.clone();
        let dir = PathBuf::from(&args.backup_dir);
        let keep = args.backup_keep;
        info!(
            "periodic backup enabled: dir={} keep={}",
            dir.display(),
            keep
        );
        Some(tokio::spawn(async move {
            backup::run(pool_backup, dir, keep).await;
        }))
    };

    let mesh_routes = routes.clone();
    let ephemeral_mgr = {
        let docker = match bollard::Docker::connect_with_local_defaults() {
            Ok(d) => Some(d),
            Err(e) => {
                warn!("ephemeral: docker unavailable: {e}");
                None
            }
        };
        let mgr = std::sync::Arc::new(nervature::ephemeral::EphemeralManager::new(
            pool.clone(),
            docker,
        ));
        if let Err(e) = mgr.load_from_db().await {
            warn!("ephemeral: load_from_db failed: {e}");
        }
        if let Some(cfg) = mesh_routes.as_ref() {
            if let Err(e) = mgr.reconcile(&cfg.ephemeral_services).await {
                warn!("ephemeral: reconcile failed: {e}");
            }
        }
        mgr.spawn_gates().await;
        mgr.spawn_reaper();
        Some(mgr)
    };
    // Plugin Nginx: o gate `--nginx-host-mode` (default off) liga o backend Docker real; sem
    // ele o processo fica com o NoOp (recusa escrita) e as rotas `/nginx/*` continuam válidas
    // para `status`/`plan` em modo `container`.
    let nginx_config = routes.as_ref().map(|r| r.nginx.clone()).unwrap_or_default();
    let nginx_runtime = {
        // Confinamento não circular: a raiz de escrita vem do schema (`render.stack`), nunca
        // do parent do próprio `config_path` que será escrito.
        let allowed_roots: Vec<PathBuf> = {
            let stack = nginx_config.render.stack.trim();
            if stack.is_empty() {
                Vec::new()
            } else {
                vec![PathBuf::from(stack)]
            }
        };
        let docker = if args.nginx_host_mode {
            bollard::Docker::connect_with_socket(
                &args.docker_socket,
                120,
                bollard::API_DEFAULT_VERSION,
            )
            .ok()
        } else {
            None
        };
        let host_mode = args.nginx_host_mode && docker.is_some();
        let backend: Arc<dyn nervature::docker_plugin::DockerControl> = Arc::from(
            nervature::docker_plugin::plugin_for(args.nginx_host_mode, docker, allowed_roots),
        );
        info!(
            nginx_host_mode = host_mode,
            nginx_instances = nginx_config.instances.len(),
            nginx_mode = ?nginx_config.mode,
            "nginx plugin"
        );
        Arc::new(nervature::nginx_plugin::NginxRuntime::new(
            nginx_config,
            backend,
            host_mode,
            Arc::new(nervature::nginx_plugin::RenderEngine),
        ))
    };
    // Handles que o reload usa para criar/retirar o manager e para devolver o mDNS às flags
    // legadas. O dono legado só é preenchido depois do bind (a porta anunciada é a real).
    let mdns_slot = Arc::new(RwLock::new(managed_mdns.then(|| mdns.clone())));
    let legacy_mdns = Arc::new(RwLock::new(None));

    let logs_auth = match std::env::var("NERVATURE_LOG_TOKENS") {
        Ok(raw) if !raw.trim().is_empty() => match nervature::logstore::LogsAuth::from_json(&raw) {
            Ok(auth) => {
                info!(
                    services = auth.len(),
                    "logs: service tokens loaded (NERVATURE_LOG_TOKENS)"
                );
                auth
            }
            Err(err) => {
                warn!(
                    error = %err,
                    "logs: invalid NERVATURE_LOG_TOKENS; service log tokens disabled"
                );
                nervature::logstore::LogsAuth::default()
            }
        },
        _ => nervature::logstore::LogsAuth::default(),
    };

    let estado = AppState {
        pool: pool.clone(),
        cache,
        recarga: recarga_tx,
        hmac_secret: args.hmac_secret.map(Arc::new),
        routes: Arc::new(RwLock::new(routes)),
        config_path: PathBuf::from(&args.routes),
        executor_scripts: PathBuf::from(&executor_scripts),
        reload_lock: Arc::new(Mutex::new(())),
        fila,
        http: nervature::dashboard::probe_client()?,
        started: chrono::Utc::now(),
        stream,
        executor: Some(ctx_run),
        mesh: mesh_config.clone(),
        pipeline_worker: Some(pipeline_worker_api),
        pipeline_events: pipeline_events.clone(),
        group_gate: group_gate.clone(),
        ephemeral: ephemeral_mgr,
        mdns: mdns_slot.clone(),
        mdns_config: Arc::new(RwLock::new(mdns_config.clone())),
        legacy_mdns: legacy_mdns.clone(),
        nginx: Some(nginx_runtime),
        logs: logs_auth,
    };

    let app = api::router(estado);

    // Mesh: registro local (same-PC) + tarefa de sync em background.
    let mesh_registry_path = if mesh_config.enabled() {
        Some(nervature::mesh_sync::registry_path(&mesh_config))
    } else {
        None
    };
    let mesh_registry_pid = std::process::id();
    let mesh_registry_node_id = mesh_identity.as_ref().map(|i| i.node_id.clone());
    if let (Some(path), Some(identity)) = (mesh_registry_path.as_ref(), mesh_identity.as_ref()) {
        let base_url = mesh_config
            .public_url
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("http://127.0.0.1:{}", args.port));
        let entry = nervature::mesh_sync::LocalRegistryEntry {
            node_id: identity.node_id.clone(),
            name: identity.name.clone(),
            namespace: identity.namespace.clone(),
            base_url,
            pid: mesh_registry_pid,
            started_at: nervature::mesh::now_rfc3339(),
            port: args.port,
        };
        if let Err(e) = nervature::mesh_sync::register_local_entry(path, entry) {
            warn!(error = %e, path = %path.display(), "mesh: falha ao registrar no registry local");
        } else {
            info!(path = %path.display(), "mesh: registrado no registry local");
        }
    }

    let mut mesh_sync_task = if mesh_config.enabled() {
        let ctx = nervature::mesh_sync::SyncContext {
            pool: pool.clone(),
            mesh: mesh_config.clone(),
            routes: mesh_routes.clone(),
            gate: group_gate.clone(),
        };
        let rx = encerrar_rx_mesh;
        info!(
            interval_secs = nervature::mesh_sync::DEFAULT_INTERVAL_SECS,
            "mesh sync background enabled"
        );
        Some(tokio::spawn(async move {
            nervature::mesh_sync::run_background(ctx, rx).await;
        }))
    } else {
        drop(encerrar_rx_mesh);
        None
    };

    // Host-group background (settle probe + 5s heartbeat to the leader).
    // Shadow mode in Task 1: maintains election/directory only.
    let mut group_task = if let Some(gate) = group_gate.clone() {
        let http = nervature::mesh_sync::build_http_client(Duration::from_secs(5))
            .unwrap_or_else(|_| reqwest::Client::new());
        let gctx = nervature::mesh_group::GroupBackgroundContext {
            pool: pool.clone(),
            mesh: mesh_config.clone(),
            gate,
            http,
            self_public_url: mesh_self_public_url.clone(),
            shutdown: encerrar_rx_group,
        };
        info!(
            settle_secs = nervature::mesh_group::SETTLE_WINDOW.as_secs(),
            heartbeat_secs = nervature::mesh_group::HEARTBEAT_INTERVAL.as_secs(),
            "mesh host group background enabled"
        );
        Some(tokio::spawn(async move {
            nervature::mesh_group::run_group_background(gctx).await;
        }))
    } else {
        drop(encerrar_rx_group);
        None
    };

    let endereco = format!("0.0.0.0:{}", args.port);
    let listener = tokio::net::TcpListener::bind(&endereco).await?;
    tracing::info!("nervature ouvindo in http://{}", endereco);

    // bind → announce → serve: a porta anunciada é a real do listener, não --port.
    let announced_port = listener.local_addr()?.port();
    if managed_mdns {
        info!(
            names = mdns_config.names.len(),
            domain = %mdns_config.domain.trim(),
            address = %mdns_config.address.trim(),
            "mdns gerenciado configurado"
        );
        // Gate em `enabled` (já é `managed_mdns`): bloco ausente/desligado nunca chama o caminho A
        // e portanto não gera warn na config legada.
        if mdns.announce_addresses(&mdns_config).is_ok() {
            info!(
                names = mdns_config.names.len(),
                domain = %mdns_config.domain.trim(),
                "mdns gerenciado anunciado"
            );
        }
    } else {
        info!(backend = %args.mdns_backend, name = %mdns_name, "mdns configurado");
        if mdns.announce(&mdns_name, announced_port).is_ok() {
            info!(backend = %args.mdns_backend, port = announced_port, "mdns anunciado");
            // Guarda o dono legado para o reload devolver o mDNS quando o bloco desligar.
            if mdns_kind != BackendKind::None {
                if let Ok(mut slot) = legacy_mdns.write() {
                    *slot = Some(LegacyMdns {
                        manager: mdns.clone(),
                        kind: mdns_kind,
                        name: mdns_name.clone(),
                        port: announced_port,
                    });
                }
            }
        }
    }
    // Falha de runtime já tem warn estruturado em src/mdns.rs; o serve segue.

    // E4 — o proxy transparente sobe JUNTO (decisao do usuario: "sempre ligado"). Ele escuta
    // numa porta propria e e' o alvo dos nomes de servico que devem ser interceptados.
    let proxy_task = if args.proxy_config.trim().is_empty() {
        info!("proxy transparente desligado (sem --proxy-config)");
        None
    } else {
        let cfg = proxy::ProxyConfig::carregar(PathBuf::from(&args.proxy_config).as_path())?;
        let servicos = cfg.destinations.len();
        let bypass = cfg.bypass.ingress.len() + cfg.bypass.egress.len() + cfg.bypass.services.len();
        // Portas a escutar: a `listen_port` (alvo por Host) MAIS uma por destino declarado
        // em `ports` (alvo por porta, para quando o cliente pede `proxy:9090`).
        let portas = cfg.portas();
        let estado_proxy = proxy_server::ProxyState::novo(pool.clone(), cfg);

        let mut listeners = Vec::new();
        for p in &portas {
            let end = format!("0.0.0.0:{p}");
            listeners.push(tokio::net::TcpListener::bind(&end).await?);
        }
        info!(
            ?portas,
            servicos,
            regras_bypass = bypass,
            "proxy transparente ouvindo (E4)"
        );

        let encerrar_proxy = encerrar_tx.clone();
        let (parar_tx, parar_rx) = tokio::sync::watch::channel(false);
        let shutdown_proxy = async move {
            wait_shutdown().await;
            let _ = parar_tx.send(true);
            let _ = encerrar_proxy.send(true);
        };

        Some(tokio::spawn(async move {
            let mut tarefas = Vec::new();
            for listener in listeners {
                let estado = estado_proxy.clone();
                // `watch` em vez de clonar o future: um sinal, N listeners.
                let mut parar = parar_rx.clone();
                tarefas.push(tokio::spawn(async move {
                    let app = proxy_server::router(estado)
                        .into_make_service_with_connect_info::<std::net::SocketAddr>();
                    let aguardar = async move {
                        let _ = parar.changed().await;
                    };
                    if let Err(e) = axum::serve(listener, app)
                        .with_graceful_shutdown(aguardar)
                        .await
                    {
                        tracing::error!("listener do proxy encerrado com erro: {e}");
                    }
                }));
            }
            // O sinal de shutdown roda em paralelo; quando ele vier, os listeners param.
            let _ = shutdown_proxy.await;
            for t in tarefas {
                let _ = t.await;
            }
        }))
    };

    // Opcao B — o TPROXY pode rodar no proprio hub. Sempre atras da flag: sem
    // alvos o boot nao cria task nem listener, entao o hub fica como antes.
    let gateway_task =
        if !gateway::gateway_boot_enabled(&args.gateway_targets, &args.gateway_capture) {
            info!("gateway TPROXY desligado (sem --gateway-targets/--gateway-capture)");
            None
        } else {
            let cfg = gateway::GatewayConfig::from_flags(
                &args.gateway_targets,
                capture_rules,
                args.gateway_listen_port,
            )
            .map_err(|erro| anyhow::anyhow!(erro))?;
            // Mesmo pool/store do caminho OTel: nada de segundo pool para spans.
            let store = nervature::spanstore::SpanStore::new(pool.clone());
            let shutdown_gateway = encerrar_tx.subscribe();
            Some(tokio::spawn(async move {
                if let Err(e) = gateway::serve(
                    nervature::platform::PlatformAdapter::default(),
                    cfg,
                    store,
                    shutdown_gateway,
                )
                .await
                {
                    tracing::error!("gateway TPROXY encerrado com erro: {e}");
                }
            }))
        };

    let encerrar_http = encerrar_tx.clone();
    let shutdown = async move {
        wait_shutdown().await;
        // Shutdown comecou: o /ready cai para 503 antes de qualquer drenagem.
        api::set_ready(false);
        let _ = encerrar_http.send(true);
    };

    // Boot completo (scheduler, journal e workers no ar): so agora o /ready pode dizer 200.
    api::set_ready(true);

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await?;

    // Uma única retirada explícita; Drop depois é no-op (estado Disabled).
    mdns.withdraw();
    // O reload pode ter criado um manager novo em runtime: retira também o dono atual do slot
    // (se for o mesmo do boot, o segundo withdraw é no-op).
    if let Ok(slot) = mdns_slot.read() {
        if let Some(managed) = slot.as_ref() {
            managed.withdraw();
        }
    }

    info!("servidor http encerrado; aguardando deliveries in voo (until 15s)");
    let _ = encerrar_tx.send(true);

    // O worker observa o mesmo sinal; aqui só aguardamos a saída antes de encerrar o processo.
    match tokio::time::timeout(Duration::from_secs(5), pipeline_worker.shutdown()).await {
        Ok(_) => info!("pipeline worker encerrado"),
        Err(_) => warn!("timeout aguardando pipeline worker"),
    }
    match tokio::time::timeout(Duration::from_secs(5), pipeline_delivery.shutdown()).await {
        Ok(_) => info!("pipeline delivery worker encerrado"),
        Err(_) => warn!("timeout aguardando pipeline delivery worker"),
    }

    match tokio::time::timeout(Duration::from_secs(15), &mut dispatcher_task).await {
        Ok(_) => info!("dispatcher encerrado without deliveries in voo"),
        Err(_) => {
            warn!("timeout aguardando deliveries in voo; abortando dispatcher");
            dispatcher_task.abort();
            let _ = dispatcher_task.await;
        }
    }

    retention_task.abort();
    chat_retention_task.abort();
    if let Some(tarefa) = backup_task {
        tarefa.abort();
    }
    // O scheduler desliga pelo mesmo `encerrar_tx.send(true)` que o dispatcher: o laço ve o `true`
    // e sai. Aqui só aguardamos a task terminar — e, se não sair, abortamos, como no dispatcher.
    match tokio::time::timeout(Duration::from_secs(5), &mut scheduler_task).await {
        Ok(_) => info!("scheduler encerrado"),
        Err(_) => {
            warn!("timeout aguardando scheduler; abortando");
            scheduler_task.abort();
            let _ = scheduler_task.await;
        }
    }

    // O proxy encerrou junto do http (mesmo `encerrar_tx`); so' aguardamos a task sair.
    if let Some(tarefa) = proxy_task {
        let _ = tokio::time::timeout(Duration::from_secs(5), tarefa).await;
    }

    if let Some(tarefa) = gateway_task {
        match tokio::time::timeout(Duration::from_secs(5), tarefa).await {
            Ok(_) => info!("gateway TPROXY encerrado"),
            Err(_) => warn!("timeout aguardando gateway TPROXY; abortando"),
        }
    }

    if let Some(ref mut tarefa) = mesh_sync_task {
        match tokio::time::timeout(Duration::from_secs(5), &mut *tarefa).await {
            Ok(_) => info!("mesh sync encerrado"),
            Err(_) => {
                warn!("timeout aguardando mesh sync; abortando");
                tarefa.abort();
                let _ = tarefa.await;
            }
        }
    }

    if let Some(ref mut tarefa) = group_task {
        match tokio::time::timeout(Duration::from_secs(5), &mut *tarefa).await {
            Ok(_) => info!("mesh host group encerrado"),
            Err(_) => {
                warn!("timeout aguardando mesh host group; abortando");
                tarefa.abort();
                let _ = tarefa.await;
            }
        }
    }

    // Fecha o journal DEPOIS dos waits acima: dispatcher, pipeline e scheduler podem publicar
    // enquanto desligam, e essas mensagens precisam chegar ao arquivo. Com o canal fechado o
    // writer drena o buffer e sai; publicações posteriores são ignoradas (contadores em zero).
    if let Some(hub) = journal_close {
        hub.close_journal();
    }
    if let Some(mut tarefa) = journal_task {
        match tokio::time::timeout(Duration::from_secs(5), &mut tarefa).await {
            Ok(_) => info!("stream journal writer encerrado"),
            Err(_) => {
                warn!("timeout aguardando stream journal writer; abortando");
                tarefa.abort();
                let _ = tarefa.await;
            }
        }
    }

    if let (Some(path), Some(node_id)) =
        (mesh_registry_path.as_ref(), mesh_registry_node_id.as_ref())
    {
        if let Err(e) =
            nervature::mesh_sync::unregister_local_entry(path, node_id, mesh_registry_pid)
        {
            warn!(error = %e, path = %path.display(), "mesh: falha ao remover registro local");
        } else {
            info!(path = %path.display(), "mesh: registro local removido");
        }
    }

    let returned = db::recover_delivering(&pool).await.unwrap_or(0);
    info!("encerrando: {} deliveries returned para pending", returned);

    // `OtelGuard::drop()` faz o flush, inclusive em retornos antecipados por `?`.
    drop(otel_guard);

    Ok(())
}

async fn wait_shutdown() {
    let mut finish = signal(SignalKind::terminate()).expect("instalando handler of SIGTERM");
    let mut interromper = signal(SignalKind::interrupt()).expect("instalando handler of SIGINT");

    tokio::select! {
        _ = finish.recv() => info!("SIGTERM received, encerrando"),
        _ = interromper.recv() => info!("SIGINT received, encerrando"),
    }
}

#[cfg(test)]
mod zero_token_tests {
    use super::resolve_local_mesh_token;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn flag_wins_without_touching_disk() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let db = dir.path().join("state").join("nervature.db");
        let token_file = dir.path().join("state").join("mesh-token");

        // ANTES: no file exists; DURANTE: flag resolves; DEPOIS: still no file.
        assert!(!token_file.exists());
        let resolved = resolve_local_mesh_token("  flag-token  ", &db, false);
        assert_eq!(resolved.as_deref(), Some("flag-token"));
        assert!(!token_file.exists(), "flag must not create the token file");

        // Existing file stays byte-identical when the flag wins.
        std::fs::create_dir_all(token_file.parent().expect("parent")).expect("mkdir");
        std::fs::write(&token_file, "file-token\n").expect("seed token file");
        let resolved = resolve_local_mesh_token("flag-token", &db, false);
        assert_eq!(resolved.as_deref(), Some("flag-token"));
        assert_eq!(
            std::fs::read_to_string(&token_file).expect("read back"),
            "file-token\n"
        );
    }

    #[test]
    fn existing_token_file_is_reused_trimmed() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let db = dir.path().join("nervature.db");
        let token_file = dir.path().join("mesh-token");
        std::fs::write(&token_file, "  existing-token\n").expect("seed token file");

        let resolved = resolve_local_mesh_token("", &db, false);
        assert_eq!(resolved.as_deref(), Some("existing-token"));
        assert_eq!(
            std::fs::read_to_string(&token_file).expect("read back"),
            "  existing-token\n",
            "reuse must not rewrite the file"
        );
    }

    #[test]
    fn missing_token_file_is_created_0600_and_reused_on_second_boot() {
        let dir = tempfile::tempdir().expect("tmpdir");
        // Parent dir does not exist yet: boot must create it (clean-install path).
        let db = dir.path().join("state").join("nervature.db");
        let token_file = dir.path().join("state").join("mesh-token");
        assert!(!token_file.exists());

        let first = resolve_local_mesh_token("", &db, false).expect("auto-provisioned token");
        assert!(
            !first.trim().is_empty(),
            "generated token must be non-empty"
        );
        assert!(
            first.len() >= 32,
            "generated token must carry >=128 bits: {}",
            first.len()
        );
        assert!(token_file.exists(), "token file created beside the db");
        let mode = std::fs::metadata(&token_file)
            .expect("metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "token file must be 0600");
        assert_eq!(
            std::fs::read_to_string(&token_file)
                .expect("read back")
                .trim(),
            first
        );

        let second = resolve_local_mesh_token("", &db, false).expect("reused token");
        assert_eq!(second, first, "second boot reuses the same token");
    }

    #[test]
    fn empty_token_file_is_replaced_with_a_generated_token() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let db = dir.path().join("nervature.db");
        let token_file = dir.path().join("mesh-token");
        std::fs::write(&token_file, "  \n").expect("seed empty token file");

        let resolved = resolve_local_mesh_token("", &db, false).expect("generated token");
        assert!(!resolved.trim().is_empty());
        assert_eq!(
            std::fs::read_to_string(&token_file)
                .expect("read back")
                .trim(),
            resolved
        );
        let mode = std::fs::metadata(&token_file)
            .expect("metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "replaced token file must be 0600");
    }

    #[test]
    fn opt_out_neither_creates_nor_reads_token_file() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let db = dir.path().join("state").join("nervature.db");
        let token_file = dir.path().join("state").join("mesh-token");

        let resolved = resolve_local_mesh_token("", &db, true);
        assert_eq!(resolved, None);
        assert!(!token_file.exists(), "opt-out must not create the file");

        std::fs::create_dir_all(token_file.parent().expect("parent")).expect("mkdir");
        std::fs::write(&token_file, "file-token\n").expect("seed token file");
        let resolved = resolve_local_mesh_token("", &db, true);
        assert_eq!(resolved, None, "opt-out must not read the file");
        assert_eq!(
            std::fs::read_to_string(&token_file).expect("read back"),
            "file-token\n"
        );
    }

    #[test]
    fn unwritable_token_location_fails_soft_to_none() {
        let dir = tempfile::tempdir().expect("tmpdir");
        // Parent path is a regular file: creating the token beside the db must fail soft.
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, "not a directory").expect("seed blocker file");
        let db = blocker.join("nervature.db");

        let resolved = resolve_local_mesh_token("", &db, false);
        assert_eq!(
            resolved, None,
            "write failure boots without token, never crashes"
        );
    }

    #[test]
    fn bare_db_name_never_pairs_into_cwd() {
        // ANTES: snapshot of the cwd token file.
        let before = std::path::Path::new("mesh-token").exists();
        // `event-hub.db` (parent "") and `./event-hub.db` (parent ".") have no
        // real directory: no read, no generation, no write into the cwd.
        for db in ["event-hub.db", "./event-hub.db"] {
            assert_eq!(
                resolve_local_mesh_token("", std::path::Path::new(db), false),
                None,
                "bare --db must not auto-pair ({db})"
            );
        }
        // DEPOIS: nothing was created in the cwd.
        assert_eq!(
            std::path::Path::new("mesh-token").exists(),
            before,
            "bare --db must never write mesh-token into the cwd"
        );
    }
}
