//! Plugin Docker do modo `host-docker` do Nginx.
//!
//! O gate é explícito: o plugin só existe quando o nerv **do host** roda com
//! `--nginx-host-mode` **e** `--docker-socket`. Sem os dois, a seleção cai no
//! [`NoOpDockerPlugin`], que recusa toda operação com [`DockerError::Disabled`] —
//! o container `anime2-hub` nunca ganha poder de escrita/recriação no host.
//!
//! O acesso ao Docker é feito pela API (bollard), nunca por `docker compose` em
//! subprocesso. `write_bind_file` é confinado aos roots declarados pelo chamador
//! (o diretório `config_path` validado do stack).

use std::collections::HashMap;
use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;

use bollard::exec::{CreateExecOptions, StartExecOptions};
use bollard::query_parameters::{
    InspectContainerOptionsBuilder, ListContainersOptionsBuilder, RestartContainerOptionsBuilder,
};
use bollard::Docker;

/// Erros estáveis do plugin Docker. `code()` alimenta a API/CLI (`status`/`plan`
/// /`apply`) sem vazar detalhe interno além da mensagem de `Display`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DockerError {
    /// O plugin não está ativo (gate host-only desligado).
    Disabled,
    /// O caminho de bind não é absoluto ou escapa dos roots permitidos.
    PathNotAllowed(PathBuf),
    /// Container do par `compose_project`/`service` não encontrado.
    NotFound { project: String, service: String },
    /// `nginx -t` (ou o comando de validação) falhou.
    ConfigTest(String),
    /// Falha ao escrever o arquivo bindado no host.
    Write(String),
    /// Falha ao recriar/reiniciar o serviço.
    Recreate(String),
    /// Falha ao inspecionar o container via Docker API.
    Inspect(String),
    /// Falha ao executar o comando de validação dentro do container.
    Exec(String),
}

impl DockerError {
    /// Código estável, sem espaços, para contrato de API/CLI.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::PathNotAllowed(_) => "path_not_allowed",
            Self::NotFound { .. } => "not_found",
            Self::ConfigTest(_) => "config_test_failed",
            Self::Write(_) => "write_failed",
            Self::Recreate(_) => "recreate_failed",
            Self::Inspect(_) => "inspect_failed",
            Self::Exec(_) => "exec_failed",
        }
    }
}

impl std::fmt::Display for DockerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disabled => write!(f, "nginx docker plugin disabled"),
            Self::PathNotAllowed(path) => {
                write!(f, "bind path not allowed: {}", path.display())
            }
            Self::NotFound { project, service } => {
                write!(f, "container not found for {project}/{service}")
            }
            Self::ConfigTest(msg) => write!(f, "config test failed: {msg}"),
            Self::Write(msg) => write!(f, "write failed: {msg}"),
            Self::Recreate(msg) => write!(f, "recreate failed: {msg}"),
            Self::Inspect(msg) => write!(f, "inspect failed: {msg}"),
            Self::Exec(msg) => write!(f, "exec failed: {msg}"),
        }
    }
}

impl std::error::Error for DockerError {}

/// Estado observável do container alvo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerInfo {
    pub id: String,
    pub name: String,
    pub running: bool,
}

/// Future boxed para manter o trait dyn-safe (T3 guarda `Arc<dyn DockerControl>`)
/// sem adicionar dependência (bollard é async; `async fn` nativo em trait não é
/// dyn-compatible).
pub type DockerFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Operações de lifecycle exigidas pelo modo `host-docker`.
pub trait DockerControl: Send + Sync {
    /// Descobre o container por projeto+serviço compostos.
    fn inspect<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
    ) -> DockerFuture<'a, Result<ContainerInfo, DockerError>>;

    /// Escreve o conf no arquivo bindado do host, confinado aos roots declarados.
    fn write_bind_file<'a>(
        &'a self,
        path: &'a Path,
        content: &'a str,
    ) -> DockerFuture<'a, Result<(), DockerError>>;

    /// Recria/reinicia o serviço para reler o conf bindado.
    fn recreate<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
    ) -> DockerFuture<'a, Result<(), DockerError>>;

    /// Executa um comando de validação dentro do container; `true` = exit 0.
    fn exec_ok<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
        cmd: &'a [&'a str],
    ) -> DockerFuture<'a, Result<bool, DockerError>>;
}

/// Gate explícito do modo host: os dois flags são obrigatórios.
pub fn host_mode_gate(nginx_host_mode: bool, docker_socket: bool) -> bool {
    nginx_host_mode && docker_socket
}

/// Seleciona o backend do plugin. Só devolve [`HostDockerPlugin`] quando o gate
/// está ligado **e** há cliente Docker; qualquer outro caso é `NoOp`.
pub fn plugin_for(
    nginx_host_mode: bool,
    docker: Option<Docker>,
    allowed_roots: Vec<PathBuf>,
) -> Box<dyn DockerControl> {
    match docker {
        Some(docker) if nginx_host_mode => Box::new(HostDockerPlugin::new(docker, allowed_roots)),
        _ => Box::new(NoOpDockerPlugin),
    }
}

/// Backend default: recusa tudo. É o que o `anime2-hub` (container) recebe.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoOpDockerPlugin;

impl DockerControl for NoOpDockerPlugin {
    fn inspect<'a>(
        &'a self,
        _project: &'a str,
        _service: &'a str,
    ) -> DockerFuture<'a, Result<ContainerInfo, DockerError>> {
        Box::pin(async { Err(DockerError::Disabled) })
    }

    fn write_bind_file<'a>(
        &'a self,
        _path: &'a Path,
        _content: &'a str,
    ) -> DockerFuture<'a, Result<(), DockerError>> {
        Box::pin(async { Err(DockerError::Disabled) })
    }

    fn recreate<'a>(
        &'a self,
        _project: &'a str,
        _service: &'a str,
    ) -> DockerFuture<'a, Result<(), DockerError>> {
        Box::pin(async { Err(DockerError::Disabled) })
    }

    fn exec_ok<'a>(
        &'a self,
        _project: &'a str,
        _service: &'a str,
        _cmd: &'a [&'a str],
    ) -> DockerFuture<'a, Result<bool, DockerError>> {
        Box::pin(async { Err(DockerError::Disabled) })
    }
}

/// Backend real do host: fala com o Docker daemon via API.
pub struct HostDockerPlugin {
    docker: Docker,
    allowed_roots: Vec<PathBuf>,
}

impl HostDockerPlugin {
    pub fn new(docker: Docker, allowed_roots: Vec<PathBuf>) -> Self {
        Self {
            docker,
            allowed_roots,
        }
    }

    pub fn allowed_roots(&self) -> &[PathBuf] {
        &self.allowed_roots
    }

    async fn find_container(
        &self,
        project: &str,
        service: &str,
    ) -> Result<ContainerInfo, DockerError> {
        let mut filters: HashMap<String, Vec<String>> = HashMap::new();
        filters.insert(
            "label".to_string(),
            vec![
                format!("com.docker.compose.project={project}"),
                format!("com.docker.compose.service={service}"),
            ],
        );
        let options = ListContainersOptionsBuilder::new()
            .all(true)
            .filters(&filters)
            .build();

        let containers = self
            .docker
            .list_containers(Some(options))
            .await
            .map_err(|e| DockerError::Inspect(e.to_string()))?;

        let Some(summary) = containers.into_iter().next() else {
            return Err(DockerError::NotFound {
                project: project.to_string(),
                service: service.to_string(),
            });
        };

        let id = summary.id.unwrap_or_default();
        let name = summary
            .names
            .unwrap_or_default()
            .into_iter()
            .next()
            .map(|n| n.trim_start_matches('/').to_string())
            .unwrap_or_else(|| id.clone());

        let running = self
            .docker
            .inspect_container(&id, Some(InspectContainerOptionsBuilder::new().build()))
            .await
            .map_err(|e| DockerError::Inspect(e.to_string()))?
            .state
            .and_then(|state| state.running)
            .unwrap_or(false);

        Ok(ContainerInfo { id, name, running })
    }

    async fn exec_status(&self, container: &str, cmd: &[&str]) -> Result<bool, DockerError> {
        let created = self
            .docker
            .create_exec(
                container,
                CreateExecOptions {
                    cmd: Some(cmd.iter().map(|c| c.to_string()).collect()),
                    attach_stdout: Some(false),
                    attach_stderr: Some(false),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| DockerError::Exec(e.to_string()))?;

        self.docker
            .start_exec(
                &created.id,
                Some(StartExecOptions {
                    detach: true,
                    ..Default::default()
                }),
            )
            .await
            .map_err(|e| DockerError::Exec(e.to_string()))?;

        // `detach` retorna na hora; o exit code só aparece quando Running=false.
        for _ in 0..50 {
            let inspected = self
                .docker
                .inspect_exec(&created.id)
                .await
                .map_err(|e| DockerError::Exec(e.to_string()))?;
            if inspected.running == Some(false) {
                return Ok(inspected.exit_code == Some(0));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        Err(DockerError::Exec(format!(
            "exec did not finish in time: {}",
            cmd.join(" ")
        )))
    }
}

impl DockerControl for HostDockerPlugin {
    fn inspect<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
    ) -> DockerFuture<'a, Result<ContainerInfo, DockerError>> {
        Box::pin(self.find_container(project, service))
    }

    fn write_bind_file<'a>(
        &'a self,
        path: &'a Path,
        content: &'a str,
    ) -> DockerFuture<'a, Result<(), DockerError>> {
        Box::pin(async move {
            validate_bind_path(path, &self.allowed_roots)?;
            tokio::fs::write(path, content)
                .await
                .map_err(|e| DockerError::Write(format!("{}: {e}", path.display())))
        })
    }

    fn recreate<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
    ) -> DockerFuture<'a, Result<(), DockerError>> {
        Box::pin(async move {
            let info = self.find_container(project, service).await?;
            // O conf é bind mount: reiniciar o container basta para reler o arquivo.
            // Nada de `docker compose` por subprocesso (regra da spec).
            self.docker
                .restart_container(
                    &info.id,
                    Some(RestartContainerOptionsBuilder::new().t(10).build()),
                )
                .await
                .map_err(|e| DockerError::Recreate(e.to_string()))
        })
    }

    fn exec_ok<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
        cmd: &'a [&'a str],
    ) -> DockerFuture<'a, Result<bool, DockerError>> {
        Box::pin(async move {
            let info = self.find_container(project, service).await?;
            self.exec_status(&info.id, cmd).await
        })
    }
}

/// Confina o caminho de escrita aos roots declarados, sem depender de o arquivo
/// existir (normalização léxica, não `canonicalize`).
pub fn validate_bind_path(path: &Path, roots: &[PathBuf]) -> Result<(), DockerError> {
    if !path.is_absolute() {
        return Err(DockerError::PathNotAllowed(path.to_path_buf()));
    }
    let normalized = normalize_lexically(path)?;

    for root in roots {
        if !root.is_absolute() {
            continue;
        }
        let Ok(root_norm) = normalize_lexically(root) else {
            continue;
        };
        if normalized != root_norm && normalized.starts_with(&root_norm) {
            return Ok(());
        }
    }

    Err(DockerError::PathNotAllowed(path.to_path_buf()))
}

fn normalize_lexically(path: &Path) -> Result<PathBuf, DockerError> {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::RootDir => out.push(Path::new("/")),
            Component::CurDir => {}
            Component::Normal(part) => out.push(part),
            Component::ParentDir => {
                if !out.pop() {
                    return Err(DockerError::PathNotAllowed(path.to_path_buf()));
                }
            }
            // Prefix em Unix não ocorre; rejeitar é o lado seguro.
            Component::Prefix(_) => {
                return Err(DockerError::PathNotAllowed(path.to_path_buf()));
            }
        }
    }
    Ok(out)
}

/// Fluxo único de aplicação do conf: inspeciona, escreve, valida com
/// `nginx -t`, recria e valida de novo. Qualquer passo que falhe aborta o
/// restante (o rollback em si é do T6, que usa o resultado deste contrato).
pub async fn apply_bind_conf(
    docker: &dyn DockerControl,
    project: &str,
    service: &str,
    config_path: &Path,
    content: &str,
    test_cmd: &[&str],
) -> Result<(), DockerError> {
    docker.inspect(project, service).await?;
    docker.write_bind_file(config_path, content).await?;

    if !docker.exec_ok(project, service, test_cmd).await? {
        return Err(DockerError::ConfigTest(format!(
            "{} failed before recreate",
            test_cmd.join(" ")
        )));
    }

    docker.recreate(project, service).await?;

    if !docker.exec_ok(project, service, test_cmd).await? {
        return Err(DockerError::ConfigTest(format!(
            "{} failed after recreate",
            test_cmd.join(" ")
        )));
    }

    Ok(())
}
