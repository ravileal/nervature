//! Descoberta mDNS opcional do hub.
//!
//! Configuração inválida é erro de boot (`exit 3`); falha de runtime é aviso
//! estruturado e o hub continua servindo. Nenhum subprocess no backend `none`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendKind {
    None,
    Avahi,
    Bonjour,
    Fake,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Disabled,
    Active,
    Failed,
}

#[derive(Debug)]
pub enum MdnsError {
    Config(String),
    Runtime {
        backend: &'static str,
        message: String,
    },
}

impl MdnsError {
    pub fn exit_code(&self) -> i32 {
        match self {
            MdnsError::Config(_) => 3,
            MdnsError::Runtime { .. } => 4,
        }
    }
}

impl std::fmt::Display for MdnsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MdnsError::Config(message) => write!(f, "config: {message}"),
            MdnsError::Runtime { backend, message } => write!(f, "runtime[{backend}]: {message}"),
        }
    }
}

impl std::error::Error for MdnsError {}

impl BackendKind {
    /// Seleção explícita: backend pedido sem a feature Cargo é erro de config.
    pub fn parse(value: &str) -> Result<Self, MdnsError> {
        match value {
            "none" => Ok(BackendKind::None),
            "fake" => Ok(BackendKind::Fake),
            #[cfg(feature = "mdns-avahi")]
            "avahi" => Ok(BackendKind::Avahi),
            #[cfg(not(feature = "mdns-avahi"))]
            "avahi" => Err(MdnsError::Config(
                "backend avahi requer a feature mdns-avahi".to_string(),
            )),
            #[cfg(feature = "mdns-bonjour")]
            "bonjour" => Ok(BackendKind::Bonjour),
            #[cfg(not(feature = "mdns-bonjour"))]
            "bonjour" => Err(MdnsError::Config(
                "backend bonjour requer a feature mdns-bonjour".to_string(),
            )),
            other => Err(MdnsError::Config(format!("backend desconhecido: {other}"))),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            BackendKind::None => "none",
            BackendKind::Avahi => "avahi",
            BackendKind::Bonjour => "bonjour",
            BackendKind::Fake => "fake",
        }
    }
}

/// Precedência fixa: flag > mesh.name > hostname; rótulo mDNS até 63 bytes.
pub fn resolve_name(flag: Option<&str>, mesh_name: Option<&str>) -> Result<String, MdnsError> {
    let name = flag
        .or(mesh_name)
        .map(str::to_string)
        .unwrap_or_else(|| std::env::var("HOSTNAME").unwrap_or_else(|_| "nervature".to_string()));
    if name.is_empty() || name.len() > 63 {
        return Err(MdnsError::Config(format!(
            "nome mDNS deve ter 1..63 bytes: {name}"
        )));
    }
    Ok(name)
}

pub trait Backend: Send + Sync {
    fn kind(&self) -> BackendKind;
    fn announce(&self, name: &str, port: u16) -> Result<(), MdnsError>;
    /// Encerramento explícito: SIGTERM → 1s → SIGKILL + wait.
    fn withdraw(&self);
    /// Melhor esforço sem await: só sinaliza (usado no Drop e em Failed).
    fn cleanup(&self);
}

struct NoneBackend;

impl Backend for NoneBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::None
    }

    fn announce(&self, _name: &str, _port: u16) -> Result<(), MdnsError> {
        Ok(())
    }

    fn withdraw(&self) {}

    fn cleanup(&self) {}
}

/// Backend de teste: registra a ordem das chamadas.
pub struct FakeBackend {
    events: Arc<Mutex<Vec<String>>>,
    fail: bool,
}

impl FakeBackend {
    pub fn new(fail: bool) -> Self {
        Self {
            events: Arc::new(Mutex::new(Vec::new())),
            fail,
        }
    }

    pub fn events(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn record(&self, event: String) {
        self.events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(event);
    }
}

impl Backend for FakeBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Fake
    }

    fn announce(&self, name: &str, port: u16) -> Result<(), MdnsError> {
        self.record(format!("announce:{name}:{port}"));
        if self.fail {
            return Err(MdnsError::Runtime {
                backend: "fake",
                message: "spawn inexistente".to_string(),
            });
        }
        Ok(())
    }

    fn withdraw(&self) {
        self.record("withdraw".to_string());
    }

    fn cleanup(&self) {
        self.record("cleanup".to_string());
    }
}

/// Backend de subprocess para avahi/bonjour (compilado só com a feature).
#[cfg(any(feature = "mdns-avahi", feature = "mdns-bonjour"))]
struct ProcessBackend {
    kind: BackendKind,
    command: &'static str,
    args: Vec<String>,
    child: Mutex<Option<std::process::Child>>,
}

#[cfg(any(feature = "mdns-avahi", feature = "mdns-bonjour"))]
impl ProcessBackend {
    fn new(kind: BackendKind) -> Self {
        let (command, args) = match kind {
            BackendKind::Avahi => (
                "avahi-publish",
                vec!["-s".to_string(), "_http._tcp".to_string()],
            ),
            BackendKind::Bonjour => (
                "dns-sd",
                vec!["-R".to_string(), "_http._tcp".to_string(), ".".to_string()],
            ),
            _ => unreachable!("ProcessBackend só para avahi/bonjour"),
        };
        Self {
            kind,
            command,
            args,
            child: Mutex::new(None),
        }
    }

    fn signal_term(child: &std::process::Child) {
        let _ = std::process::Command::new("kill")
            .arg("-TERM")
            .arg(child.id().to_string())
            .status();
    }
}

#[cfg(any(feature = "mdns-avahi", feature = "mdns-bonjour"))]
impl Backend for ProcessBackend {
    fn kind(&self) -> BackendKind {
        self.kind
    }

    fn announce(&self, name: &str, port: u16) -> Result<(), MdnsError> {
        let mut args = self.args.clone();
        args.push(name.to_string());
        args.push(port.to_string());
        let child = std::process::Command::new(self.command)
            .args(&args)
            .spawn()
            .map_err(|err| MdnsError::Runtime {
                backend: self.kind.as_str(),
                message: err.to_string(),
            })?;
        *self
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(child);
        Ok(())
    }

    fn withdraw(&self) {
        let mut guard = self
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(mut child) = guard.take() else {
            return;
        };
        Self::signal_term(&child);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
        while std::time::Instant::now() < deadline {
            match child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) => std::thread::sleep(std::time::Duration::from_millis(50)),
                Err(_) => break,
            }
        }
        let _ = child.kill();
        let _ = child.wait();
    }

    fn cleanup(&self) {
        let guard = self
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(child) = guard.as_ref() {
            Self::signal_term(child);
        }
    }
}

struct Inner {
    backend: Box<dyn Backend>,
    state: Mutex<State>,
    spawns: AtomicUsize,
    events: Mutex<Vec<String>>,
}

pub struct MdnsManager {
    inner: Arc<Inner>,
}

impl MdnsManager {
    pub fn new(kind: BackendKind) -> Result<Self, MdnsError> {
        let backend: Box<dyn Backend> = match kind {
            BackendKind::None => Box::new(NoneBackend),
            BackendKind::Fake => Box::new(FakeBackend::new(false)),
            #[cfg(feature = "mdns-avahi")]
            BackendKind::Avahi => Box::new(ProcessBackend::new(BackendKind::Avahi)),
            #[cfg(feature = "mdns-bonjour")]
            BackendKind::Bonjour => Box::new(ProcessBackend::new(BackendKind::Bonjour)),
            #[cfg(not(feature = "mdns-avahi"))]
            BackendKind::Avahi => {
                return Err(MdnsError::Config(
                    "backend avahi requer a feature mdns-avahi".to_string(),
                ))
            }
            #[cfg(not(feature = "mdns-bonjour"))]
            BackendKind::Bonjour => {
                return Err(MdnsError::Config(
                    "backend bonjour requer a feature mdns-bonjour".to_string(),
                ))
            }
        };
        Ok(Self::with_backend(backend))
    }

    pub fn with_backend(backend: Box<dyn Backend>) -> Self {
        Self {
            inner: Arc::new(Inner {
                backend,
                state: Mutex::new(State::Disabled),
                spawns: AtomicUsize::new(0),
                events: Mutex::new(Vec::new()),
            }),
        }
    }

    pub fn state(&self) -> State {
        *self
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn spawn_count(&self) -> usize {
        self.inner.spawns.load(Ordering::SeqCst)
    }

    pub fn events(&self) -> Vec<String> {
        self.inner
            .events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn record(&self, event: &str) {
        self.inner
            .events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(event.to_string());
    }

    pub fn announce(&self, name: &str, port: u16) -> Result<(), MdnsError> {
        let kind = self.inner.backend.kind();
        if kind == BackendKind::None {
            self.record("announce:none");
            return Ok(());
        }
        if matches!(kind, BackendKind::Avahi | BackendKind::Bonjour) {
            self.inner.spawns.fetch_add(1, Ordering::SeqCst);
        }
        self.record(&format!("announce:{name}:{port}"));
        match self.inner.backend.announce(name, port) {
            Ok(()) => {
                *self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = State::Active;
                Ok(())
            }
            Err(err) => {
                self.inner.backend.cleanup();
                self.record("cleanup");
                *self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = State::Failed;
                Err(err)
            }
        }
    }

    pub fn withdraw(&self) {
        if self.state() != State::Active {
            return;
        }
        self.inner.backend.withdraw();
        self.record("withdraw");
        *self
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = State::Disabled;
    }
}

impl Drop for MdnsManager {
    fn drop(&mut self) {
        if self.state() == State::Active {
            // Sem await sob cancelamento: só sinaliza, não espera.
            self.inner.backend.cleanup();
            self.record("cleanup");
        }
    }
}
