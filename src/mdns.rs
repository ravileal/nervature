//! Descoberta mDNS opcional do hub.
//!
//! Config inválida é erro de boot; falha de runtime é `tracing::warn!` e o hub
//! continua. `none` não cria subprocess. Fake existe só com a feature de teste.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendKind {
    None,
    Avahi,
    Bonjour,
    #[cfg(feature = "mdns-fake")]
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
    /// Estado inválido para a operação: aviso, nunca `exit 3`.
    InvalidState(String),
    Runtime {
        backend: &'static str,
        message: String,
    },
}

impl MdnsError {
    pub fn message(&self) -> &str {
        match self {
            MdnsError::Config(message) => message,
            MdnsError::InvalidState(message) => message,
            MdnsError::Runtime { message, .. } => message,
        }
    }
}

impl std::fmt::Display for MdnsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MdnsError::Config(message) => write!(f, "config: {message}"),
            MdnsError::InvalidState(message) => write!(f, "invalid-state: {message}"),
            MdnsError::Runtime { backend, message } => write!(f, "runtime[{backend}]: {message}"),
        }
    }
}

impl std::error::Error for MdnsError {}

impl BackendKind {
    /// Backend pedido sem a feature Cargo correspondente é erro de config.
    pub fn parse(value: &str) -> Result<Self, MdnsError> {
        match value {
            "none" => Ok(BackendKind::None),
            #[cfg(feature = "mdns-fake")]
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
            #[cfg(feature = "mdns-fake")]
            BackendKind::Fake => "fake",
        }
    }
}

/// HOSTNAME (Unix) → COMPUTERNAME (Windows) → comando `hostname` → "nervature".
fn system_hostname() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .ok()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .and_then(|output| String::from_utf8(output.stdout).ok())
                .map(|name| name.trim().to_string())
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| "nervature".to_string())
        })
}

/// Precedência fixa: flag > mesh.name > hostname; rótulo mDNS até 63 bytes.
pub fn resolve_name(flag: Option<&str>, mesh_name: Option<&str>) -> Result<String, MdnsError> {
    let name = flag
        .or(mesh_name)
        .map(str::to_string)
        .unwrap_or_else(system_hostname);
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
    /// Encerramento explícito: TERM → 1s → `start_kill()` + wait.
    fn withdraw(&self);
    /// Limpeza do caminho `Failed`: mesma sequência completa de `withdraw`.
    fn cleanup(&self);
    /// `Drop`: melhor esforço sem await, só sinaliza.
    fn signal_only(&self);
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

    fn signal_only(&self) {}
}

/// Backend de teste (feature `mdns-fake`): registra a ordem das chamadas.
#[cfg(feature = "mdns-fake")]
pub struct FakeBackend {
    events: Arc<Mutex<Vec<String>>>,
    fail: bool,
}

#[cfg(feature = "mdns-fake")]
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

    fn record(&self, event: &str) {
        self.events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(event.to_string());
    }
}

#[cfg(feature = "mdns-fake")]
impl Backend for FakeBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Fake
    }

    fn announce(&self, name: &str, port: u16) -> Result<(), MdnsError> {
        self.record(&format!("announce:{name}:{port}"));
        if self.fail {
            return Err(MdnsError::Runtime {
                backend: "fake",
                message: "spawn inexistente".to_string(),
            });
        }
        Ok(())
    }

    fn withdraw(&self) {
        self.record("withdraw");
    }

    fn cleanup(&self) {
        self.record("cleanup:term:1s:kill:wait");
    }

    fn signal_only(&self) {
        self.record("signal_only");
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

    /// TERM externo (sem dependência nova); com handle, KILL usa `Child::kill()`.
    fn terminate(child: &mut std::process::Child, wait: bool) {
        let _ = std::process::Command::new("kill")
            .arg("-TERM")
            .arg(child.id().to_string())
            .status();
        if !wait {
            return;
        }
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
        if let Some(child) = guard.as_mut() {
            Self::terminate(child, true);
        }
        *guard = None;
    }

    fn cleanup(&self) {
        let mut guard = self
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(child) = guard.as_mut() {
            Self::terminate(child, true);
        }
        *guard = None;
    }

    fn signal_only(&self) {
        let guard = self
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(child) = guard.as_ref() {
            let _ = std::process::Command::new("kill")
                .arg("-TERM")
                .arg(child.id().to_string())
                .status();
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
            #[cfg(feature = "mdns-fake")]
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

    fn set_state(&self, state: State) {
        *self
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = state;
    }

    pub fn announce(&self, name: &str, port: u16) -> Result<(), MdnsError> {
        let kind = self.inner.backend.kind();
        let current = self.state();
        if current != State::Disabled {
            // Erro de programação: aviso, nunca `exit 3`.
            let err = MdnsError::InvalidState(format!(
                "announce permitido somente em Disabled, estado atual: {current:?}"
            ));
            tracing::warn!(
                backend = kind.as_str(),
                error = err.message(),
                "mdns invalid state"
            );
            self.record(&format!("warn:{}:{}", kind.as_str(), err.message()));
            return Err(err);
        }
        if kind == BackendKind::None {
            self.record("announce:none");
            return Ok(());
        }
        self.record(&format!("announce:{name}:{port}"));
        match self.inner.backend.announce(name, port) {
            Ok(()) => {
                if matches!(kind, BackendKind::Avahi | BackendKind::Bonjour) {
                    self.inner.spawns.fetch_add(1, Ordering::SeqCst);
                }
                self.set_state(State::Active);
                Ok(())
            }
            Err(err) => {
                tracing::warn!(
                    backend = kind.as_str(),
                    error = err.message(),
                    "mdns runtime failure"
                );
                self.record(&format!("warn:{}:{}", kind.as_str(), err.message()));
                self.inner.backend.cleanup();
                self.record("cleanup:term:1s:kill:wait");
                self.set_state(State::Failed);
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
        self.set_state(State::Disabled);
    }
}

/// Constrói o manager; com a feature de teste, permite injetar falha no fake.
#[cfg(feature = "mdns-fake")]
pub fn manager_from_kind(kind: BackendKind, fake_fail: bool) -> Result<MdnsManager, MdnsError> {
    if kind == BackendKind::Fake {
        Ok(MdnsManager::with_backend(Box::new(FakeBackend::new(
            fake_fail,
        ))))
    } else {
        MdnsManager::new(kind)
    }
}

/// Sem a feature de teste, a injeção não existe.
#[cfg(not(feature = "mdns-fake"))]
pub fn manager_from_kind(kind: BackendKind, _fake_fail: bool) -> Result<MdnsManager, MdnsError> {
    MdnsManager::new(kind)
}

impl Drop for MdnsManager {
    fn drop(&mut self) {
        if self.state() == State::Active {
            self.inner.backend.signal_only();
            self.record("signal_only");
        }
    }
}
