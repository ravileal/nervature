//! Descoberta mDNS opcional do hub.
//!
//! Config inválida é erro de boot; falha de runtime é `tracing::warn!` e o hub
//! continua. `none` não cria subprocess. Fake existe só com a feature de teste.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::routes::MdnsConfig;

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
    /// Publica `<name>.<domain>` como registro A, no IP injetado pela config.
    ///
    /// O default falha fechado: o backend SRV legado (ou qualquer backend sem
    /// suporte) nunca vira dono dos registros A por acidente.
    fn announce_address(
        &self,
        _name: &str,
        _domain: &str,
        _address: &str,
    ) -> Result<(), MdnsError> {
        Err(MdnsError::InvalidState(
            "backend sem suporte a registros A".to_string(),
        ))
    }
    /// Encerra só o publisher de `name` (nome removido do bloco no reload).
    ///
    /// O default é no-op: backend sem registros A nunca é chamado por esse caminho.
    fn withdraw_address(&self, _name: &str) {}
    /// Saúde do publisher para o watchdog. Backend que não inspeciona filho assume vivo.
    fn publisher_alive(&self, _name: &str) -> bool {
        true
    }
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

    fn announce_address(
        &self,
        _name: &str,
        _domain: &str,
        _address: &str,
    ) -> Result<(), MdnsError> {
        Ok(())
    }

    fn withdraw_address(&self, _name: &str) {}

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

    fn withdraw_address(&self, name: &str) {
        self.record(&format!("withdraw_address:{name}"));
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

/// `true` só enquanto o filho não foi colhido. Um pid já reaped pode ter sido reutilizado por
/// outro processo: é a decisão única que autoriza mandar TERM.
fn child_running(child: &mut std::process::Child) -> bool {
    matches!(child.try_wait(), Ok(None))
}

/// Envia TERM externo ao pid (sem dependência nova).
fn send_term(pid: u32) {
    let _ = std::process::Command::new("kill")
        .arg("-TERM")
        .arg(pid.to_string())
        .status();
}

/// TERM externo (sem dependência nova); com handle, KILL usa `Child::kill()`.
/// Usado pelo backend SRV e pelo backend de registros A — um único ponto de encerramento.
///
/// Um filho já colhido por `try_wait` em outro caminho (watchdog/`publisher_alive`) não pode
/// receber TERM: o pid já pode pertencer a outro processo. `child_running` é a fonte de verdade.
fn terminate_child(child: &mut std::process::Child, wait: bool) {
    terminate_child_with(child, wait, &send_term);
}

/// Mesmo contrato de `terminate_child`, com o envio do TERM injetável.
///
/// O seam é o que torna a guarda observável: um filho já colhido não pode chamar
/// `send_term`, nem que a guarda seja removida por engano (o teste falha nesse caso).
fn terminate_child_with(child: &mut std::process::Child, wait: bool, send_term: &dyn Fn(u32)) {
    if !child_running(child) {
        return;
    }
    send_term(child.id());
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

    /// `signal_only` com envio de TERM injetável (seam de teste).
    fn signal_only_with(&self, send_term: &dyn Fn(u32)) {
        let mut guard = self
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(child) = guard.as_mut() {
            // Pid já colhido não recebe TERM: mesmo ponto de decisão de `terminate_child`.
            terminate_child_with(child, false, send_term);
        }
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
            terminate_child(child, true);
        }
        *guard = None;
    }

    fn cleanup(&self) {
        let mut guard = self
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(child) = guard.as_mut() {
            terminate_child(child, true);
        }
        *guard = None;
    }

    fn signal_only(&self) {
        self.signal_only_with(&send_term);
    }
}

/// Backend dos registros A: um `avahi-publish -a -R <fqdn> <address>` por nome.
///
/// O `avahi-daemon` do host continua dono da 5353; cada processo só publica via
/// D-Bus e morre no `withdraw`. Não há segundo daemon.
pub struct AddressBackend {
    command: &'static str,
    children: Mutex<BTreeMap<String, std::process::Child>>,
}

impl AddressBackend {
    pub fn new() -> Self {
        Self::with_command("avahi-publish")
    }

    fn with_command(command: &'static str) -> Self {
        Self {
            command,
            children: Mutex::new(BTreeMap::new()),
        }
    }

    fn stop_all(&self, wait: bool) {
        let mut children = self
            .children
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (_, mut child) in std::mem::take(&mut *children) {
            terminate_child(&mut child, wait);
        }
    }
}

impl Default for AddressBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl Backend for AddressBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Avahi
    }

    fn announce(&self, _name: &str, _port: u16) -> Result<(), MdnsError> {
        Err(MdnsError::InvalidState(
            "backend de registros A não publica SRV".to_string(),
        ))
    }

    fn announce_address(&self, name: &str, domain: &str, address: &str) -> Result<(), MdnsError> {
        let name = name.trim();
        let fqdn = format!("{name}.{}", domain.trim());
        let mut children = self
            .children
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Um publisher vivo por nome: o anterior (mesmo morto) sai antes do novo.
        if let Some(mut previous) = children.remove(name) {
            terminate_child(&mut previous, true);
        }
        let child = std::process::Command::new(self.command)
            .arg("-a")
            .arg("-R")
            .arg(&fqdn)
            .arg(address.trim())
            .spawn()
            .map_err(|err| MdnsError::Runtime {
                backend: "avahi",
                message: format!("{fqdn}: {err}"),
            })?;
        children.insert(name.to_string(), child);
        Ok(())
    }

    /// Um nome saiu do bloco: encerra e esquece só ele; os demais publishers ficam.
    fn withdraw_address(&self, name: &str) {
        let mut children = self
            .children
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(mut previous) = children.remove(name.trim()) {
            terminate_child(&mut previous, true);
        }
    }

    fn publisher_alive(&self, name: &str) -> bool {
        let mut children = self
            .children
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        children
            .get_mut(name.trim())
            .map(|child| matches!(child.try_wait(), Ok(None)))
            .unwrap_or(false)
    }

    fn withdraw(&self) {
        self.stop_all(true);
    }

    fn cleanup(&self) {
        self.stop_all(true);
    }

    fn signal_only(&self) {
        self.stop_all(false);
    }
}

/// Estado do modo de registros A: nomes publicados e se o watchdog deve rodar.
#[derive(Default)]
struct AddressBook {
    running: bool,
    /// nome → (domínio, IP), já trimados no consumo da config.
    entries: BTreeMap<String, (String, String)>,
}

struct Inner {
    backend: Box<dyn Backend>,
    state: Mutex<State>,
    spawns: AtomicUsize,
    events: Mutex<Vec<String>>,
    address: Mutex<AddressBook>,
}

impl Inner {
    fn record(&self, event: &str) {
        self.events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(event.to_string());
    }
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
                address: Mutex::new(AddressBook::default()),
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
        self.inner.record(event);
    }

    /// Erro de programação: aviso registrado, nunca `exit 3`.
    fn invalid_state_error(&self, message: String) -> MdnsError {
        let kind = self.inner.backend.kind();
        let err = MdnsError::InvalidState(message);
        tracing::warn!(
            backend = kind.as_str(),
            error = err.message(),
            "mdns invalid state"
        );
        self.record(&format!("warn:{}:{}", kind.as_str(), err.message()));
        err
    }

    fn ensure_disabled(&self, operation: &str) -> Result<(), MdnsError> {
        let current = self.state();
        if current == State::Disabled {
            return Ok(());
        }
        Err(self.invalid_state_error(format!(
            "{operation} permitido somente em Disabled, estado atual: {current:?}"
        )))
    }

    fn set_state(&self, state: State) {
        *self
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = state;
    }

    pub fn announce(&self, name: &str, port: u16) -> Result<(), MdnsError> {
        self.ensure_disabled("announce")?;
        let kind = self.inner.backend.kind();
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

    /// Publica um registro A por nome do bloco e liga o watchdog.
    ///
    /// `domain`/`address` são trimados aqui: a validação da Task 1 aceita
    /// whitespace ao redor, mas nunca pode chegar ao `avahi-publish`.
    pub fn announce_addresses(&self, cfg: &MdnsConfig) -> Result<(), MdnsError> {
        cfg.validate().map_err(MdnsError::Config)?;
        if !cfg.enabled {
            return Err(self.invalid_state_error(
                "announce_addresses requer bloco mdns habilitado".to_string(),
            ));
        }
        self.ensure_disabled("announce_addresses")?;
        self.apply_addresses(cfg, "announce_addresses")
    }

    /// Reaplica o bloco em runtime, sem derrubar publishers inalterados.
    ///
    /// Compara nome+domínio+endereço por nome: republica só o que divergiu, retira os
    /// nomes que saíram do bloco e preserva os demais. Idempotente — reconciliar a mesma
    /// config não chama o backend nem incrementa `spawn_count`, e o watchdog de um manager
    /// já ativo não é recriado.
    pub fn reconcile_addresses(&self, cfg: &MdnsConfig) -> Result<(), MdnsError> {
        cfg.validate().map_err(MdnsError::Config)?;
        if !cfg.enabled {
            return Err(self.invalid_state_error(
                "reconcile_addresses requer bloco mdns habilitado".to_string(),
            ));
        }
        // Failed só sai por um manager novo (o reload descarta e recria): reconciliar sobre
        // publishers parcialmente limpos seria estado indefinido.
        if self.state() == State::Failed {
            return Err(self.invalid_state_error(
                "reconcile_addresses não recupera estado Failed".to_string(),
            ));
        }
        self.apply_addresses(cfg, "reconcile_addresses")
    }

    /// Ponto único de publicação: boot (`announce_addresses`) e reload (`reconcile_addresses`).
    fn apply_addresses(&self, cfg: &MdnsConfig, operation: &str) -> Result<(), MdnsError> {
        let kind = self.inner.backend.kind();
        if kind == BackendKind::None {
            self.record(&format!("{operation}:none"));
            return Ok(());
        }

        let domain = cfg.domain.trim().to_string();
        let address = cfg.address.trim().to_string();
        let desired: BTreeMap<String, (String, String)> = cfg
            .names
            .iter()
            .map(|raw_name| {
                let name = raw_name.trim().to_string();
                (name, (domain.clone(), address.clone()))
            })
            .collect();

        let was_running = {
            let mut book = self
                .inner
                .address
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let was_running = book.running;

            // Nomes que saíram do bloco: encerra só eles.
            let removed: Vec<String> = book
                .entries
                .keys()
                .filter(|name| !desired.contains_key(*name))
                .cloned()
                .collect();
            for name in removed {
                self.inner.backend.withdraw_address(&name);
                book.entries.remove(&name);
                self.record(&format!("withdraw_address:{name}"));
            }

            // Ordem da config (não a do BTreeMap): o boot publica na ordem declarada.
            for raw_name in &cfg.names {
                let name = raw_name.trim();
                let (domain, address) = desired
                    .get(name)
                    .expect("desired é construído a partir de cfg.names");
                let unchanged = matches!(
                    book.entries.get(name),
                    Some((current_domain, current_address))
                        if current_domain == domain && current_address == address
                );
                if unchanged {
                    continue;
                }
                match self.inner.backend.announce_address(name, domain, address) {
                    Ok(()) => {
                        book.entries
                            .insert(name.to_string(), (domain.clone(), address.clone()));
                        self.record(&format!("announce_address:{name}:{domain}:{address}"));
                        if matches!(kind, BackendKind::Avahi | BackendKind::Bonjour) {
                            self.inner.spawns.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    Err(err) => {
                        book.entries.clear();
                        book.running = false;
                        drop(book);
                        tracing::warn!(
                            backend = kind.as_str(),
                            name = %name,
                            error = err.message(),
                            "mdns runtime failure"
                        );
                        self.record(&format!("warn:{}:{}", kind.as_str(), err.message()));
                        // Falha de runtime é aviso para o hub (nunca abort); o backend
                        // limpa o parcial e o estado vira Failed.
                        self.inner.backend.cleanup();
                        self.record("cleanup:term:1s:kill:wait");
                        self.set_state(State::Failed);
                        return Err(err);
                    }
                }
            }
            book.running = true;
            // Estado Active AINDA sob o lock do book: um `withdraw` que chegue logo depois vê
            // Active e encerra os publishers. Soltar o lock em Disabled deixava a janela em que
            // `withdraw` saía cedo e os filhos continuavam vivos.
            self.set_state(State::Active);
            was_running
        };
        if !was_running {
            self.spawn_address_watchdog(cfg.refresh_secs);
        }
        Ok(())
    }

    /// IP publicado para `name`, ou `None` se o nome não está no bloco ativo.
    pub fn address_of(&self, name: &str) -> Option<String> {
        let book = self
            .inner
            .address
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        book.entries
            .get(name.trim())
            .map(|(_, address)| address.clone())
    }

    /// Watchdog no intervalo `refresh_secs`: republica só o publisher morto.
    ///
    /// Sem runtime tokio (boot síncrono), avisa e segue sem watchdog — falha de
    /// runtime nunca derruba o hub.
    fn spawn_address_watchdog(&self, refresh_secs: u64) {
        let inner = Arc::clone(&self.inner);
        let handle = match tokio::runtime::Handle::try_current() {
            Ok(handle) => handle,
            Err(_) => {
                tracing::warn!(
                    backend = self.inner.backend.kind().as_str(),
                    "mdns address watchdog sem runtime tokio; seguindo sem republicação"
                );
                self.record("warn:watchdog:no-runtime");
                return;
            }
        };
        let period = std::time::Duration::from_secs(refresh_secs.max(1));
        handle.spawn(async move {
            let mut interval = tokio::time::interval(period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                // Segurar o lock durante o tick serializa com withdraw: nenhum
                // publisher nasce depois que `withdraw` limpou o book.
                let book = inner
                    .address
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if !book.running {
                    break;
                }
                for (name, (domain, address)) in book.entries.clone() {
                    if inner.backend.publisher_alive(&name) {
                        continue;
                    }
                    match inner.backend.announce_address(&name, &domain, &address) {
                        Ok(()) => {
                            inner.record(&format!("republish_address:{name}:{address}"));
                            if matches!(
                                inner.backend.kind(),
                                BackendKind::Avahi | BackendKind::Bonjour
                            ) {
                                inner.spawns.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        Err(err) => {
                            tracing::warn!(
                                backend = inner.backend.kind().as_str(),
                                name = %name,
                                error = err.message(),
                                "mdns republish failure"
                            );
                            inner.record(&format!(
                                "warn:{}:{}",
                                inner.backend.kind().as_str(),
                                err.message()
                            ));
                        }
                    }
                }
            }
        });
    }

    /// Falha de runtime é terminal para o watchdog, mas um handback explícito do reload pode
    /// tentar de novo: o cleanup já drenou os publishers, então `Failed → Disabled` é seguro.
    /// Devolve `true` quando resetou (o chamador deve então reanunciar).
    pub fn reset_after_failure(&self) -> bool {
        if self.state() != State::Failed {
            return false;
        }
        self.set_state(State::Disabled);
        self.record("reset:failed");
        true
    }

    /// Rollback de um reconcile que falhou: sai do terminal `Failed` (o cleanup já drenou os
    /// publishers parciais) e republica a última config válida, em vez de deixar todos os nomes
    /// fora do ar até o próximo reload. Devolve erro quando o estado não é `Failed` ou quando o
    /// reanúncio também falha.
    pub fn restore_after_failure(&self, previous: &MdnsConfig) -> Result<(), MdnsError> {
        if !self.reset_after_failure() {
            return Err(
                self.invalid_state_error("restore_after_failure requer estado Failed".to_string())
            );
        }
        self.announce_addresses(previous)
    }

    pub fn withdraw(&self) {
        let had_publishers = {
            let mut book = self
                .inner
                .address
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            book.running = false;
            let had = !book.entries.is_empty();
            book.entries.clear();
            had
        };
        // Book com entradas = publisher vivo, mesmo que o estado ainda não seja Active (janela
        // entre publicar e virar Active). Encerrar é a única saída segura nesse caso.
        if self.state() != State::Active && !had_publishers {
            return;
        }
        self.inner.backend.withdraw();
        self.record("withdraw");
        if self.state() == State::Active {
            self.set_state(State::Disabled);
        }
    }
}

/// Dono legado (`--mdns-backend`/`--mdns-name`) capturado no boot.
///
/// O reload retira esse publisher quando o bloco gerenciado liga e o reanuncia (mesmo
/// nome/porta) quando o bloco desliga. `None` no `AppState` quando nenhum publisher legado
/// foi iniciado (bloco dono no boot ou backend `none`).
#[derive(Clone)]
pub struct LegacyMdns {
    pub manager: Arc<MdnsManager>,
    pub kind: BackendKind,
    pub name: String,
    pub port: u16,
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
        {
            let mut book = self
                .inner
                .address
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            book.running = false;
            book.entries.clear();
        }
        if self.state() == State::Active {
            self.inner.backend.signal_only();
            self.record("signal_only");
        }
    }
}

#[cfg(test)]
mod address_backend_tests {
    use super::*;

    /// `avahi-publish` ausente (imagem sem avahi-tools) vira warn/Failed, sem panic.
    #[test]
    fn missing_avahi_publish_reports_failed_without_panicking() {
        let manager = MdnsManager::with_backend(Box::new(AddressBackend::with_command(
            "nervature-no-such-avahi-publish",
        )));
        let cfg = MdnsConfig {
            enabled: true,
            names: vec!["plex".to_string()],
            template: None,
            services: Vec::new(),
            domain: " ravipc-cachy.local ".to_string(),
            address: " 192.168.1.12 ".to_string(),
            refresh_secs: 15,
        };

        let error = manager
            .announce_addresses(&cfg)
            .expect_err("binário ausente não pode publicar");
        assert!(matches!(error, MdnsError::Runtime { .. }));
        assert_eq!(manager.state(), State::Failed);
        assert!(manager
            .events()
            .iter()
            .any(|event| event.starts_with("warn:avahi:")));
        assert!(manager
            .events()
            .iter()
            .any(|event| event == "cleanup:term:1s:kill:wait"));
    }
}

#[cfg(test)]
mod minors_tests {
    use super::*;

    /// Backend de contagem: prova que o withdraw alcança o backend mesmo sem estado Active.
    struct CountingBackend {
        withdrawals: Arc<Mutex<usize>>,
    }

    impl Backend for CountingBackend {
        fn kind(&self) -> BackendKind {
            BackendKind::Avahi
        }

        fn announce(&self, _name: &str, _port: u16) -> Result<(), MdnsError> {
            Ok(())
        }

        fn announce_address(
            &self,
            _name: &str,
            _domain: &str,
            _address: &str,
        ) -> Result<(), MdnsError> {
            Ok(())
        }

        fn withdraw(&self) {
            *self
                .withdrawals
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) += 1;
        }

        fn cleanup(&self) {}
        fn signal_only(&self) {}
    }

    /// Minor 1: a janela `book.running=true` → `state=Active` não pode deixar publisher vivo.
    #[test]
    fn withdraw_terminates_publishers_even_before_state_is_active() {
        let withdrawals = Arc::new(Mutex::new(0));
        let manager = MdnsManager::with_backend(Box::new(CountingBackend {
            withdrawals: Arc::clone(&withdrawals),
        }));
        {
            let mut book = manager
                .inner
                .address
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            book.entries.insert(
                "plex".to_string(),
                ("ravipc-cachy.local".to_string(), "192.168.1.12".to_string()),
            );
            book.running = true;
            assert!(book.running, "simula o publisher já publicado");
        }
        // Estado ainda Disabled: é exatamente a janela da corrida.
        assert_eq!(manager.state(), State::Disabled);

        manager.withdraw();

        assert_eq!(
            *withdrawals
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            1,
            "withdraw com filhos no book precisa encerrar o backend"
        );
        assert!(manager.address_of("plex").is_none());
        assert_eq!(manager.state(), State::Disabled);
    }

    /// Espera o filho terminar e devolve o handle já colhido.
    fn reap(mut child: std::process::Child) -> std::process::Child {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while child.try_wait().expect("try_wait").is_none() {
            assert!(
                std::time::Instant::now() < deadline,
                "processo não terminou no prazo"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        child
    }

    fn signal_probe() -> Arc<Mutex<Vec<u32>>> {
        Arc::new(Mutex::new(Vec::new()))
    }

    fn recorded(signals: &Arc<Mutex<Vec<u32>>>) -> Vec<u32> {
        signals
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Minor 2: pid já colhido não é sinalizado de novo.
    ///
    /// O seam de `terminate_child_with` é o que dá dente ao teste: sem a guarda
    /// `child_running`, o closure recebe o pid do filho já colhido e o teste falha.
    #[test]
    fn reaped_child_is_not_signaled() {
        let mut child = reap(
            std::process::Command::new("sh")
                .args(["-c", "exit 0"])
                .spawn()
                .expect("spawn sh"),
        );
        assert!(
            !child_running(&mut child),
            "filho colhido não pode contar como vivo"
        );

        let signals = signal_probe();
        let probe = Arc::clone(&signals);
        terminate_child_with(&mut child, true, &move |pid| {
            probe
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(pid);
        });

        assert!(
            recorded(&signals).is_empty(),
            "filho já colhido não pode receber TERM: {:?}",
            recorded(&signals)
        );
        // O wait=true retorna sem bloquear: nada a colher.
        assert!(child.try_wait().expect("try_wait").is_some());
    }

    /// O caminho do `signal_only` passa `wait=false`; pid colhido continua sem TERM.
    ///
    /// É o teste ungated que dá dente à guarda no caminho usado pelo `Drop` do backend.
    #[test]
    fn reaped_child_is_not_signaled_without_wait() {
        let mut child = reap(
            std::process::Command::new("sh")
                .args(["-c", "exit 0"])
                .spawn()
                .expect("spawn sh"),
        );
        assert!(
            !child_running(&mut child),
            "filho colhido não pode contar como vivo"
        );

        let signals = signal_probe();
        let probe = Arc::clone(&signals);
        terminate_child_with(&mut child, false, &move |pid| {
            probe
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(pid);
        });

        assert!(
            recorded(&signals).is_empty(),
            "pid colhido não pode receber TERM no caminho wait=false: {:?}",
            recorded(&signals)
        );
        assert!(
            child.try_wait().expect("try_wait").is_some(),
            "wait=false não colhe nem descarta o filho"
        );
    }

    /// Contraprova do caminho `wait=false`: filho vivo recebe exatamente um TERM.
    #[test]
    fn live_child_is_signaled_once_without_wait() {
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        let pid = child.id();
        assert!(child_running(&mut child), "sleep deve estar vivo");

        let signals = signal_probe();
        let probe = Arc::clone(&signals);
        terminate_child_with(&mut child, false, &move |pid| {
            probe
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(pid);
        });

        assert_eq!(
            recorded(&signals),
            vec![pid],
            "filho vivo recebe exatamente um TERM"
        );
        assert!(
            child.try_wait().expect("try_wait").is_none(),
            "wait=false não pode colher o filho"
        );
        let _ = child.kill();
        let _ = child.wait();
    }

    /// Mesma guarda no `Drop` do backend SRV: pid colhido não recebe TERM.
    #[cfg(any(feature = "mdns-avahi", feature = "mdns-bonjour"))]
    #[test]
    fn process_backend_signal_only_skips_a_reaped_child() {
        let backend = ProcessBackend::new(BackendKind::Avahi);
        let child = reap(
            std::process::Command::new("sh")
                .args(["-c", "exit 0"])
                .spawn()
                .expect("spawn sh"),
        );
        *backend
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(child);

        let signals = signal_probe();
        let probe = Arc::clone(&signals);
        backend.signal_only_with(&move |pid| {
            probe
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(pid);
        });

        assert!(
            recorded(&signals).is_empty(),
            "signal_only não pode mandar TERM a pid colhido: {:?}",
            recorded(&signals)
        );
        assert!(
            backend
                .child
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_some(),
            "signal_only não colhe nem descarta o filho"
        );
    }

    /// Contraprova do seam: filho vivo é sinalizado.
    #[cfg(any(feature = "mdns-avahi", feature = "mdns-bonjour"))]
    #[test]
    fn process_backend_signal_only_signals_a_live_publisher() {
        let backend = ProcessBackend::new(BackendKind::Avahi);
        let child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        let pid = child.id();
        *backend
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(child);

        let signals = signal_probe();
        let probe = Arc::clone(&signals);
        backend.signal_only_with(&move |pid| {
            probe
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(pid);
        });

        assert_eq!(
            recorded(&signals),
            vec![pid],
            "publisher vivo recebe exatamente um TERM"
        );

        // Limpeza: o closure só registrou, o sleep continua vivo.
        let taken = backend
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(mut child) = taken {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// Contraprova: filho vivo é reconhecido e encerrado.
    #[test]
    fn alive_child_is_running_and_terminated() {
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        assert!(child_running(&mut child), "sleep deve estar vivo");
        terminate_child(&mut child, true);
        assert!(
            child.try_wait().expect("try_wait").is_some(),
            "terminate_child com wait=true deve colher o filho"
        );
    }
}
