//! Task 3 of the online config reload: apply the `mdns` block without a restart.
//!
//! Two layers are measured:
//! - `MdnsManager::reconcile_addresses` alone, with a counting backend (no child processes):
//!   renaming/repointing touches only the names that diverged and retires the ones that left.
//! - `reload()` with the real `AddressBackend` behind a stub `avahi-publish` on `PATH`:
//!   the manager is created once, keeps its identity across reloads, and is withdrawn when the
//!   block turns off, handing mDNS back to the legacy flags captured at boot.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use sqlx::SqlitePool;
use tokio::sync::watch;

use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::config_reload::reload;
use nervature::db;
use nervature::mdns::{Backend, BackendKind, LegacyMdns, MdnsError, MdnsManager, State};
use nervature::routes::MdnsConfig;

/// Backend que conta publicações sem criar subprocesso.
///
/// `kind() == Avahi` para o manager também contar `spawn_count`, que é o observável de
/// "publisher nasceu" usado pelos testes de boot.
#[derive(Clone, Default)]
struct AddressFake {
    publishes: Arc<Mutex<Vec<(String, String, String)>>>,
    retired: Arc<Mutex<Vec<String>>>,
    alive: Arc<Mutex<BTreeMap<String, bool>>>,
    srv: Arc<Mutex<Vec<(String, u16)>>>,
    srv_attempts: Arc<Mutex<usize>>,
    srv_fail: Arc<std::sync::atomic::AtomicBool>,
    fail_publishes: Arc<Mutex<usize>>,
    withdrawals: Arc<Mutex<usize>>,
}

impl AddressFake {
    fn publishes_for(&self, name: &str) -> usize {
        lock(&self.publishes)
            .iter()
            .filter(|(published, _, _)| published == name)
            .count()
    }

    fn retired(&self) -> Vec<String> {
        let mut names = lock(&self.retired).clone();
        names.sort();
        names
    }

    fn srv(&self) -> Vec<(String, u16)> {
        lock(&self.srv).clone()
    }

    fn srv_attempts(&self) -> usize {
        *lock(&self.srv_attempts)
    }

    fn fail_srv(&self, fail: bool) {
        self.srv_fail
            .store(fail, std::sync::atomic::Ordering::SeqCst);
    }

    fn withdrawals(&self) -> usize {
        *lock(&self.withdrawals)
    }

    /// Next `count` address publishes fail (transient runtime failure, then recovery).
    fn fail_next_publishes(&self, count: usize) {
        *lock(&self.fail_publishes) = count;
    }
}

impl Backend for AddressFake {
    fn kind(&self) -> BackendKind {
        BackendKind::Avahi
    }

    fn announce(&self, name: &str, port: u16) -> Result<(), MdnsError> {
        *lock(&self.srv_attempts) += 1;
        if self.srv_fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(MdnsError::Runtime {
                backend: "avahi",
                message: "srv spawn failed".to_string(),
            });
        }
        lock(&self.srv).push((name.to_string(), port));
        Ok(())
    }

    fn announce_address(&self, name: &str, domain: &str, address: &str) -> Result<(), MdnsError> {
        let fail = {
            let mut remaining = lock(&self.fail_publishes);
            if *remaining > 0 {
                *remaining -= 1;
                true
            } else {
                false
            }
        };
        if fail {
            return Err(MdnsError::Runtime {
                backend: "avahi",
                message: "transient publish failure".to_string(),
            });
        }
        lock(&self.publishes).push((name.to_string(), domain.to_string(), address.to_string()));
        lock(&self.alive).insert(name.to_string(), true);
        Ok(())
    }

    fn withdraw_address(&self, name: &str) {
        lock(&self.retired).push(name.to_string());
        lock(&self.alive).insert(name.to_string(), false);
    }

    fn publisher_alive(&self, name: &str) -> bool {
        lock(&self.alive).get(name).copied().unwrap_or(false)
    }

    fn withdraw(&self) {
        *lock(&self.withdrawals) += 1;
        for alive in lock(&self.alive).values_mut() {
            *alive = false;
        }
    }

    fn cleanup(&self) {
        self.withdraw();
    }

    fn signal_only(&self) {}
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn managed(names: &[&str], address: &str) -> MdnsConfig {
    MdnsConfig {
        enabled: true,
        names: names.iter().map(|name| name.to_string()).collect(),
        services: Vec::new(),
        template: None,
        domain: "ravipc-cachy.local".to_string(),
        address: address.to_string(),
        refresh_secs: 60,
    }
}

fn manager_with(fake: &AddressFake) -> MdnsManager {
    MdnsManager::with_backend(Box::new(fake.clone()))
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (pool, dir)
}

fn estado(pool: SqlitePool, config_path: PathBuf) -> AppState {
    let (recarga, _rx) = watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(RwLock::new(None)),
        config_path,
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        mesh: nervature::mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(RwLock::new(None)),
        mdns_config: Arc::new(RwLock::new(MdnsConfig::default())),
        legacy_mdns: Arc::new(RwLock::new(None)),
        nginx: None,
    }
}

fn write_config(path: &Path, value: &Value) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("config dir");
    }
    std::fs::write(path, serde_json::to_string_pretty(value).expect("json")).expect("write config");
}

fn mdns_only(config: &MdnsConfig) -> Value {
    json!({ "mdns": config })
}

#[tokio::test]
async fn reconcile_repoints_one_name_without_touching_the_others_or_restarting() {
    let fake = AddressFake::default();
    let manager = manager_with(&fake);
    manager
        .announce_addresses(&managed(&["plex", "glances"], "192.168.1.12"))
        .expect("boot publishes both names");

    // ANTES: dois publishers, contagem de spawns do boot.
    assert_eq!(manager.state(), State::Active);
    assert_eq!(manager.spawn_count(), 2);
    assert_eq!(fake.publishes_for("plex"), 1);
    assert_eq!(fake.publishes_for("glances"), 1);

    // DURANTE: reload idêntico não republica nada.
    manager
        .reconcile_addresses(&managed(&["plex", "glances"], "192.168.1.12"))
        .expect("reconcile idêntico");
    assert_eq!(
        manager.spawn_count(),
        2,
        "config igual não recria publisher"
    );
    assert_eq!(fake.publishes_for("plex"), 1);
    assert_eq!(fake.publishes_for("glances"), 1);

    // DURANTE: um nome sai, outro entra, `plex` fica.
    manager
        .reconcile_addresses(&managed(&["plex", "media"], "192.168.1.12"))
        .expect("reconcile com troca de nome");

    // DEPOIS: só o nome novo nasceu; o removido foi retirado; `plex` não foi tocado.
    assert_eq!(
        manager.spawn_count(),
        3,
        "a troca de nome cria exatamente um publisher novo"
    );
    assert_eq!(
        fake.publishes_for("plex"),
        1,
        "nome inalterado não republica"
    );
    assert_eq!(fake.publishes_for("media"), 1);
    assert_eq!(manager.address_of("plex").as_deref(), Some("192.168.1.12"));
    assert_eq!(manager.address_of("media").as_deref(), Some("192.168.1.12"));
    assert!(
        manager.address_of("glances").is_none(),
        "nome removido do bloco não pode continuar publicado"
    );
    assert_eq!(fake.retired(), vec!["glances".to_string()]);
    assert!(!fake.publisher_alive("glances"));
    assert!(fake.publisher_alive("plex"));
    assert_eq!(manager.state(), State::Active);

    // DURANTE: mudar o IP do bloco repointa cada nome vivo uma única vez.
    // Ruling do gestor: `spawn_count` é acumulado (cresce a cada republicação); o invariante
    // é um publisher vivo por nome, provado com PIDs reais em
    // `repointing_a_name_kills_the_old_publisher_before_the_new_one`.
    manager
        .reconcile_addresses(&managed(&["plex", "media"], "192.168.1.13"))
        .expect("reconcile com novo IP");

    // DEPOIS: endereço novo, nenhum publisher duplicado e nenhum manager recriado.
    assert_eq!(manager.spawn_count(), 5, "um spawn por nome repontado");
    assert_eq!(fake.publishes_for("plex"), 2);
    assert_eq!(fake.publishes_for("media"), 2);
    assert_eq!(manager.address_of("plex").as_deref(), Some("192.168.1.13"));
    assert_eq!(manager.address_of("media").as_deref(), Some("192.168.1.13"));
    assert_eq!(manager.state(), State::Active);

    manager.withdraw();
}

#[tokio::test]
async fn reconcile_fails_closed_on_disabled_block_and_is_inert_on_none() {
    let fake = AddressFake::default();
    let manager = manager_with(&fake);
    manager
        .announce_addresses(&managed(&["plex"], "192.168.1.12"))
        .expect("publicar");

    let mut disabled = managed(&["plex"], "192.168.1.12");
    disabled.enabled = false;
    let error = manager
        .reconcile_addresses(&disabled)
        .expect_err("bloco desligado não reconcilia");
    assert!(matches!(error, MdnsError::InvalidState(_)));
    assert_eq!(fake.publishes_for("plex"), 1, "nada republicado");
    assert_eq!(manager.address_of("plex").as_deref(), Some("192.168.1.12"));
    manager.withdraw();

    // Backend `none`: reconcile é no-op explícito e nunca vira Active.
    let none = MdnsManager::new(BackendKind::None).expect("backend none");
    none.reconcile_addresses(&managed(&["plex"], "192.168.1.12"))
        .expect("none é no-op");
    assert_eq!(none.state(), State::Disabled);
    assert_eq!(none.address_of("plex"), None);
    assert!(none
        .events()
        .iter()
        .any(|event| event == "reconcile_addresses:none"));
}

/// `PATH` é global ao processo de teste: os testes que instalam o stub serializam.
fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// `avahi-publish` de mentira: grava os argumentos e fica vivo até o TERM.
fn stub_avahi(dir: &Path) -> (PathBuf, PathBuf) {
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).expect("stub bin dir");
    let log = dir.join("avahi-publish.log");
    let script = bin.join("avahi-publish");
    std::fs::write(
        &script,
        "#!/bin/sh\nprintf '%s %s\\n' \"$$\" \"$*\" >> \"$MDNS_STUB_LOG\"\nexec sleep 600\n",
    )
    .expect("stub script");
    let mut perms = std::fs::metadata(&script).expect("stat stub").permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&script, perms).expect("chmod stub");
    (bin, log)
}

fn install_stub(bin: &Path, log: &Path) {
    let path_env = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    std::env::set_var("PATH", path_env);
    std::env::set_var("MDNS_STUB_LOG", log);
}

fn wait_for_log_lines(path: &Path, count: usize) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(text) = std::fs::read_to_string(path) {
            if text.lines().count() >= count {
                return text;
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    std::fs::read_to_string(path).unwrap_or_default()
}

/// PIDs do stub que ainda estão vivos e cuja linha publica `fqdn`.
fn live_pids_for(path: &Path, fqdn: &str) -> Vec<u32> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| {
            let (pid, args) = line.split_once(' ')?;
            if !args.contains(fqdn) {
                return None;
            }
            let pid: u32 = pid.parse().ok()?;
            Path::new(&format!("/proc/{pid}")).exists().then_some(pid)
        })
        .collect()
}

fn pid_alive(pid: u32) -> bool {
    Path::new(&format!("/proc/{pid}")).exists()
}

#[tokio::test]
async fn reload_repoints_and_renames_without_rebuilding_the_manager() {
    let _env = env_lock();
    let dir = tempfile::tempdir().expect("tmpdir");
    let (bin, log) = stub_avahi(dir.path());
    install_stub(&bin, &log);
    let (pool, _db) = pool_temporario().await;
    let config_path = dir.path().join("events.json");

    // Boot sem bloco ativo e sem flags legadas: o reload cria o manager.
    let state = estado(pool, config_path.clone());
    write_config(
        &config_path,
        &mdns_only(&managed(&["plex"], "192.168.1.12")),
    );
    let report = reload(&state).await;
    assert_eq!(report.failed, Vec::<String>::new());
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");

    let first = state
        .mdns
        .read()
        .unwrap()
        .clone()
        .expect("reload criou o manager");
    assert_eq!(first.state(), State::Active);
    assert_eq!(first.address_of("plex").as_deref(), Some("192.168.1.12"));
    assert_eq!(first.spawn_count(), 1);
    let first_publishes = wait_for_log_lines(&log, 1);
    assert!(first_publishes.contains("-a -R plex.ravipc-cachy.local 192.168.1.12"));

    // DURANTE: trocar o IP não recria o manager (mesmo Arc) nem o processo.
    write_config(
        &config_path,
        &mdns_only(&managed(&["plex"], "192.168.1.13")),
    );
    let report = reload(&state).await;
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");

    let second = state
        .mdns
        .read()
        .unwrap()
        .clone()
        .expect("manager continua no slot");
    assert!(
        Arc::ptr_eq(&first, &second),
        "reload não pode recriar o manager para trocar um nome"
    );
    assert_eq!(second.state(), State::Active);
    assert_eq!(second.address_of("plex").as_deref(), Some("192.168.1.13"));
    assert_eq!(second.spawn_count(), 2, "um republicação, não um restart");
    let repointed = wait_for_log_lines(&log, 2);
    assert!(
        repointed.contains("-a -R plex.ravipc-cachy.local 192.168.1.13"),
        "log: {repointed}"
    );

    // DURANTE: renomear publica o nome novo e retira o antigo.
    write_config(
        &config_path,
        &mdns_only(&managed(&["media"], "192.168.1.13")),
    );
    let report = reload(&state).await;
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");

    let third = state
        .mdns
        .read()
        .unwrap()
        .clone()
        .expect("manager continua no slot");
    assert!(Arc::ptr_eq(&first, &third));
    assert_eq!(third.address_of("media").as_deref(), Some("192.168.1.13"));
    assert!(third.address_of("plex").is_none());
    assert_eq!(third.spawn_count(), 3);
    let published = wait_for_log_lines(&log, 3);
    assert!(
        published.contains("-a -R plex.ravipc-cachy.local 192.168.1.13"),
        "log: {published}"
    );
    assert!(
        published.contains("-a -R media.ravipc-cachy.local 192.168.1.13"),
        "log: {published}"
    );

    // DEPOIS: reload idêntico é `unchanged` e não mexe em publisher nenhum.
    let report = reload(&state).await;
    assert!(report.unchanged.contains(&"mdns".to_string()), "{report:?}");
    assert_eq!(third.spawn_count(), 3);

    third.withdraw();
    std::env::remove_var("MDNS_STUB_LOG");
}

#[tokio::test]
async fn reload_disables_managed_mdns_and_legacy_flags_resume() {
    let (pool, _db) = pool_temporario().await;
    let dir = tempfile::tempdir().expect("tmpdir");
    let config_path = dir.path().join("events.json");

    let legacy_fake = AddressFake::default();
    let legacy = Arc::new(manager_with(&legacy_fake));
    legacy.announce("legacy-name", 8123).expect("legado ativo");
    // Estado já migrado: o gerenciado tomou o mDNS e o legado foi retirado.
    legacy.withdraw();
    assert_eq!(legacy.state(), State::Disabled);

    let managed_fake = AddressFake::default();
    let managed_manager = Arc::new(manager_with(&managed_fake));
    managed_manager
        .announce_addresses(&managed(&["plex"], "192.168.1.12"))
        .expect("bloco gerenciado ativo");

    let state = estado(pool, config_path.clone());
    *state.mdns.write().unwrap() = Some(managed_manager.clone());
    *state.mdns_config.write().unwrap() = managed(&["plex"], "192.168.1.12");
    *state.legacy_mdns.write().unwrap() = Some(LegacyMdns {
        manager: legacy.clone(),
        kind: BackendKind::Avahi,
        name: "legacy-name".to_string(),
        port: 8123,
    });

    write_config(&config_path, &json!({ "mdns": { "enabled": false } }));
    let report = reload(&state).await;

    // DEPOIS: gerenciado retirado, legado de volta, slot vazio.
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");
    assert!(state.mdns.read().unwrap().is_none(), "manager retirado");
    assert_eq!(managed_manager.state(), State::Disabled);
    assert_eq!(managed_fake.withdrawals(), 1);
    assert_eq!(managed_fake.publishes_for("plex"), 1);
    assert_eq!(legacy.state(), State::Active, "legado reassume");
    assert_eq!(
        legacy_fake.srv(),
        vec![
            ("legacy-name".to_string(), 8123),
            ("legacy-name".to_string(), 8123),
        ],
        "handback republica com o nome/porta capturados no boot"
    );
    assert_eq!(
        legacy_fake.withdrawals(),
        1,
        "legado não é retirado de novo"
    );

    // DURANTE: segundo reload desligado não mexe em nada.
    let report = reload(&state).await;
    assert!(report.unchanged.contains(&"mdns".to_string()), "{report:?}");
    assert_eq!(
        legacy_fake.srv().len(),
        2,
        "handback não pode ser repetido a cada reload"
    );
    legacy.withdraw();
}

#[tokio::test]
async fn reload_enables_managed_mdns_with_legacy_flags_and_hands_back_on_off() {
    let _env = env_lock();
    let dir = tempfile::tempdir().expect("tmpdir");
    let (bin, log) = stub_avahi(dir.path());
    install_stub(&bin, &log);
    let (pool, _db) = pool_temporario().await;
    let config_path = dir.path().join("events.json");

    let legacy_fake = AddressFake::default();
    let legacy = Arc::new(manager_with(&legacy_fake));
    legacy.announce("legacy-name", 8123).expect("legado ativo");

    // Boot real: bloco desligado, flags legadas donas do mDNS.
    let state = estado(pool, config_path.clone());
    *state.legacy_mdns.write().unwrap() = Some(LegacyMdns {
        manager: legacy.clone(),
        kind: BackendKind::Avahi,
        name: "legacy-name".to_string(),
        port: 8123,
    });
    assert!(state.mdns.read().unwrap().is_none());

    // DURANTE: false→true — o gerenciado assume e o legado é retirado.
    write_config(
        &config_path,
        &mdns_only(&managed(&["plex"], "192.168.1.12")),
    );
    let report = reload(&state).await;
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");
    assert_eq!(
        legacy.state(),
        State::Disabled,
        "dois donos nunca publicam juntos"
    );
    assert_eq!(legacy_fake.withdrawals(), 1);
    let managed_manager = state
        .mdns
        .read()
        .unwrap()
        .clone()
        .expect("gerenciado assume o slot");
    assert_eq!(managed_manager.state(), State::Active);
    assert_eq!(
        managed_manager.address_of("plex").as_deref(),
        Some("192.168.1.12")
    );
    let published = wait_for_log_lines(&log, 1);
    assert!(published.contains("-a -R plex.ravipc-cachy.local 192.168.1.12"));

    // DURANTE: true→false — o gerenciado sai e o legado volta a ser o dono.
    write_config(&config_path, &json!({ "mdns": { "enabled": false } }));
    let report = reload(&state).await;
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");
    assert!(state.mdns.read().unwrap().is_none());
    assert_eq!(managed_manager.state(), State::Disabled);
    assert_eq!(legacy.state(), State::Active);
    assert_eq!(
        legacy_fake.srv(),
        vec![
            ("legacy-name".to_string(), 8123),
            ("legacy-name".to_string(), 8123),
        ],
        "legado reassume com kind/nome/porta do boot"
    );

    legacy.withdraw();
    std::env::remove_var("MDNS_STUB_LOG");
}

#[tokio::test]
async fn managed_reload_sends_the_new_domain_to_the_address_route_state() {
    let _env = env_lock();
    let dir = tempfile::tempdir().expect("tmpdir");
    let (bin, log) = stub_avahi(dir.path());
    install_stub(&bin, &log);
    let (pool, _db) = pool_temporario().await;
    let config_path = dir.path().join("events.json");
    let state = estado(pool.clone(), config_path.clone());

    let mut first = managed(&["plex"], "192.168.1.12");
    first.domain = "one.local".to_string();
    write_config(&config_path, &mdns_only(&first));
    let report = reload(&state).await;
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");
    let manager = state.mdns.read().unwrap().clone().expect("manager");
    assert_eq!(manager.address_of("plex").as_deref(), Some("192.168.1.12"));
    assert_eq!(state.mdns_config.read().unwrap().domain, "one.local");

    let mut second = managed(&["plex"], "192.168.1.12");
    second.domain = "two.local".to_string();
    write_config(&config_path, &mdns_only(&second));
    let report = reload(&state).await;
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");
    assert_eq!(
        state.mdns_config.read().unwrap().domain,
        "two.local",
        "o estado do domínio acompanha o reload para /mdns/address"
    );

    manager.withdraw();
    std::env::remove_var("MDNS_STUB_LOG");
}

/// Diretório de PATH sem `avahi-publish`: `Command::spawn` falha (ENOENT).
fn broken_stub(dir: &Path) -> PathBuf {
    let bin = dir.join("broken-bin");
    std::fs::create_dir_all(&bin).expect("broken bin dir");
    bin
}

/// Restaura o PATH do processo mesmo se o teste falhar (os testes compartilham o env).
struct PathGuard(Option<String>);

impl Drop for PathGuard {
    fn drop(&mut self) {
        match &self.0 {
            Some(path) => std::env::set_var("PATH", path),
            None => std::env::remove_var("PATH"),
        }
    }
}

#[tokio::test]
async fn repointing_a_name_kills_the_old_publisher_before_the_new_one() {
    let _env = env_lock();
    let dir = tempfile::tempdir().expect("tmpdir");
    let (bin, log) = stub_avahi(dir.path());
    install_stub(&bin, &log);
    let (pool, _db) = pool_temporario().await;
    let config_path = dir.path().join("events.json");
    let state = estado(pool, config_path.clone());
    let fqdn = "plex.ravipc-cachy.local";

    write_config(
        &config_path,
        &mdns_only(&managed(&["plex"], "192.168.1.12")),
    );
    let report = reload(&state).await;
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");
    wait_for_log_lines(&log, 1);
    let before = live_pids_for(&log, fqdn);
    assert_eq!(
        before.len(),
        1,
        "um publisher vivo após o boot: {:?}",
        before
    );

    // DURANTE: troca de IP.
    write_config(
        &config_path,
        &mdns_only(&managed(&["plex"], "192.168.1.13")),
    );
    let report = reload(&state).await;
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");
    wait_for_log_lines(&log, 2);

    // DEPOIS: o PID antigo morreu antes do novo entrar; nunca dois vivos para o mesmo nome.
    let after = live_pids_for(&log, fqdn);
    assert_eq!(
        after.len(),
        1,
        "um publisher vivo por nome, nunca dois simultâneos: {after:?}"
    );
    assert_ne!(after[0], before[0], "o repoint criou um publisher novo");
    assert!(
        !pid_alive(before[0]),
        "publisher antigo ({}) sobreviveu à troca de IP",
        before[0]
    );

    state
        .mdns
        .read()
        .unwrap()
        .as_ref()
        .expect("manager")
        .withdraw();
    std::env::remove_var("MDNS_STUB_LOG");
}

#[tokio::test]
async fn failed_legacy_handback_is_retried_by_the_next_reload() {
    let (pool, _db) = pool_temporario().await;
    let dir = tempfile::tempdir().expect("tmpdir");
    let config_path = dir.path().join("events.json");

    let legacy_fake = AddressFake::default();
    let legacy = Arc::new(manager_with(&legacy_fake));
    legacy
        .announce("legacy-name", 8123)
        .expect("legado no boot");
    legacy.withdraw();
    assert_eq!(legacy.state(), State::Disabled);

    let managed_fake = AddressFake::default();
    let managed_manager = Arc::new(manager_with(&managed_fake));
    managed_manager
        .announce_addresses(&managed(&["plex"], "192.168.1.12"))
        .expect("gerenciado ativo");

    let state = estado(pool, config_path.clone());
    *state.mdns.write().unwrap() = Some(managed_manager.clone());
    *state.mdns_config.write().unwrap() = managed(&["plex"], "192.168.1.12");
    *state.legacy_mdns.write().unwrap() = Some(LegacyMdns {
        manager: legacy.clone(),
        kind: BackendKind::Avahi,
        name: "legacy-name".to_string(),
        port: 8123,
    });

    // DURANTE: o handback falha; o gerenciado já saiu e o legado não voltou.
    legacy_fake.fail_srv(true);
    write_config(&config_path, &json!({ "mdns": { "enabled": false } }));
    let report = reload(&state).await;
    assert!(report.failed.contains(&"mdns".to_string()), "{report:?}");
    assert!(!report.applied.contains(&"mdns".to_string()), "{report:?}");
    assert!(state.mdns.read().unwrap().is_none());
    assert_eq!(
        legacy.state(),
        State::Failed,
        "falha no announce deixa o legado Failed (cleanup já rodou)"
    );
    assert_eq!(legacy_fake.srv().len(), 1, "nenhum anúncio novo no falho");
    assert_eq!(legacy_fake.srv_attempts(), 2, "tentou o handback uma vez");
    assert!(
        state.mdns_config.read().unwrap().enabled,
        "falha não pode marcar o bloco como aplicado"
    );

    // DURANTE/DEPOIS: o próximo reload com o mesmo arquivo desligado tenta de novo.
    legacy_fake.fail_srv(false);
    let report = reload(&state).await;
    assert!(report.applied.contains(&"mdns".to_string()), "{report:?}");
    assert_eq!(
        legacy.state(),
        State::Active,
        "handback pendente foi retomado"
    );
    assert_eq!(legacy_fake.srv_attempts(), 3);
    assert_eq!(
        legacy_fake.srv(),
        vec![
            ("legacy-name".to_string(), 8123),
            ("legacy-name".to_string(), 8123),
        ],
        "o retry republica com o nome/porta do boot"
    );

    legacy.withdraw();
}

#[tokio::test]
async fn failed_managed_enable_hands_mdns_back_to_the_legacy_publisher() {
    let _env = env_lock();
    let _path = PathGuard(std::env::var("PATH").ok());
    let dir = tempfile::tempdir().expect("tmpdir");
    let broken = broken_stub(dir.path());
    // Só o diretório vazio: `avahi-publish` não resolve nem cai no /usr/bin do host.
    std::env::set_var("PATH", &broken);

    let legacy_fake = AddressFake::default();
    let legacy = Arc::new(manager_with(&legacy_fake));
    legacy.announce("legacy-name", 8123).expect("legado ativo");

    let (pool, _db) = pool_temporario().await;
    let config_path = dir.path().join("events.json");
    let state = estado(pool, config_path.clone());
    *state.legacy_mdns.write().unwrap() = Some(LegacyMdns {
        manager: legacy.clone(),
        kind: BackendKind::Avahi,
        name: "legacy-name".to_string(),
        port: 8123,
    });

    // DURANTE: o gerenciado não consegue publicar (avahi-publish não executável).
    write_config(
        &config_path,
        &mdns_only(&managed(&["plex"], "192.168.1.12")),
    );
    let report = reload(&state).await;

    // DEPOIS: seção falha, nenhum manager fica no slot e o legado reassume (rollback).
    assert!(report.failed.contains(&"mdns".to_string()), "{report:?}");
    assert!(!report.applied.contains(&"mdns".to_string()), "{report:?}");
    assert!(
        state.mdns.read().unwrap().is_none(),
        "manager falho descartado"
    );
    assert_eq!(
        legacy.state(),
        State::Active,
        "rollback devolve o publisher"
    );
    assert_eq!(
        legacy_fake.withdrawals(),
        1,
        "retirado uma vez para o takeover"
    );
    assert_eq!(
        legacy_fake.srv(),
        vec![
            ("legacy-name".to_string(), 8123),
            ("legacy-name".to_string(), 8123),
        ],
        "rollback reanuncia com o nome/porta do boot"
    );
    assert!(!state.mdns_config.read().unwrap().enabled);

    legacy.withdraw();
}

#[tokio::test]
async fn transient_reconcile_failure_restores_the_last_valid_managed_state() {
    let fake = AddressFake::default();
    let manager = Arc::new(manager_with(&fake));
    manager
        .announce_addresses(&managed(&["plex"], "192.168.1.12"))
        .expect("boot publishes the first address");
    assert_eq!(fake.publishes_for("plex"), 1);

    let (pool, _db) = pool_temporario().await;
    let dir = tempfile::tempdir().expect("tmpdir");
    let config_path = dir.path().join("events.json");
    let state = estado(pool, config_path.clone());
    *state.mdns.write().unwrap() = Some(manager.clone());
    *state.mdns_config.write().unwrap() = managed(&["plex"], "192.168.1.12");

    // DURANTE: the new address fails once (transient runtime failure).
    fake.fail_next_publishes(1);
    write_config(
        &config_path,
        &mdns_only(&managed(&["plex"], "192.168.1.13")),
    );
    let report = reload(&state).await;

    // DEPOIS: the section is reported failed, but the last valid block is published again
    // instead of every name staying offline until another reload.
    assert!(report.failed.contains(&"mdns".to_string()), "{report:?}");
    assert!(!report.applied.contains(&"mdns".to_string()), "{report:?}");
    let restored = state
        .mdns
        .read()
        .unwrap()
        .clone()
        .expect("restored manager stays in the slot");
    assert!(
        Arc::ptr_eq(&restored, &manager),
        "restoration is in place, not a slot drop"
    );
    assert_eq!(
        restored.state(),
        State::Active,
        "a transient failure cannot leave the manager Failed"
    );
    assert_eq!(
        restored.address_of("plex").as_deref(),
        Some("192.168.1.12"),
        "the last valid address is published again"
    );
    assert_ne!(
        restored.address_of("plex").as_deref(),
        Some("192.168.1.13"),
        "the failed address never becomes the active one"
    );
    assert!(
        fake.publisher_alive("plex"),
        "the name is back out of the failure window"
    );
    assert_eq!(
        fake.publishes_for("plex"),
        2,
        "one boot publish plus the rollback publish"
    );
    assert_eq!(
        state.mdns_config.read().unwrap().address,
        "192.168.1.12",
        "a failed reload never overwrites the valid block"
    );

    restored.withdraw();
}

#[tokio::test]
async fn reset_after_failure_is_the_explicit_retry_of_the_legacy_state_machine() {
    let fake = AddressFake::default();
    let manager = manager_with(&fake);

    // ANTES: fora de Failed o reset é no-op (não mexe no estado Disabled/Active).
    assert!(!manager.reset_after_failure());
    assert_eq!(manager.state(), State::Disabled);

    fake.fail_srv(true);
    manager
        .announce("legacy-name", 8123)
        .expect_err("spawn falha");
    assert_eq!(manager.state(), State::Failed);
    assert!(manager
        .events()
        .iter()
        .any(|event| event == "cleanup:term:1s:kill:wait"));

    // DURANTE: reset explícito sai do terminal.
    assert!(manager.reset_after_failure());
    assert_eq!(manager.state(), State::Disabled);
    assert!(!manager.reset_after_failure(), "reseta só uma vez");

    // DEPOIS: o retry anuncia de novo e volta a Active.
    fake.fail_srv(false);
    manager.announce("legacy-name", 8123).expect("retry");
    assert_eq!(manager.state(), State::Active);
    assert_eq!(
        fake.srv(),
        vec![("legacy-name".to_string(), 8123)],
        "o retry publica o nome/porta originais"
    );
}
