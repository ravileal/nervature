//! Task 2 — registros A gerenciados pelo hub e watchdog (RED antes do GREEN).
//!
//! O backend fake é local ao teste: ele simula publisher morto e conta os
//! encerramentos, sem a feature `mdns-fake`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nervature::mdns::{Backend, BackendKind, MdnsError, MdnsManager, State};
use nervature::routes::MdnsConfig;

/// Publisher A fake: registra publicações, permite matar um nome e conta withdraws.
#[derive(Clone, Default)]
struct AddressFake {
    publishes: Arc<Mutex<Vec<(String, String, String)>>>,
    alive: Arc<Mutex<BTreeMap<String, bool>>>,
    withdrawals: Arc<Mutex<Vec<String>>>,
    srv_calls: Arc<Mutex<usize>>,
}

impl AddressFake {
    fn published(&self) -> Vec<(String, String, String)> {
        lock(&self.publishes).clone()
    }

    fn publishes_for(&self, name: &str) -> usize {
        lock(&self.publishes)
            .iter()
            .filter(|(published, _, _)| published == name)
            .count()
    }

    fn is_alive(&self, name: &str) -> bool {
        lock(&self.alive).get(name).copied().unwrap_or(false)
    }

    /// Simula o publisher morrendo sem que o manager tenha sido avisado.
    fn kill(&self, name: &str) {
        lock(&self.alive).insert(name.to_string(), false);
    }

    fn withdrawals(&self) -> Vec<String> {
        let mut names = lock(&self.withdrawals).clone();
        names.sort();
        names
    }

    fn srv_calls(&self) -> usize {
        *lock(&self.srv_calls)
    }
}

impl Backend for AddressFake {
    fn kind(&self) -> BackendKind {
        BackendKind::Avahi
    }

    fn announce(&self, _name: &str, _port: u16) -> Result<(), MdnsError> {
        *lock(&self.srv_calls) += 1;
        Err(MdnsError::InvalidState(
            "address fake não publica SRV".to_string(),
        ))
    }

    fn announce_address(&self, name: &str, domain: &str, address: &str) -> Result<(), MdnsError> {
        lock(&self.publishes).push((name.to_string(), domain.to_string(), address.to_string()));
        lock(&self.alive).insert(name.to_string(), true);
        Ok(())
    }

    fn publisher_alive(&self, name: &str) -> bool {
        self.is_alive(name)
    }

    fn withdraw(&self) {
        let mut alive = lock(&self.alive);
        for name in alive.keys() {
            lock(&self.withdrawals).push(name.clone());
        }
        for is_alive in alive.values_mut() {
            *is_alive = false;
        }
    }

    fn cleanup(&self) {
        self.withdraw();
    }

    fn signal_only(&self) {}
}

/// Backend que só sabe publicar SRV (sem override de `announce_address`).
#[derive(Clone)]
struct SrvOnlyBackend {
    announcements: Arc<Mutex<usize>>,
}

impl SrvOnlyBackend {
    fn new() -> Self {
        Self {
            announcements: Arc::new(Mutex::new(0)),
        }
    }

    fn announcements(&self) -> usize {
        *lock(&self.announcements)
    }
}

impl Backend for SrvOnlyBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Avahi
    }

    fn announce(&self, _name: &str, _port: u16) -> Result<(), MdnsError> {
        *lock(&self.announcements) += 1;
        Ok(())
    }

    fn withdraw(&self) {}
    fn cleanup(&self) {}
    fn signal_only(&self) {}
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Bloco habilitado com `domain`/`address` crus de propósito: o manager normaliza no consumo.
fn managed(names: &[&str], refresh_secs: u64) -> MdnsConfig {
    MdnsConfig {
        enabled: true,
        names: names.iter().map(|name| name.to_string()).collect(),
        services: Vec::new(),
        template: None,
        domain: " ravipc-cachy.local ".to_string(),
        address: " 192.168.1.12 ".to_string(),
        refresh_secs,
    }
}

fn manager_with(fake: &AddressFake) -> MdnsManager {
    MdnsManager::with_backend(Box::new(fake.clone()))
}

#[tokio::test]
async fn announces_one_a_record_per_name_with_trimmed_values() {
    let fake = AddressFake::default();
    let manager = manager_with(&fake);

    // ANTES: manager inerte, nenhum endereço no bloco.
    assert_eq!(manager.state(), State::Disabled);
    assert_eq!(manager.address_of("plex"), None);

    // DURANTE: um `announce_address` por nome, domínio/IP trimados.
    manager
        .announce_addresses(&managed(&["plex", "glances"], 30))
        .expect("publicar registros A");

    // DEPOIS: registros publicados e endereços consultáveis.
    assert_eq!(
        fake.published(),
        vec![
            (
                "plex".to_string(),
                "ravipc-cachy.local".to_string(),
                "192.168.1.12".to_string()
            ),
            (
                "glances".to_string(),
                "ravipc-cachy.local".to_string(),
                "192.168.1.12".to_string()
            ),
        ],
        "um announce_address por nome, com whitespace removido"
    );
    assert_eq!(manager.state(), State::Active);
    assert_eq!(
        manager.address_of("plex").as_deref(),
        Some("192.168.1.12"),
        "address_of devolve o IP do bloco"
    );
    assert_eq!(
        manager.address_of("  glances  ").as_deref(),
        Some("192.168.1.12")
    );
    assert_eq!(manager.address_of("absent"), None);
    assert_eq!(fake.srv_calls(), 0, "modo A não publica SRV");
    assert!(manager
        .events()
        .iter()
        .any(|event| event == "announce_address:plex:ravipc-cachy.local:192.168.1.12"));

    manager.withdraw();
}

#[tokio::test]
async fn watchdog_republishes_a_dead_publisher_once() {
    let fake = AddressFake::default();
    let manager = manager_with(&fake);
    manager
        .announce_addresses(&managed(&["plex", "glances"], 1))
        .expect("publicar registros A");

    // ANTES: cada nome tem exatamente um publisher vivo.
    assert_eq!(fake.publishes_for("plex"), 1);
    assert_eq!(fake.publishes_for("glances"), 1);
    assert!(fake.is_alive("plex"));
    assert!(fake.is_alive("glances"));

    // DURANTE: o publisher de `plex` morre longe do manager.
    fake.kill("plex");
    assert!(!fake.is_alive("plex"));

    // DEPOIS: o watchdog republica só o morto, no máximo uma vez até o deadline.
    let deadline = Instant::now() + Duration::from_secs(4);
    while fake.publishes_for("plex") < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        fake.publishes_for("plex"),
        2,
        "publisher morto republicado exatamente uma vez"
    );
    assert_eq!(
        fake.publishes_for("glances"),
        1,
        "publisher vivo não é republicado"
    );
    assert!(fake.is_alive("plex"), "republicação reativa o nome");
    let last = fake.published().pop().expect("publicações registradas");
    assert_eq!(
        last,
        (
            "plex".to_string(),
            "ravipc-cachy.local".to_string(),
            "192.168.1.12".to_string()
        ),
        "republish usa domínio/IP trimados, não os crus da config"
    );
    assert!(manager
        .events()
        .iter()
        .any(|event| event == "republish_address:plex:192.168.1.12"));

    manager.withdraw();
}

#[tokio::test]
async fn withdraw_terminates_all_publishers_and_stops_the_watchdog() {
    let fake = AddressFake::default();
    let manager = manager_with(&fake);
    manager
        .announce_addresses(&managed(&["plex", "glances"], 1))
        .expect("publicar registros A");
    assert_eq!(fake.published().len(), 2);

    // DURANTE
    manager.withdraw();

    // DEPOIS: todos encerrados, estado desligado, endereços limpos.
    assert_eq!(
        fake.withdrawals(),
        vec!["glances".to_string(), "plex".to_string()],
        "withdraw encerra os dois publishers"
    );
    assert_eq!(manager.state(), State::Disabled);
    assert_eq!(manager.address_of("plex"), None);
    assert!(!fake.is_alive("plex"));
    assert!(!fake.is_alive("glances"));

    // O watchdog não pode republicar depois do withdraw.
    let published_before = fake.published().len();
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert_eq!(
        fake.published().len(),
        published_before,
        "watchdog parado não republica após withdraw"
    );
}

#[tokio::test]
async fn none_backend_keeps_the_managed_block_inert() {
    let manager = MdnsManager::new(BackendKind::None).expect("backend none");
    manager
        .announce_addresses(&managed(&["plex"], 15))
        .expect("none é no-op");

    assert_eq!(manager.state(), State::Disabled, "none nunca vira Active");
    assert_eq!(manager.address_of("plex"), None);
    assert!(manager
        .events()
        .iter()
        .any(|event| event == "announce_addresses:none"));
}

#[tokio::test]
async fn disabled_block_and_backend_without_a_records_fail_closed() {
    // Bloco desligado: erro de programação avisado, nada publicado.
    let fake = AddressFake::default();
    let manager = manager_with(&fake);
    let mut disabled = managed(&["plex"], 15);
    disabled.enabled = false;
    let error = manager
        .announce_addresses(&disabled)
        .expect_err("bloco desligado não publica");
    assert!(matches!(error, MdnsError::InvalidState(_)));
    assert!(fake.published().is_empty());
    assert_eq!(manager.state(), State::Disabled);
    assert!(manager
        .events()
        .iter()
        .any(|event| event.starts_with("warn:avahi:")));

    // Backend sem override do default: anúncio A falha fechado, sem SRV.
    let srv_only = SrvOnlyBackend::new();
    let manager = MdnsManager::with_backend(Box::new(srv_only.clone()));
    let error = manager
        .announce_addresses(&managed(&["plex"], 15))
        .expect_err("default do trait é fail-closed");
    assert!(matches!(error, MdnsError::InvalidState(_)));
    assert_eq!(manager.state(), State::Failed);
    assert_eq!(srv_only.announcements(), 0, "não cai para o announce SRV");
    assert!(manager
        .events()
        .iter()
        .any(|event| event.starts_with("warn:avahi:")));
    assert!(manager
        .events()
        .iter()
        .any(|event| event == "cleanup:term:1s:kill:wait"));
}
