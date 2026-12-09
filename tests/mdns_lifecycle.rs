//! Task 1 — ciclo de vida do mDNS (RED antes do GREEN).
//! Testes que não usam fake rodam no `cargo test` padrão; os de fake com a feature.

#[cfg(feature = "mdns-fake")]
use nervature::mdns::FakeBackend;
use nervature::mdns::{resolve_name, Backend, BackendKind, MdnsError, MdnsManager, State};

#[test]
fn none_is_disabled_and_never_spawns() {
    let manager = MdnsManager::new(BackendKind::None).expect("backend none");
    // ANTES
    assert_eq!(manager.state(), State::Disabled);
    assert_eq!(manager.spawn_count(), 0);

    // DURANTE
    manager.announce("nrv", 8097).expect("announce no-op");
    assert_eq!(
        manager.state(),
        State::Disabled,
        "none não pode virar Active"
    );
    assert_eq!(manager.spawn_count(), 0, "none não cria subprocess");

    // DEPOIS
    manager.withdraw();
    assert_eq!(manager.state(), State::Disabled);
    assert_eq!(manager.spawn_count(), 0);
    assert!(!manager.events().iter().any(|event| event == "withdraw"));
}

#[cfg(feature = "mdns-fake")]
#[test]
fn fake_records_announce_then_single_withdraw() {
    let fake = FakeBackend::new(false);
    let manager = MdnsManager::with_backend(Box::new(fake));
    assert_eq!(manager.state(), State::Disabled);

    manager.announce("nrv", 8097).expect("announce");
    assert_eq!(manager.state(), State::Active);
    assert!(manager
        .events()
        .iter()
        .any(|event| event == "announce:nrv:8097"));
    assert!(!manager.events().iter().any(|event| event == "withdraw"));

    manager.withdraw();
    assert_eq!(manager.state(), State::Disabled);
    assert_eq!(
        manager
            .events()
            .iter()
            .filter(|event| *event == "withdraw")
            .count(),
        1,
        "withdraw exatamente uma vez"
    );
    assert!(!manager.events().iter().any(|event| event == "cleanup"));
}

#[cfg(feature = "mdns-fake")]
#[test]
fn failed_backend_cleans_partial_and_never_withdraws() {
    let fake = FakeBackend::new(true);
    let manager = MdnsManager::with_backend(Box::new(fake));

    let error = manager.announce("nrv", 8097).expect_err("fake falha");
    assert!(matches!(error, MdnsError::Runtime { .. }));
    assert_eq!(manager.state(), State::Failed);
    assert!(manager
        .events()
        .iter()
        .any(|event| event == "warn:fake:spawn inexistente"));
    assert!(manager
        .events()
        .iter()
        .any(|event| event == "cleanup:term:1s:kill:wait"));

    manager.withdraw();
    assert_eq!(manager.state(), State::Failed);
    assert!(!manager.events().iter().any(|event| event == "withdraw"));
}

#[test]
fn invalid_config_is_explicit() {
    let unknown = BackendKind::parse("bogus").expect_err("backend desconhecido");
    assert!(matches!(unknown, MdnsError::Config(_)));
    assert_eq!(
        BackendKind::parse("none").expect("none válido"),
        BackendKind::None
    );

    #[cfg(not(feature = "mdns-avahi"))]
    {
        let no_feature = BackendKind::parse("avahi").expect_err("feature desligada");
        assert!(matches!(no_feature, MdnsError::Config(_)));
    }
}

#[test]
fn name_precedence_and_mdns_label_limit() {
    assert_eq!(
        resolve_name(Some("flag-name"), Some("mesh-name")).expect("flag"),
        "flag-name"
    );
    assert_eq!(
        resolve_name(None, Some("mesh-name")).expect("mesh"),
        "mesh-name"
    );
    let long = "a".repeat(64);
    assert!(resolve_name(Some(&long), None).is_err(), "rótulo >63 bytes");
}

#[cfg(feature = "mdns-fake")]
#[test]
fn repeated_announce_is_rejected_without_leaking_a_second_child() {
    let manager = MdnsManager::with_backend(Box::new(FakeBackend::new(false)));
    manager.announce("nrv", 8097).expect("primeiro announce");
    assert_eq!(manager.state(), State::Active);

    let error = manager
        .announce("nrv", 8098)
        .expect_err("announce em Active é transição proibida");
    assert!(matches!(error, MdnsError::InvalidState(_)));
    assert_eq!(manager.state(), State::Active);
    assert_eq!(manager.spawn_count(), 0);
    assert_eq!(
        manager
            .events()
            .iter()
            .filter(|event| event.starts_with("announce:nrv:"))
            .count(),
        1,
        "segundo announce não pode ser registrado"
    );
}

struct FailingProcessBackend;

impl Backend for FailingProcessBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Avahi
    }

    fn announce(&self, _name: &str, _port: u16) -> Result<(), MdnsError> {
        Err(MdnsError::Runtime {
            backend: "avahi",
            message: "spawn failed".to_string(),
        })
    }

    fn withdraw(&self) {}

    fn cleanup(&self) {}

    fn signal_only(&self) {}
}

#[test]
fn failed_spawn_does_not_count_as_a_spawn() {
    let manager = MdnsManager::with_backend(Box::new(FailingProcessBackend));
    let error = manager.announce("nrv", 8097).expect_err("spawn falha");
    assert!(matches!(error, MdnsError::Runtime { .. }));
    assert_eq!(manager.spawn_count(), 0, "spawn falho não pode contar");
    assert_eq!(manager.state(), State::Failed);
    assert!(manager
        .events()
        .iter()
        .any(|event| event == "warn:avahi:spawn failed"));
}

#[test]
fn terminate_uses_child_kill_without_new_dependency() {
    let source = include_str!("../src/mdns.rs");
    let manifest = include_str!("../Cargo.toml");
    assert!(
        source.contains("child.kill()"),
        "Child::kill é o SIGKILL estável no handle (start_kill é instável nesta toolchain)"
    );
    assert!(
        !source.contains("libc::"),
        "sem libc: o handle Child existe"
    );
    assert!(!manifest.contains("libc ="), "nenhuma dependência nova");
}
