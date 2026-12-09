//! Task 1 — ciclo de vida do mDNS (RED antes do GREEN).

use nervature::mdns::{resolve_name, BackendKind, FakeBackend, MdnsError, MdnsManager, State};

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

#[test]
fn failed_backend_cleans_partial_and_never_withdraws() {
    let fake = FakeBackend::new(true);
    let manager = MdnsManager::with_backend(Box::new(fake));

    let error = manager.announce("nrv", 8097).expect_err("fake falha");
    assert_eq!(error.exit_code(), 4);
    assert_eq!(manager.state(), State::Failed);
    assert!(manager.events().iter().any(|event| event == "cleanup"));

    manager.withdraw();
    assert_eq!(manager.state(), State::Failed);
    assert!(!manager.events().iter().any(|event| event == "withdraw"));
}

#[test]
fn invalid_config_is_explicit() {
    let unknown = BackendKind::parse("bogus").expect_err("backend desconhecido");
    assert_eq!(unknown.exit_code(), 3);
    assert!(matches!(unknown, MdnsError::Config(_)));
    assert_eq!(
        BackendKind::parse("none").expect("none válido"),
        BackendKind::None
    );

    #[cfg(not(feature = "mdns-avahi"))]
    {
        let no_feature = BackendKind::parse("avahi").expect_err("feature desligada");
        assert_eq!(no_feature.exit_code(), 3);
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
