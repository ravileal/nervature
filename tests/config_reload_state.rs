//! Task 1 of the online config reload: `AppState` must expose its config as a hot-swappable
//! value, not as an immutable field frozen at boot.
//!
//! The test drives the state directly (no HTTP): it reads the initial value, swaps `routes` and
//! `mdns_config` through the shared handles, and asserts that a clone made *before* the swap sees
//! the new value. That proves the mutation reached the same state (no rebuild) and that a second,
//! independent state is not affected.

use std::sync::{Arc, RwLock};

use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::routes::{EventsConfig, MdnsConfig};
use sqlx::SqlitePool;

fn mdns(enabled: bool, name: &str, domain: &str, address: &str) -> MdnsConfig {
    MdnsConfig {
        enabled,
        names: vec![name.to_string()],
        services: Vec::new(),
        template: None,
        domain: domain.to_string(),
        address: address.to_string(),
        refresh_secs: 5,
    }
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = nervature::db::init(path.to_str().unwrap())
        .await
        .expect("init db");
    (pool, dir)
}

fn estado(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(RwLock::new(None)),
        mdns_config: Arc::new(RwLock::new(MdnsConfig::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        nginx: None,
    }
}

#[tokio::test]
async fn routes_and_mdns_config_swap_without_rebuilding_state() {
    let (pool, _dir) = pool_temporario().await;
    let state = estado(pool.clone());
    let observer = state.clone();

    // ANTES: no routes file, inert mDNS block, empty path in tests.
    assert!(state.routes.read().unwrap().is_none());
    assert!(!state.mdns_config.read().unwrap().enabled);
    assert!(state.mdns.read().unwrap().is_none());
    assert!(state.config_path.as_os_str().is_empty());
    // Positive + negative: the reload lock is free now and is the same lock every handler sees.
    assert!(state.reload_lock.try_lock().is_ok());

    let novo_mdns = mdns(true, "plex", "ravipc-cachy.local", "192.168.1.12");
    let novo_config = EventsConfig {
        default_topic: Some("hot".to_string()),
        mdns: novo_mdns.clone(),
        ..EventsConfig::default()
    };

    // DURANTE: swap in place, the way `/config/reload` will (Tasks 2-6).
    let _reload = state.reload_lock.lock().await;
    *state.routes.write().unwrap() = Some(Arc::new(novo_config.clone()));
    *state.mdns_config.write().unwrap() = novo_mdns.clone();

    // DEPOIS: the observer created before the swap shares the same state, so it sees the new
    // value; nothing was rebuilt.
    let visto = observer
        .routes
        .read()
        .unwrap()
        .clone()
        .expect("routes visible through the shared state");
    assert_eq!(visto.default_topic.as_deref(), Some("hot"));
    assert_eq!(visto.mdns, novo_mdns, "whole config visible, not a copy");

    let mdns_visto = observer.mdns_config.read().unwrap().clone();
    assert!(mdns_visto.enabled);
    assert_eq!(mdns_visto.names, vec!["plex".to_string()]);
    assert_eq!(mdns_visto.domain, "ravipc-cachy.local");
    assert_eq!(mdns_visto.address, "192.168.1.12");

    // NEGATIVO: a separate state built independently keeps its own defaults; the swap is local
    // to this state and never leaks to a new hub instance.
    let outro = estado(pool);
    assert!(outro.routes.read().unwrap().is_none());
    assert!(!outro.mdns_config.read().unwrap().enabled);

    drop(_reload);
    assert!(observer.reload_lock.try_lock().is_ok());
}

/// Task 2's `/config/reload` handler must hold `reload_lock` across DB/mDNS/nginx `.await`s, so
/// the guard has to be `Send`. `tokio::spawn` rejects a non-`Send` future at compile time; the
/// try_lock assertions then prove the lock actually serializes the two reloads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reload_lock_serializes_reloads_across_awaits() {
    use std::time::Duration;

    let (pool, _dir) = pool_temporario().await;
    let state = estado(pool);
    let holder = state.clone();
    let waiter = state.clone();

    let (acquired_tx, acquired_rx) = tokio::sync::oneshot::channel();
    let holder_task = tokio::spawn(async move {
        let _guard = holder.reload_lock.lock().await;
        let _ = acquired_tx.send(());
        // Holding the guard across an await is the exact shape Task 2 needs.
        tokio::time::sleep(Duration::from_millis(50)).await;
        *holder.routes.write().unwrap() = None;
    });

    acquired_rx.await.expect("holder acquired the lock");
    // NEGATIVO: while the holder awaits, a second reload cannot enter.
    assert!(waiter.reload_lock.try_lock().is_err());

    holder_task.await.expect("holder task finishes");
    // DEPOIS: the lock is released and a later reload can enter.
    assert!(waiter.reload_lock.try_lock().is_ok());
}
