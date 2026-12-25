use nervature::db;
use nervature::ephemeral::{idle_container_should_stop, EphemeralManager, EphemeralState};
use nervature::routes::{EphemeralServiceConfig, EventsConfig};

async fn pool(name: &str) -> sqlx::SqlitePool {
    let path =
        std::env::temp_dir().join(format!("hub-ephemeral-{}-{}.db", name, std::process::id()));
    let _ = std::fs::remove_file(&path);
    db::migration::init(path.to_str().unwrap()).await.unwrap()
}

fn svc(name: &str, ns: &str, port: u16) -> EphemeralServiceConfig {
    EphemeralServiceConfig {
        name: name.into(),
        namespace: ns.into(),
        containers: vec!["app-1".into()],
        target_url: "http://127.0.0.1:3000".into(),
        gate_port: port,
        idle_after_seconds: 60,
        wake_timeout_ms: 5000,
        health_path: Some("/health".into()),
    }
}

#[test]
fn validate_rejects_bad_ephemeral_config() {
    let mut cfg = EventsConfig {
        producers: Default::default(),
        default_topic: None,
        topics: Default::default(),
        activities: vec![],
        pipelines: vec![],
        ephemeral_services: vec![svc("Bad Name", "ns", 9001)],
        mdns: Default::default(),
        nginx: Default::default(),
        nerv_sources: Default::default(),
        tray: Default::default(),
    };
    assert!(cfg.validate().is_err());

    cfg.ephemeral_services = vec![svc("ok", "bad ns", 9001)];
    assert!(cfg.validate().is_err());

    cfg.ephemeral_services = vec![svc("ok", "ok-ns", 0)];
    assert!(cfg.validate().is_err());

    cfg.ephemeral_services = vec![EphemeralServiceConfig {
        containers: vec![],
        ..svc("ok", "ok-ns", 9001)
    }];
    assert!(cfg.validate().is_err());

    cfg.ephemeral_services = vec![svc("ok", "ok-ns", 9001), svc("ok", "ok-ns", 9002)];
    assert!(cfg.validate().unwrap_err().contains("duplicate name"));

    cfg.ephemeral_services = vec![svc("a", "ok-ns", 9001), svc("b", "ok-ns", 9001)];
    assert!(cfg.validate().unwrap_err().contains("duplicate gate_port"));

    cfg.ephemeral_services = vec![svc("ok", "ok-ns", 9001)];
    assert!(cfg.validate().is_ok());
}

#[tokio::test]
async fn db_round_trip_and_touch() {
    let p = pool("db-roundtrip").await;
    let row = db::ephemeral::upsert_service(&p, "svc1", "ns1", "{}", "idle")
        .await
        .unwrap();
    assert_eq!(row.state, "idle");
    let got = db::ephemeral::get_service(&p, "svc1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.namespace, "ns1");

    let touched = db::ephemeral::touch_access(&p, "svc1")
        .await
        .unwrap()
        .unwrap();
    assert!(touched.last_access_at.is_some());

    let running = db::ephemeral::set_state(&p, "svc1", "running", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(running.state, "running");
    assert!(running.last_started_at.is_some());

    let listed = db::ephemeral::list_by_namespace(&p, "ns1").await.unwrap();
    assert_eq!(listed.len(), 1);
}

#[tokio::test]
async fn manager_touch_namespace_marks_access() {
    let p = pool("mgr-touch").await;
    db::ephemeral::upsert_service(
        &p,
        "svc1",
        "ns1",
        &serde_json::to_string(&svc("svc1", "ns1", 9001)).unwrap(),
        "idle",
    )
    .await
    .unwrap();
    let mgr = EphemeralManager::new(p.clone(), None);
    mgr.load_from_db().await.unwrap();
    mgr.touch_namespace("ns1").await;
    let got = db::ephemeral::get_service(&p, "svc1")
        .await
        .unwrap()
        .unwrap();
    assert!(got.last_access_at.is_some());
}

/// Decision matrix for the reaper's idle-container branch. Only `Idle` + a container that is
/// actually running may be stopped; `Running` keeps its `last_access` rule and every other state
/// (`Starting`, `Stopping`, `Error`, `Disabled`) must never be touched by this branch.
#[test]
fn idle_container_should_stop_matrix() {
    let cases = [
        (EphemeralState::Idle, true, true),
        (EphemeralState::Idle, false, false),
        (EphemeralState::Starting, true, false),
        (EphemeralState::Starting, false, false),
        (EphemeralState::Running, true, false),
        (EphemeralState::Running, false, false),
        (EphemeralState::Stopping, true, false),
        (EphemeralState::Stopping, false, false),
        (EphemeralState::Error, true, false),
        (EphemeralState::Error, false, false),
        (EphemeralState::Disabled, true, false),
        (EphemeralState::Disabled, false, false),
    ];
    for (state, container_running, expected) in cases {
        assert_eq!(
            idle_container_should_stop(state, container_running),
            expected,
            "state={} container_running={container_running}",
            state.as_str()
        );
    }
}

/// The reaper must treat a failed container inspection (or a missing docker client) as best
/// effort: an `Idle` service stays `Idle`, never flips to `Error`.
#[tokio::test]
async fn reap_once_idle_service_without_docker_stays_idle() {
    let p = pool("reap-idle-no-docker").await;
    let mgr = EphemeralManager::new(p.clone(), None);
    mgr.reconcile_replacing(&[svc("svc1", "ns1", 9001)])
        .await
        .unwrap();
    assert_eq!(mgr.list_status().await[0].state, EphemeralState::Idle);

    mgr.reap_once().await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let status = mgr.list_status().await;
    assert_eq!(status[0].state, EphemeralState::Idle);
    assert_eq!(
        status[0].last_error, None,
        "best-effort inspect errors must not mark the service as errored"
    );
    let row = db::ephemeral::get_service(&p, "svc1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "idle");
}

/// Reload is the complete truth: a service that leaves the file is `disabled`, and a service
/// that comes back must be wakeable again (`idle`), never stuck in the terminal `disabled` state
/// carried by the runtime row (the boot guard is not the reload contract).
#[tokio::test]
async fn reconcile_replacing_reactivates_a_service_that_returns_to_the_file() {
    let p = pool("reactivate").await;
    let mgr = EphemeralManager::new(p.clone(), None);

    // ANTES: the service is present and idle, with the gate eligible to wake it.
    mgr.reconcile_replacing(&[svc("svc1", "ns1", 9001)])
        .await
        .unwrap();
    let status = mgr.list_status().await;
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].state, EphemeralState::Idle);

    // DURANTE: the file drops it -> disabled in memory and in the DB.
    assert_eq!(mgr.reconcile_replacing(&[]).await.unwrap(), 1);
    assert_eq!(mgr.list_status().await[0].state, EphemeralState::Disabled);
    assert_eq!(
        db::ephemeral::get_service(&p, "svc1")
            .await
            .unwrap()
            .unwrap()
            .state,
        "disabled"
    );

    // DURANTE/DEPOIS: the file brings it back -> idle again (no duplicate runtime entry).
    assert_eq!(
        mgr.reconcile_replacing(&[svc("svc1", "ns1", 9001)])
            .await
            .unwrap(),
        0,
        "re-adding an existing row disables nobody"
    );
    let status = mgr.list_status().await;
    assert_eq!(status.len(), 1, "one runtime entry per name");
    assert_eq!(
        status[0].state,
        EphemeralState::Idle,
        "a re-added service must be wakeable again"
    );
    assert_ne!(
        status[0].state,
        EphemeralState::Disabled,
        "the terminal marker from the previous reload cannot survive"
    );
    assert_eq!(
        db::ephemeral::get_service(&p, "svc1")
            .await
            .unwrap()
            .unwrap()
            .state,
        "idle",
        "the DB mirrors the reactivated state"
    );
}
