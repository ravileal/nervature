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

/// Pure guard matrix for the reaper-initiated sleeps: state and access freshness are both
/// decisive. `Idle` sleeps only without a recent access (wake grace window), `Running` sleeps
/// only when expired past both `idle_after_seconds` and the grace window, and every other
/// state is never eligible.
#[test]
fn sleep_guard_matrix() {
    use nervature::ephemeral::{should_sleep_if_expired, should_sleep_if_idle, WAKE_GRACE};
    use std::time::Duration;

    let fresh = Some(Duration::from_millis(500));
    let boundary = Some(WAKE_GRACE);
    let old = Some(WAKE_GRACE + Duration::from_secs(1));

    let idle_cases = [
        (EphemeralState::Idle, None, true),
        (EphemeralState::Idle, old, true),
        (EphemeralState::Idle, boundary, true),
        (EphemeralState::Idle, fresh, false),
        (EphemeralState::Starting, None, false),
        (EphemeralState::Starting, old, false),
        (EphemeralState::Running, None, false),
        (EphemeralState::Running, old, false),
        (EphemeralState::Stopping, None, false),
        (EphemeralState::Error, None, false),
        (EphemeralState::Disabled, None, false),
    ];
    for (state, age, expected) in idle_cases {
        assert_eq!(
            should_sleep_if_idle(state, age),
            expected,
            "sleep_if_idle state={} age={age:?}",
            state.as_str()
        );
    }

    let expired_cases = [
        (EphemeralState::Running, None, 60u64, true),
        (
            EphemeralState::Running,
            Some(Duration::from_secs(61)),
            60,
            true,
        ),
        (
            EphemeralState::Running,
            Some(Duration::from_secs(60)),
            60,
            true,
        ),
        (
            EphemeralState::Running,
            Some(Duration::from_secs(59)),
            60,
            false,
        ),
        (EphemeralState::Running, old, 60, false),
        (EphemeralState::Running, fresh, 60, false),
        // Grace window protects the touch -> ensure_running gap even with a tiny idle timeout.
        (
            EphemeralState::Running,
            Some(Duration::from_secs(2)),
            1,
            false,
        ),
        (EphemeralState::Running, Some(WAKE_GRACE), 5, true),
        (EphemeralState::Idle, None, 60, false),
        (EphemeralState::Idle, old, 60, false),
        (EphemeralState::Starting, None, 60, false),
        (EphemeralState::Stopping, None, 60, false),
        (EphemeralState::Error, None, 60, false),
        (EphemeralState::Disabled, None, 60, false),
    ];
    for (state, age, idle_after, expected) in expired_cases {
        assert_eq!(
            should_sleep_if_expired(state, age, idle_after),
            expected,
            "sleep_if_expired state={} age={age:?} idle_after={idle_after}",
            state.as_str()
        );
    }
}

/// A guarded idle sleep must not touch a service whose wake failed without Docker: state and
/// DB row stay `error` (positive: error/last_error kept; negative: never `stopping`/`idle`).
#[tokio::test]
async fn sleep_if_idle_leaves_errored_service_untouched() {
    let p = pool("sleep-if-idle-error").await;
    let mgr = EphemeralManager::new(p.clone(), None);
    mgr.reconcile_replacing(&[svc("svc1", "ns1", 9001)])
        .await
        .unwrap();
    assert_eq!(mgr.list_status().await[0].state, EphemeralState::Idle);

    // Failed wake without Docker: Idle -> Starting -> Error.
    assert!(mgr.ensure_running("svc1").await.is_err());
    let before = mgr.list_status().await;
    assert_eq!(before[0].state, EphemeralState::Error);
    assert!(before[0].last_error.is_some());

    let slept = mgr.sleep_if_idle("svc1").await.unwrap();
    assert!(!slept, "an Error service is not eligible for idle sleep");

    let after = mgr.list_status().await;
    assert_eq!(after[0].state, EphemeralState::Error);
    assert_eq!(after[0].last_error, before[0].last_error);
    assert_ne!(after[0].state, EphemeralState::Stopping);
    assert_ne!(after[0].state, EphemeralState::Idle);
    let row = db::ephemeral::get_service(&p, "svc1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "error");
    assert!(row.last_error.is_some());
}

/// Best-effort idle branch: an eligible `Idle` service with no Docker client stays `Idle`
/// (never flips to `Error`/`Stopping`), and a fresh access aborts the sleep untouched.
#[tokio::test]
async fn sleep_if_idle_aborts_on_fresh_access_and_missing_docker() {
    let p = pool("sleep-if-idle-fresh").await;
    let cfg = serde_json::to_string(&svc("svc1", "ns1", 9001)).unwrap();
    db::ephemeral::upsert_service(&p, "svc1", "ns1", &cfg, "idle")
        .await
        .unwrap();
    db::ephemeral::touch_access(&p, "svc1").await.unwrap();
    let mgr = EphemeralManager::new(p.clone(), None);
    mgr.load_from_db().await.unwrap();
    assert_eq!(mgr.list_status().await[0].state, EphemeralState::Idle);
    assert!(mgr.list_status().await[0].last_access_at.is_some());

    let slept = mgr.sleep_if_idle("svc1").await.unwrap();
    assert!(
        !slept,
        "a just-touched Idle service must not be put to sleep"
    );
    let status = mgr.list_status().await;
    assert_eq!(status[0].state, EphemeralState::Idle);
    assert_eq!(status[0].last_error, None);
    assert!(status[0].last_access_at.is_some());
    let row = db::ephemeral::get_service(&p, "svc1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "idle");
    assert!(row.last_access_at.is_some());

    // Without a Docker client even an eligible Idle service is left untouched (best effort).
    let p2 = pool("sleep-if-idle-nodocker").await;
    let mgr2 = EphemeralManager::new(p2.clone(), None);
    mgr2.reconcile_replacing(&[svc("svc2", "ns1", 9002)])
        .await
        .unwrap();
    let slept = mgr2.sleep_if_idle("svc2").await.unwrap();
    assert!(!slept);
    let status = mgr2.list_status().await;
    assert_eq!(status[0].state, EphemeralState::Idle);
    assert_eq!(status[0].last_error, None);
    assert_ne!(status[0].state, EphemeralState::Error);
    let row = db::ephemeral::get_service(&p2, "svc2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "idle");
    assert!(row.last_error.is_none());
}

/// Running-expired sleep re-checks freshness under the lock: a recent access keeps the service
/// `Running`, and non-Running states are untouched by the expired branch.
#[tokio::test]
async fn sleep_if_expired_aborts_on_fresh_access_and_wrong_state() {
    let p = pool("sleep-if-expired-fresh").await;
    let cfg = serde_json::to_string(&svc("svc1", "ns1", 9001)).unwrap();
    db::ephemeral::upsert_service(&p, "svc1", "ns1", &cfg, "idle")
        .await
        .unwrap();
    db::ephemeral::touch_access(&p, "svc1").await.unwrap();
    db::ephemeral::set_state(&p, "svc1", "running", None)
        .await
        .unwrap();
    let mgr = EphemeralManager::new(p.clone(), None);
    mgr.load_from_db().await.unwrap();
    assert_eq!(mgr.list_status().await[0].state, EphemeralState::Running);

    let slept = mgr.sleep_if_expired("svc1", 60).await.unwrap();
    assert!(!slept, "fresh access means the service is not expired");
    let status = mgr.list_status().await;
    assert_eq!(status[0].state, EphemeralState::Running);
    assert_eq!(status[0].last_error, None);
    assert_ne!(status[0].state, EphemeralState::Stopping);
    assert_ne!(status[0].state, EphemeralState::Idle);
    let row = db::ephemeral::get_service(&p, "svc1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "running");

    // Wrong state (Idle): expired sleep aborts without touching anything.
    let p2 = pool("sleep-if-expired-idle").await;
    let mgr2 = EphemeralManager::new(p2.clone(), None);
    mgr2.reconcile_replacing(&[svc("svc2", "ns1", 9002)])
        .await
        .unwrap();
    let slept = mgr2.sleep_if_expired("svc2", 0).await.unwrap();
    assert!(!slept);
    let status = mgr2.list_status().await;
    assert_eq!(status[0].state, EphemeralState::Idle);
    assert_eq!(status[0].last_error, None);
    let row = db::ephemeral::get_service(&p2, "svc2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "idle");
}

/// Explicit API sleep refuses a disabled service (state and DB stay `disabled`) and still
/// rejects unknown names.
#[tokio::test]
async fn explicit_sleep_rejects_disabled_and_unknown() {
    let p = pool("explicit-sleep-disabled").await;
    let mgr = EphemeralManager::new(p.clone(), None);
    mgr.reconcile_replacing(&[svc("svc1", "ns1", 9001)])
        .await
        .unwrap();
    mgr.reconcile_replacing(&[]).await.unwrap();
    assert_eq!(mgr.list_status().await[0].state, EphemeralState::Disabled);

    let err = mgr.sleep("svc1").await.unwrap_err();
    assert!(err.to_string().contains("disabled"), "err={err}");
    let status = mgr.list_status().await;
    assert_eq!(status[0].state, EphemeralState::Disabled);
    assert_eq!(status[0].last_error, None);
    assert_ne!(status[0].state, EphemeralState::Idle);
    let row = db::ephemeral::get_service(&p, "svc1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "disabled");

    let err = mgr.sleep("ghost").await.unwrap_err();
    assert!(err.to_string().contains("unknown"), "err={err}");
}
