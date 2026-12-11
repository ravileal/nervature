use nervature::db;
use nervature::ephemeral::EphemeralManager;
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
