//! M2d — per-subscriber environment variables.
use nervature::db;
use nervature::destinations::command::env_do_executor;
use nervature::destinations::ExecutorConfig;
use nervature::models;
use nervature::provision;
use nervature::routes::EventsConfig;
use sqlx::SqlitePool;

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-subscriber-env-{}-{}-{}.db",
        name,
        std::process::id(),
        std::thread::current().name().unwrap_or("t")
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn config_with_env(env_json: &str) -> EventsConfig {
    let cfg_str = format!(
        r#"{{
  "topics": {{
    "t": {{"subscribers": [
      {{"name": "sub", "kind": "command", "command": "echo hi", "env": {env_json}}}
    ]}}
  }}
}}"#
    );
    let cfg: EventsConfig = serde_json::from_str(&cfg_str).expect("config");
    cfg.validate().expect("config valida");
    cfg
}

fn config_without_env() -> EventsConfig {
    let cfg_str = r#"{
  "topics": {
    "t": {"subscribers": [
      {"name": "sub", "kind": "command", "command": "echo hi"}
    ]}
  }
}"#;
    let cfg: EventsConfig = serde_json::from_str(cfg_str).expect("config");
    cfg.validate().expect("config valida");
    cfg
}

#[tokio::test]
async fn env_persists_as_json() {
    let pool = pool_test("persist").await;
    let cfg = config_with_env(r#"["FOO","BAR"]"#);
    let r = provision::aplicar(&pool, &cfg, false, false).await.expect("aplicar");
    assert_eq!(r.subscribers_criados, 1);

    let topics = db::topics::list_topics(&pool).await.expect("list");
    let sub = &topics[0].subscribers[0];
    assert_eq!(sub.env, vec!["FOO".to_string(), "BAR".to_string()]);

    // raw column is JSON
    let raw: String = sqlx::query_scalar("SELECT env FROM subscribers WHERE name = 'sub'")
        .fetch_one(&pool)
        .await
        .expect("raw");
    assert_eq!(raw, r#"["FOO","BAR"]"#);
}

#[tokio::test]
async fn reconcile_compares_and_updates_env() {
    let pool = pool_test("reconcile").await;
    let cfg1 = config_with_env(r#"["OLD"]"#);
    provision::aplicar(&pool, &cfg1, false, false).await.expect("1");

    let cfg2 = config_with_env(r#"["NEW"]"#);
    let r = provision::aplicar(&pool, &cfg2, false, false).await.expect("2");
    assert_eq!(r.subscribers_atualizados, 1, "env divergence must update: {r:?}");

    let topics = db::topics::list_topics(&pool).await.expect("list");
    assert_eq!(topics[0].subscribers[0].env, vec!["NEW".to_string()]);
}

#[tokio::test]
async fn old_config_defaults_to_empty_and_does_not_diverge() {
    let pool = pool_test("default").await;
    let cfg = config_without_env();
    let r1 = provision::aplicar(&pool, &cfg, false, false).await.expect("1");
    assert_eq!(r1.subscribers_criados, 1);

    let topics = db::topics::list_topics(&pool).await.expect("list");
    assert!(topics[0].subscribers[0].env.is_empty());

    let r2 = provision::aplicar(&pool, &cfg, false, false).await.expect("2");
    assert_eq!(r2.subscribers_atualizados, 0, "default must not diverge: {r2:?}");
    assert!(!r2.mudou());
}

#[tokio::test]
async fn missing_env_name_does_not_fail_delivery() {
    let global_name = format!("EH_TEST_GLOBAL_{}", std::process::id());
    let missing_name = format!("EH_TEST_MISSING_{}", std::process::id());
    std::env::set_var(&global_name, "global-value");
    std::env::remove_var(&missing_name);

    let cfg = ExecutorConfig {
        socket: String::new(),
        image: String::new(),
        network: String::new(),
        timeout_ms: 10_000,
        env: vec![global_name.clone()],
        peer_routes: String::new(),
        scripts: String::new(),
        bootstrap_dir: String::new(),
        stack_dir: String::new(),
        writable_root: String::new(),
        run_timeout_max_ms: 60_000,
        limits: std::sync::Arc::new(std::sync::RwLock::new(
            nervature::destinations::ExecutorLimits::default(),
        )),
    };
    let out = env_do_executor(&cfg, &[missing_name.clone()]);
    assert!(
        out.iter().any(|(k, v)| k == &global_name && v == "global-value"),
        "global env must be forwarded"
    );
    assert!(
        !out.iter().any(|(k, _)| k == &missing_name),
        "missing subscriber env must not be forwarded"
    );

    std::env::remove_var(&global_name);
}

#[test]
fn global_env_forwarded_alongside_subscriber_env() {
    let global_name = format!("EH_TEST_G2_{}", std::process::id());
    let sub_name = format!("EH_TEST_S2_{}", std::process::id());
    std::env::set_var(&global_name, "gval");
    std::env::set_var(&sub_name, "sval");

    let cfg = ExecutorConfig {
        socket: String::new(),
        image: String::new(),
        network: String::new(),
        timeout_ms: 10_000,
        env: vec![global_name.clone()],
        peer_routes: String::new(),
        scripts: String::new(),
        bootstrap_dir: String::new(),
        stack_dir: String::new(),
        writable_root: String::new(),
        run_timeout_max_ms: 60_000,
        limits: std::sync::Arc::new(std::sync::RwLock::new(
            nervature::destinations::ExecutorLimits::default(),
        )),
    };
    let out = env_do_executor(&cfg, &[sub_name.clone()]);
    assert!(out.iter().any(|(k, v)| k == &global_name && v == "gval"));
    assert!(out.iter().any(|(k, v)| k == &sub_name && v == "sval"));

    std::env::remove_var(&global_name);
    std::env::remove_var(&sub_name);
}

#[test]
fn dedupe_and_trim_normalization() {
    let input = vec![
        "  FOO  ".to_string(),
        "FOO".to_string(),
        "".to_string(),
        "  ".to_string(),
        "BAR".to_string(),
    ];
    assert_eq!(models::normalize_env(&input), vec!["FOO", "BAR"]);

    // parse_env_column
    assert_eq!(
        models::parse_env_column(r#"["  A  ","A","","B"]"#),
        vec!["A", "B"]
    );
    // invalid -> empty
    assert!(models::parse_env_column("not json").is_empty());
    // old/missing defaults
    assert!(models::parse_env_column("[]").is_empty());
}

#[tokio::test]
async fn env_persists_normalized() {
    let pool = pool_test("norm").await;
    let cfg = config_with_env(r#"["  FOO  ","FOO","","BAR"]"#);
    provision::aplicar(&pool, &cfg, false, false).await.expect("aplicar");
    let topics = db::topics::list_topics(&pool).await.expect("list");
    assert_eq!(topics[0].subscribers[0].env, vec!["FOO", "BAR"]);
}
