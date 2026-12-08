use nervature::db;
use nervature::repo_config;

async fn pool(name: &str) -> sqlx::SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-repo-config-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().unwrap()).await.unwrap()
}

#[test]
fn parse_yaml_and_json() {
    let y = "version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded:\n    subscribers: []\n";
    let cfg = repo_config::parse(y).unwrap();
    assert_eq!(cfg.topics.len(), 1);

    let j = r#"{"version":1,"namespace":"anime2","topics":{"t":{"subscribers":[]}}}"#;
    let cfg = repo_config::parse(j).unwrap();
    assert_eq!(cfg.namespace, "anime2");
}

#[tokio::test]
async fn apply_repo_config_creates_topics_and_is_idempotent() {
    let pool = pool("creates").await;
    let y = r#"
version: 1
namespace: anime2
topics:
  anime.downloaded:
    description: downloaded
    subscribers:
      - name: notify
        kind: webhook
        url: http://example.com/hook
"#;
    let r1 = repo_config::apply_text(&pool, "anime2", y, false, false).await.unwrap();
    assert!(r1.changed);
    assert_eq!(r1.summary.topics_criados, 1);
    assert_eq!(r1.summary.subscribers_criados, 1);

    // idempotent
    let r2 = repo_config::apply_text(&pool, "anime2", y, false, false).await.unwrap();
    assert!(!r2.changed);
    assert_eq!(r2.summary.topics_criados, 0);
    assert_eq!(r2.summary.subscribers_criados, 0);
    assert_eq!(r2.summary.subscribers_atualizados, 0);

    // dry-run does not create new things
    let y2 = r#"
version: 1
namespace: anime2
topics:
  anime.downloaded:
    subscribers:
      - name: notify
        kind: webhook
        url: http://example.com/hook
  anime.new:
    subscribers: []
"#;
    let r3 = repo_config::apply_text(&pool, "anime2", y2, true, false).await.unwrap();
    assert!(r3.dry_run);
    assert!(r3.changed);
    assert_eq!(r3.summary.topics_criados, 1);
    // still not actually created
    let topics = db::topics::list_topics(&pool).await.unwrap();
    assert!(topics.iter().all(|t| t.name != "anime.new"));
}

#[tokio::test]
async fn apply_repo_config_rejects_namespace_mismatch() {
    let pool = pool("mismatch").await;
    let y = "version: 1\nnamespace: other\ntopics: {}\n";
    let err = repo_config::apply_text(&pool, "anime2", y, false, false)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("namespace mismatch"), "{err}");
}

#[tokio::test]
async fn apply_repo_config_rejects_unknown_field() {
    let pool = pool("unknown").await;
    let y = "version: 1\nnamespace: anime2\nsurprise: true\ntopics: {}\n";
    let err = repo_config::apply_text(&pool, "anime2", y, false, false)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.to_lowercase().contains("unknown") || err.contains("surprise"), "{err}");
}
