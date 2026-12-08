use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use nervature::db;
use nervature::db::config_sync::{self, NewConfigRepoMapping};
use nervature::repo_sync::{self, ConfigFetcher, GithubPush};
use serde_json::json;

async fn pool(name: &str) -> sqlx::SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-repo-sync-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().unwrap()).await.unwrap()
}

#[test]
fn parse_push_payload_extracts_repo_ref_sha() {
    let payload = json!({
        "ref": "refs/heads/main",
        "after": "abc123def456",
        "repository": { "full_name": "Acme/Anime2" }
    });
    let push = repo_sync::parse_github_push(&payload).unwrap();
    assert_eq!(
        push,
        GithubPush {
            repo: "Acme/Anime2".to_string(),
            sha: "abc123def456".to_string(),
            ref_name: Some("refs/heads/main".to_string()),
            deleted: false,
        }
    );
}

#[test]
fn parse_push_payload_rejects_missing_fields() {
    let err = repo_sync::parse_github_push(&json!({"ref":"refs/heads/main"}))
        .unwrap_err()
        .to_string();
    assert!(err.contains("repository.full_name"), "{err}");

    let err = repo_sync::parse_github_push(&json!({"repository":{"full_name":"a/b"}}))
        .unwrap_err()
        .to_string();
    assert!(err.contains("after"), "{err}");
}

#[derive(Clone, Default)]
struct FakeFetcher {
    files: Arc<Mutex<BTreeMap<String, String>>>,
    calls: Arc<Mutex<Vec<(String, String, String)>>>,
}

impl FakeFetcher {
    fn with_file(self, repo: &str, path: &str, sha: &str, content: &str) -> Self {
        self.files.lock().unwrap().insert(
            format!("{repo}\0{path}\0{sha}"),
            content.to_string(),
        );
        self
    }

    fn calls(&self) -> Vec<(String, String, String)> {
        self.calls.lock().unwrap().clone()
    }
}

impl ConfigFetcher for FakeFetcher {
    async fn fetch_config(&self, repo: &str, path: &str, sha: &str) -> anyhow::Result<Option<String>> {
        self.calls
            .lock()
            .unwrap()
            .push((repo.to_string(), path.to_string(), sha.to_string()));
        let key = format!("{repo}\0{path}\0{sha}");
        Ok(self.files.lock().unwrap().get(&key).cloned())
    }
}

fn sample_config(ns: &str) -> String {
    format!(
        r#"version: 1
namespace: {ns}
topics:
  anime.downloaded:
    description: downloaded
    subscribers:
      - name: notify
        kind: webhook
        url: http://example.com/hook
"#
    )
}

#[tokio::test]
async fn sync_applies_mapping_and_creates_topics() {
    let pool = pool("apply").await;
    config_sync::upsert_mapping(
        &pool,
        &NewConfigRepoMapping {
            provider: "github",
            repo: "acme/anime2",
            namespace: "anime2",
            config_path: ".event-hub.yml",
            enabled: true,
        },
    )
    .await
    .unwrap();

    let fetcher = FakeFetcher::default().with_file(
        "acme/anime2",
        ".event-hub.yml",
        "sha1",
        &sample_config("anime2"),
    );
    let payload = json!({
        "ref": "refs/heads/main",
        "after": "sha1",
        "repository": { "full_name": "acme/anime2" }
    });

    let out = repo_sync::sync_github_push(&pool, &fetcher, &payload)
        .await
        .unwrap();
    assert_eq!(out.status, "applied");
    assert_eq!(out.namespace.as_deref(), Some("anime2"));
    assert_eq!(out.deduped, Some(false));
    let summary = out.summary.unwrap();
    assert_eq!(summary.topics_criados, 1);
    assert_eq!(summary.subscribers_criados, 1);

    let topics = db::topics::list_topics(&pool).await.unwrap();
    assert!(topics.iter().any(|t| t.name == "anime.downloaded"));
}

#[tokio::test]
async fn sync_dedupes_second_call_for_same_sha() {
    let pool = pool("dedupe").await;
    config_sync::upsert_mapping(
        &pool,
        &NewConfigRepoMapping {
            provider: "github",
            repo: "acme/anime2",
            namespace: "anime2",
            config_path: ".event-hub.yml",
            enabled: true,
        },
    )
    .await
    .unwrap();
    let fetcher = FakeFetcher::default().with_file(
        "acme/anime2",
        ".event-hub.yml",
        "sha1",
        &sample_config("anime2"),
    );
    let payload = json!({
        "ref": "refs/heads/main",
        "after": "sha1",
        "repository": { "full_name": "acme/anime2" }
    });

    let out1 = repo_sync::sync_github_push(&pool, &fetcher, &payload).await.unwrap();
    assert_eq!(out1.status, "applied");

    let out2 = repo_sync::sync_github_push(&pool, &fetcher, &payload).await.unwrap();
    assert_eq!(out2.status, "deduped");
    assert_eq!(out2.deduped, Some(true));

    // fetcher not called on dedupe (dedupe happens before fetch)
    let calls = fetcher.calls();
    assert_eq!(calls.len(), 1, "second call should not fetch: {calls:?}");
}

#[tokio::test]
async fn sync_ignores_repo_without_mapping() {
    let pool = pool("nomap").await;
    let fetcher = FakeFetcher::default();
    let payload = json!({
        "ref": "refs/heads/main",
        "after": "sha1",
        "repository": { "full_name": "acme/unknown" }
    });

    let out = repo_sync::sync_github_push(&pool, &fetcher, &payload).await.unwrap();
    assert_eq!(out.status, "ignored");
    assert_eq!(out.reason.as_deref(), Some("no_mapping"));
    assert_eq!(out.ignored, Some(true));
    assert!(fetcher.calls().is_empty());
}

#[tokio::test]
async fn sync_ignores_all_zero_sha_delete() {
    let pool = pool("delete").await;
    config_sync::upsert_mapping(
        &pool,
        &NewConfigRepoMapping {
            provider: "github",
            repo: "acme/anime2",
            namespace: "anime2",
            config_path: ".event-hub.yml",
            enabled: true,
        },
    )
    .await
    .unwrap();
    let fetcher = FakeFetcher::default();
    let payload = json!({
        "ref": "refs/heads/main",
        "after": "0000000000000000000000000000000000000000",
        "repository": { "full_name": "acme/anime2" }
    });

    let out = repo_sync::sync_github_push(&pool, &fetcher, &payload).await.unwrap();
    assert_eq!(out.status, "ignored");
    assert_eq!(out.reason.as_deref(), Some("deleted_ref"));
    assert!(fetcher.calls().is_empty());
}

#[tokio::test]
async fn sync_uses_mapping_namespace_not_payload() {
    let pool = pool("ns").await;
    config_sync::upsert_mapping(
        &pool,
        &NewConfigRepoMapping {
            provider: "github",
            repo: "acme/anime2",
            namespace: "anime2",
            config_path: ".event-hub.yml",
            enabled: true,
        },
    )
    .await
    .unwrap();
    // config declares anime2; mapping also anime2. payload tries to smuggle nothing, but we ensure
    // no namespace is read from payload by not providing one and verifying applied uses mapping.
    let fetcher = FakeFetcher::default().with_file(
        "acme/anime2",
        ".event-hub.yml",
        "sha2",
        &sample_config("anime2"),
    );
    let payload = json!({
        "ref": "refs/heads/main",
        "after": "sha2",
        "repository": { "full_name": "acme/anime2" },
        "namespace": "evil"
    });
    let out = repo_sync::sync_github_push(&pool, &fetcher, &payload).await.unwrap();
    assert_eq!(out.status, "applied");
    assert_eq!(out.namespace.as_deref(), Some("anime2"));
}

#[tokio::test]
async fn sync_falls_back_to_default_event_hub_config_path() {
    let pool = pool("fallback").await;
    config_sync::upsert_mapping(
        &pool,
        &NewConfigRepoMapping {
            provider: "github",
            repo: "acme/anime2",
            namespace: "anime2",
            config_path: ".event-hub.yml",
            enabled: true,
        },
    )
    .await
    .unwrap();
    // primary missing, fallback present
    let fetcher = FakeFetcher::default().with_file(
        "acme/anime2",
        ".event-hub/config.yml",
        "sha3",
        &sample_config("anime2"),
    );
    let payload = json!({
        "ref": "refs/heads/main",
        "after": "sha3",
        "repository": { "full_name": "acme/anime2" }
    });
    let out = repo_sync::sync_github_push(&pool, &fetcher, &payload).await.unwrap();
    assert_eq!(out.status, "applied");
    assert_eq!(out.config_path.as_deref(), Some(".event-hub/config.yml"));
}

#[tokio::test]
async fn mapping_crud_round_trip() {
    let pool = pool("crud").await;
    let created = config_sync::upsert_mapping(
        &pool,
        &NewConfigRepoMapping {
            provider: "github",
            repo: "acme/repo",
            namespace: "ns1",
            config_path: ".event-hub.yml",
            enabled: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(created.repo, "acme/repo");
    assert_eq!(created.namespace, "ns1");
    assert_eq!(created.enabled, 1);

    let listed = config_sync::list_mappings(&pool).await.unwrap();
    assert_eq!(listed.len(), 1);

    let updated = config_sync::upsert_mapping(
        &pool,
        &NewConfigRepoMapping {
            provider: "github",
            repo: "acme/repo",
            namespace: "ns2",
            config_path: "custom.yml",
            enabled: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(updated.id, created.id);
    assert_eq!(updated.namespace, "ns2");
    assert_eq!(updated.config_path, "custom.yml");
    assert_eq!(updated.enabled, 0);

    assert!(config_sync::delete_mapping(&pool, created.id).await.unwrap());
    assert!(!config_sync::delete_mapping(&pool, created.id).await.unwrap());
    assert!(config_sync::list_mappings(&pool).await.unwrap().is_empty());
}
