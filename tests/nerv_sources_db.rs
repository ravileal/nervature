//! Persistence of `nerv_sources` (Task 2): round-trip by name, monotonic `updated_at`, isolation
//! between names, idempotent `init`, name validation and a missing `get`.
//!
//! Every case asserts both the positive (what must exist) and the negative (what must not), per
//! AGENTS-DEVELOPMENT.

use nervature::db::migration::init;
use nervature::db::{AgentNervSourcesStore, NervSource};

const TS_OLD: &str = "2026-12-11T19:00:00Z";
const TS_NEW: &str = "2026-12-11T20:00:00Z";

fn source(name: &str) -> NervSource {
    NervSource {
        name: name.to_string(),
        kind: "github".to_string(),
        source: "https://github.com".to_string(),
        git_ref: "v1".to_string(),
        manifest_path: "nerv.json".to_string(),
        hash: "a".repeat(64),
        updated_at: TS_NEW.to_string(),
    }
}

async fn setup() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("nerv-sources.sqlite");
    (dir, path.to_string_lossy().into_owned())
}

async fn open(path: &str) -> (sqlx::SqlitePool, AgentNervSourcesStore) {
    let pool = init(path).await.expect("init db");
    let store = AgentNervSourcesStore::new(pool.clone());
    (pool, store)
}

#[tokio::test]
async fn insert_new_round_trips_every_field() {
    let (_dir, path) = setup().await;
    let (_pool, store) = open(&path).await;

    store.upsert(&source("anime2")).await.expect("insert");

    let got = store.get("anime2").await.expect("get").expect("row exists");
    assert_eq!(got.name, "anime2");
    assert_eq!(got.kind, "github");
    assert_eq!(got.source, "https://github.com");
    assert_eq!(got.git_ref, "v1");
    assert_eq!(got.manifest_path, "nerv.json");
    assert_eq!(got.hash, "a".repeat(64));
    assert_eq!(got.updated_at, TS_NEW);

    // Negative: exactly one row, and a different name stays absent.
    assert_eq!(store.list().await.expect("list").len(), 1);
    assert!(store.get("outro").await.expect("get").is_none());
}

#[tokio::test]
async fn upsert_same_name_updates_fields_without_duplicating() {
    let (_dir, path) = setup().await;
    let (_pool, store) = open(&path).await;

    store.upsert(&source("anime2")).await.expect("insert");
    let mut changed = source("anime2");
    changed.source = "https://raw.githubusercontent.com".to_string();
    changed.git_ref = "v2".to_string();
    changed.manifest_path = "stacks/anime2/nerv.json".to_string();
    changed.hash = "b".repeat(64);
    store.upsert(&changed).await.expect("upsert");

    let got = store.get("anime2").await.expect("get").expect("row exists");
    assert_eq!(got.source, "https://raw.githubusercontent.com");
    assert_eq!(got.git_ref, "v2");
    assert_eq!(got.manifest_path, "stacks/anime2/nerv.json");
    assert_eq!(got.hash, "b".repeat(64));

    // Negative: still a single row (upsert, never insert).
    let all = store.list().await.expect("list");
    assert_eq!(all.len(), 1, "upsert must not create a second row");
    assert_eq!(all[0].hash, "b".repeat(64));
}

#[tokio::test]
async fn updated_at_never_regresses_on_upsert() {
    let (_dir, path) = setup().await;
    let (_pool, store) = open(&path).await;

    let mut first = source("anime2");
    first.updated_at = TS_NEW.to_string();
    store.upsert(&first).await.expect("insert");

    // Older timestamp arriving later must not move `updated_at` back.
    let mut stale = source("anime2");
    stale.updated_at = TS_OLD.to_string();
    stale.hash = "c".repeat(64);
    store.upsert(&stale).await.expect("upsert older");

    let got = store.get("anime2").await.expect("get").expect("row");
    assert_eq!(got.updated_at, TS_NEW, "updated_at must not regress");
    assert_ne!(got.updated_at, TS_OLD);

    // Forward in time does move it, and the hash travels with the newer row.
    let mut newer = source("anime2");
    newer.updated_at = "2026-12-11T21:00:00Z".to_string();
    newer.hash = "d".repeat(64);
    store.upsert(&newer).await.expect("upsert newer");
    let got = store.get("anime2").await.expect("get").expect("row");
    assert_eq!(got.updated_at, "2026-12-11T21:00:00Z");
    assert_eq!(got.hash, "d".repeat(64));
}

#[tokio::test]
async fn two_names_are_independent() {
    let (_dir, path) = setup().await;
    let (_pool, store) = open(&path).await;

    store.upsert(&source("anime2")).await.expect("insert a");
    let mut b = source("filmes");
    b.kind = "local".to_string();
    b.source = "/srv/nerv.json".to_string();
    b.git_ref = String::new();
    b.hash = "e".repeat(64);
    store.upsert(&b).await.expect("insert b");

    let all = store.list().await.expect("list");
    assert_eq!(all.len(), 2);

    // Negative: a lookup by one name never returns the other's fields.
    let a = store.get("anime2").await.expect("get a").expect("a");
    let got_b = store.get("filmes").await.expect("get b").expect("b");
    assert_eq!(a.kind, "github");
    assert_eq!(got_b.kind, "local");
    assert_ne!(a.source, got_b.source);
    assert_ne!(a.hash, got_b.hash);
}

#[tokio::test]
async fn repeated_init_is_idempotent_and_keeps_data() {
    let (_dir, path) = setup().await;
    let (_pool, store) = open(&path).await;
    store.upsert(&source("anime2")).await.expect("insert");

    // Second `init` on the same database must not fail nor wipe the table.
    let pool2 = init(&path).await.expect("re-init");
    let store2 = AgentNervSourcesStore::new(pool2);
    let got = store2.get("anime2").await.expect("get after re-init");
    assert!(got.is_some(), "row must survive a repeated init");
    assert_eq!(store2.list().await.expect("list").len(), 1);
}

#[tokio::test]
async fn invalid_names_are_rejected_and_write_nothing() {
    let (_dir, path) = setup().await;
    let (_pool, store) = open(&path).await;

    let invalid = ["", "Anime2", "anime 2", "-anime2", "anime/2"];
    for name in invalid {
        let mut bad = source(name);
        bad.updated_at = TS_NEW.to_string();
        let err = store
            .upsert(&bad)
            .await
            .expect_err(&format!("name {name:?} must be rejected"));
        assert!(
            err.to_string().contains("name"),
            "error must name the offending field for {name:?}: {err}"
        );
    }

    // Too long (> 64) is rejected too.
    let long = "a".repeat(65);
    let err = store
        .upsert(&source(&long))
        .await
        .expect_err("65-char name must be rejected");
    assert!(err.to_string().contains("name"), "{err}");

    // Negative: no rejected upsert leaked a row.
    assert!(store.list().await.expect("list").is_empty());
    assert!(store.get("anime2").await.expect("get").is_none());
}

#[tokio::test]
async fn missing_name_is_none_not_error() {
    let (_dir, path) = setup().await;
    let (_pool, store) = open(&path).await;

    let got = store.get("naoexiste").await.expect("missing must be Ok");
    assert!(got.is_none());
    assert!(store.list().await.expect("list").is_empty());
}
