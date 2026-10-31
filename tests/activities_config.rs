//! T6 — reconcile of the `activities` section of the topology file (§2.7).
//!
//! The file is declarative but the database keeps history: `aplicar` creates what the file
//! declares, rewrites only what diverged, never touches `runs_count`/`next_run_at`/`last_run_at`/
//! `status`, writes nothing on `dry_run` and, with `prune`, pauses (never deletes) the activity
//! that left the file.
use event_hub::db;
use event_hub::models::ActivityFilter;
use event_hub::provision;
use event_hub::routes::EventsConfig;
use serde_json::json;
use sqlx::SqlitePool;

const CONFIG: &str = r#"{
  "topics": {
    "anime.scan": {"description": "episode scan"},
    "anime.report": {"subscribers": []}
  },
  "activities": [
    {
      "slug": "anime-episode-scan",
      "name": "Anime episode scan",
      "description": "publishes the search for new episodes",
      "topic": "anime.scan",
      "payload": {"scope": "all"},
      "headers": {"x-source": "scheduler"},
      "schedule": {"kind": "interval", "interval_minutes": 30},
      "tags": ["anime", "scan"],
      "pauses": [
        {"starts_at": "2030-11-02T02:00:00Z", "ends_at": "2030-11-02T06:00:00Z",
         "reason": "index rebuild"}
      ]
    },
    {
      "slug": "episode-report-weekly",
      "name": "Weekly episode report",
      "topic": "anime.report",
      "schedule": {"kind": "weekly", "weekday": 0, "at_time": "09:00"},
      "tags": ["Report", "anime"]
    }
  ]
}"#;

/// A brand new database in a temporary file (`db::init` creates the schema).
async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-activities-cfg-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn config() -> EventsConfig {
    let cfg: EventsConfig = serde_json::from_str(CONFIG).expect("config");
    cfg.validate().expect("config valida");
    cfg
}

fn filtro() -> ActivityFilter {
    ActivityFilter {
        limit: -1,
        ..ActivityFilter::default()
    }
}

async fn atividades(pool: &SqlitePool) -> Vec<event_hub::models::Activity> {
    db::list_activities(pool, &filtro())
        .await
        .expect("list")
        .0
}

async fn atividade(pool: &SqlitePool, slug: &str) -> event_hub::models::Activity {
    atividades(pool)
        .await
        .into_iter()
        .find(|a| a.slug == slug)
        .unwrap_or_else(|| panic!("activity {slug} not found"))
}

fn sem_atividade(cfg: &mut EventsConfig, slug: &str) {
    cfg.activities.retain(|a| a.slug != slug);
}

#[tokio::test]
async fn primeira_passada_cria_e_a_segunda_nao_mexe() {
    let pool = pool_test("idempotente").await;
    let cfg = config();

    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("1a passada");
    assert_eq!(r.activities_created, 2, "should create both activities: {r:?}");
    assert_eq!(r.activities_updated, 0);
    assert_eq!(r.activities_pruned, 0);

    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("2a passada");
    assert_eq!(r.activities_created, 0, "second pass created again: {r:?}");
    assert_eq!(r.activities_updated, 0, "second pass rewrote: {r:?}");
    assert!(!r.mudou(), "second pass changed something: {r:?}");

    let todas = atividades(&pool).await;
    assert_eq!(todas.len(), 2);

    let scan = atividade(&pool, "anime-episode-scan").await;
    assert_eq!(scan.topic, "anime.scan");
    assert_eq!(scan.action, "publish_event");
    assert_eq!(scan.payload, json!({"scope": "all"}));
    assert_eq!(scan.headers, Some(json!({"x-source": "scheduler"})));
    assert_eq!(scan.schedule.kind, "interval");
    assert_eq!(scan.schedule.interval_minutes, Some(30));
    assert_eq!(scan.tags, vec!["anime", "scan"]);
    assert_eq!(scan.pauses.len(), 1);
    assert_eq!(scan.status, "active");
    assert!(
        scan.next_run_at.is_some(),
        "an activity born without a slot would never fire"
    );

    // Tags are normalized on write even though the file spelled "Report".
    let report = atividade(&pool, "episode-report-weekly").await;
    assert_eq!(report.tags, vec!["anime", "report"]);
}

#[tokio::test]
async fn atividade_alterada_no_file_vira_um_update() {
    let pool = pool_test("update").await;
    provision::aplicar(&pool, &config(), false, false)
        .await
        .expect("1a");

    // A run happened: history lives in the database and must survive the reconcile.
    let antes = atividade(&pool, "anime-episode-scan").await;
    db::bump_run(&pool, antes.id, "2030-01-01T00:00:00.000000Z")
        .await
        .expect("bump");

    let mut cfg = config();
    let scan = cfg
        .activities
        .iter_mut()
        .find(|a| a.slug == "anime-episode-scan")
        .expect("activity");
    scan.schedule.interval_minutes = Some(15);
    scan.description = Some(String::from("publishes every 15 minutes"));
    scan.tags = Some(vec![String::from("anime"), String::from("scan"), String::from("fast")]);

    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("2a");
    assert_eq!(r.activities_updated, 1, "should update exactly one: {r:?}");
    assert_eq!(r.activities_created, 0);
    assert!(
        r.mudou(),
        "activities_updated must count in mudou(): {r:?}"
    );

    let depois = atividade(&pool, "anime-episode-scan").await;
    assert_eq!(depois.schedule.interval_minutes, Some(15));
    assert_eq!(
        depois.description.as_deref(),
        Some("publishes every 15 minutes")
    );
    assert_eq!(depois.tags, vec!["anime", "fast", "scan"]);
    // Contract §2.7: history and the scheduler's slot are the database's.
    assert_eq!(depois.runs_count, 1);
    assert_eq!(depois.last_run_at.as_deref(), Some("2030-01-01T00:00:00.000000Z"));
    assert_eq!(depois.next_run_at, antes.next_run_at);
    assert_eq!(depois.status, "active");

    // And the file that no longer moves is stable again.
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("3a");
    assert!(!r.mudou(), "third pass changed something: {r:?}");
}

#[tokio::test]
async fn dry_run_nao_cria_nem_escreve() {
    let pool = pool_test("dry-run").await;
    let cfg = config();

    let r = provision::aplicar(&pool, &cfg, true, false)
        .await
        .expect("dry-run");
    assert_eq!(r.activities_created, 2);
    assert!(r.mudou(), "dry-run should report what it would do: {r:?}");
    assert!(
        atividades(&pool).await.is_empty(),
        "dry-run wrote activities in the database"
    );

    // Same for an update: the divergence is reported, the row keeps the old value.
    provision::aplicar(&pool, &cfg, false, false).await.expect("1a");
    let mut cfg = config();
    cfg.activities[0].schedule.interval_minutes = Some(15);
    let r = provision::aplicar(&pool, &cfg, true, false)
        .await
        .expect("dry-run 2");
    assert_eq!(r.activities_updated, 1);
    assert_eq!(
        atividade(&pool, "anime-episode-scan")
            .await
            .schedule
            .interval_minutes,
        Some(30),
        "dry-run wrote the update"
    );
}

#[tokio::test]
async fn prune_pausa_a_que_saiu_do_file_e_nao_apaga() {
    let pool = pool_test("prune").await;
    provision::aplicar(&pool, &config(), false, false)
        .await
        .expect("1a");

    let antes = atividade(&pool, "episode-report-weekly").await;
    db::bump_run(&pool, antes.id, "2030-01-01T00:00:00.000000Z")
        .await
        .expect("bump");

    let mut cfg = config();
    sem_atividade(&mut cfg, "episode-report-weekly");
    let r = provision::aplicar(&pool, &cfg, false, true)
        .await
        .expect("prune");

    assert_eq!(r.activities_pruned, 1);
    assert_eq!(r.activities_created, 0);
    assert_eq!(r.activities_updated, 0);

    let todas = atividades(&pool).await;
    assert_eq!(todas.len(), 2, "prune deleted a row instead of pausing it");

    let saiu = atividade(&pool, "episode-report-weekly").await;
    assert_eq!(saiu.status, "paused", "should be paused");
    assert_eq!(saiu.next_run_at, None, "a paused activity has no next slot");
    assert_eq!(saiu.runs_count, 1, "history must survive");

    let ficou = atividade(&pool, "anime-episode-scan").await;
    assert_eq!(ficou.status, "active", "the one in the file was touched");

    // Re-running the prune changes nothing: the row is already paused.
    let r = provision::aplicar(&pool, &cfg, false, true)
        .await
        .expect("prune 2");
    assert!(!r.mudou(), "second prune changed something: {r:?}");
}

#[tokio::test]
async fn sem_prune_nada_e_pausado() {
    let pool = pool_test("without-prune").await;
    provision::aplicar(&pool, &config(), false, false)
        .await
        .expect("1a");

    let mut cfg = config();
    sem_atividade(&mut cfg, "episode-report-weekly");
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("2a");

    assert_eq!(r.activities_pruned, 0, "without the flag nothing is paused");
    assert_eq!(
        atividade(&pool, "episode-report-weekly").await.status,
        "active"
    );
}

/// Configs written before §2.7 have no `activities` key at all: `#[serde(default)]` on the vector
/// must keep them loading, and the reconcile must behave exactly like it did before.
#[tokio::test]
async fn file_without_the_activities_section_still_loads() {
    let raw = r#"{
      "topics": {"not.classified": {"subscribers": []}},
      "default_topic": "not.classified"
    }"#;
    let cfg: EventsConfig = serde_json::from_str(raw).expect("old config must load");
    assert!(cfg.activities.is_empty(), "absent section = no activities");
    cfg.validate().expect("old config is valid");

    let pool = pool_test("no-section").await;
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("aplicar");
    assert_eq!(r.topics_criados, 1);
    assert_eq!(r.activities_created, 0);
    assert!(atividades(&pool).await.is_empty());
}

/// A schedule the engine cannot honour is refused at boot instead of installing a dead activity.
#[tokio::test]
async fn invalid_schedule_fails_before_writing() {
    let raw = r#"{
      "topics": {"anime.scan": {"subscribers": []}},
      "activities": [{
        "slug": "broken",
        "name": "Broken",
        "topic": "anime.scan",
        "schedule": {"kind": "interval", "interval_minutes": 5, "at_time": "03:00"}
      }]
    }"#;
    let cfg: EventsConfig = serde_json::from_str(raw).expect("config");
    let pool = pool_test("invalid-schedule").await;

    let error = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect_err("should refuse the invalid schedule");
    let text = format!("{error:#}");
    assert!(
        text.contains("unsupported_schedule_field") && text.contains("broken"),
        "message should name the activity and the code: {text}"
    );
    assert!(
        atividades(&pool).await.is_empty(),
        "wrote the activity before validating the schedule"
    );
}
