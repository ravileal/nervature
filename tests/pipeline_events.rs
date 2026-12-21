//! Task 5 — durable pipeline events: record, cursor/list filters, retention purge.

use chrono::{Duration, Utc};
use nervature::db;
use nervature::pipeline_events::{NewPipelineEvent, PipelineEventFilter};
use sqlx::SqlitePool;

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-events-db-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn now() -> String {
    db::formatar(Utc::now())
}

fn ev<'a>(typ: &'a str, run_id: i64, status: &'a str) -> NewPipelineEvent<'a> {
    NewPipelineEvent {
        r#type: typ,
        run_id: Some(run_id),
        pipeline: Some("p1"),
        service: Some("svc"),
        stack: Some("stk"),
        environment: Some("prod"),
        commit: Some("abc123"),
        stage: None,
        status: Some(status),
        error: None,
        code: None,
        blocked_on: None,
        payload: "{\"k\":1}",
    }
}

#[tokio::test]
async fn record_and_list_since_is_exclusive_with_filters_and_has_more() {
    let pool = pool_test("list").await;
    let t = now();
    let e1 = db::pipeline_events::record_event(&pool, &t, &ev("pipeline.queued", 1, "queued"))
        .await
        .expect("e1");
    let e2 = db::pipeline_events::record_event(&pool, &t, &ev("pipeline.started", 1, "running"))
        .await
        .expect("e2");
    let e3 = db::pipeline_events::record_event(&pool, &t, &ev("pipeline.finished", 1, "succeeded"))
        .await
        .expect("e3");
    assert!(e1.id < e2.id && e2.id < e3.id);

    // since is exclusive
    let page = db::pipeline_events::list_events(
        &pool,
        &PipelineEventFilter {
            since: e1.id,
            limit: 10,
            ..Default::default()
        },
    )
    .await
    .expect("list");
    assert_eq!(page.events.iter().map(|e| e.id).collect::<Vec<_>>(), vec![e2.id, e3.id]);
    assert_eq!(page.next_since, e3.id);
    assert!(!page.has_more);

    // has_more when limit cuts
    let page2 = db::pipeline_events::list_events(
        &pool,
        &PipelineEventFilter {
            since: 0,
            limit: 2,
            ..Default::default()
        },
    )
    .await
    .expect("list2");
    assert_eq!(page2.events.len(), 2);
    assert!(page2.has_more);
    assert_eq!(page2.next_since, e2.id);

    // filter by type + status (positive and negative)
    let filtered = db::pipeline_events::list_events(
        &pool,
        &PipelineEventFilter {
            since: 0,
            limit: 10,
            r#type: Some("pipeline.finished".to_string()),
            status: Some("succeeded".to_string()),
            run_id: Some(1),
            pipeline: Some("p1".to_string()),
            service: Some("svc".to_string()),
            stack: Some("stk".to_string()),
            environment: Some("prod".to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("filtered");
    assert_eq!(filtered.events.len(), 1);
    assert_eq!(filtered.events[0].id, e3.id);

    let negative = db::pipeline_events::list_events(
        &pool,
        &PipelineEventFilter {
            since: 0,
            limit: 10,
            status: Some("failed".to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("negative");
    assert!(negative.events.is_empty());
}

#[tokio::test]
async fn purge_expired_removes_old_events_and_deliveries_but_keeps_recent() {
    let pool = pool_test("purge").await;
    let old = db::formatar(Utc::now() - Duration::days(10));
    let recent = db::formatar(Utc::now() - Duration::hours(1));
    let old_ev = db::pipeline_events::record_event(&pool, &old, &ev("pipeline.queued", 1, "queued"))
        .await
        .expect("old");
    let new_ev = db::pipeline_events::record_event(&pool, &recent, &ev("pipeline.queued", 2, "queued"))
        .await
        .expect("new");

    // create a delivery row linked to old event
    sqlx::query(
        "INSERT INTO pipeline_event_subscriptions (name, channel_kind, channel, filters, secret, enabled, idempotency_key, created_at, updated_at) VALUES ('s','chat','c','{}',NULL,1,NULL,?,?)",
    )
    .bind(&recent)
    .bind(&recent)
    .execute(&pool)
    .await
    .expect("sub");
    let sub_id: i64 = sqlx::query_scalar("SELECT id FROM pipeline_event_subscriptions LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO pipeline_event_deliveries (subscription_id,event_id,status,attempts,last_error,created_at,delivered_at) VALUES (?,?, 'pending',0,NULL,?,NULL)",
    )
    .bind(sub_id)
    .bind(old_ev.id)
    .bind(&recent)
    .execute(&pool)
    .await
    .expect("delivery");

    let deleted = db::pipeline_events::purge_expired(&pool, &now(), 7)
        .await
        .expect("purge");
    assert_eq!(deleted, 1);

    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM pipeline_run_events ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(ids, vec![new_ev.id]);
    let deliveries: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_event_deliveries")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(deliveries, 0, "delivery linked to purged event must be removed");

    // <=0 disables
    let deleted2 = db::pipeline_events::purge_expired(&pool, &now(), 0)
        .await
        .expect("purge0");
    assert_eq!(deleted2, 0);
}

#[tokio::test]
async fn close_expired_holder_emits_pipeline_finished_lock_expired_once() {
    let pool = pool_test("lock-expired").await;
    let t = now();
    // seed pipeline + run
    let pid: i64 = sqlx::query_scalar(
        "INSERT INTO pipelines (slug,name,stages,enabled,created_at,updated_at,queue) VALUES ('p-lock','p-lock','[]',1,?1,?1,'{}') RETURNING id",
    )
    .bind(&t)
    .fetch_one(&pool)
    .await
    .unwrap();
    let run_id: i64 = sqlx::query_scalar(
        "INSERT INTO pipeline_runs (pipeline_id,trigger,trigger_key,status,created_at,started_at,environment,\"commit\") VALUES (?1,'manual','k1','running',?2,?2,'gated','abc123') RETURNING id",
    )
    .bind(pid)
    .bind(&t)
    .fetch_one(&pool)
    .await
    .unwrap();
    // expired lock
    sqlx::query(
        "INSERT INTO pipeline_run_locks (resource,run_id,acquired_at,renewed_at,expires_at) VALUES ('stack:anime2',?1,?2,?2,'2000-01-01T00:00:00.000000Z')",
    )
    .bind(run_id)
    .bind(&t)
    .execute(&pool)
    .await
    .unwrap();

    let ev = db::pipeline_queue::close_expired_holder(&pool, run_id, &t)
        .await
        .expect("close")
        .expect("should emit");
    assert_eq!(ev.r#type, "pipeline.finished");
    assert_eq!(ev.status.as_deref(), Some("failed"));
    assert_eq!(ev.error.as_deref(), Some("lock lease expired"));
    assert_eq!(ev.code.as_deref(), Some("lock_expired"));
    assert_eq!(ev.run_id, Some(run_id));
    assert_eq!(ev.pipeline.as_deref(), Some("p-lock"));
    assert_eq!(ev.environment.as_deref(), Some("gated"));
    assert_eq!(ev.commit.as_deref(), Some("abc123"));

    // run is failed
    let status: String = sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id=?").bind(run_id).fetch_one(&pool).await.unwrap();
    let err: Option<String> = sqlx::query_scalar("SELECT error FROM pipeline_runs WHERE id=?").bind(run_id).fetch_one(&pool).await.unwrap();
    assert_eq!(status, "failed");
    assert_eq!(err.as_deref(), Some("lock lease expired"));
    let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_run_locks WHERE run_id=?").bind(run_id).fetch_one(&pool).await.unwrap();
    assert_eq!(locks, 0);

    // idempotent: second call emits nothing and does not duplicate event
    let ev2 = db::pipeline_queue::close_expired_holder(&pool, run_id, &t)
        .await
        .expect("close2");
    assert!(ev2.is_none(), "idempotent close must not emit again");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_run_events WHERE run_id=? AND type='pipeline.finished'")
        .bind(run_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1, "lock_expired finished event must not duplicate");
}
