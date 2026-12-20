//! Task 6 — pipeline event subscriptions/deliveries (DB layer).

use chrono::Utc;
use nervature::db;
use nervature::pipeline_events::{NewPipelineEvent, PipelineEventFilter};
use serde_json::json;
use sqlx::SqlitePool;

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-subs-db-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn now() -> String {
    db::formatar(Utc::now())
}

fn new_ev<'a>(typ: &'a str, run_id: i64, status: &'a str) -> NewPipelineEvent<'a> {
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
async fn create_subscription_idempotency_and_no_secret_leak_in_shape() {
    let pool = pool_test("idempotent").await;
    let t = now();
    let (sub, created) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: Some("s1".to_string()),
            channel_kind: "chat".to_string(),
            channel: "chan-a".to_string(),
            filters: json!({"pipeline":"p1"}),
            secret: None,
            idempotency_key: Some("k1".to_string()),
        },
    )
    .await
    .expect("create");
    assert!(created);
    assert_eq!(sub.channel_kind, "chat");
    assert_eq!(sub.channel, "chan-a");
    assert_eq!(sub.filters["pipeline"], "p1");
    assert_eq!(sub.idempotency_key.as_deref(), Some("k1"));

    let (again, created2) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: Some("different".to_string()),
            channel_kind: "chat".to_string(),
            channel: "chan-a".to_string(),
            filters: json!({"pipeline":"p1"}),
            secret: None,
            idempotency_key: Some("k1".to_string()),
        },
    )
    .await
    .expect("idempotent");
    assert!(!created2, "repeated idempotency_key must not create new row");
    assert_eq!(again.id, sub.id);
    assert_eq!(again.created_at, sub.created_at);

    // without key creates new
    let (fresh, created3) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "chat".to_string(),
            channel: "chan-a".to_string(),
            filters: json!({}),
            secret: None,
            idempotency_key: None,
        },
    )
    .await
    .expect("fresh");
    assert!(created3);
    assert_ne!(fresh.id, sub.id);

    // secret never serialized
    let serialized = serde_json::to_value(&sub).expect("serialize");
    assert!(serialized.get("secret").is_none(), "secret must be omitted: {serialized}");
}

#[tokio::test]
async fn record_event_enqueues_only_matching_active_subscriptions() {
    let pool = pool_test("enqueue").await;
    let t = now();
    // matching sub
    let (s_match, _) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "chat".to_string(),
            channel: "c1".to_string(),
            filters: json!({"pipeline":"p1","types":["pipeline.finished"],"status":"succeeded"}),
            secret: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    // non-matching: different pipeline
    let (_s_other_pipe, _) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "chat".to_string(),
            channel: "c2".to_string(),
            filters: json!({"pipeline":"other"}),
            secret: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    // non-matching: types filter excludes
    let (_s_other_type, _) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "chat".to_string(),
            channel: "c3".to_string(),
            filters: json!({"pipeline":"p1","types":["pipeline.started"]}),
            secret: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    // matching with two filters: both must match
    let (s_two, _) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "http".to_string(),
            channel: "http://127.0.0.1:1/hook".to_string(),
            filters: json!({"pipeline":"p1","environment":"prod"}),
            secret: Some("sek".to_string()),
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    // two filters but only one matches -> excluded
    let (_s_partial, _) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "http".to_string(),
            channel: "http://127.0.0.1:1/hook2".to_string(),
            filters: json!({"pipeline":"p1","environment":"staging"}),
            secret: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    // disabled sub must not receive
    let (s_disabled, _) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "chat".to_string(),
            channel: "c4".to_string(),
            filters: json!({}),
            secret: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE pipeline_event_subscriptions SET enabled=0 WHERE id=?")
        .bind(s_disabled.id)
        .execute(&pool)
        .await
        .unwrap();

    let ev = db::pipeline_events::record_event(&pool, &t, &new_ev("pipeline.finished", 1, "succeeded"))
        .await
        .expect("record");

    let rows: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT subscription_id, event_id, status FROM pipeline_event_deliveries ORDER BY subscription_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2, "only matching+enabled subs get deliveries: {rows:?}");
    assert_eq!(rows[0], (s_match.id, ev.id, "pending".to_string()));
    assert_eq!(rows[1], (s_two.id, ev.id, "pending".to_string()));
}

#[tokio::test]
async fn delete_subscription_removes_pending_deliveries_and_is_404_after() {
    let pool = pool_test("delete").await;
    let t = now();
    let (sub, _) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "chat".to_string(),
            channel: "c1".to_string(),
            filters: json!({}),
            secret: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    let ev = db::pipeline_events::record_event(&pool, &t, &new_ev("pipeline.queued", 1, "queued"))
        .await
        .unwrap();
    let pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pipeline_event_deliveries WHERE subscription_id=? AND event_id=?",
    )
    .bind(sub.id)
    .bind(ev.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending, 1);

    let deleted = db::pipeline_events::delete_subscription(&pool, sub.id).await.unwrap();
    assert!(deleted);
    let deleted2 = db::pipeline_events::delete_subscription(&pool, sub.id).await.unwrap();
    assert!(!deleted2, "second delete must report not found");

    let left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pipeline_event_deliveries WHERE subscription_id=?",
    )
    .bind(sub.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(left, 0, "pending deliveries removed with subscription");

    // after delete no new deliveries
    let _ev2 = db::pipeline_events::record_event(&pool, &t, &new_ev("pipeline.started", 1, "running"))
        .await
        .unwrap();
    let left2: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pipeline_event_deliveries WHERE subscription_id=?",
    )
    .bind(sub.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(left2, 0);
}

#[tokio::test]
async fn delivery_enqueue_is_idempotent_per_subscription_event() {
    let pool = pool_test("dedupe").await;
    let t = now();
    let (sub, _) = db::pipeline_events::create_subscription(
        &pool,
        &t,
        &db::pipeline_events::NewSubscription {
            name: None,
            channel_kind: "chat".to_string(),
            channel: "c1".to_string(),
            filters: json!({}),
            secret: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    let ev = db::pipeline_events::record_event(&pool, &t, &new_ev("pipeline.queued", 1, "queued"))
        .await
        .unwrap();
    // simulate duplicate enqueue attempt (as could happen on retry logic)
    let inserted = db::pipeline_events::enqueue_delivery(&pool, &t, sub.id, ev.id)
        .await
        .unwrap();
    assert!(!inserted, "second enqueue must be ignored by UNIQUE");
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pipeline_event_deliveries WHERE subscription_id=? AND event_id=?",
    )
    .bind(sub.id)
    .bind(ev.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
}
