//! Task 1 proto2 — sequência persistente por canal + cursores de ack (RED antes do GREEN).
//!
//! Cobre: id nunca reinicia quando a retenção esvazia o canal; backfill só na
//! criação e nunca regride com `init` repetido; ack round-trip por
//! `(channel, name)` independente por nome/canal; `oldest_id`/`last_id` de
//! canal vazio.

use nervature::db::agent_chat::AgentChatStore;
use nervature::db::migration::init;
use sqlx::SqlitePool;

const TS: &str = "2026-12-08T18:00:00Z";

async fn setup() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().join("stream.sqlite");
    (dir, path.to_string_lossy().into_owned())
}

async fn open(path: &str) -> (SqlitePool, AgentChatStore) {
    let pool = init(path).await.expect("init db");
    let store = AgentChatStore::new(pool.clone());
    (pool, store)
}

async fn insert(store: &AgentChatStore, channel: &str, text: &str) -> i64 {
    store
        .insert_message(
            channel,
            "agent",
            "msg",
            &format!("{{\"text\":\"{text}\"}}"),
            TS,
        )
        .await
        .expect("insert")
}

#[tokio::test]
async fn insert_after_retention_empties_channel_never_restarts_at_one() {
    let (_dir, path) = setup().await;
    let (_pool, store) = open(&path).await;

    let mut ids = Vec::new();
    for i in 0..3 {
        ids.push(insert(&store, "geral", &format!("m{i}")).await);
    }
    assert_eq!(ids, vec![1, 2, 3], "primeiro ciclo do canal começa em 1");

    let removed = store.delete_excess("geral", 0).await.expect("esvaziar");
    assert_eq!(removed, 3, "retenção precisa esvaziar o canal");
    assert_eq!(store.count_messages("geral").await.expect("count"), 0);
    assert_eq!(
        store.last_id("geral").await.expect("last_id"),
        3,
        "last_id é high-water, não MAX(id) das linhas retidas"
    );

    let next = insert(&store, "geral", "depois").await;
    assert_ne!(next, 1, "id nunca volta a 1 depois de esvaziar o canal");
    assert!(
        next > 3,
        "id regrediu para {next} depois de esvaziar o canal"
    );
    assert_eq!(next, 4);
    assert_eq!(store.oldest_id("geral").await.expect("oldest"), 4);
}

#[tokio::test]
async fn reinit_with_emptied_channel_keeps_high_water() {
    let (_dir, path) = setup().await;
    let (pool, store) = open(&path).await;
    for i in 0..5 {
        insert(&store, "geral", &format!("m{i}")).await;
    }
    store.delete_excess("geral", 0).await.expect("esvaziar");
    assert_eq!(store.count_messages("geral").await.expect("count"), 0);
    drop(store);
    pool.close().await;

    let (_pool2, store2) = open(&path).await;
    assert_eq!(
        store2.count_messages("geral").await.expect("count"),
        0,
        "banco reaberto já está sem linhas"
    );
    assert_eq!(
        store2.last_id("geral").await.expect("last_id"),
        5,
        "init repetido não pode regredir o high-water"
    );
    let next = insert(&store2, "geral", "apos-reinit").await;
    assert_eq!(next, 6, "backfill regrediu: próximo id {next}");
}

#[tokio::test]
async fn backfill_runs_only_on_creation_and_never_regresses() {
    let (_dir, path) = setup().await;
    let (pool, store) = open(&path).await;
    for i in 0..4 {
        insert(&store, "geral", &format!("m{i}")).await;
    }

    // Simula banco legado: mensagens existentes, nenhuma linha de sequência.
    sqlx::query("DELETE FROM agent_chat_seq")
        .execute(&pool)
        .await
        .expect("simular banco legado");
    drop(store);
    pool.close().await;

    let (pool2, store2) = open(&path).await;
    assert_eq!(
        store2.last_id("geral").await.expect("last_id"),
        4,
        "backfill de criação deve partir do MAX(id) existente"
    );
    let next = insert(&store2, "geral", "migrado").await;
    assert_eq!(next, 5);

    store2.delete_excess("geral", 0).await.expect("esvaziar");
    drop(store2);
    pool2.close().await;

    let (_pool3, store3) = open(&path).await;
    assert_eq!(
        store3.last_id("geral").await.expect("last_id"),
        5,
        "segundo init com canal vazio não pode regredir para 0"
    );
    let next = insert(&store3, "geral", "apos-segundo-init").await;
    assert_eq!(next, 6);
}

#[tokio::test]
async fn ack_round_trip_is_independent_per_channel_and_name() {
    let (_dir, path) = setup().await;
    let (pool, store) = open(&path).await;

    assert_eq!(
        store.get_ack("geral", "w1").await.expect("get_ack"),
        0,
        "nome sem ack gravado deve devolver 0"
    );

    store.set_ack("geral", "w1", 7).await.expect("set w1");
    store.set_ack("geral", "w2", 3).await.expect("set w2");
    store.set_ack("outro", "w1", 9).await.expect("set outro");

    assert_eq!(store.get_ack("geral", "w1").await.expect("get w1"), 7);
    assert_eq!(store.get_ack("geral", "w2").await.expect("get w2"), 3);
    assert_eq!(store.get_ack("outro", "w1").await.expect("get outro"), 9);
    assert_eq!(
        store.get_ack("geral", "w3").await.expect("get w3"),
        0,
        "nome não gravado no canal não herda ack de outro nome"
    );

    // Grava o valor dado (monotonicidade é regra do hub, Task 3), sem duplicar linha.
    store.set_ack("geral", "w1", 5).await.expect("regravar w1");
    assert_eq!(store.get_ack("geral", "w1").await.expect("get w1"), 5);
    let rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_chat_cursors WHERE channel = 'geral' AND name = 'w1'",
    )
    .fetch_one(&pool)
    .await
    .expect("count cursors");
    assert_eq!(rows, 1, "set_ack não pode duplicar (channel, name)");
}

#[tokio::test]
async fn oldest_and_last_id_are_zero_for_channel_without_history() {
    let (_dir, path) = setup().await;
    let (_pool, store) = open(&path).await;

    assert_eq!(store.oldest_id("nunca-usado").await.expect("oldest"), 0);
    assert_eq!(store.last_id("nunca-usado").await.expect("last"), 0);
    assert_eq!(store.count_messages("nunca-usado").await.expect("count"), 0);

    insert(&store, "geral", "a").await;
    insert(&store, "geral", "b").await;
    insert(&store, "geral", "c").await;
    assert_eq!(store.oldest_id("geral").await.expect("oldest"), 1);
    assert_eq!(store.last_id("geral").await.expect("last"), 3);

    store.delete_excess("geral", 2).await.expect("podar");
    assert_eq!(store.oldest_id("geral").await.expect("oldest"), 2);
    assert_eq!(store.last_id("geral").await.expect("last"), 3);
}
