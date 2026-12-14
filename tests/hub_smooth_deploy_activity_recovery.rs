//! Boot recovery of orphaned activity runs (hub smooth deploy, Task 1).
//!
//! A hub that dies between `claim_due` and `finish_run` leaves the run `running` and the
//! activity claimed at `next_run_at = NULL` forever. `recover_orphaned_activity_runs` must
//! close the run as `interrupted`, hand the slot back to an `active` activity (or finish an
//! exhausted one), never count the orphaned run, and be idempotent. Each test measures the
//! state before (claimed, run `running`), during (the recovery call) and after (run closed,
//! slot/status as contracted), with positive and negative assertions.

use chrono::{DateTime, Duration, Utc};
use sqlx::SqlitePool;

use nervature::db;
use nervature::models::{Activity, ActivitySchedule, NewActivityRequest};

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let path = dir.path().join("activities.db");
    let pool = db::init(path.to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

fn base_request(name: &str, schedule: ActivitySchedule) -> NewActivityRequest {
    NewActivityRequest {
        name: Some(name.to_string()),
        topic: Some("anime.scan".to_string()),
        schedule: Some(schedule),
        ..Default::default()
    }
}

fn parse(ts: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(ts)
        .expect("timestamp RFC3339 valido")
        .with_timezone(&Utc)
}

/// Puts one slot due, claims it and leaves its run `running` — the exact state a killed hub
/// leaves behind. Returns the run row and the claimed slot text.
async fn claim_and_leave_running(pool: &SqlitePool, activity_id: i64, slot: &str) -> i64 {
    db::set_next_run(pool, activity_id, Some(slot), "active")
        .await
        .expect("agendando slot vencido");
    assert!(
        db::claim_due(pool, activity_id, slot, &db::now())
            .await
            .expect("claim do slot"),
        "o claim leva o slot"
    );
    db::insert_run(pool, activity_id, slot, &db::now(), "running")
        .await
        .expect("run running deixada pelo hub morto")
}

async fn unica_run(pool: &SqlitePool, activity_id: i64) -> nervature::models::ActivityRun {
    let (runs, total) = db::list_runs(pool, activity_id, 10, 0)
        .await
        .expect("listando runs");
    assert_eq!(total, 1, "uma unica run registrada");
    runs.into_iter().next().expect("a run existe")
}

#[tokio::test]
async fn orphaned_run_returns_the_slot_without_counting_the_run() {
    let (pool, _dir) = pool_temporario().await;
    let criada: Activity = db::create_activity(
        &pool,
        &base_request(
            "Vencida a cada meia hora",
            ActivitySchedule {
                kind: "interval".to_string(),
                interval_minutes: Some(30),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("criando activity");

    // ANTES: slot vencido reclamado, run `running`, slot nulo — o estado do hub morto.
    let slot_vencido = db::formatar(Utc::now() - Duration::minutes(1));
    let run_id = claim_and_leave_running(&pool, criada.id, &slot_vencido).await;
    let antes = db::get_activity(&pool, &criada.id.to_string())
        .await
        .expect("lendo activity")
        .expect("activity existe");
    assert_eq!(antes.status, "active");
    assert_eq!(antes.next_run_at, None, "o claim limpou o slot");
    assert_eq!(
        antes.runs_count, 0,
        "nenhuma execucao contada antes do recovery"
    );
    assert_eq!(
        antes.last_run_at, None,
        "last_run_at nulo antes do recovery"
    );
    assert_eq!(
        unica_run(&pool, criada.id).await.status,
        "running",
        "a run segue running antes do recovery"
    );

    // DURANTE: o recovery do boot.
    let instante_antes = Utc::now();
    let recuperadas = db::recover_orphaned_activity_runs(&pool)
        .await
        .expect("recovery nao pode falhar");
    assert_eq!(recuperadas, 1);

    // DEPOIS: run fechada como interrompida, slot devolvido, nada contado.
    let run = unica_run(&pool, criada.id).await;
    assert_eq!(run.id, run_id);
    assert_eq!(run.status, "interrupted");
    assert!(run.finished_at.is_some(), "finished_at preenchido");
    assert_eq!(run.detail.as_deref(), Some("hub restart"));

    let depois = db::get_activity(&pool, &criada.id.to_string())
        .await
        .expect("lendo activity")
        .expect("activity existe");
    assert_eq!(depois.status, "active", "activity ativa segue ativa");
    let novo_slot = depois
        .next_run_at
        .clone()
        .expect("slot devolvido nao pode ser nulo");
    assert!(
        parse(&novo_slot) > instante_antes,
        "o slot devolvido e' futuro em relacao ao instante anterior ao recovery: {novo_slot}"
    );
    assert_eq!(depois.runs_count, 0, "a run orfa nunca conta como execucao");
    assert_eq!(depois.last_run_at, None, "last_run_at fica intocado");

    // Idempotente: a segunda chamada nao encontra run `running` e nao mexe em nada.
    let segunda = db::recover_orphaned_activity_runs(&pool)
        .await
        .expect("segunda chamada");
    assert_eq!(segunda, 0);
    let fim = db::get_activity(&pool, &criada.id.to_string())
        .await
        .expect("lendo activity")
        .expect("activity existe");
    assert_eq!(fim.next_run_at.as_deref(), Some(novo_slot.as_str()));
    assert_eq!(fim.runs_count, 0);
    assert_eq!(unica_run(&pool, criada.id).await.status, "interrupted");
}

#[tokio::test]
async fn orphaned_run_of_spent_once_schedule_finishes_the_activity() {
    let (pool, _dir) = pool_temporario().await;
    let once_at = db::formatar(Utc::now() - Duration::hours(1));
    let criada: Activity = db::create_activity(
        &pool,
        &base_request(
            "Uma vez so, ja gasta",
            ActivitySchedule {
                kind: "once".to_string(),
                once_at: Some(once_at.clone()),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("criando activity");

    // O engine so' esgota um `once` quando ele ja' contou uma execucao (`runs_count > 0`
    // devolve `None`); com `runs_count = 0` um `once_at` passado dispara ASAP em vez de
    // esgotar. O cenario esgotado e' portanto o gasto: bump anterior + run orfa nova.
    db::bump_run(&pool, criada.id, &db::now())
        .await
        .expect("execucao anterior ja contada");
    claim_and_leave_running(&pool, criada.id, &once_at).await;

    // ANTES: ativa com o slot reclamado (nulo), execucao contada e run `running` orfa.
    let antes = db::get_activity(&pool, &criada.id.to_string())
        .await
        .expect("lendo activity")
        .expect("activity existe");
    assert_eq!(antes.status, "active");
    assert_eq!(antes.next_run_at, None, "o claim limpou o slot");
    assert_eq!(antes.runs_count, 1, "a execucao anterior ja foi contada");
    assert!(antes.last_run_at.is_some(), "o bump carimbou last_run_at");
    assert_eq!(
        unica_run(&pool, criada.id).await.status,
        "running",
        "a run orfa segue running antes do recovery"
    );

    let recuperadas = db::recover_orphaned_activity_runs(&pool)
        .await
        .expect("recovery");
    assert_eq!(recuperadas, 1);

    let run = unica_run(&pool, criada.id).await;
    assert_eq!(run.status, "interrupted");
    assert_eq!(run.detail.as_deref(), Some("hub restart"));

    let depois = db::get_activity(&pool, &criada.id.to_string())
        .await
        .expect("lendo activity")
        .expect("activity existe");
    assert_eq!(
        depois.status, "finished",
        "schedule esgotado (next_run None) nunca volta a active com slot nulo"
    );
    assert_eq!(depois.next_run_at, None);
    assert_eq!(depois.runs_count, 1, "o recovery nao conta a run orfa");
}

#[tokio::test]
async fn orphaned_run_of_paused_activity_only_closes_the_run() {
    let (pool, _dir) = pool_temporario().await;
    let criada: Activity = db::create_activity(
        &pool,
        &base_request(
            "Pausada com run orfa",
            ActivitySchedule {
                kind: "interval".to_string(),
                interval_minutes: Some(30),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("criando activity");

    let slot_vencido = db::formatar(Utc::now() - Duration::minutes(1));
    claim_and_leave_running(&pool, criada.id, &slot_vencido).await;
    db::set_status(&pool, criada.id, "paused", None)
        .await
        .expect("pausando activity");

    // ANTES: pausada com slot nulo, nada contado, run `running` orfa.
    let antes = db::get_activity(&pool, &criada.id.to_string())
        .await
        .expect("lendo activity")
        .expect("activity existe");
    assert_eq!(antes.status, "paused");
    assert_eq!(antes.next_run_at, None, "pausada nao tem slot");
    assert_eq!(
        antes.runs_count, 0,
        "nenhuma execucao contada antes do recovery"
    );
    assert_eq!(
        antes.last_run_at, None,
        "last_run_at nulo antes do recovery"
    );
    assert_eq!(
        unica_run(&pool, criada.id).await.status,
        "running",
        "a run orfa segue running antes do recovery"
    );

    let recuperadas = db::recover_orphaned_activity_runs(&pool)
        .await
        .expect("recovery");
    assert_eq!(recuperadas, 1);

    let run = unica_run(&pool, criada.id).await;
    assert_eq!(run.status, "interrupted", "a run orfa fecha mesmo pausada");
    assert!(run.finished_at.is_some());
    assert_eq!(run.detail.as_deref(), Some("hub restart"));

    let depois = db::get_activity(&pool, &criada.id.to_string())
        .await
        .expect("lendo activity")
        .expect("activity existe");
    assert_eq!(
        depois.status, "paused",
        "o recovery nao ressuscita activity pausada"
    );
    assert_eq!(
        depois.next_run_at, None,
        "o slot nao e' devolvido para activity nao-active"
    );
    assert_eq!(depois.runs_count, 0);
}
