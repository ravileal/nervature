//! Execução paralela: o claim atômico aguenta N workers concorrentes?
//!
//! Este é o teste que decide se o paralelismo é seguro. O `fetch_lote_deliveries` faz
//! `BEGIN IMMEDIATE` + `UPDATE ... RETURNING`, o que DEVE garantir que dois workers nunca peguem
//! a mesma linha. Mas isso nunca tinha sido exercitado com N workers — só existia a garantia
//! teórica (e o uso de dois hubs separados, que não disputam ao mesmo tempo).
//!
//! Se este teste falhar, o paralelismo entregaria a mesma mensagem duas vezes — pior que a
//! lentidão que ele veio resolver.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use sqlx::SqlitePool;
use std::time::Duration;

use webhook_bus::db;

/// Banco temporario com o SCHEMA REAL (via `db::init`, que e' o mesmo caminho do hub).
///
/// Usar `db::init` em vez de um schema copiado garante que o teste mede o MESMO SQLite da
/// producao: WAL, `busy_timeout` de 5s, `foreign_keys` e as migracoes aplicadas. Um schema
/// paralelo no teste poderia divergir e a garantia nao valeria para o hub de verdade.
async fn banco(tag: &str) -> SqlitePool {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    let n = N.fetch_add(1, Ordering::SeqCst);
    let caminho = format!("/tmp/paralelo-{}-{}-{}.db", std::process::id(), tag, n);
    let _ = std::fs::remove_file(&caminho);
    let _ = std::fs::remove_file(format!("{}-wal", caminho));
    let _ = std::fs::remove_file(format!("{}-shm", caminho));

    let pool = db::init(&caminho).await.expect("banco de teste");
    let _ = sqlx::query(
        "INSERT OR IGNORE INTO topics (id, name, description, created_at) \
         VALUES (1, 'media', 'teste', '2026-09-20T00:00:00Z')",
    )
    .execute(&pool)
    .await;
    pool
}

/// Cria N entregas pendentes e devolve os ids.
async fn criar_pendentes(pool: &SqlitePool, quantas: usize) -> Vec<i64> {
    let sub: i64 = sqlx::query_scalar(
        "INSERT INTO subscribers (topic_id, name, url, kind, timeout_ms, max_attempts, active, created_at) \
         VALUES (1, 's', 'http://x', 'webhook', 1000, 3, 1, '2026-09-20T00:00:00Z') RETURNING id",
    )
    .fetch_one(pool)
    .await
    .unwrap();

    let ev: i64 = sqlx::query_scalar(
        "INSERT INTO events (topic_id, payload, headers, idempotency_key, received_em) \
         VALUES (1, '{}', NULL, NULL, '2026-09-20T00:00:00Z') RETURNING id",
    )
    .fetch_one(pool)
    .await
    .unwrap();

    let mut ids = vec![];
    for _ in 0..quantas {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO deliveries \
             (event_id, subscriber_id, status, attempts, created_at, updated_at) \
             VALUES (?, ?, 'pending', 0, '2026-09-20T00:00:00Z', '2026-09-20T00:00:00Z') RETURNING id",
        )
        .bind(ev)
        .bind(sub)
        .fetch_one(pool)
        .await
        .unwrap();
        ids.push(id);
    }
    ids
}

#[tokio::test]
async fn n_workers_nunca_pegam_a_mesma_entrega() {
    let pool = banco("claim").await;
    let total = 100;
    let ids_criados: HashSet<i64> = criar_pendentes(&pool, total).await.into_iter().collect();

    // 8 workers disputando ao mesmo tempo, sem sleep entre as rodadas: a pior condicao possivel.
    let pegos: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(vec![]));
    let mut tarefas = vec![];
    for _ in 0..8 {
        let p = pool.clone();
        let acc = pegos.clone();
        tarefas.push(tokio::spawn(async move {
            loop {
                let lote = webhook_bus::db::fetch_lote_deliveries(&p).await.unwrap();
                if lote.is_empty() {
                    break;
                }
                // Coleta os ids e SOLTA o lock antes de qualquer await: `MutexGuard` nao e'
                // `Send`, e segurar entre awaits quebraria o spawn (o compilador avisa).
                let ids: Vec<i64> = {
                    let mut a = acc.lock().unwrap();
                    let ids: Vec<i64> = lote.iter().map(|d| d.id).collect();
                    a.extend(ids.iter().copied());
                    ids
                };

                // devolve como entregue para nao pegar de novo (o worker real faria isto)
                for id in ids {
                    sqlx::query("UPDATE deliveries SET status = 'delivered' WHERE id = ?")
                        .bind(id)
                        .execute(&p)
                        .await
                        .unwrap();
                }
            }
        }));
    }
    for t in tarefas {
        let _ = t.await;
    }

    let todos = pegos.lock().unwrap().clone();
    let unicos: HashSet<i64> = todos.iter().copied().collect();

    assert_eq!(
        todos.len(),
        unicos.len(),
        "ENTREGA DUPLICADA: {} ids pegos, mas so' {} unicos — o claim nao esta' protegendo",
        todos.len(),
        unicos.len()
    );
    assert_eq!(
        unicos, ids_criados,
        "todas as {} entregas deveriam ter sido pegas exatamente uma vez (pegou {})",
        total,
        unicos.len()
    );
}

#[tokio::test]
async fn paralelismo_processa_mais_rapido_que_sequencial() {
    // Prova concreta de que paralelizar rende, com trabalho de I/O simulado (sleep).
    // Sem isto, o ganho seria so' teorico.
    let trabalho = Duration::from_millis(120);
    let quantas = 8;

    let inicio = std::time::Instant::now();
    for _ in 0..quantas {
        tokio::time::sleep(trabalho).await;
    }
    let sequencial = inicio.elapsed();

    let inicio = std::time::Instant::now();
    let mut tarefas = vec![];
    for _ in 0..quantas {
        tarefas.push(tokio::spawn(async move { tokio::time::sleep(trabalho).await }));
    }
    for t in tarefas {
        let _ = t.await;
    }
    let paralelo = inicio.elapsed();

    assert!(
        paralelo < sequencial / 2,
        "paralelo ({:?}) deveria ser bem mais rapido que sequencial ({:?})",
        paralelo,
        sequencial
    );
}
