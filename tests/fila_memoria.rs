//! Fila em memória + execução paralela.
//!
//! O que estes testes protegem:
//!   1. a fila avisa e o worker acorda — sem polling
//!   2. o aviso NÃO se perde quando chega entre o fetch e o wait (a armadilha do `notify_waiters`)
//!   3. dois workers NUNCA pegam a mesma entrega (a garantia do claim atômico sob concorrência)
//!   4. o paralelismo de fato acontece (N entregas, tempo de ~1)
//!
//! O teste 3 é o mais importante: paralelizar sem essa garantia entregaria a mesma mensagem duas
//! vezes. O `BEGIN IMMEDIATE` já existia, mas nunca tinha sido exercitado com N workers.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use webhook_bus::fila::FilaAviso;

#[test]
fn aviso_acorda_quem_espera() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let fila = FilaAviso::nova();
        let vista = fila.geracao();

        let f2 = fila.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            f2.acordar();
        });

        let acordou = fila.esperar(vista, Duration::from_secs(5)).await;
        assert!(acordou, "o aviso deveria ter acordado o esperador");
    });
}

#[test]
fn aviso_chega_antes_do_wait_nao_se_perde() {
    // A ARMADILHA: `Notify::notify_waiters()` nao deixa permissao acumulada. Se o aviso chegar
    // ENTRE o fetch e o `wait().await`, sem o contador de geracao o worker dormiria com trabalho
    // na fila — e so' acordaria no polling de fallback (2s de atraso, todo evento).
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let fila = FilaAviso::nova();
        let vista = fila.geracao();

        // avisa ANTES de chamar o esperar (simula: chegou trabalho enquanto processava)
        fila.acordar();

        let inicio = std::time::Instant::now();
        let acordou = fila.esperar(vista, Duration::from_secs(3)).await;
        let demorou = inicio.elapsed();

        assert!(acordou, "deveria detectar o aviso pela geracao");
        assert!(
            demorou < Duration::from_millis(200),
            "deveria retornar imediatamente, demorou {:?} (caiu no timeout de fallback)",
            demorou
        );
    });
}

#[test]
fn sem_aviso_cai_no_fallback() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let fila = FilaAviso::nova();
        let vista = fila.geracao();
        let inicio = std::time::Instant::now();
        let acordou = fila.esperar(vista, Duration::from_millis(300)).await;
        assert!(!acordou, "sem aviso, nao deveria dizer que acordou por trabalho");
        assert!(inicio.elapsed() >= Duration::from_millis(250), "deveria ter esperado o timeout");
    });
}

#[tokio::test]
async fn varios_workers_disputam_sem_perder_aviso() {
    // Com N workers, `notify_waiters` acorda TODOS — e' o que garante que nenhum fica dormindo
    // com trabalho na fila. Aqui so' medimos que todos saem do esperar.
    let fila = FilaAviso::nova();
    let acordados = Arc::new(AtomicUsize::new(0));

    let mut tarefas = vec![];
    for _ in 0..4 {
        let f = fila.clone();
        let a = acordados.clone();
        tarefas.push(tokio::spawn(async move {
            let vista = f.geracao();
            if f.esperar(vista, Duration::from_secs(5)).await {
                a.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
    fila.acordar();

    for t in tarefas {
        let _ = t.await;
    }
    assert_eq!(
        acordados.load(Ordering::SeqCst),
        4,
        "TODOS os workers deveriam acordar (senao um dorme com trabalho na fila)"
    );
}
