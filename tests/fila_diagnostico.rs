//! Diagnostico: o aviso em memoria acorda o worker, ou o loop cai no fallback?
//!
//! Sintoma observado no e2e: os lotes saem a cada ~2s EXATOS — que e' o `POLLING_FALLBACK`.
//! Se o aviso funcionasse, o intervalo entre um POST /ingest e o lote seria de milissegundos.
//!
//! Este teste reproduz o loop do worker com a MESMA sequencia de chamadas e mede o intervalo.

use std::time::Duration;

use webhook_bus::fila::FilaAviso;

#[tokio::test]
async fn aviso_acorda_durante_a_espera() {
    let fila = FilaAviso::nova();
    let vista = fila.geracao(); // worker acabou de fazer o fetch, leu a geracao

    // simula o /ingest chegando 100ms depois (o worker ja' esta' no esperar)
    let f = fila.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        f.acordar();
    });

    let t0 = std::time::Instant::now();
    let acordou = fila.esperar(vista, Duration::from_secs(2)).await;
    let demorou = t0.elapsed();

    assert!(acordou, "deveria acordar pelo aviso");
    assert!(
        demorou < Duration::from_millis(300),
        "deveria acordar em ~100ms (o aviso), mas levou {:?} — isso e' o fallback de 2s, \
         ou seja: o aviso NAO esta' chegando ao worker",
        demorou
    );
}

#[tokio::test]
async fn aviso_antes_da_espera_nao_dorme() {
    // O caso que o e2e sugere: o aviso chega ANTES do worker entrar no esperar (entre o fetch e
    // o `esperar`). A geracao tem que detectar isso.
    let fila = FilaAviso::nova();
    let vista = fila.geracao();

    fila.acordar(); // chega antes

    let t0 = std::time::Instant::now();
    let acordou = fila.esperar(vista, Duration::from_secs(2)).await;
    let demorou = t0.elapsed();

    assert!(acordou, "deveria detectar a geracao mudada");
    assert!(
        demorou < Duration::from_millis(100),
        "deveria retornar na hora, levou {:?}",
        demorou
    );
}
