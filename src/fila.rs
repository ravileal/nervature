//! Fila em MEMÓRIA para o dispatcher.
//!
//! ## O que isto resolve (e o que NÃO resolve)
//!
//! Hoje o dispatcher faz polling do SQLite a cada 500ms: `fetch_lote_deliveries` com
//! `BEGIN IMMEDIATE` + `UPDATE ... RETURNING`. Funciona e é durável, mas paga o custo de uma
//! transação de escrita no disco a cada rodada, **mesmo quando não há nada a fazer**.
//!
//! Medido antes de escrever isto: com 220 entregas drenadas, o dispatcher ficava em polling
//! puro — 2 consultas/segundo que quase sempre devolviam vazio.
//!
//! ## O desenho: aviso em memória, verdade no disco
//!
//! A fila em memória é um **sinal** (`Notify`), não a fonte de verdade:
//!
//! ```text
//!   /ingest  ──►  grava no SQLite (durável)  ──►  notify()  ──►  dispatcher acorda JÁ
//! ```
//!
//! **Por que não uma fila de verdade em memória** (`VecDeque<Delivery>`): porque a durabilidade
//! já existe e é boa. Uma fila em memória pura perderia entregas num crash, e teríamos que
//! recriar o `recover_delivering` de qualquer forma. Mantendo o SQLite como verdade:
//!
//! - **crash**: nada se perde (as pendentes continuam na tabela)
//! - **restart**: o boot reprocessa o que ficou `delivering`
//! - **múltiplos hubs**: o `BEGIN IMMEDIATE` continua sendo a trava (o claim é atômico)
//! - **latência**: cai de "até 500ms" para "imediato", porque o `notify()` acorda o loop
//!
//! O que muda de fato é **a latência de entrega**, não a durabilidade. E o polling de fundo
//! permanece como *fallback* (com intervalo maior): se um `notify` se perder — o que não deveria
//! acontecer, mas é barato cobrir — o loop ainda encontra o trabalho.
//!
//! ## O `notify_waiters` vs `notify_one`
//!
//! Usamos `notify_waiters()`: com N workers paralelos, todos precisam acordar para disputar o
//! próximo lote. `notify_one` acordaria só um e os outros dormiriam — com trabalho na fila.
//! (O `Notify` do tokio não guarda "permissão" com `notify_waiters`, então somamos um contador
//! atômico para não perder o aviso que chega entre o fetch e o wait.)

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

/// Aviso de "há trabalho novo na fila".
///
/// `geracao` existe porque `Notify::notify_waiters()` **não deixa permissão acumulada**: se o
/// aviso chegar entre o `fetch` e o `wait().await`, ele se perde e o worker dorme com trabalho
/// disponível. O contador resolve: o worker guarda a geração que viu e compara antes de dormir.
#[derive(Clone, Default)]
pub struct FilaAviso {
    aviso: Arc<Notify>,
    geracao: Arc<AtomicU64>,
}

impl FilaAviso {
    pub fn nova() -> Self {
        Self::default()
    }

    /// Avisa que entrou trabalho novo. Chamado no `/ingest` (e no boot, e no retry manual).
    pub fn acordar(&self) {
        self.geracao.fetch_add(1, Ordering::SeqCst);
        self.aviso.notify_waiters();
    }

    /// A geração atual — o worker lê isto ANTES de buscar, e compara DEPOIS de buscar.
    pub fn geracao(&self) -> u64 {
        self.geracao.load(Ordering::SeqCst)
    }

    /// Dorme até haver aviso novo (ou até o `timeout` — o fallback do polling).
    ///
    /// Recebe a geração que o worker já viu: se ela mudou enquanto ele trabalhava, retorna
    /// **imediatamente** sem dormir.
    pub async fn esperar(&self, vista: u64, timeout: std::time::Duration) -> bool {
        if self.geracao() != vista {
            return true; // chegou trabalho enquanto o worker estava ocupado
        }
        let aviso = self.aviso.clone();
        let geracao = self.geracao.clone();
        // O timeout é o fallback: mesmo sem aviso, acorda para não deixar trabalho preso caso um
        // notify se perca (defensivo, não é o caminho normal).
        tokio::select! {
            _ = aviso.notified() => true,
            _ = tokio::time::sleep(timeout) => geracao.load(Ordering::SeqCst) != vista,
        }
    }
}
