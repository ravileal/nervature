//! Stream: live push, deliberately **not** a delivery.
//!
//! Entrega (`webhook`/`command`) é registrada: tem linha no banco, retry, histórico de tentativa.
//! O stream é o oposto por desenho — a mensagem só existe enquanto houver alguém conectado no SSE.
//! Não há fila, não há retry, nada é gravado: quem publica não espera nada além da contagem de
//! quem recebeu, e um consumidor que perdeu a mensagem ressincroniza por REST.
//!
//! Duas entradas:
//! - `POST /stream/{topic}` — produtor que só quer o fan-out ao vivo;
//! - subscriber `command` com um sink `{"kind":"stream","topic":"..."}` em `outputs` (ou o par
//!   legado `output_kind = "stream"`) — o stdout do command (uma mensagem ou um batch) é o que
//!   alimenta o tópico. Ver `docs/OUTPUTS.md`.

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::Utc;
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc};
use tracing::warn;

/// Teto do canal de cada assinante. Estourado, o assinante lento recebe `lag` (com a contagem do
/// que perdeu) e continua vivo: o stream nunca bloqueia quem publica nem derruba quem lê devagar.
pub const CAPACITY: usize = 1024;

/// Corte do stdout que vira mensagem de stream (o `OUTPUT_LIMIT` de 2 KiB é para o histórico da
/// tentativa, não para o payload).
pub const STDOUT_LIMIT: usize = 262_144;

/// Teto do canal do journal. Cheio, a escrita é descartada (o publish nunca bloqueia) e o
/// descarte é contabilizado em `Publication::journal_dropped`.
const JOURNAL_CAPACITY: usize = 4096;

/// Mensagem como viaja até o assinante.
#[derive(Debug, Clone)]
pub struct StreamMessage {
    pub topic: String,
    /// Sequência do processo (não é id de banco): só serve de ordenação dentro de uma conexão.
    pub seq: u64,
    pub received_em: String,
    pub payload: Value,
}

impl StreamMessage {
    pub fn to_json(&self) -> Value {
        json!({
            "topic": self.topic,
            "seq": self.seq,
            "received_em": self.received_em,
            "payload": self.payload,
        })
    }
}

/// Resultado de uma publicação: o que o produtor pode saber sem esperar ninguém.
#[derive(Debug, Clone, Copy, Default)]
pub struct Publication {
    pub published: u64,
    pub receivers: usize,
    pub dropped: u64,
    /// Linhas efetivamente entregues ao writer do journal.
    pub journaled: u64,
    /// Escritas descartadas porque o canal do journal estava cheio (ou fechado).
    pub journal_dropped: u64,
}

#[derive(Default)]
struct Estado {
    /// id da conexão -> tópicos assinados (vazio = todos).
    connections: BTreeMap<u64, Vec<String>>,
    published: u64,
    dropped: u64,
    next_connection: u64,
}

#[derive(Clone)]
pub struct StreamHub {
    tx: broadcast::Sender<Arc<StreamMessage>>,
    seq: Arc<AtomicU64>,
    state: Arc<Mutex<Estado>>,
    /// `None` = sem journal (ou canal fechado no shutdown); `try_send` sob o mutex mantém a ordem
    /// de `seq`. O `Mutex` permite fechar o canal por qualquer clone do hub.
    journal: Arc<Mutex<Option<mpsc::Sender<Arc<StreamMessage>>>>>,
    /// Transição de journal saudável para descartado: um aviso por incidente, nunca por mensagem.
    journal_healthy: Arc<AtomicBool>,
    /// Total de escritas descartadas desde o boot, incluído no aviso (não exposto via HTTP).
    journal_dropped_total: Arc<AtomicU64>,
}

impl Default for StreamHub {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamHub {
    pub fn new() -> Self {
        let (tx, _rx) = broadcast::channel(CAPACITY);
        Self {
            tx,
            seq: Arc::new(AtomicU64::new(0)),
            state: Arc::new(Mutex::new(Estado::default())),
            journal: Arc::new(Mutex::new(None)),
            journal_healthy: Arc::new(AtomicBool::new(true)),
            journal_dropped_total: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Hub com journal JSONL. O writer devolvido deve rodar em task própria: nenhuma escrita em
    /// disco acontece em `publish()`.
    pub fn with_journal(path: PathBuf) -> (Self, JournalWriter) {
        let (tx, _rx) = broadcast::channel(CAPACITY);
        let (journal_tx, journal_rx) = mpsc::channel(JOURNAL_CAPACITY);
        let hub = Self {
            tx,
            seq: Arc::new(AtomicU64::new(0)),
            state: Arc::new(Mutex::new(Estado::default())),
            journal: Arc::new(Mutex::new(Some(journal_tx))),
            journal_healthy: Arc::new(AtomicBool::new(true)),
            journal_dropped_total: Arc::new(AtomicU64::new(0)),
        };
        (
            hub,
            JournalWriter {
                rx: journal_rx,
                path,
            },
        )
    }

    /// Fecha o canal do journal no shutdown. As mensagens já enfileiradas continuam sendo drenadas
    /// pelo writer (`recv()` devolve o buffer antes de `None`); publicações posteriores não entram
    /// no journal e são ignoradas (`journaled` e `journal_dropped` ficam em zero).
    pub fn close_journal(&self) {
        *self.journal.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn lock(&self) -> MutexGuard<'_, Estado> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Abre uma conexão de leitura. `topics` vazio assina todos os tópicos.
    ///
    /// A inscrição no canal acontece antes de a conexão entrar no mapa de presença: uma mensagem
    /// publicada no meio não pode contar a conexão como recebedora sem que ela tenha o receptor.
    pub fn connect(&self, topics: Vec<String>) -> Connection {
        let rx = self.tx.subscribe();
        let id = {
            let mut estado = self.lock();
            estado.next_connection += 1;
            let id = estado.next_connection;
            estado.connections.insert(id, topics.clone());
            id
        };
        Connection {
            hub: self.clone(),
            id,
            topics,
            rx,
        }
    }

    /// Publica uma mensagem. Fire-and-forget: sem assinante interessado ela é descartada e
    /// contabilizada — não existe caminho de retry aqui.
    pub fn publish(&self, topic: &str, payload: Value) -> Publication {
        // `seq`, broadcast e journal são atribuídos/enviados dentro do MESMO mutex: publicadores
        // concorrentes podem disputar o lock, mas o journal sempre recebe na ordem de `seq`.
        let (receivers, journaled, journal_dropped, aviso) = {
            let estado = self.lock();
            let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
            let message = Arc::new(StreamMessage {
                topic: topic.to_string(),
                seq,
                received_em: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                payload,
            });
            let receivers = estado
                .connections
                .values()
                .filter(|topicos| receives(topicos, topic))
                .count();

            // `send` falha quando não há NENHUM receptor vivo; isso não é erro do produto.
            let _ = self.tx.send(message.clone());

            let journal = self.journal.lock().unwrap_or_else(|e| e.into_inner());
            let (journaled, journal_dropped) = match journal.as_ref() {
                Some(tx) => match tx.try_send(message) {
                    Ok(()) => (1, 0),
                    // Canal cheio (ou writer morto): descarta a escrita, nunca bloqueia o publish.
                    Err(_) => (0, 1),
                },
                None => (0, 0),
            };
            (
                receivers,
                journaled,
                journal_dropped,
                self.journal_drop_warning(journal_dropped),
            )
        };

        if let Some(total) = aviso {
            warn!(
                journal_dropped = total,
                "journal: escritas descartadas (canal cheio ou writer morto)"
            );
        }

        let dropped = u64::from(receivers == 0);
        {
            let mut estado = self.lock();
            estado.published += 1;
            estado.dropped += dropped;
        }

        Publication {
            published: 1,
            receivers,
            dropped,
            journaled,
            journal_dropped,
        }
    }

    /// Devolve o total acumulado de descartes SOMENTE na transição saudável → descartado.
    ///
    /// Um writer morto (create/open falhou em `JournalWriter::run`) fecha o receptor: o próximo
    /// `try_send` falha e este aviso torna o descarte observável no log. Sem isso, o publish
    /// continuaria contando `journal_dropped` em memória sem nenhum sinal externo.
    fn journal_drop_warning(&self, journal_dropped: u64) -> Option<u64> {
        if journal_dropped == 0 {
            self.journal_healthy.store(true, Ordering::Relaxed);
            return None;
        }
        let total = self
            .journal_dropped_total
            .fetch_add(journal_dropped, Ordering::Relaxed)
            + journal_dropped;
        // `swap` devolve o estado anterior: só o primeiro descarte de cada incidente avisa.
        self.journal_healthy
            .swap(false, Ordering::Relaxed)
            .then_some(total)
    }

    /// Publica um lote na ordem recebida (batch de um command, por exemplo).
    ///
    /// `receivers` é a contagem de conexões que casaram com o tópico (a mesma para todo o lote),
    /// não a soma por mensagem; `dropped` é por mensagem, porque é o que de fato se perdeu.
    pub fn publish_batch(&self, topic: &str, payloads: Vec<Value>) -> Publication {
        let mut total = Publication::default();
        for payload in payloads {
            let one = self.publish(topic, payload);
            total.published += one.published;
            total.receivers = total.receivers.max(one.receivers);
            total.dropped += one.dropped;
            total.journaled += one.journaled;
            total.journal_dropped += one.journal_dropped;
        }
        total
    }

    /// Presença medida em memória: quem está conectado agora, quantos quiseram cada tópico e
    /// quantas mensagens foram publicadas/descartadas desde o boot.
    pub fn presence(&self) -> Presence {
        let estado = self.lock();
        let mut by_topic: BTreeMap<String, usize> = BTreeMap::new();
        let mut wildcard = 0;
        for topics in estado.connections.values() {
            if topics.is_empty() {
                wildcard += 1;
                continue;
            }
            for topic in topics {
                *by_topic.entry(topic.clone()).or_insert(0) += 1;
            }
        }
        Presence {
            connections: estado.connections.len(),
            wildcard,
            published: estado.published,
            dropped: estado.dropped,
            topics: by_topic,
        }
    }
}

/// Writer do journal: uma task separada transforma cada mensagem recebida numa linha JSONL.
///
/// Usa `to_json()` — mesma forma do payload entregue ao SSE — e faz `flush` por linha para que a
/// persistência seja observável sem esperar o buffer do sistema operacional.
pub struct JournalWriter {
    rx: mpsc::Receiver<Arc<StreamMessage>>,
    path: PathBuf,
}

impl JournalWriter {
    pub async fn run(mut self) {
        if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
            if let Err(e) = std::fs::create_dir_all(parent) {
                warn!(error = %e, path = %parent.display(), "journal: falha ao criar diretório");
                return;
            }
        }

        let mut arquivo = match OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.path)
        {
            Ok(arquivo) => arquivo,
            Err(e) => {
                warn!(error = %e, path = %self.path.display(), "journal: falha ao abrir arquivo");
                return;
            }
        };

        while let Some(message) = self.rx.recv().await {
            let linha = serde_json::to_string(&message.to_json())
                .expect("to_json de StreamMessage é serializável");
            if let Err(e) = writeln!(arquivo, "{linha}").and_then(|_| arquivo.flush()) {
                warn!(error = %e, path = %self.path.display(), "journal: falha ao escrever linha");
            }
        }
    }
}

fn receives(subscribed: &[String], topic: &str) -> bool {
    subscribed.is_empty() || subscribed.iter().any(|t| t == topic)
}

#[derive(Debug, Clone)]
pub struct Presence {
    pub connections: usize,
    pub wildcard: usize,
    pub published: u64,
    pub dropped: u64,
    pub topics: BTreeMap<String, usize>,
}

impl Presence {
    pub fn to_json(&self) -> Value {
        json!({
            "connections": self.connections,
            "wildcard": self.wildcard,
            "published": self.published,
            "dropped": self.dropped,
            "topics": self.topics,
        })
    }
}

/// Conexão de leitura. Existe enquanto o SSE existir: o `Drop` é o que baixa a presença quando o
/// cliente fecha a aba ou o processo cai.
pub struct Connection {
    hub: StreamHub,
    id: u64,
    topics: Vec<String>,
    pub rx: broadcast::Receiver<Arc<StreamMessage>>,
}

impl Connection {
    pub fn topics(&self) -> &[String] {
        &self.topics
    }

    pub fn matches(&self, topic: &str) -> bool {
        receives(&self.topics, topic)
    }

    pub fn wildcard(&self) -> bool {
        self.topics.is_empty()
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.hub.lock().connections.remove(&self.id);
    }
}

/// O que um command devolve no stdout: um objeto = uma mensagem, um array = um lote.
///
/// Vazio não é erro (o command pode não ter nada a dizer). Texto que não é JSON é erro — quem
/// chama loga e segue, porque falha de saída não transforma entrega bem-sucedida em falha.
pub fn messages_from_stdout(stdout: &str) -> Result<Vec<Value>, String> {
    let texto = stdout.trim();
    if texto.is_empty() {
        return Ok(Vec::new());
    }
    let value: Value = serde_json::from_str(texto)
        .map_err(|e| format!("stdout is not JSON ({e})"))?;
    match value {
        Value::Object(_) => Ok(vec![value]),
        Value::Array(items) => {
            if let Some(invalido) = items.iter().find(|item| item.is_null()) {
                return Err(format!("batch carries a null message: {invalido}"));
            }
            Ok(items)
        }
        outro => Err(format!(
            "stdout is not an object or array of messages (got {})",
            tipo_do_json(&outro)
        )),
    }
}

fn tipo_do_json(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Nome de tópico aceito pelo stream: independente da tabela `topics` (o stream não passa por
/// provisionamento), mas sem espaço, barra ou query string para o path do endpoint dar conta.
pub fn valid_topic(topic: &str) -> bool {
    !topic.is_empty()
        && topic.len() <= 120
        && topic
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stdout_object_is_one_message_and_array_is_a_batch() {
        assert_eq!(messages_from_stdout(r#"{"a":1}"#).unwrap().len(), 1);
        assert_eq!(
            messages_from_stdout(r#"[{"a":1},{"b":2}]"#).unwrap().len(),
            2
        );
        assert!(messages_from_stdout("   ").unwrap().is_empty());
        assert!(messages_from_stdout("download ok").is_err());
        assert!(messages_from_stdout("42").is_err());
        assert!(messages_from_stdout("[null]").is_err());
    }

    #[test]
    fn publish_without_listener_counts_as_dropped_and_never_panics() {
        let hub = StreamHub::new();
        let out = hub.publish("anime.progress", json!({"ep": 1}));
        assert_eq!(out.receivers, 0);
        assert_eq!(out.dropped, 1);
        assert_eq!(hub.presence().dropped, 1);
    }

    #[test]
    fn topic_filter_decides_who_receives() {
        let hub = StreamHub::new();
        let filtrada = hub.connect(vec!["anime.progress".to_string()]);
        let tudo = hub.connect(vec![]);

        let out = hub.publish("anime.progress", json!({"ep": 1}));
        assert_eq!(out.receivers, 2);

        let out = hub.publish("outro.topico", json!({"x": 1}));
        assert_eq!(out.receivers, 1);

        drop(filtrada);
        drop(tudo);
        assert_eq!(hub.presence().connections, 0);
        assert_eq!(hub.publish("anime.progress", json!({})).receivers, 0);
    }

    #[tokio::test]
    async fn message_carries_the_topic_and_the_filter_is_decided_by_the_connection() {
        let hub = StreamHub::new();
        let mut conexao = hub.connect(vec!["anime.progress".to_string()]);
        // O canal do hub entrega tudo a todos os receptores; quem descarta o que não interessa é a
        // conexão (handler do SSE). Aqui provamos as duas metades.
        hub.publish("anime.outro", json!({"ignorado": true}));
        hub.publish("anime.progress", json!({"ep": 7}));

        let primeira = conexao.rx.recv().await.expect("mensagem");
        assert_eq!(primeira.topic, "anime.outro");
        assert!(!conexao.matches(&primeira.topic));

        let segunda = conexao.rx.recv().await.expect("mensagem");
        assert_eq!(segunda.topic, "anime.progress");
        assert!(conexao.matches(&segunda.topic));
        assert_eq!(segunda.payload["ep"], 7);
    }

    #[test]
    fn topic_name_validation() {
        assert!(valid_topic("anime.progress"));
        assert!(valid_topic("a_b-c.1"));
        assert!(!valid_topic(""));
        assert!(!valid_topic("a/b"));
        assert!(!valid_topic("a b"));
    }

    /// Captura os avisos de `tracing` sem depender de subscriber global (isolado por teste).
    #[derive(Clone, Default)]
    struct CapturaLogs(Arc<Mutex<Vec<u8>>>);

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturaLogs {
        type Writer = EscritorCaptura;

        fn make_writer(&'a self) -> Self::Writer {
            EscritorCaptura(self.0.clone())
        }
    }

    struct EscritorCaptura(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for EscritorCaptura {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn avisos(captura: &CapturaLogs) -> Vec<String> {
        let bytes = captura.0.lock().unwrap().clone();
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn capturando(captura: &CapturaLogs) -> impl tracing::Subscriber + Send + Sync + 'static {
        tracing_subscriber::fmt()
            .with_writer(captura.clone())
            .with_ansi(false)
            .without_time()
            .with_max_level(tracing::Level::WARN)
            .finish()
    }

    #[test]
    fn writer_morto_avia_descarte_uma_vez_com_total() {
        let captura = CapturaLogs::default();
        let subscriber = capturando(&captura);
        let (hub, writer) = StreamHub::with_journal(PathBuf::from("nao-usado.jsonl"));
        // Simula `JournalWriter::run` tendo falhado em create/open: o receptor foi descartado.
        drop(writer);

        tracing::subscriber::with_default(subscriber, || {
            let primeiro = hub.publish("agent.chat", json!({"fase": "durante"}));
            assert_eq!(primeiro.journaled, 0);
            assert_eq!(primeiro.journal_dropped, 1);

            let registro = avisos(&captura);
            assert_eq!(registro.len(), 1, "avisos: {registro:?}");
            assert!(registro[0].contains("journal"), "avisos: {registro:?}");
            assert!(
                registro[0].contains("journal_dropped=1"),
                "aviso deve incluir a contagem: {:?}",
                registro
            );

            // DEPOIS: descarte contínuo não vira log por mensagem.
            for i in 0..50 {
                assert_eq!(
                    hub.publish("agent.chat", json!({"i": i})).journal_dropped,
                    1
                );
            }
            let registro = avisos(&captura);
            assert_eq!(registro.len(), 1, "avisos: {registro:?}");
        });
    }

    #[test]
    fn aviso_de_descarte_volta_apos_recuperacao_do_journal() {
        let captura = CapturaLogs::default();
        let subscriber = capturando(&captura);
        let (hub, mut writer) = StreamHub::with_journal(PathBuf::from("nao-usado.jsonl"));

        tracing::subscriber::with_default(subscriber, || {
            // ANTES: journal saudável, nenhum aviso.
            let antes = hub.publish("agent.chat", json!({"fase": "antes"}));
            assert_eq!(antes.journaled, 1);
            assert_eq!(antes.journal_dropped, 0);
            assert!(avisos(&captura).is_empty(), "antes não deve avisar");

            // Enche o canal sem writer ativo drenando: ainda não há descarte.
            for _ in 1..JOURNAL_CAPACITY {
                assert_eq!(hub.publish("agent.chat", json!({})).journaled, 1);
            }
            assert!(
                avisos(&captura).is_empty(),
                "canal cheio ainda não descartou"
            );

            // DURANTE: primeira queda avisa uma vez e acumula o total.
            assert_eq!(hub.publish("agent.chat", json!({})).journal_dropped, 1);
            for _ in 0..3 {
                assert_eq!(hub.publish("agent.chat", json!({})).journal_dropped, 1);
            }
            let registro = avisos(&captura);
            assert_eq!(registro.len(), 1, "avisos: {registro:?}");
            assert!(
                registro[0].contains("journal_dropped=1"),
                "avisos: {registro:?}"
            );

            // DEPOIS: vaga livre recupera a saúde; nova queda avisa de novo com o total acumulado.
            writer.rx.try_recv().expect("writer drenou uma mensagem");
            let recuperado = hub.publish("agent.chat", json!({"fase": "recuperado"}));
            assert_eq!(recuperado.journaled, 1);
            assert_eq!(recuperado.journal_dropped, 0);
            assert_eq!(avisos(&captura).len(), 1, "recuperação não avisa");

            drop(writer);
            assert_eq!(hub.publish("agent.chat", json!({})).journal_dropped, 1);
            let registro = avisos(&captura);
            assert_eq!(
                registro.len(),
                2,
                "nova transição deve avisar: {registro:?}"
            );
            // Total acumulado desde o boot: 4 descartes do incidente anterior + 1 deste.
            assert!(
                registro[1].contains("journal_dropped=5"),
                "avisos: {registro:?}"
            );
        });
    }
}
