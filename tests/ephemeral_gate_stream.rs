//! Spec 7.1 — regressão do gate efêmero com stream SSE infinito.
//!
//! O bug: `proxy_handler` usa `resp.bytes().await` e o client tem timeout de 30 s.
//! Um corpo `text/event-stream` nunca termina: o gate agrega tudo, estoura o
//! timeout e devolve 502 `proxy body error` em ~30 s.
//!
//! Este teste NÃO espera os 30 s: ele exige que os PRIMEIROS chunks cheguem
//! enquanto o upstream ainda está aberto. Com o código atual a resposta sequer
//! é devolvida nesse intervalo, então o teste falha rápido (RED medido).
//!
//! Estados medidos (positiva + negativa em cada um):
//!   ANTES     — nenhum request no upstream; após o GET, o upstream recebe 1 request.
//!   DURANTE   — headers 200 SSE e chunks `event:` chegam em < 2 s; não pode haver
//!               502, `proxy body error` nem a página de "Starting".
//!   DEPOIS    — o stream continua aberto (novo chunk chega após espera) e, ao
//!               fechar o upstream, não aparece erro nem 502.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::Router;
use futures_util::StreamExt;
use nervature::db;
use nervature::ephemeral::EphemeralManager;
use nervature::routes::EphemeralServiceConfig;

const SERVICE: &str = "sse-stream";
const NAMESPACE: &str = "ns-sse-stream";

struct UpstreamState {
    requests: AtomicUsize,
    stop: Arc<AtomicBool>,
}

async fn sse_upstream(State(state): State<Arc<UpstreamState>>) -> impl IntoResponse {
    let n = state.requests.fetch_add(1, Ordering::SeqCst) + 1;
    let stop = Arc::clone(&state.stop);
    // Stream infinito enquanto `stop` não for ligado: o corpo nunca termina sozinho.
    let stream = futures_util::stream::unfold(0usize, move |i| {
        let stop = Arc::clone(&stop);
        async move {
            if stop.load(Ordering::SeqCst) {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
            let chunk = format!("event: tick\ndata: seq{n}-{i}\n\n");
            Some((Ok::<String, std::io::Error>(chunk), i + 1))
        }
    });
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        Body::from_stream(stream),
    )
}

async fn pool() -> sqlx::SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "nervature-gate-sse-{}-{}.db",
        std::process::id(),
        SERVICE
    ));
    let _ = std::fs::remove_file(&path);
    db::migration::init(path.to_str().unwrap()).await.unwrap()
}

fn service_config(upstream: std::net::SocketAddr, gate_port: u16) -> EphemeralServiceConfig {
    EphemeralServiceConfig {
        name: SERVICE.into(),
        namespace: NAMESPACE.into(),
        containers: vec!["app-1".into()],
        target_url: format!("http://{upstream}"),
        gate_port,
        idle_after_seconds: 60,
        wake_timeout_ms: 5000,
        health_path: Some("/events".into()),
    }
}

fn assert_no_gate_error(text: &str, point: &str) {
    assert!(
        !text.contains("proxy body error"),
        "{point}: o gate não pode devolver `proxy body error`"
    );
    assert!(
        !text.contains("Starting "),
        "{point}: o gate não pode devolver a página de wake (`Starting`)"
    );
}

#[tokio::test]
async fn gate_streams_infinite_sse_without_502() {
    let db_pool = pool().await;

    // Upstream SSE: porta real, loop de eventos enquanto o teste não pedir para parar.
    let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind upstream");
    let upstream_addr = upstream_listener.local_addr().expect("upstream addr");
    let upstream_state = Arc::new(UpstreamState {
        requests: AtomicUsize::new(0),
        stop: Arc::new(AtomicBool::new(false)),
    });
    let upstream_app = Router::new()
        .fallback(sse_upstream)
        .with_state(Arc::clone(&upstream_state));
    let upstream_task = tokio::spawn(async move {
        let _ = axum::serve(upstream_listener, upstream_app).await;
    });

    // Porta livre para o gate (o `spawn_gates` já faz o bind definitivo).
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind probe");
    let gate_port = probe.local_addr().expect("probe addr").port();
    drop(probe);

    let cfg = service_config(upstream_addr, gate_port);
    db::ephemeral::upsert_service(
        &db_pool,
        SERVICE,
        NAMESPACE,
        &serde_json::to_string(&cfg).unwrap(),
        "running",
    )
    .await
    .unwrap();
    let mgr = EphemeralManager::new(db_pool.clone(), None);
    mgr.load_from_db().await.unwrap();
    mgr.spawn_gates().await;

    // Espera o listener do gate subir.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if tokio::net::TcpStream::connect(("127.0.0.1", gate_port))
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("gate deveria escutar na porta configurada");

    // Sem timeout no client de teste: o limite de 2 s é aplicado só às leituras,
    // para provar o comportamento do gate e não um atalho do cliente.
    let client = reqwest::Client::builder().build().expect("client");
    let url = format!("http://127.0.0.1:{gate_port}/events");

    // ANTES (negativa): o upstream ainda não foi tocado.
    assert_eq!(
        upstream_state.requests.load(Ordering::SeqCst),
        0,
        "ANTES: nenhum request pode ter chegado ao upstream"
    );

    let mut pending = tokio::spawn(async move { client.get(url).send().await });

    // ANTES (positiva): o request chega ao gate e é repassado ao upstream.
    tokio::time::timeout(Duration::from_millis(1500), async {
        while upstream_state.requests.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ANTES: o GET ao gate deve ser repassado ao upstream em < 1,5 s");
    assert_eq!(
        upstream_state.requests.load(Ordering::SeqCst),
        1,
        "ANTES: exatamente um request deve chegar ao upstream"
    );

    // DURANTE (positiva): headers 200 SSE devem sair ANTES do corpo terminar.
    // Com `resp.bytes().await` o gate só responde após 30 s (timeout) → falha rápida aqui.
    let resp = tokio::time::timeout(Duration::from_secs(2), &mut pending)
        .await
        .expect("DURANTE: headers 200 SSE devem chegar em < 2 s com o stream ainda aberto")
        .expect("join do GET")
        .expect("GET ao gate falhou");
    assert_eq!(
        resp.status().as_u16(),
        200,
        "DURANTE: o gate não pode devolver 502/503 para um stream infinito"
    );
    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(
        content_type.starts_with("text/event-stream"),
        "DURANTE: content-type deve ser text/event-stream, veio {content_type:?}"
    );

    let mut body = resp.bytes_stream();
    let first = tokio::time::timeout(Duration::from_secs(2), body.next())
        .await
        .expect("DURANTE: o primeiro chunk de eventos deve chegar em < 2 s")
        .expect("DURANTE: stream fechou antes do primeiro chunk")
        .expect("DURANTE: erro ao ler o primeiro chunk");
    let first_text = String::from_utf8_lossy(&first).to_string();
    assert!(
        first_text.contains("event:"),
        "DURANTE: o primeiro chunk deve conter `event:`, veio {first_text:?}"
    );
    assert_no_gate_error(&first_text, "DURANTE");

    // DURANTE: mais chunks chegam incrementalmente (não é corpo agregado).
    let mut received = first_text;
    for _ in 0..2 {
        let chunk = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .expect("DURANTE: chunks seguintes devem chegar em < 1 s")
            .expect("DURANTE: stream fechou antes do segundo/terceiro chunk")
            .expect("DURANTE: erro ao ler chunk");
        received.push_str(&String::from_utf8_lossy(&chunk));
    }
    assert!(
        received.matches("event:").count() >= 3,
        "DURANTE: pelo menos 3 eventos incrementais devem ter chegado"
    );
    assert_no_gate_error(&received, "DURANTE");

    // DEPOIS (positiva): após uma pausa o stream AINDA está aberto e continua enviando.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let later = tokio::time::timeout(Duration::from_secs(1), body.next())
        .await
        .expect("DEPOIS: o stream deve permanecer aberto e enviar mais um chunk")
        .expect("DEPOIS: stream fechou sozinho antes do upstream terminar")
        .expect("DEPOIS: erro ao ler chunk");
    received.push_str(&String::from_utf8_lossy(&later));
    assert!(
        later_was_event(&later),
        "DEPOIS: novo chunk deve ser `event:`"
    );
    assert_no_gate_error(&received, "DEPOIS");

    // DEPOIS (negativa): fechar o upstream encerra o stream SEM 502 e SEM erro do gate.
    upstream_state.stop.store(true, Ordering::SeqCst);
    let drain = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(chunk) = body.next().await {
            let chunk = chunk.expect("DEPOIS: erro ao drenar o stream");
            received.push_str(&String::from_utf8_lossy(&chunk));
        }
    })
    .await;
    assert!(
        drain.is_ok(),
        "DEPOIS: o stream deve terminar quando o upstream fecha"
    );
    assert_no_gate_error(&received, "DEPOIS");
    assert!(
        !received.contains("502"),
        "DEPOIS: nenhum 502 pode aparecer no corpo repassado"
    );
    assert_eq!(
        upstream_state.requests.load(Ordering::SeqCst),
        1,
        "DEPOIS: o gate não pode duplicar o request ao upstream"
    );

    upstream_task.abort();
}

fn later_was_event(chunk: &[u8]) -> bool {
    String::from_utf8_lossy(chunk).contains("event:")
}
