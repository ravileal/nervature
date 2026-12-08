//! Regressao do E13: as regras do proxy casam pelo NOME LOGICO do destino.
//!
//! O bug que este teste prende: `capture_body` e `extract_fields` sao declarados pela chave de
//! `destinations` (`"sonarr"`), mas o `proxy_server` passava a elas o destino JA' RESOLVIDO
//! (`"sonarr-real:8989"`). Quando o mapa traduz o nome (que e' a razao de existir do mapa), a
//! regra nunca casava — extracao vazia e captura desligada, sem erro no boot e sem aviso no log.
//! O sintoma so' aparecia no `/trace`: "nenhuma transacao do proxy carrega esta chave".
//!
//! Por isso o teste e' de INTEGRACAO e sobe o servidor de verdade: o defeito estava na ligacao
//! entre a config e o handler, nao em nenhuma das funcoes puras (que ja' tinham testes verdes).
use std::collections::BTreeMap;
use std::net::SocketAddr;

use axum::routing::post;
use axum::{Json, Router};
use serde_json::json;

use nervature::db;
use nervature::proxy::{Bypass, CampoExtrair, ProxyConfig, RegraCaptura, RegraExtracao};
use nervature::proxy_server::{self, ProxyState};

/// Banco temporario com o schema real. Nome unico por teste (threads no mesmo processo).
async fn banco() -> sqlx::SqlitePool {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    let n = N.fetch_add(1, Ordering::SeqCst);
    let caminho = format!("/tmp/proxy-nome-{}-{}.db", std::process::id(), n);
    for sufixo in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{caminho}{sufixo}"));
    }
    db::init(&caminho).await.expect("banco de teste")
}

async fn porta_livre() -> (tokio::net::TcpListener, u16) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let p = l.local_addr().expect("addr").port();
    (l, p)
}

#[tokio::test]
async fn regra_declarada_pelo_nome_casa_quando_o_mapa_traduz_o_nome() {
    // Backend falso: responde o corpo que carrega a chave de correlacao.
    let (back_listener, back_porta) = porta_livre().await;
    let backend = Router::new().route(
        "/api/v3/series",
        post(|| async { Json(json!({"id": 1, "title": "Yagate Kimi ni Naru", "tvdbId": 371310})) }),
    );
    tokio::spawn(async move {
        let _ = axum::serve(back_listener, backend).await;
    });

    // O mapa TRADUZ o nome: e' exatamente o caso que quebrava (nome != host final).
    let mut destinations = BTreeMap::new();
    destinations.insert("sonarr".to_string(), format!("127.0.0.1:{back_porta}"));
    let mut ports = BTreeMap::new();

    let (proxy_listener, proxy_porta) = porta_livre().await;
    ports.insert(proxy_porta.to_string(), "sonarr".to_string());

    let config = ProxyConfig {
        listen_port: proxy_porta,
        bypass: Bypass {
            self_names: vec!["hub".into()],
            ingress: vec![],
            egress: vec![],
            services: vec![],
        },
        destinations,
        ports,
        capture_body: vec![RegraCaptura {
            destination: "sonarr".into(),
            path_prefix: "/api/v3/series".into(),
            response: true,
            motivo: "regressao: nome logico".into(),
        }],
        extract_fields: vec![RegraExtracao {
            destination: "sonarr".into(),
            path_prefix: "/api/v3/series".into(),
            campos: vec![CampoExtrair {
                nome: "tvdb".into(),
                de: "tvdbId".into(),
            }],
            motivo: "regressao: nome logico".into(),
        }],
        // `..Default::default()` zera o teto (o default de serde nao passa por aqui): sem isto o
        // corpo capturado sai vazio, com a flag de truncado ligada.
        max_body_bytes: 4096,
        ..Default::default()
    };

    let pool = banco().await;
    let estado = ProxyState::novo(pool.clone(), config);
    tokio::spawn(async move {
        let _ = axum::serve(
            proxy_listener,
            proxy_server::router(estado).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    // Trafego de verdade pelo proxy.
    let resposta = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{proxy_porta}/api/v3/series"))
        .header("content-type", "application/json")
        .body(json!({"tvdbId": 371310}).to_string())
        .send()
        .await
        .expect("request no proxy");
    assert_eq!(resposta.status().as_u16(), 200, "o proxy tem que repassar");

    // A gravacao acontece depois de responder ao cliente (registrar_log e' awaited no caminho,
    // mas a resposta ja' foi montada) — espera curta e tolerante para nao virar teste instavel.
    let mut linha: Option<(Option<String>, Option<String>, Option<String>, Option<String>)> = None;
    for _ in 0..50 {
        linha = sqlx::query_as(
            "SELECT correlation_kind, correlation_key, extracted, response_body \
             FROM proxied_requests LIMIT 1",
        )
        .fetch_optional(&pool)
        .await
        .expect("consulta");
        if linha.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let (kind, chave, extraido, corpo) = linha.expect("a transacao tinha que estar registrada");
    assert_eq!(
        kind.as_deref(),
        Some("tvdb"),
        "extracao pela regra declarada como 'sonarr' nao rodou (bug do destino resolvido)"
    );
    assert_eq!(chave.as_deref(), Some("371310"), "chave de correlacao errada");
    assert!(
        extraido.as_deref().unwrap_or_default().contains("371310"),
        "o mapa de ids extraidos nao carrega o tvdb: {extraido:?}"
    );
    assert!(
        corpo.as_deref().unwrap_or_default().contains("tvdbId"),
        "capture_body declarado por nome tambem tem que valer: {corpo:?}"
    );
}
