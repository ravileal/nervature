use sqlx::SqlitePool;

use webhook_bus::cache::CacheAssinantes;
use webhook_bus::db;
use webhook_bus::dispatcher::backoff_ms;
use webhook_bus::modelos::NovoAssinanteRequest;
use webhook_bus::servico;

const HORA: u64 = 3_600_000;

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let caminho = dir.path().join("teste.db");
    let pool = db::init(caminho.to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

fn novo_assinante(nome: &str, url: &str) -> NovoAssinanteRequest {
    NovoAssinanteRequest {
        nome: nome.to_string(),
        url: url.to_string(),
        segredo: None,
        max_tentativas: None,
        backoff_ms: None,
    }
}

async fn semear_topico_com_evento(pool: &SqlitePool, topico: &str) -> i64 {
    let topico = db::criar_topico(pool, topico, None)
        .await
        .expect("criando topico");
    db::criar_assinante(
        pool,
        topico.id,
        &novo_assinante("consumidor", "http://127.0.0.1:9001/"),
    )
    .await
    .expect("criando assinante");
    let evento = db::inserir_evento(pool, topico.id, "{}", None, None)
        .await
        .expect("inserindo evento");
    db::criar_entregas_para_evento(pool, evento.id, topico.id)
        .await
        .expect("criando entregas");
    evento.id
}

#[tokio::test]
async fn ingest_cria_uma_entrega_por_assinante_ativo() {
    let (pool, _dir) = pool_temporario().await;
    db::criar_topico(&pool, "onAddMedia", None)
        .await
        .expect("criando topico");
    db::criar_assinante(&pool, 1, &novo_assinante("ok", "http://127.0.0.1:9001/"))
        .await
        .expect("assinante 1");
    db::criar_assinante(&pool, 1, &novo_assinante("tambem-ok", "http://127.0.0.1:9002/"))
        .await
        .expect("assinante 2");
    db::criar_assinante(&pool, 1, &novo_assinante("inativo", "http://127.0.0.1:9003/"))
        .await
        .expect("assinante 3");
    sqlx::query("UPDATE assinantes SET ativo = 0 WHERE nome = 'inativo'")
        .execute(&pool)
        .await
        .expect("desativando assinante");

    let cache = CacheAssinantes::novo();
    let aceito = servico::ingerir_evento(
        &pool,
        &cache,
        None,
        "onAddMedia",
        br#"{"titulo":"oi"}"#,
        None,
        None,
        "",
    )
    .await
    .expect("ingerindo evento");

    assert_eq!(aceito.entregas_criadas, 2);
    assert!(!aceito.duplicado);

    let total = db::contar(&pool, "SELECT COUNT(*) FROM entregas")
        .await
        .expect("contando entregas");
    assert_eq!(total, 2);
}

#[tokio::test]
async fn pegar_lote_pega_o_vencido_e_deixa_em_entrega() {
    let (pool, _dir) = pool_temporario().await;
    semear_topico_com_evento(&pool, "t").await;

    let lote = db::pegar_lote_entregas(&pool).await.expect("pegando lote");
    assert_eq!(lote.len(), 1);
    assert_eq!(lote[0].status, "em_entrega");

    let repetido = db::pegar_lote_entregas(&pool)
        .await
        .expect("segunda chamada");
    assert!(repetido.is_empty(), "entrega em voo nao pode ser pega de novo");
}

#[tokio::test]
async fn recuperar_em_entrega_devolve_para_pendente() {
    let (pool, _dir) = pool_temporario().await;
    semear_topico_com_evento(&pool, "t").await;

    db::pegar_lote_entregas(&pool).await.expect("pegando lote");
    let recuperadas = db::recuperar_em_entrega(&pool)
        .await
        .expect("recuperando entregas");
    assert_eq!(recuperadas, 1);

    let entregas = db::listar_entregas(&pool, None, None, 10)
        .await
        .expect("listando entregas");
    assert_eq!(entregas.len(), 1);
    assert_eq!(entregas[0].status, "pendente");
}

#[test]
fn backoff_cresce_e_respeita_o_teto() {
    assert_eq!(backoff_ms(1_000, 1), 1_000);
    assert_eq!(backoff_ms(1_000, 2), 2_000);
    assert_eq!(backoff_ms(1_000, 3), 4_000);
    assert!(backoff_ms(1_000, 20) <= HORA);
    assert_eq!(backoff_ms(30_000, 8), HORA);
    assert_eq!(backoff_ms(30_000, 50), HORA);
}
