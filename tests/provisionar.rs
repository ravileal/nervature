//! Fase 2: o hub aplica a secao `topicos` do arquivo no boot.
//!
//! O reconcile e **aditivo**: cria o que falta e atualiza o que divergiu, nunca remove.
use sqlx::SqlitePool;
use webhook_bus::db;
use webhook_bus::provisionar;
use webhook_bus::rotas::ConfigRotas;

const CONFIG: &str = r#"{
  "topicos": {
    "midia.importada": {"descricao": "Importada", "assinantes": [
      {"nome": "ptbr-subs", "tipo": "webhook", "url": "http://ptbr-subs:8080/eventos",
       "max_tentativas": 4, "backoff_ms": 5000},
      {"nome": "import-progressivo", "tipo": "comando", "comando": "import-progressivo",
       "timeout_ms": 300000},
      {"nome": "jellyfin-refresh", "tipo": "comando", "comando": "jellyfin-refresh",
       "timeout_ms": 120000}]},
    "episodio.prioridade": {"assinantes": [
      {"nome": "prioriza-eps", "tipo": "comando", "comando": "prioriza-eps", "timeout_ms": 120000}]},
    "midia.adicionada": {"assinantes": [
      {"nome": "licenca-br", "tipo": "comando", "comando": "licenca-br", "timeout_ms": 120000}]},
    "serie.removida": {"assinantes": [
      {"nome": "jellyfin-refresh", "tipo": "comando", "comando": "jellyfin-refresh",
       "timeout_ms": 120000}]},
    "arquivo.removido": {"assinantes": [
      {"nome": "jellyfin-refresh", "tipo": "comando", "comando": "jellyfin-refresh",
       "timeout_ms": 120000}]},
    "arquivo.renomeado": {"assinantes": []},
    "legenda.status": {"assinantes": []},
    "nao.classificado": {"assinantes": []}
  },
  "produtores": {
    "sonarr": {
      "seletor": "/eventType",
      "rotas": {
        "Download": ["midia.importada"],
        "Grab": ["episodio.prioridade"],
        "SeriesAdd": ["midia.adicionada"],
        "SeriesDelete": ["serie.removida"],
        "EpisodeFileDelete": ["arquivo.removido"],
        "Rename": ["arquivo.renomeado"]
      },
      "campos": {"evento": "/eventType"}
    }
  },
  "topico_padrao": "nao.classificado"
}"#;

/// Banco novo num arquivo temporario (o `db::init` cria o schema).
async fn pool_teste(nome: &str) -> SqlitePool {
    let caminho = std::env::temp_dir().join(format!(
        "bus-prov-{}-{}.db",
        nome,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&caminho);
    db::init(caminho.to_str().expect("caminho")).await.expect("db")
}

fn config() -> ConfigRotas {
    let cfg: ConfigRotas = serde_json::from_str(CONFIG).expect("config");
    cfg.validar().expect("config valida");
    cfg
}

#[tokio::test]
async fn banco_vazio_recebe_a_topologia_do_arquivo() {
    let pool = pool_teste("vazio").await;
    let r = provisionar::aplicar(&pool, &config(), false)
        .await
        .expect("aplicar");
    assert_eq!(r.topicos_criados, 8);
    assert_eq!(r.assinantes_criados, 7);
    assert_eq!(r.assinantes_atualizados, 0);

    let topicos = db::topicos::listar_topicos(&pool).await.expect("listar");
    assert_eq!(topicos.len(), 8);
    let midia = topicos
        .iter()
        .find(|t| t.nome == "midia.importada")
        .expect("midia.importada");
    assert_eq!(midia.assinantes.len(), 3);
    assert_eq!(
        midia.assinantes.iter().find(|a| a.nome == "ptbr-subs").map(|a| a.tipo.as_str()),
        Some("webhook")
    );
}

#[tokio::test]
async fn segunda_passada_nao_muda_nada() {
    let pool = pool_teste("idempotente").await;
    let cfg = config();
    provisionar::aplicar(&pool, &cfg, false).await.expect("1a");
    let r = provisionar::aplicar(&pool, &cfg, false).await.expect("2a");
    assert!(!r.mudou(), "a segunda passada mexeu: {r:?}");
    assert_eq!(r, provisionar::Resumo::default());
}

#[tokio::test]
async fn divergencia_no_arquivo_atualiza_o_assinante() {
    let pool = pool_teste("divergencia").await;
    provisionar::aplicar(&pool, &config(), false).await.expect("1a");

    let mut cfg = config();
    let assinante = cfg
        .topicos
        .get_mut("midia.importada")
        .expect("topico")
        .assinantes
        .iter_mut()
        .find(|a| a.nome == "import-progressivo")
        .expect("assinante");
    assinante.timeout_ms = Some(999000);

    let r = provisionar::aplicar(&pool, &cfg, false).await.expect("2a");
    assert_eq!(r.assinantes_atualizados, 1);
    assert_eq!(r.assinantes_criados, 0);

    let topicos = db::topicos::listar_topicos(&pool).await.expect("listar");
    let no_banco = topicos
        .iter()
        .find(|t| t.nome == "midia.importada")
        .expect("midia.importada")
        .assinantes
        .iter()
        .find(|a| a.nome == "import-progressivo")
        .expect("import-progressivo");
    assert_eq!(no_banco.timeout_ms, Some(999000));
}

#[tokio::test]
async fn conferir_nao_escreve_nada() {
    let pool = pool_teste("conferir").await;
    let r = provisionar::aplicar(&pool, &config(), true)
        .await
        .expect("conferir");
    assert!(r.mudou(), "o dry-run deveria relatar o que faria");
    let topicos = db::topicos::listar_topicos(&pool).await.expect("listar");
    assert_eq!(topicos.len(), 0, "dry-run escreveu no banco");
}

#[tokio::test]
async fn validacao_recusa_topico_ausente() {
    let mut cfg = config();
    cfg.topicos.remove("arquivo.renomeado");
    let erro = cfg.validar().expect_err("deveria recusar");
    assert!(erro.contains("arquivo.renomeado"), "mensagem: {erro}");
}
