//! Fase 2: the hub aplica the secao `topics` of the file in the boot.
//!
//! O reconcile and **aditivo**: creates the that falta and atualiza the that divergiu. A poda
//! (`prune=true`) so aposenta subscriber that not is in the file — never remove topic.
use sqlx::SqlitePool;
use nervature::db;
use nervature::provision;
use nervature::routes::EventsConfig;

const CONFIG: &str = r#"{
  "topics": {
    "media.imported": {"description": "Imported", "subscribers": [
      {"name": "ptbr-subs", "kind": "webhook", "url": "http://ptbr-subs:8080/events",
       "max_attempts": 4, "backoff_ms": 5000},
      {"name": "import-progressivo", "kind": "command", "command": "import-progressivo",
       "timeout_ms": 300000},
      {"name": "jellyfin-refresh", "kind": "command", "command": "jellyfin-refresh",
       "timeout_ms": 120000}]},
    "episode.grabbed": {"subscribers": [
      {"name": "prioriza-eps", "kind": "command", "command": "prioriza-eps", "timeout_ms": 120000}]},
    "media.added": {"subscribers": [
      {"name": "licenca-br", "kind": "command", "command": "licenca-br", "timeout_ms": 120000}]},
    "series.removed": {"subscribers": [
      {"name": "jellyfin-refresh", "kind": "command", "command": "jellyfin-refresh",
       "timeout_ms": 120000}]},
    "file.removed": {"subscribers": [
      {"name": "jellyfin-refresh", "kind": "command", "command": "jellyfin-refresh",
       "timeout_ms": 120000}]},
    "file.renamed": {"subscribers": []},
    "subtitle.status": {"subscribers": []},
    "not.classified": {"subscribers": []}
  },
  "producers": {
    "sonarr": {
      "selector": "/eventType",
      "routes": {
        "Download": ["media.imported"],
        "Grab": ["episode.grabbed"],
        "SeriesAdd": ["media.added"],
        "SeriesDelete": ["series.removed"],
        "EpisodeFileDelete": ["file.removed"],
        "Rename": ["file.renamed"]
      },
      "fields": {"event": "/eventType"}
    }
  },
  "default_topic": "not.classified"
}"#;

/// Banco new num file temporario (the `db::init` creates the schema).
async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!("hub-prov-{}-{}.db", name, std::process::id()));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn config() -> EventsConfig {
    let cfg: EventsConfig = serde_json::from_str(CONFIG).expect("config");
    cfg.validate().expect("config valida");
    cfg
}

fn sem_subscriber(cfg: &mut EventsConfig, topic: &str, subscriber: &str) {
    let t = cfg.topics.get_mut(topic).expect("topic");
    t.subscribers.retain(|a| a.name != subscriber);
}

#[tokio::test]
async fn banco_empty_receives_a_topologia_do_file() {
    let pool = pool_test("empty").await;
    let r = provision::aplicar(&pool, &config(), false, false)
        .await
        .expect("aplicar");
    assert_eq!(r.topics_criados, 8);
    assert_eq!(r.subscribers_criados, 7);
    assert_eq!(r.subscribers_atualizados, 0);

    let topics = db::topics::list_topics(&pool).await.expect("list");
    assert_eq!(topics.len(), 8);
    let media = topics
        .iter()
        .find(|t| t.name == "media.imported")
        .expect("media.imported");
    assert_eq!(media.subscribers.len(), 3);
    assert_eq!(
        media
            .subscribers
            .iter()
            .find(|a| a.name == "ptbr-subs")
            .map(|a| a.kind.as_str()),
        Some("webhook")
    );
}

#[tokio::test]
async fn second_pass_changes_nothing() {
    let pool = pool_test("idempotente").await;
    let cfg = config();
    provision::aplicar(&pool, &cfg, false, false).await.expect("1a");
    let r = provision::aplicar(&pool, &cfg, false, false).await.expect("2a");
    assert!(!r.mudou(), "a segunda passada mexeu: {r:?}");
    assert_eq!(r, provision::Summary::default());
}

#[tokio::test]
async fn divergencia_no_file_atualiza_o_subscriber() {
    let pool = pool_test("divergencia").await;
    provision::aplicar(&pool, &config(), false, false).await.expect("1a");

    let mut cfg = config();
    let subscriber = cfg
        .topics
        .get_mut("media.imported")
        .expect("topic")
        .subscribers
        .iter_mut()
        .find(|a| a.name == "import-progressivo")
        .expect("subscriber");
    subscriber.timeout_ms = Some(999000);

    let r = provision::aplicar(&pool, &cfg, false, false).await.expect("2a");
    assert_eq!(r.subscribers_atualizados, 1);
    assert_eq!(r.subscribers_criados, 0);

    let topics = db::topics::list_topics(&pool).await.expect("list");
    let no_banco = topics
        .iter()
        .find(|t| t.name == "media.imported")
        .expect("media.imported")
        .subscribers
        .iter()
        .find(|a| a.name == "import-progressivo")
        .expect("import-progressivo");
    assert_eq!(no_banco.timeout_ms, Some(999000));
}

#[tokio::test]
async fn dry_run_writes_nothing() {
    let pool = pool_test("dry_run").await;
    let r = provision::aplicar(&pool, &config(), true, false)
        .await
        .expect("dry_run");
    assert!(r.mudou(), "o dry-run deveria relatar o that faria");
    let topics = db::topics::list_topics(&pool).await.expect("list");
    assert_eq!(topics.len(), 0, "dry-run escreveu in banco");
}

#[tokio::test]
async fn validacao_recusa_topic_missing() {
    let mut cfg = config();
    cfg.topics.remove("file.renamed");
    let error = cfg.validate().expect_err("deveria recusar");
    assert!(error.contains("file.renamed"), "mensagem: {error}");
}

#[tokio::test]
async fn sem_prune_nada_e_retired() {
    let pool = pool_test("without-prune").await;
    provision::aplicar(&pool, &config(), false, false).await.expect("1a");

    let mut cfg = config();
    sem_subscriber(&mut cfg, "media.imported", "jellyfin-refresh");
    let r = provision::aplicar(&pool, &cfg, false, false).await.expect("2a");

    assert_eq!(r.subscribers_pruned, 0, "without a flag not pode aposentar");
    let topics = db::topics::list_topics(&pool).await.expect("list");
    let subscriber = topics
        .iter()
        .find(|t| t.name == "media.imported")
        .expect("media.imported")
        .subscribers
        .iter()
        .find(|a| a.name == "jellyfin-refresh")
        .expect("jellyfin-refresh");
    assert_eq!(subscriber.active, 1, "deveria continuar active");
}

#[tokio::test]
async fn prune_aposenta_so_o_que_left_do_file() {
    let pool = pool_test("prune").await;
    provision::aplicar(&pool, &config(), false, false).await.expect("1a");

    let mut cfg = config();
    sem_subscriber(&mut cfg, "media.imported", "jellyfin-refresh");
    let r = provision::aplicar(&pool, &cfg, false, true).await.expect("2a");

    assert_eq!(r.subscribers_pruned, 1);
    assert_eq!(r.subscribers_criados, 0);
    assert_eq!(r.subscribers_atualizados, 0);

    let topics = db::topics::list_topics(&pool).await.expect("list");
    let media = topics
        .iter()
        .find(|t| t.name == "media.imported")
        .expect("media.imported");
    let retired = media
        .subscribers
        .iter()
        .find(|a| a.name == "jellyfin-refresh")
        .expect("jellyfin-refresh");
    assert_eq!(retired.active, 0, "deveria be retired");
    // the vizinho that continua in the file not foi tocado
    let intacto = media
        .subscribers
        .iter()
        .find(|a| a.name == "ptbr-subs")
        .expect("ptbr-subs");
    assert_eq!(intacto.active, 1);
    // and the outros subscribers of the outros topics seguem ativos
    let series = topics.iter().find(|t| t.name == "series.removed").expect("series.removed");
    assert_eq!(series.subscribers[0].active, 1);
}

#[tokio::test]
async fn prune_dry_run_nao_aposenta() {
    let pool = pool_test("prune-dry_run").await;
    provision::aplicar(&pool, &config(), false, false).await.expect("1a");

    let mut cfg = config();
    sem_subscriber(&mut cfg, "media.imported", "jellyfin-refresh");
    let r = provision::aplicar(&pool, &cfg, true, true).await.expect("dry_run");

    assert_eq!(r.subscribers_pruned, 1, "o dry-run deve relatar a poda");
    let topics = db::topics::list_topics(&pool).await.expect("list");
    let subscriber = topics
        .iter()
        .find(|t| t.name == "media.imported")
        .expect("media.imported")
        .subscribers
        .iter()
        .find(|a| a.name == "jellyfin-refresh")
        .expect("jellyfin-refresh");
    assert_eq!(subscriber.active, 1, "dry-run not pode aposentar");
}


// ---------------------------------------------------------------------------------------------
// Outputs declarativos (§ `docs/OUTPUTS.md`)
// ---------------------------------------------------------------------------------------------

/// Devolve o subscriber `nome` do tópico `topic` na topologia lida do banco.
async fn subscriber_no_banco(
    pool: &SqlitePool,
    topic: &str,
    nome: &str,
) -> nervature::models::SubscriberSummary {
    db::topics::list_topics(pool)
        .await
        .expect("list")
        .into_iter()
        .find(|t| t.name == topic)
        .expect("topic")
        .subscribers
        .into_iter()
        .find(|a| a.name == nome)
        .expect("subscriber")
}

#[tokio::test]
async fn outputs_do_arquivo_sao_reconciliados_e_idempotentes() {
    let pool = pool_test("outputs").await;
    let mut cfg = config();
    cfg.topics
        .get_mut("media.imported")
        .expect("topic")
        .subscribers
        .iter_mut()
        .find(|a| a.name == "import-progressivo")
        .expect("subscriber")
        .outputs = Some(vec![
        nervature::outputs::OutputSink {
            kind: "event".to_string(),
            topic: "media.imported".to_string(),
        },
        nervature::outputs::OutputSink {
            kind: "stream".to_string(),
            topic: "import.progress".to_string(),
        },
    ]);

    provision::aplicar(&pool, &cfg, false, false).await.expect("1a");
    let salvo = subscriber_no_banco(&pool, "media.imported", "import-progressivo").await;
    assert_eq!(salvo.outputs.len(), 2);
    assert_eq!(salvo.outputs[0].kind, "event");

    let r = provision::aplicar(&pool, &cfg, false, false).await.expect("2a");
    assert!(!r.mudou(), "a segunda passada mexeu: {r:?}");
}

#[tokio::test]
async fn boot_recusa_event_para_topico_inexistente() {
    let pool = pool_test("outputs-topic").await;
    let mut cfg = config();
    cfg.topics
        .get_mut("media.imported")
        .expect("topic")
        .subscribers
        .iter_mut()
        .find(|a| a.name == "import-progressivo")
        .expect("subscriber")
        .outputs = Some(vec![nervature::outputs::OutputSink {
        kind: "event".to_string(),
        topic: "nao.existe".to_string(),
    }]);

    let erro = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect_err("o boot deveria recusar");
    assert!(erro.to_string().contains("nao.existe"), "{erro}");

    // A recusa vem antes de escrever AQUELE subscriber: ele não nasce sem o tópico de destino.
    let topicos = db::topics::list_topics(&pool).await.expect("list");
    let importados = topicos
        .iter()
        .find(|t| t.name == "media.imported")
        .expect("media.imported");
    assert!(
        !importados
            .subscribers
            .iter()
            .any(|a| a.name == "import-progressivo"),
        "subscriber com output inválido não pode ser criado"
    );
}

#[tokio::test]
async fn boot_recusa_kind_invalido_e_as_duas_formas_juntas() {
    let pool = pool_test("outputs-kind").await;
    let mut cfg = config();
    let alvo = cfg
        .topics
        .get_mut("media.imported")
        .expect("topic")
        .subscribers
        .iter_mut()
        .find(|a| a.name == "import-progressivo")
        .expect("subscriber");
    alvo.outputs = Some(vec![nervature::outputs::OutputSink {
        kind: "queue".to_string(),
        topic: "media.imported".to_string(),
    }]);
    let erro = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect_err("kind invalido deveria recusar");
    assert!(erro.to_string().contains("kind invalid"), "{erro}");

    let mut cfg = config();
    let alvo = cfg
        .topics
        .get_mut("media.imported")
        .expect("topic")
        .subscribers
        .iter_mut()
        .find(|a| a.name == "import-progressivo")
        .expect("subscriber");
    alvo.outputs = Some(vec![nervature::outputs::OutputSink {
        kind: "stream".to_string(),
        topic: "s".to_string(),
    }]);
    alvo.output_kind = Some("stream".to_string());
    alvo.output_topic = Some("s".to_string());
    let erro = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect_err("as duas formas deveriam recusar");
    assert!(erro.to_string().contains("cannot be declared together"), "{erro}");
}

/// Um arquivo com o par legado é normalizado para `outputs` e continua valendo boot após boot.
#[tokio::test]
async fn par_legado_do_arquivo_e_normalizado_para_outputs() {
    let pool = pool_test("outputs-legado").await;
    let mut cfg = config();
    let alvo = cfg
        .topics
        .get_mut("media.imported")
        .expect("topic")
        .subscribers
        .iter_mut()
        .find(|a| a.name == "import-progressivo")
        .expect("subscriber");
    alvo.output_kind = Some("stream".to_string());
    alvo.output_topic = Some("import.progress".to_string());

    provision::aplicar(&pool, &cfg, false, false).await.expect("1a");
    let salvo = subscriber_no_banco(&pool, "media.imported", "import-progressivo").await;
    assert_eq!(
        salvo.outputs,
        vec![nervature::outputs::OutputSink {
            kind: "stream".to_string(),
            topic: "import.progress".to_string(),
        }]
    );

    let r = provision::aplicar(&pool, &cfg, false, false).await.expect("2a");
    assert!(!r.mudou(), "normalizar uma vez não pode reescrever sempre: {r:?}");
}

// ---------------------------------------------------------------------------------------------
// Reativacao de subscriber declarado que voltou ao arquivo (§ reactivate-declared-subscribers)
// ---------------------------------------------------------------------------------------------

async fn contar_linhas(pool: &SqlitePool, nome: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM subscribers WHERE name = ?")
        .bind(nome)
        .fetch_one(pool)
        .await
        .expect("count")
}

async fn valor_texto(pool: &SqlitePool, coluna: &str, nome: &str) -> Option<String> {
    let sql = format!("SELECT {coluna} FROM subscribers WHERE name = ?");
    sqlx::query_scalar(&sql)
        .bind(nome)
        .fetch_one(pool)
        .await
        .expect("scalar")
}

async fn total_deliveries(pool: &SqlitePool, subscriber_id: i64) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM deliveries WHERE subscriber_id = ?")
        .bind(subscriber_id)
        .fetch_one(pool)
        .await
        .expect("deliveries count")
}

#[tokio::test]
async fn subscriber_declarado_volta_a_ser_ativo_apos_prune() {
    let pool = pool_test("reactivate").await;
    let cfg = config();
    provision::aplicar(&pool, &cfg, false, false).await.expect("1a");

    // Estado inicial: declarado e ativo; grava secret e historico de entrega para provar preservacao.
    let original = subscriber_no_banco(&pool, "media.imported", "ptbr-subs").await;
    assert_eq!(original.active, 1);
    let topic_id = db::topics::list_topics(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|t| t.name == "media.imported")
        .expect("media.imported")
        .id;
    sqlx::query("UPDATE subscribers SET secret = 'keep-me' WHERE id = ?")
        .bind(original.id)
        .execute(&pool)
        .await
        .expect("secret seed");
    let event_id: i64 = sqlx::query_scalar(
        "INSERT INTO events (topic_id, payload, received_em) VALUES (?, '{}', '2026-01-01T00:00:00Z') RETURNING id",
    )
    .bind(topic_id)
    .fetch_one(&pool)
    .await
    .expect("event seed");
    sqlx::query(
        "INSERT INTO deliveries (event_id, subscriber_id, status, attempts, created_at, updated_at) \
         VALUES (?, ?, 'delivered', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
    )
    .bind(event_id)
    .bind(original.id)
    .execute(&pool)
    .await
    .expect("delivery seed");

    // ANTES: subscriber fora do arquivo + prune=true -> aposentado, historia preservada.
    let mut sem_sub = config();
    sem_subscriber(&mut sem_sub, "media.imported", "ptbr-subs");
    let r = provision::aplicar(&pool, &sem_sub, false, true)
        .await
        .expect("prune");
    assert_eq!(r.subscribers_pruned, 1);
    assert_eq!(r.subscribers_atualizados, 0);
    assert_eq!(r.subscribers_criados, 0);
    let aposentado = subscriber_no_banco(&pool, "media.imported", "ptbr-subs").await;
    assert_eq!(aposentado.id, original.id);
    assert_eq!(aposentado.active, 0, "deveria estar aposentado");
    assert_eq!(contar_linhas(&pool, "ptbr-subs").await, 1);
    assert_eq!(
        valor_texto(&pool, "secret", "ptbr-subs").await.as_deref(),
        Some("keep-me")
    );
    assert_eq!(total_deliveries(&pool, original.id).await, 1);

    // DURANTE: dry_run relata a reativacao sem escrever; continua inativo.
    let r = provision::aplicar(&pool, &cfg, true, false)
        .await
        .expect("dry_run");
    assert_eq!(r.subscribers_atualizados, 1, "dry-run: {r:?}");
    assert_eq!(r.subscribers_criados, 0);
    let durante = subscriber_no_banco(&pool, "media.imported", "ptbr-subs").await;
    assert_eq!(durante.active, 0, "dry-run nao pode escrever");
    assert_eq!(durante.id, original.id);
    assert_eq!(contar_linhas(&pool, "ptbr-subs").await, 1);

    // DEPOIS: reativado na mesma linha, sem duplicar, preservando secret/historico.
    let r = provision::aplicar(&pool, &cfg, false, false).await.expect("real");
    assert_eq!(r.subscribers_atualizados, 1, "real: {r:?}");
    assert_eq!(r.subscribers_criados, 0, "nao pode criar linha nova");
    assert_eq!(r.subscribers_pruned, 0);
    let depois = subscriber_no_banco(&pool, "media.imported", "ptbr-subs").await;
    assert_eq!(depois.active, 1, "deveria voltar a ativo");
    assert_eq!(depois.id, original.id, "id preservado");
    assert_eq!(contar_linhas(&pool, "ptbr-subs").await, 1);
    assert_eq!(
        valor_texto(&pool, "secret", "ptbr-subs").await.as_deref(),
        Some("keep-me"),
        "secret preservado"
    );
    assert_eq!(total_deliveries(&pool, original.id).await, 1, "historico preservado");

    // Idempotencia: reaplicar o mesmo arquivo nao muda nada nem conta atualizacao.
    let r = provision::aplicar(&pool, &cfg, false, false).await.expect("2a");
    assert!(!r.mudou(), "segunda passada mexeu: {r:?}");
    assert_eq!(r.subscribers_atualizados, 0);
    let depois_idempotente =
        subscriber_no_banco(&pool, "media.imported", "ptbr-subs").await;
    assert_eq!(depois_idempotente.active, 1);
}

#[tokio::test]
async fn subscriber_inativo_com_campo_divergente_atualiza_e_reativa_numa_passada() {
    let pool = pool_test("reactivate-combined").await;
    provision::aplicar(&pool, &config(), false, false).await.expect("1a");

    let mut sem_sub = config();
    sem_subscriber(&mut sem_sub, "media.imported", "import-progressivo");
    provision::aplicar(&pool, &sem_sub, false, true).await.expect("prune");
    let antes = subscriber_no_banco(&pool, "media.imported", "import-progressivo").await;
    assert_eq!(antes.active, 0);
    assert_eq!(antes.timeout_ms, Some(300000));

    let mut divergente = config();
    divergente
        .topics
        .get_mut("media.imported")
        .expect("topic")
        .subscribers
        .iter_mut()
        .find(|a| a.name == "import-progressivo")
        .expect("subscriber")
        .timeout_ms = Some(999000);

    let r = provision::aplicar(&pool, &divergente, false, false)
        .await
        .expect("combinado");
    assert_eq!(r.subscribers_atualizados, 1, "uma atualizacao so: {r:?}");
    assert_eq!(r.subscribers_criados, 0);
    let depois = subscriber_no_banco(&pool, "media.imported", "import-progressivo").await;
    assert_eq!(depois.id, antes.id);
    assert_eq!(depois.active, 1, "deveria reativar na mesma passada");
    assert_eq!(depois.timeout_ms, Some(999000), "campo atualizado");
    assert_eq!(contar_linhas(&pool, "import-progressivo").await, 1);
}

#[tokio::test]
async fn subscriber_fora_do_config_continua_aposentado_com_prune() {
    let pool = pool_test("reactivate-prune-negative").await;
    provision::aplicar(&pool, &config(), false, false).await.expect("1a");

    let mut sem_sub = config();
    sem_subscriber(&mut sem_sub, "media.imported", "ptbr-subs");
    provision::aplicar(&pool, &sem_sub, false, true).await.expect("prune 1");

    // Reaplicar o arquivo sem o subscriber e com prune=true nao pode reativa-lo.
    provision::aplicar(&pool, &sem_sub, false, true).await.expect("prune 2");
    let depois = subscriber_no_banco(&pool, "media.imported", "ptbr-subs").await;
    assert_eq!(depois.active, 0, "prune continua aposentando quem esta fora do arquivo");
    assert_eq!(contar_linhas(&pool, "ptbr-subs").await, 1);
}
