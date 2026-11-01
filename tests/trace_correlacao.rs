//! E13 etapa 4 — testes da CORRELACAO.
//!
//! O que estes testes protegem nao e' so' "junta os dois lados": e' que o trace NAO finja
//! ligacao quando ela nao existe. Um trace que mistura por tempo daria um resultado plausivel
//! e falso — pior que dizer "nao correlacionado".
use event_hub::db;
use event_hub::trace;

/// Cria um banco temporario com as tabelas reais (mesmo schema do hub).
///
/// O nome tem que ser unico POR TESTE, nao so' por processo: os testes rodam em threads no mesmo
/// processo, e usar so' o `pid` fazia todos abrirem o MESMO arquivo — o primeiro que rodava
/// deixava o banco "malformed" para os outros (visto: 7 de 7 falhando com "database disk image
/// is malformed"). Um contador atomico resolve.
async fn banco() -> sqlx::SqlitePool {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    let n = N.fetch_add(1, Ordering::SeqCst);
    let caminho = format!("/tmp/trace-test-{}-{}.db", std::process::id(), n);
    for sufixo in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{caminho}{sufixo}"));
    }
    db::init(&caminho).await.expect("banco de teste")
}

async fn inserir_transacao(pool: &sqlx::SqlitePool, chave: Option<&str>, kind: Option<&str>) {
    // INSERT direto: o teste isola a CONSULTA do trace, nao o caminho do proxy (que ja' tem
    // seus proprios testes). Aqui o que importa e' a juncao.
    sqlx::query(
        "INSERT INTO proxied_requests \
         (source, destination, method, path, status_http, request_bytes, response_bytes, ms, error, created_at, \
          request_truncated, response_truncated, correlation_key, correlation_kind) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?)",
    )
    .bind("172.22.0.8")
    .bind("sonarr:8989")
    .bind("GET")
    .bind("/api/v3/series")
    .bind(200_i64)
    .bind(0_i64)
    .bind(6367_i64)
    .bind(12_i64)
    .bind(Option::<String>::None)
    .bind("2026-09-20T10:00:00Z")
    .bind(chave)
    .bind(kind)
    .execute(pool)
    .await
    .expect("insere transacao");
}

async fn inserir_evento(pool: &sqlx::SqlitePool, payload: &str) {
    // `events.topic_id` referencia `topics(id)` (foreign_keys(true) esta' ligado no init), entao
    // o topico tem que existir antes. Aprendido com o erro "FOREIGN KEY constraint failed".
    sqlx::query("INSERT OR IGNORE INTO topics (id, name, description, created_at) VALUES (1, 'media', 'eventos de midia', '2026-09-20T00:00:00Z')")
        .execute(pool)
        .await
        .expect("insere topico");
    sqlx::query(
        "INSERT INTO events (topic_id, payload, headers, idempotency_key, received_em) \
         VALUES (1, ?, NULL, 'k1', '2026-09-20T10:00:05Z')",
    )
    .bind(payload)
    .execute(pool)
    .await
    .expect("insere evento");
}

#[tokio::test]
async fn junta_proxy_e_hub_pela_chave() {
    let pool = banco().await;
    inserir_transacao(&pool, Some("371310"), Some("tvdb")).await;
    inserir_evento(
        &pool,
        r#"{"source":"sonarr","event":"Download","tvdb_id":371310,"series_id":1,"season":3}"#,
    )
    .await;

    let t = trace::trace(&pool, "tvdb", "371310").await.expect("trace");
    assert_eq!(t.do_proxy, 1, "uma transacao do proxy");
    assert_eq!(t.do_hub, 1, "um evento do hub");
    assert!(t.correlacionado, "as duas fontes tem a mesma chave: tem que correlacionar");
    assert_eq!(t.linha_do_tempo.len(), 2, "duas linhas na linha do tempo");
    // ordenado por tempo (a transacao veio antes)
    assert_eq!(t.linha_do_tempo[0].fonte, "proxy");
    assert_eq!(t.linha_do_tempo[1].fonte, "hub");
}

#[tokio::test]
async fn so_proxy_nao_finge_correlacao() {
    let pool = banco().await;
    inserir_transacao(&pool, Some("371310"), Some("tvdb")).await;

    let t = trace::trace(&pool, "tvdb", "371310").await.expect("trace");
    assert_eq!(t.do_proxy, 1);
    assert_eq!(t.do_hub, 0);
    assert!(!t.correlacionado, "sem evento do hub, NAO pode dizer que correlacionou");
    assert!(
        t.avisos.iter().any(|a| a.contains("so' o proxy")),
        "tem que AVISAR que so' um lado respondeu: {:?}",
        t.avisos
    );
}

#[tokio::test]
async fn so_hub_nao_finge_correlacao() {
    let pool = banco().await;
    inserir_evento(&pool, r#"{"source":"sonarr","event":"Grab","tvdb_id":371310}"#).await;

    let t = trace::trace(&pool, "tvdb", "371310").await.expect("trace");
    assert_eq!(t.do_proxy, 0);
    assert_eq!(t.do_hub, 1);
    assert!(!t.correlacionado);
    assert!(t.avisos.iter().any(|a| a.contains("so' o hub")));
}

#[tokio::test]
async fn chave_de_outro_tipo_nao_colide() {
    let pool = banco().await;
    // o MESMO valor "1" como kinds diferentes: a medicao do E12 mostrou que `id=1` do Seerr e
    // `id=1` do Sonarr sao coisas distintas, e a consulta tem que respeitar o tipo.
    //
    // Correcao do teste: o evento E' achado (a busca por LIKE e' ampla de proposito, porque o
    // hub guarda o payload cru com nomes de campo variados). O que NAO pode acontecer e' o trace
    // tratar o `series_id=1` como se fosse `tvdb=1`. Ou seja: o teste tem que olhar o NOME do id
    // reportado, nao a presenca do evento — a primeira versao verificava a coisa errada.
    inserir_transacao(&pool, Some("1"), Some("tvdb")).await;
    inserir_evento(&pool, r#"{"source":"sonarr","event":"Grab","series_id":1}"#).await;

    let t = trace::trace(&pool, "tvdb", "1").await.expect("trace");
    assert_eq!(t.do_proxy, 1, "acha a transacao ancorada em tvdb=1");

    let ids: Vec<(String, String)> = t
        .linha_do_tempo
        .iter()
        .flat_map(|e| e.ids.iter().cloned())
        .collect();

    // o id do evento tem que vir NOMEADO como series_id...
    assert!(
        ids.iter().any(|(n, v)| n == "series_id" && v == "1"),
        "o id do evento deve aparecer com o nome real (series_id): {ids:?}"
    );
    // ...e NUNCA como tvdb
    assert!(
        !ids.iter().any(|(n, v)| n == "tvdb" && v == "1"),
        "o series_id=1 do Sonarr NAO pode ser reportado como tvdb=1: {ids:?}"
    );
}

#[tokio::test]
async fn titulo_que_contem_o_numero_nao_vira_falso_positivo() {
    let pool = banco().await;
    // o payload cita 371310 dentro de um TITULO, nao de um campo de id
    inserir_evento(
        &pool,
        r#"{"source":"sonarr","event":"Download","title":"Episodio 371310 da serie"}"#,
    )
    .await;

    let t = trace::trace(&pool, "tvdb", "371310").await.expect("trace");
    // a busca por LIKE acha (o numero esta' no payload), mas os IDS extraidos nao o listam
    // como tvdb: o trace registra o evento, e o teste garante que o id nao aparece como tvdb
    let ids_do_evento: Vec<String> = t
        .linha_do_tempo
        .iter()
        .flat_map(|e| e.ids.iter())
        .map(|(_, v)| v.clone())
        .collect();
    assert!(
        !ids_do_evento.contains(&"371310".to_string()),
        "o numero dentro de um TITULO nao pode ser reportado como id — ids: {ids_do_evento:?}"
    );
}

#[tokio::test]
async fn nada_encontrado_devolve_vazio_e_avisa() {
    let pool = banco().await;
    let t = trace::trace(&pool, "tvdb", "999999999").await.expect("trace");
    assert_eq!(t.do_proxy, 0);
    assert_eq!(t.do_hub, 0);
    assert!(!t.correlacionado);
    assert!(t.linha_do_tempo.is_empty());
    assert!(!t.avisos.is_empty(), "tem que dizer que nao achou nada");
}

#[tokio::test]
async fn chaves_relacionadas_ligam_o_hash_ao_titulo() {
    let pool = banco().await;
    // a transacao do titulo carrega o hash no `extracted`
    sqlx::query(
        "INSERT INTO proxied_requests \
         (source, destination, method, path, status_http, request_bytes, response_bytes, ms, error, created_at, \
          request_truncated, response_truncated, correlation_key, correlation_kind, extracted) \
         VALUES (?,?,?,?,?,?,?,?,?,?,0,0,?,?,?)",
    )
    .bind("172.22.0.3")
    .bind("vpn:9091")
    .bind("POST")
    .bind("extraido:/transmission/rpc")
    .bind(200_i64)
    .bind(0_i64)
    .bind(0_i64)
    .bind(0_i64)
    .bind(Option::<String>::None)
    .bind("2026-09-20T10:00:00Z")
    .bind("371310")
    .bind("tvdb")
    .bind(r#"{"hashString":"FA27479E6A77DB25748BF7DA62108D9506F931E5","tvdb":"371310"}"#)
    .execute(&pool)
    .await
    .expect("insere");

    let t = trace::trace(&pool, "tvdb", "371310").await.expect("trace");
    assert!(
        t.chaves_relacionadas
            .iter()
            .any(|k| k.eq_ignore_ascii_case("FA27479E6A77DB25748BF7DA62108D9506F931E5")),
        "o hash do mesmo titulo tem que aparecer como chave relacionada: {:?}",
        t.chaves_relacionadas
    );
    assert!(
        t.relacionadas
            .iter()
            .any(|c| c.kind == "torrent" && c.valor.eq_ignore_ascii_case("FA27479E6A77DB25748BF7DA62108D9506F931E5")),
        "a chave relacionada vem com o TIPO junto (hashString -> torrent): {:?}",
        t.relacionadas
    );
    assert!(
        t.relacionadas.iter().all(|c| c.kind != "tvdb"),
        "a propria ancora nao entra na lista de relacionadas: {:?}",
        t.relacionadas
    );
}

/// Waterfall — o que este teste protege: a barra so' existe onde alguem MEDIU duracao.
///
/// A transacao do proxy grava `ms`; o evento do hub tem carimbo de tempo, nao duracao; a tentativa
/// de entrega grava `ms`. Se o trace inventasse duracao para o evento, o desenho ficaria bonito e
/// falso — e o waterfall passaria a mentir sobre onde o tempo foi gasto.
#[tokio::test]
async fn waterfall_mede_o_que_tem_duracao_e_marca_o_que_nao_tem() {
    let pool = banco().await;
    inserir_transacao(&pool, Some("371310"), Some("tvdb")).await; // o helper grava ms = 12
    inserir_evento(&pool, r#"{"source":"sonarr","event":"Download","tvdb_id":371310}"#).await;

    sqlx::query(
        "INSERT INTO subscribers \
             (id, topic_id, name, url, active, max_attempts, backoff_ms, created_at, kind, command, timeout_ms) \
         VALUES (1, 1, 'plex-refresh', NULL, 1, 3, 1000, '2026-09-20T00:00:00Z', 'command', 'plex-refresh.sh', 30000)",
    )
    .execute(&pool)
    .await
    .expect("subscriber");

    let delivery: i64 = sqlx::query_scalar(
        "INSERT INTO deliveries (event_id, subscriber_id, status, attempts, created_at, updated_at) \
         VALUES (1, 1, 'delivered', 1, '2026-09-20T10:00:06Z', '2026-09-20T10:00:09Z') RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .expect("delivery");

    sqlx::query(
        "INSERT INTO attempts (delivery_id, attempt_number, exit_code, ms, created_at) \
         VALUES (?, 1, 0, 340, '2026-09-20T10:00:09Z')",
    )
    .bind(delivery)
    .execute(&pool)
    .await
    .expect("attempt");

    let t = trace::trace(&pool, "tvdb", "371310").await.expect("trace");
    assert_eq!(t.do_proxy, 1);
    assert_eq!(t.do_hub, 1);
    assert_eq!(t.do_entregas, 1, "a entrega entra como linha propria");

    let proxy = t
        .linha_do_tempo
        .iter()
        .find(|e| e.fonte == "proxy")
        .expect("linha do proxy");
    assert_eq!(proxy.ms, Some(12), "a transacao medida carrega a duracao");

    let evento = t
        .linha_do_tempo
        .iter()
        .find(|e| e.fonte == "hub")
        .expect("linha do evento");
    assert_eq!(evento.ms, None, "evento tem carimbo, nao duracao: vira marcador");
    assert_eq!(evento.para, "media", "o topico entregue continua no evento");

    let entrega = t
        .linha_do_tempo
        .iter()
        .find(|e| e.fonte == "entrega")
        .expect("linha da entrega");
    assert_eq!(entrega.ms, Some(340), "a tentativa carrega a duracao medida");
    assert_eq!(
        entrega.quando, "2026-09-20T10:00:09Z",
        "a linha usa quando a entrega ROLOU, nao o updated_at da delivery"
    );
    assert_eq!(entrega.para, "media");
    assert!(
        entrega.detalhe.contains("340 ms") && entrega.detalhe.contains("delivered"),
        "detalhe honesto da entrega: {}",
        entrega.detalhe
    );

    let fontes: Vec<&str> = t.linha_do_tempo.iter().map(|e| e.fonte.as_str()).collect();
    assert_eq!(fontes, vec!["proxy", "hub", "entrega"], "ordenado por carimbo de tempo");
}

/// O trace tem que ATRAVESSAR a chave extra: o hash do torrent quase nunca e' a ancora da
/// transacao, e' um id reconhecido nela. Sem isto, buscar pelo hash devolvia vazio mesmo com a
/// transacao gravada — e o rastro nao cobria download -> comando -> import.
#[tokio::test]
async fn ancorar_pelo_hash_alcanca_a_transacao_ancorada_no_tvdb() {
    let pool = banco().await;
    let hash = "FA27479E6A77DB25748BF7DA62108D9506F931E5";
    sqlx::query(
        "INSERT INTO proxied_requests \
         (source, destination, method, path, status_http, request_bytes, response_bytes, ms, error, created_at, \
          request_truncated, response_truncated, correlation_key, correlation_kind, extracted) \
         VALUES (?,?,?,?,?,?,?,?,?,?,0,0,?,?,?)",
    )
    .bind("172.22.0.3")
    .bind("transmission:9091")
    .bind("POST")
    .bind("/transmission/rpc")
    .bind(200_i64)
    .bind(120_i64)
    .bind(0_i64)
    .bind(2_310_i64)
    .bind(Option::<String>::None)
    .bind("2026-09-20T10:00:00Z")
    .bind("371310")
    .bind("tvdb")
    .bind(format!(r#"{{"tvdb":"371310","hashString":"{hash}"}}"#))
    .execute(&pool)
    .await
    .expect("insere transacao");

    let t = trace::trace(&pool, "torrent", hash).await.expect("trace");
    assert_eq!(
        t.do_proxy, 1,
        "a transacao cita o hash em `extracted`: tem que entrar no rastro do hash"
    );
    assert_eq!(t.linha_do_tempo[0].ms, Some(2_310), "e mantem a duracao medida");
    assert!(
        t.relacionadas.iter().any(|c| c.kind == "tvdb" && c.valor == "371310"),
        "do hash da' para pular para o tvdb do mesmo titulo: {:?}",
        t.relacionadas
    );

    // Um valor que apenas COMECA igual nao pode casar: `3713` nao e' `371310`.
    let parcial = trace::trace(&pool, "tvdb", "3713").await.expect("trace");
    assert_eq!(parcial.do_proxy, 0, "casamento por id e' exato, nao prefixo");
}

/// E14 — o reprocessamento em lote.
///
/// Por que estes testes: o `permanent_failure` de configuracao (chave ausente) deixou 37
/// registros que nao tinham caminho operacional de reprocessamento. O retry por id existe, mas
/// e' um-a-um. Estes testes fixam o comportamento do lote — inclusive os FILTROS, que sao o que
/// evita reprocessar erros que nao fazem mais sentido.
use event_hub::db::deliveries as dbd;

async fn semear_falhas(pool: &sqlx::SqlitePool, quantas: usize, subscriber: &str) {
    sqlx::query("INSERT OR IGNORE INTO topics (id, name, description, created_at) VALUES (1, 'media.added', 'x', '2026-09-20T00:00:00Z')")
        .execute(pool).await.expect("topico");
    sqlx::query("INSERT OR IGNORE INTO subscribers (id, topic_id, name, url, active, max_attempts, backoff_ms, created_at, kind, command, timeout_ms) VALUES (1, 1, ?, NULL, 1, 3, 1000, '2026-09-20T00:00:00Z', 'command', 'x', 1000)")
        .bind(subscriber).execute(pool).await.expect("subscriber");
    sqlx::query("INSERT INTO events (topic_id, payload, headers, idempotency_key, received_em) VALUES (1, '{}', NULL, 'k', '2026-09-20T00:00:00Z')")
        .execute(pool).await.expect("evento");
    for _ in 0..quantas {
        sqlx::query("INSERT INTO deliveries (event_id, subscriber_id, status, attempts, created_at, updated_at) VALUES (1, 1, 'permanent_failure', 3, '2026-09-20T00:00:00Z', '2026-09-20T00:00:00Z')")
            .execute(pool).await.expect("delivery");
    }
}

#[tokio::test]
async fn conta_e_reprocessa_em_lote() {
    let pool = banco().await;
    semear_falhas(&pool, 5, "license-br").await;

    let n = dbd::contar_falhas(&pool, None, None).await.expect("conta");
    assert_eq!(n, 5);

    let mexidas = dbd::retry_falhas(&pool, None, None, 100).await.expect("retry");
    assert_eq!(mexidas, 5, "reprocessa as 5");

    let restam = dbd::contar_falhas(&pool, None, None).await.expect("conta");
    assert_eq!(restam, 0, "nao sobra falha permanente");
}

#[tokio::test]
async fn o_filtro_de_subscriber_limita_o_lote() {
    let pool = banco().await;
    semear_falhas(&pool, 3, "license-br").await;

    // filtro por um subscriber que NAO e' o das falhas: nao mexe em nada
    let n = dbd::contar_falhas(&pool, Some("outro-sub"), None).await.expect("conta");
    assert_eq!(n, 0, "o filtro isola por subscriber");

    let mexidas = dbd::retry_falhas(&pool, Some("outro-sub"), None, 100).await.expect("retry");
    assert_eq!(mexidas, 0, "nao pode reprocessar falha de outro subscriber");
}

#[tokio::test]
async fn o_limite_e_respeitado() {
    let pool = banco().await;
    semear_falhas(&pool, 5, "license-br").await;

    let mexidas = dbd::retry_falhas(&pool, None, None, 2).await.expect("retry");
    assert_eq!(mexidas, 2, "o limite corta o lote");

    let restam = dbd::contar_falhas(&pool, None, None).await.expect("conta");
    assert_eq!(restam, 3, "as outras continuam falhas, para o proximo lote");
}

#[tokio::test]
async fn so_mexe_em_falha_permanente() {
    let pool = banco().await;
    semear_falhas(&pool, 1, "license-br").await;
    // uma delivery ja' entregue nao pode voltar para a fila
    sqlx::query("INSERT INTO deliveries (event_id, subscriber_id, status, attempts, created_at, updated_at) VALUES (1, 1, 'delivered', 1, '2026-09-20T00:00:00Z', '2026-09-20T00:00:00Z')")
        .execute(&pool).await.expect("delivery entregue");

    let mexidas = dbd::retry_falhas(&pool, None, None, 100).await.expect("retry");
    assert_eq!(mexidas, 1, "so' a que falhou");
}

/// E15 — o trace não pode confundir falha HISTÓRICA com falha ATIVA.
///
/// Foi o erro que cometi: vi `permanent_failure` nas linhas do trace e registrei o E14 como
/// "três features paradas". As falhas eram de uma janela de 26 minutos de setup, já resolvidas.
/// O trace mostrava o status da DELIVERY, que não é o estado atual dela.
async fn semear_com_tentativas(
    pool: &sqlx::SqlitePool,
    status_final: &str,
    falhas_registradas: usize,
) {
    sqlx::query("INSERT OR IGNORE INTO topics (id, name, description, created_at) VALUES (1, 'media.added', 'x', '2026-09-20T00:00:00Z')")
        .execute(pool).await.expect("topico");
    sqlx::query("INSERT OR IGNORE INTO subscribers (id, topic_id, name, url, active, max_attempts, backoff_ms, created_at, kind, command, timeout_ms) VALUES (1, 1, 'license-br', NULL, 1, 3, 1000, '2026-09-20T00:00:00Z', 'command', 'x', 1000)")
        .execute(pool).await.expect("subscriber");
    sqlx::query("INSERT INTO events (topic_id, payload, headers, idempotency_key, received_em) VALUES (1, '{\"tvdb_id\":371310}', NULL, 'k', '2026-09-20T00:00:00Z')")
        .execute(pool).await.expect("evento");
    sqlx::query("INSERT INTO deliveries (event_id, subscriber_id, status, attempts, created_at, updated_at) VALUES (1, 1, ?, 1, '2026-09-20T00:00:00Z', '2026-09-20T00:00:00Z')")
        .bind(status_final).execute(pool).await.expect("delivery");
    // as tentativas: cada falha fica registrada com exit_code <> 0
    for i in 0..falhas_registradas {
        sqlx::query("INSERT INTO attempts (delivery_id, attempt_number, exit_code, output, ms, created_at) VALUES (1, ?, 1, 'erro', 100, '2026-09-20T00:00:00Z')")
            .bind((i + 1) as i64).execute(pool).await.expect("attempt");
    }
}

#[tokio::test]
async fn falha_resolvida_e_marcada_como_historico() {
    let pool = banco().await;
    // entregue AGORA, mas falhou 5x antes — o caso exato do e2e
    semear_com_tentativas(&pool, "delivered", 5).await;

    let t = trace::trace(&pool, "tvdb", "371310").await.expect("trace");
    let linha_hub = t.linha_do_tempo.iter().find(|e| e.fonte == "hub").expect("linha");

    assert!(
        linha_hub.para.contains("ok após 5 falhas"),
        "tem que dizer que entregou APÓS 5 falhas: {:?}",
        linha_hub.para
    );
    assert!(
        !linha_hub.para.contains("FALHA"),
        "NÃO pode marcar como falha ativa algo já entregue: {:?}",
        linha_hub.para
    );
    assert!(
        t.avisos.iter().any(|a| a.contains("historico, nao problema")),
        "tem que avisar que é histórico: {:?}",
        t.avisos
    );
    assert!(
        !t.avisos.iter().any(|a| a.contains("FALHA ATIVA")),
        "NÃO pode alertar falha ativa quando não há: {:?}",
        t.avisos
    );
}

#[tokio::test]
async fn falha_ativa_e_marcada_e_alertada() {
    let pool = banco().await;
    semear_com_tentativas(&pool, "permanent_failure", 3).await;

    let t = trace::trace(&pool, "tvdb", "371310").await.expect("trace");
    let linha_hub = t.linha_do_tempo.iter().find(|e| e.fonte == "hub").expect("linha");

    assert!(linha_hub.para.contains("FALHA"), "marca a falha: {:?}", linha_hub.para);
    assert!(
        t.avisos.iter().any(|a| a.contains("FALHA ATIVA")),
        "tem que ALERTAR falha ativa: {:?}",
        t.avisos
    );
}

#[tokio::test]
async fn entrega_limpa_nao_gera_aviso_de_falha() {
    let pool = banco().await;
    semear_com_tentativas(&pool, "delivered", 0).await;

    let t = trace::trace(&pool, "tvdb", "371310").await.expect("trace");
    let linha_hub = t.linha_do_tempo.iter().find(|e| e.fonte == "hub").expect("linha");
    assert_eq!(linha_hub.para, "media.added", "sem falha, só o tópico");
    assert!(
        !t.avisos.iter().any(|a| a.contains("FALHA") || a.contains("historico")),
        "entrega limpa não gera aviso: {:?}",
        t.avisos
    );
}

/// E19 — o trace da TRADUCAO.
///
/// O evento `subtitle.status` que o translator publica tem uma forma diferente dos eventos do
/// Sonarr: nao tem `series`, nem `episodes` — tem `file`, `status` e (a partir desta correcao)
/// `tvdb_id`. Sem o `tvdb_id` o evento chegava ao hub e **nao ancorava em titulo nenhum**: o
/// trace mostrava tudo do anime e nada da traducao, indistinguivel de "o translator nunca
/// recebeu o evento".
#[tokio::test]
async fn evento_de_traducao_ancora_no_tvdb() {
    let pool = banco().await;
    inserir_evento(
        &pool,
        r#"{"source":"translator","event":"translation","status":"ok","file":"/animes/X/E01.mkv","tvdb_id":371310,"seconds":18.2}"#,
    )
    .await;

    let t = trace::trace(&pool, "tvdb", "371310").await.unwrap();
    assert_eq!(t.do_hub, 1, "o evento de traducao deveria entrar no trace do titulo");
    // o rotulo (`o_que`) traz o tipo do evento; o campo `quem` guarda a origem
    assert!(
        t.linha_do_tempo[0].o_que.contains("translation"),
        "o rotulo deveria indicar traducao, veio: {}",
        t.linha_do_tempo[0].o_que
    );
    assert!(
        t.linha_do_tempo[0].quem.contains("translator"),
        "a origem deveria ser o translator, veio: {}",
        t.linha_do_tempo[0].quem
    );
}

/// O PULADO tambem precisa aparecer.
///
/// Este e' o caso que mais importa na pratica: a maioria dos releases ja' traz faixa PT, entao
/// quase toda entrega do translator termina em `skipped`. Antes, o caminho de PULADO fazia
/// `continue` sem publicar nada — o trace ficava vazio justamente no caso mais comum.
#[tokio::test]
async fn pulado_aparece_no_trace() {
    let pool = banco().await;
    inserir_evento(
        &pool,
        r#"{"source":"translator","event":"translation","status":"skipped","reason":"ja tem PT: por","file":"/animes/X/E02.mkv","tvdb_id":74796}"#,
    )
    .await;

    let t = trace::trace(&pool, "tvdb", "74796").await.unwrap();
    assert_eq!(t.do_hub, 1, "o PULADO deveria virar linha no trace");
    assert!(
        t.linha_do_tempo[0].o_que.contains("translation"),
        "o rotulo deveria indicar traducao, veio: {}",
        t.linha_do_tempo[0].o_que
    );
}

/// Evento de traducao SEM tvdb (o Sonarr indisponivel) nao pode ancorar — e o trace tem que
/// dizer isso, nao sumir.
#[tokio::test]
async fn traducao_sem_tvdb_nao_ancora() {
    let pool = banco().await;
    inserir_evento(
        &pool,
        r#"{"source":"translator","event":"translation","status":"ok","file":"/animes/Y/E01.mkv","tvdb_id":null}"#,
    )
    .await;

    let t = trace::trace(&pool, "tvdb", "371310").await.unwrap();
    assert_eq!(t.do_hub, 0, "sem tvdb_id nao ha como correlacionar");
    assert!(!t.correlacionado, "o trace nao deve fingir ligacao");
}
