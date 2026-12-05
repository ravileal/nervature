//! DB layer of scheduled activities: what the API and the scheduler are allowed to assume.
//!
//! Each test opens a fresh SQLite file in a tempdir through `db::init`, so the schema under test
//! is the real one (SCHEMA + migrations), not a hand-written DDL.

use chrono::{Duration, Utc};
use serde_json::json;
use sqlx::SqlitePool;

use event_hub::db;
use event_hub::models::{ActivityFilter, ActivityPause, ActivitySchedule, NewActivityRequest};

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let path = dir.path().join("activities.db");
    let pool = db::init(path.to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

fn interval(minutes: i64) -> ActivitySchedule {
    ActivitySchedule {
        kind: "interval".to_string(),
        interval_minutes: Some(minutes),
        ..Default::default()
    }
}

fn interval_secs(seconds: i64) -> ActivitySchedule {
    ActivitySchedule {
        kind: "interval".to_string(),
        interval_seconds: Some(seconds),
        ..Default::default()
    }
}

fn base_request(name: &str, schedule: ActivitySchedule) -> NewActivityRequest {
    NewActivityRequest {
        name: Some(name.to_string()),
        topic: Some("anime.scan".to_string()),
        schedule: Some(schedule),
        ..Default::default()
    }
}

#[tokio::test]
async fn interval_seconds_roundtrips_through_the_database() {
    let (pool, _dir) = pool_temporario().await;
    let request = base_request("Anime download progress tick", interval_secs(15));
    let criada = db::create_activity(&pool, &request)
        .await
        .unwrap_or_else(|error| panic!("create with interval_seconds: {error:#}"));

    assert_eq!(criada.schedule.interval_seconds, Some(15));
    assert_eq!(criada.schedule.interval_minutes, None);

    // An update switching back to the coarse form must clear the fine one, not leave both set.
    let patch = NewActivityRequest {
        schedule: Some(interval(1)),
        ..Default::default()
    };
    let atualizada = db::update_activity(&pool, criada.id, &patch)
        .await
        .expect("update to interval_minutes");
    assert_eq!(atualizada.schedule.interval_minutes, Some(1));
    assert_eq!(atualizada.schedule.interval_seconds, None);
}

#[tokio::test]
async fn create_derives_slug_and_dedupes() {
    let (pool, _dir) = pool_temporario().await;

    let first = db::create_activity(&pool, &base_request("Anime episode scan", interval(30)))
        .await
        .expect("primeira activity");
    assert_eq!(first.slug, "anime-episode-scan");
    assert_eq!(first.action, "publish_event");
    assert_eq!(first.status, "active");
    assert_eq!(first.runs_count, 0);
    assert_eq!(first.next_run_at, None);
    assert_eq!(
        first.payload,
        json!({}),
        "payload default do contrato e' objeto vazio"
    );
    assert!(first.tags.is_empty() && first.pauses.is_empty());

    let second = db::create_activity(&pool, &base_request("Anime episode scan", interval(30)))
        .await
        .expect("segunda activity");
    assert_eq!(
        second.slug, "anime-episode-scan-2",
        "colisao ganha sufixo -2"
    );

    // slug explicito e ja usado: erro marcado, nao sufixo silencioso
    let mut explicit = base_request("Another name", interval(5));
    explicit.slug = Some("anime-episode-scan".to_string());
    let erro = db::create_activity(&pool, &explicit)
        .await
        .expect_err("slug explicito repetido deve falhar");
    assert!(db::is_slug_taken(&erro), "esperava SlugTaken, veio {erro}");

    let terceira = db::create_activity(&pool, &explicit).await;
    // mesmo request sem slug novo: `explicit` continua com o slug tomado
    assert!(terceira.is_err());

    let mut livre = base_request("Another name", interval(5));
    livre.slug = Some("scan-livre".to_string());
    let explicit_ok = db::create_activity(&pool, &livre)
        .await
        .expect("slug explicito livre");
    assert_eq!(explicit_ok.slug, "scan-livre");
}

#[test]
fn slugify_and_tags_are_normalized_here() {
    assert_eq!(db::slugify("Anime episode scan"), "anime-episode-scan");
    assert_eq!(
        db::slugify("  Multi   space --  name  "),
        "multi-space-name"
    );
    assert_eq!(db::slugify("acao+/../hack"), "acao-hack");
    assert_eq!(db::slugify("???"), "activity", "sem caractere utilizavel");
    let longo = db::slugify(&"a".repeat(200));
    assert_eq!(longo.len(), db::SLUG_MAX);

    assert_eq!(
        db::normalize_tags([" Anime ", "anime", "SCAN", "", "  "]),
        vec!["anime".to_string(), "scan".to_string()]
    );
}

#[tokio::test]
async fn unique_slug_truncates_and_keeps_suffix() {
    let (pool, _dir) = pool_temporario().await;

    let mut request = base_request("dup", interval(10));
    request.slug = Some("a".repeat(db::SLUG_MAX));
    db::create_activity(&pool, &request).await.expect("base");

    let next = db::unique_slug(&pool, &"a".repeat(db::SLUG_MAX))
        .await
        .expect("slug unico");
    assert!(next.ends_with("-2"));
    assert_eq!(next.len(), db::SLUG_MAX, "o sufixo cabe no limite de 64");
}

#[tokio::test]
async fn get_by_slug_and_by_id_returns_children() {
    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "anime.scan", None)
        .await
        .expect("criando topic");

    let mut request = base_request("Anime episode scan", interval(30));
    request.description = Some(Some("publica a busca de episodios novos".to_string()));
    request.payload = Some(Some(json!({"scope": "all"})));
    request.headers = Some(Some(json!({"x-source": "scheduler"})));
    request.tags = Some(vec![
        " Anime ".to_string(),
        "scan".to_string(),
        "anime".to_string(),
    ]);
    request.pauses = Some(vec![ActivityPause {
        starts_at: "2026-10-26T02:00:00.000000Z".to_string(),
        ends_at: "2026-10-26T06:00:00.000000Z".to_string(),
        reason: Some("maintenance".to_string()),
    }]);
    request.max_runs = Some(Some(100));

    let criada = db::create_activity(&pool, &request).await.expect("create");
    assert_eq!(criada.tags, vec!["anime".to_string(), "scan".to_string()]);
    assert_eq!(criada.payload, json!({"scope": "all"}));
    assert_eq!(criada.headers, Some(json!({"x-source": "scheduler"})));
    assert_eq!(criada.schedule.kind, "interval");
    assert_eq!(criada.schedule.interval_minutes, Some(30));
    assert_eq!(criada.max_runs, Some(100));
    assert_eq!(criada.pauses.len(), 1);
    assert_eq!(
        criada.pauses[0].reason.as_deref(),
        Some("maintenance"),
        "reason da pausa sobrevive ao round-trip"
    );

    let por_slug = db::get_activity(&pool, "anime-episode-scan")
        .await
        .expect("get por slug")
        .expect("activity por slug");
    let por_id = db::get_activity(&pool, &criada.id.to_string())
        .await
        .expect("get por id")
        .expect("activity por id");
    assert_eq!(por_slug.id, criada.id);
    assert_eq!(por_id.id, criada.id);
    assert_eq!(
        por_id.description.as_deref(),
        Some("publica a busca de episodios novos")
    );

    assert!(db::get_activity(&pool, "nao-existe")
        .await
        .expect("get inexistente")
        .is_none());
    assert!(
        db::topic_exists(&pool, "anime.scan")
            .await
            .expect("topic existe"),
        "topic semeado deve ser encontrado"
    );
    assert!(!db::topic_exists(&pool, "outro")
        .await
        .expect("topic ausente"));
}

#[tokio::test]
async fn update_is_partial_and_replaces_tags_and_pauses() {
    let (pool, _dir) = pool_temporario().await;

    let mut request = base_request("Anime episode scan", interval(30));
    request.description = Some(Some("antes".to_string()));
    request.tags = Some(vec!["anime".to_string(), "scan".to_string()]);
    request.pauses = Some(vec![ActivityPause {
        starts_at: "2026-10-26T02:00:00.000000Z".to_string(),
        ends_at: "2026-10-26T06:00:00.000000Z".to_string(),
        reason: Some("manutencao".to_string()),
    }]);
    let criada = db::create_activity(&pool, &request).await.expect("create");

    // so' a descricao e a agenda mudam; tags/pausas/name ficam
    let patch = NewActivityRequest {
        description: Some(Some("depois".to_string())),
        schedule: Some(ActivitySchedule {
            kind: "daily".to_string(),
            at_time: Some("03:00".to_string()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let atualizada = db::update_activity(&pool, criada.id, &patch)
        .await
        .expect("update parcial");
    assert_eq!(atualizada.description.as_deref(), Some("depois"));
    assert_eq!(atualizada.name, "Anime episode scan");
    assert_eq!(atualizada.slug, "anime-episode-scan");
    assert_eq!(atualizada.schedule.kind, "daily");
    assert_eq!(atualizada.schedule.at_time.as_deref(), Some("03:00"));
    assert_eq!(
        atualizada.schedule.interval_minutes, None,
        "o campo do tipo antigo nao pode sobrar"
    );
    assert_eq!(
        atualizada.tags,
        vec!["anime".to_string(), "scan".to_string()],
        "None em tags nao mexe no conjunto"
    );
    assert_eq!(atualizada.pauses.len(), 1, "None em pauses nao mexe");

    // tags/pausas presentes substituem o conjunto inteiro
    let patch = NewActivityRequest {
        tags: Some(vec!["Novo".to_string(), "novo".to_string()]),
        pauses: Some(vec![]),
        payload: Some(Some(json!({"scope": "recent"}))),
        ..Default::default()
    };
    let substituida = db::update_activity(&pool, criada.id, &patch)
        .await
        .expect("update de tags/pausas");
    assert_eq!(substituida.tags, vec!["novo".to_string()]);
    assert!(substituida.pauses.is_empty(), "pausas foram substituidas");
    assert_eq!(substituida.payload, json!({"scope": "recent"}));

    // id inexistente -> marcador de 404
    let erro = db::update_activity(&pool, 9999, &patch)
        .await
        .expect_err("id inexistente");
    assert!(
        db::is_not_found(&erro),
        "esperava ActivityNotFound, veio {erro}"
    );
}

#[tokio::test]
async fn delete_cascades_tags_pauses_and_runs() {
    let (pool, _dir) = pool_temporario().await;

    let mut request = base_request("Anime episode scan", interval(30));
    request.tags = Some(vec!["anime".to_string(), "scan".to_string()]);
    request.pauses = Some(vec![ActivityPause {
        starts_at: "2026-10-26T02:00:00.000000Z".to_string(),
        ends_at: "2026-10-26T06:00:00.000000Z".to_string(),
        reason: None,
    }]);
    let criada = db::create_activity(&pool, &request).await.expect("create");

    let agora = db::now();
    db::insert_run(&pool, criada.id, &agora, &agora, "running")
        .await
        .expect("inserindo run");

    assert_eq!(
        db::count(&pool, "SELECT COUNT(*) FROM activity_tags")
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        db::count(&pool, "SELECT COUNT(*) FROM activity_pauses")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        db::count(&pool, "SELECT COUNT(*) FROM activity_runs")
            .await
            .unwrap(),
        1
    );

    assert!(db::delete_activity(&pool, criada.id).await.expect("delete"));
    assert!(
        !db::delete_activity(&pool, criada.id)
            .await
            .expect("delete repetido"),
        "a segunda remocao nao afeta linha nenhuma"
    );

    assert_eq!(
        db::count(&pool, "SELECT COUNT(*) FROM activities")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        db::count(&pool, "SELECT COUNT(*) FROM activity_tags")
            .await
            .unwrap(),
        0,
        "tags somem em cascata"
    );
    assert_eq!(
        db::count(&pool, "SELECT COUNT(*) FROM activity_pauses")
            .await
            .unwrap(),
        0,
        "pausas somem em cascata"
    );
    assert_eq!(
        db::count(&pool, "SELECT COUNT(*) FROM activity_runs")
            .await
            .unwrap(),
        0,
        "runs somem em cascata"
    );
    assert!(db::get_activity(&pool, &criada.id.to_string())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn list_filters_by_all_tags_and_by_q() {
    let (pool, _dir) = pool_temporario().await;

    let mut anime_scan = base_request("Anime episode scan", interval(30));
    anime_scan.description = Some(Some("busca episodios novos".to_string()));
    anime_scan.tags = Some(vec!["anime".to_string(), "scan".to_string()]);
    let anime_scan = db::create_activity(&pool, &anime_scan).await.expect("a");

    let mut anime_only = base_request("Anime library sync", interval(60));
    anime_only.tags = Some(vec!["anime".to_string()]);
    db::create_activity(&pool, &anime_only).await.expect("b");

    let mut movies = base_request("Movie scan", interval(120));
    movies.description = Some(Some("catalogo de filmes".to_string()));
    movies.tags = Some(vec!["scan".to_string()]);
    db::create_activity(&pool, &movies).await.expect("c");

    let todos = db::list_activities(&pool, &ActivityFilter::default())
        .await
        .expect("listagem completa");
    assert_eq!(todos.0.len(), 3);
    assert_eq!(todos.1, 3, "total conta com o mesmo filtro");

    // AND: precisa ter anime E scan
    let both = db::list_activities(
        &pool,
        &ActivityFilter {
            tags: vec!["anime".to_string(), "scan".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("filtro AND");
    assert_eq!(both.0.len(), 1, "so' a primeira tem as duas tags");
    assert_eq!(both.0[0].id, anime_scan.id);
    assert_eq!(both.1, 1);

    let apenas_anime = db::list_activities(
        &pool,
        &ActivityFilter {
            tags: vec!["anime".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("filtro de uma tag");
    assert_eq!(apenas_anime.0.len(), 2);

    // q olha name e description
    let por_nome = db::list_activities(
        &pool,
        &ActivityFilter {
            q: Some("library".to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("q no nome");
    assert_eq!(por_nome.0.len(), 1);
    assert_eq!(por_nome.0[0].name, "Anime library sync");

    let por_descricao = db::list_activities(
        &pool,
        &ActivityFilter {
            q: Some("filmes".to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("q na descricao");
    assert_eq!(por_descricao.0.len(), 1);
    assert_eq!(por_descricao.0[0].name, "Movie scan");

    // paginacao: total ignora limit/offset
    let pagina = db::list_activities(
        &pool,
        &ActivityFilter {
            limit: 2,
            offset: 1,
            ..Default::default()
        },
    )
    .await
    .expect("pagina");
    assert_eq!(pagina.0.len(), 2);
    assert_eq!(pagina.1, 3);

    // status
    db::set_status(&pool, anime_scan.id, "paused", None)
        .await
        .expect("pausando");
    let pausadas = db::list_activities(
        &pool,
        &ActivityFilter {
            status: Some("paused".to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("filtro de status");
    assert_eq!(pausadas.0.len(), 1);
    assert_eq!(pausadas.1, 1);
}

#[tokio::test]
async fn claim_due_wins_once_and_clears_the_slot() {
    let (pool, _dir) = pool_temporario().await;
    let criada = db::create_activity(&pool, &base_request("Anime episode scan", interval(30)))
        .await
        .expect("create");

    let vencido = db::formatar(Utc::now() - Duration::minutes(1));
    db::set_next_run(&pool, criada.id, Some(&vencido), "active")
        .await
        .expect("agendando");

    // due_activities so' enxerga o que esta' vencido e ativo
    let vencidas = db::due_activities(&pool, &db::now(), 20)
        .await
        .expect("due");
    assert_eq!(vencidas.len(), 1);
    assert_eq!(vencidas[0].id, criada.id);

    let agora = db::now();
    let primeira = db::claim_due(&pool, criada.id, &vencido, &agora)
        .await
        .expect("primeiro claim");
    assert!(primeira, "o primeiro claim leva o slot");

    let segunda = db::claim_due(&pool, criada.id, &vencido, &agora)
        .await
        .expect("segundo claim");
    assert!(!segunda, "o segundo claim perde a corrida");

    let depois = db::get_activity(&pool, &criada.id.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(depois.next_run_at, None, "o slot reivindicado sai da fila");
    assert!(
        db::due_activities(&pool, &db::now(), 20)
            .await
            .unwrap()
            .is_empty(),
        "sem next_run_at a atividade nao e' mais devida"
    );

    // claim com expectativa errada nao rouba o slot de outro tick
    db::set_next_run(&pool, criada.id, Some(&vencido), "active")
        .await
        .unwrap();
    assert!(!db::claim_due(&pool, criada.id, &agora, &agora)
        .await
        .expect("claim com expectativa errada"));

    // pausada nunca e' devida, mesmo vencida
    db::set_status(&pool, criada.id, "paused", Some(&vencido))
        .await
        .unwrap();
    assert!(db::due_activities(&pool, &db::now(), 20)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn insert_run_duplicado_devolve_erro() {
    let (pool, _dir) = pool_temporario().await;
    let criada = db::create_activity(&pool, &base_request("Anime episode scan", interval(30)))
        .await
        .expect("create");

    let slot = db::formatar(Utc::now() - Duration::minutes(30));
    let started = db::now();
    let primeiro = db::insert_run(&pool, criada.id, &slot, &started, "running")
        .await
        .expect("primeiro run");

    let erro = db::insert_run(&pool, criada.id, &slot, &started, "running")
        .await
        .expect_err("slot repetido deve falhar");
    assert!(
        format!("{erro:#}").contains("UNIQUE"),
        "esperava violacao de UNIQUE, veio {erro:#}"
    );

    // outro slot (mesma atividade) e' permitido
    let outro = db::formatar(Utc::now());
    db::insert_run(&pool, criada.id, &outro, &started, "running")
        .await
        .expect("slot seguinte");

    db::finish_run(&pool, primeiro, "published", Some(42), None, &db::now())
        .await
        .expect("finalizando run");

    let terminado = db::get_activity(&pool, &criada.id.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(terminado.runs_count, 0, "finish_run nao mexe no contador");

    db::bump_run(&pool, criada.id, &started)
        .await
        .expect("contando run");
    let contado = db::get_activity(&pool, &criada.id.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(contado.runs_count, 1);
    assert_eq!(contado.last_run_at.as_deref(), Some(started.as_str()));
}

#[tokio::test]
async fn list_runs_is_paginated_newest_first() {
    let (pool, _dir) = pool_temporario().await;
    let criada = db::create_activity(&pool, &base_request("Anime episode scan", interval(30)))
        .await
        .expect("create");

    let base = Utc::now() - Duration::hours(3);
    for k in 0..3i64 {
        let scheduled = db::formatar(base + Duration::minutes(30 * k));
        let started = db::formatar(base + Duration::minutes(30 * k + 1));
        let id = db::insert_run(&pool, criada.id, &scheduled, &started, "running")
            .await
            .expect("run");
        db::finish_run(&pool, id, "published", Some(k + 1), None, &db::now())
            .await
            .expect("finish");
    }

    let (primeira_pagina, total) = db::list_runs(&pool, criada.id, 2, 0)
        .await
        .expect("pagina 1");
    assert_eq!(total, 3);
    assert_eq!(primeira_pagina.len(), 2);
    assert!(
        primeira_pagina[0].started_at > primeira_pagina[1].started_at,
        "ordem e' started_at DESC"
    );
    assert_eq!(
        primeira_pagina[0].event_id,
        Some(3),
        "o mais recente vem primeiro"
    );
    assert_eq!(primeira_pagina[0].status, "published");

    let (segunda_pagina, total) = db::list_runs(&pool, criada.id, 2, 2)
        .await
        .expect("pagina 2");
    assert_eq!(total, 3);
    assert_eq!(segunda_pagina.len(), 1);
    assert_eq!(segunda_pagina[0].event_id, Some(1));

    assert!(db::list_runs(&pool, criada.id, 10, 10)
        .await
        .expect("pagina vazia")
        .0
        .is_empty());
}

#[tokio::test]
async fn json_shape_matches_the_contract() {
    let (pool, _dir) = pool_temporario().await;
    let mut request = base_request("Anime episode scan", interval(30));
    request.tags = Some(vec!["anime".to_string()]);
    let criada = db::create_activity(&pool, &request).await.expect("create");

    let value = serde_json::to_value(&criada).expect("serializando activity");
    let mut chaves: Vec<&str> = value
        .as_object()
        .expect("objeto JSON")
        .keys()
        .map(String::as_str)
        .collect();
    chaves.sort_unstable();
    assert_eq!(
        chaves,
        vec![
            "action",
            "created_at",
            "description",
            "ends_at",
            "headers",
            "id",
            "last_run_at",
            "max_runs",
            "name",
            "next_run_at",
            "pauses",
            "payload",
            "pipeline",
            "runs_count",
            "schedule",
            "slug",
            "starts_at",
            "status",
            "tags",
            "topic",
            "updated_at",
        ],
        "o JSON publico da atividade tem exatamente os campos do contrato"
    );
    assert_eq!(value["schedule"]["kind"], json!("interval"));
    assert_eq!(value["schedule"]["interval_minutes"], json!(30));
    assert_eq!(value["headers"], json!(null), "sem headers vira null");
    assert_eq!(value["pauses"], json!([]));

    // PATCH parcial: um objeto vazio nao muda nada e nao exige campo nenhum
    let vazio = NewActivityRequest::default();
    let igual = db::update_activity(&pool, criada.id, &vazio)
        .await
        .expect("patch vazio");
    assert_eq!(igual.slug, criada.slug);
    assert_eq!(igual.name, criada.name);
    assert_eq!(igual.tags, criada.tags);
}

#[tokio::test]
async fn error_run_keeps_detail_and_does_not_count() {
    let (pool, _dir) = pool_temporario().await;
    let criada = db::create_activity(&pool, &base_request("Anime episode scan", interval(30)))
        .await
        .expect("create");

    let agora = db::now();
    let run = db::insert_run(&pool, criada.id, &agora, &agora, "running")
        .await
        .expect("run");
    db::finish_run(
        &pool,
        run,
        "error",
        None,
        Some("topic_not_found"),
        &db::now(),
    )
    .await
    .expect("run em erro");

    let (runs, total) = db::list_runs(&pool, criada.id, 50, 0).await.expect("runs");
    assert_eq!(total, 1);
    assert_eq!(runs[0].status, "error");
    assert_eq!(runs[0].detail.as_deref(), Some("topic_not_found"));
    assert_eq!(runs[0].event_id, None);

    let depois = db::get_activity(&pool, &criada.id.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(depois.runs_count, 0, "erro nao incrementa runs_count");
    assert_eq!(depois.last_run_at, None);
}
