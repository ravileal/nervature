//! M2a — reconcile of the `pipelines` section of the topology file.
//!
//! Like `topics` and `activities`, the file is declarative and the database keeps history:
//! `aplicar` upserts each pipeline by `slug`, re-enables the ones that come back, and disables
//! (never deletes) the ones that left the file so the runs survive. A second boot with the same
//! file must write nothing.
use nervature::db;
use nervature::provision;
use nervature::routes::EventsConfig;
use sqlx::SqlitePool;

const CONFIG: &str = r#"{
  "topics": {
    "pipeline.deployable": {"description": "capture published a deployable image"},
    "pipeline.progress": {"subscribers": []}
  },
  "pipelines": [
    {
      "slug": "anime-tracker",
      "name": "Anime tracker",
      "description": "capture the published image, then deploy the service",
      "stages": [
        {
          "name": "capture",
          "command": "pipeline-capture",
          "timeout_ms": 60000,
          "outputs": [{"kind": "event", "topic": "pipeline.deployable"}]
        },
        {
          "name": "deploy",
          "command": "deploy",
          "timeout_ms": 900000,
          "docker": true,
          "env": ["DEPLOY_PROJECT", "DEPLOY_SERVICE", "DEPLOY_DIR"],
          "max_attempts": 3,
          "backoff_ms": 1000,
          "outputs": [{"kind": "stream", "topic": "pipeline.progress"}]
        }
      ]
    },
    {
      "slug": "nightly",
      "name": "Nightly",
      "stages": [{"name": "run", "command": "nightly-run"}]
    }
  ]
}"#;

/// A brand new database in a temporary file (`db::init` creates the schema).
async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipelines-cfg-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn config() -> EventsConfig {
    let cfg: EventsConfig = serde_json::from_str(CONFIG).expect("config");
    cfg.validate().expect("config valida");
    cfg
}

fn sem_pipeline(cfg: &mut EventsConfig, slug: &str) {
    cfg.pipelines.retain(|p| p.slug != slug);
}

fn environments_cfg(foo: &str) -> EventsConfig {
    use std::collections::BTreeMap;
    let mut cfg = config();
    let anime = cfg
        .pipelines
        .iter_mut()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker in fixture");
    anime.environments = BTreeMap::from([(
        "release".to_string(),
        BTreeMap::from([("FOO".to_string(), foo.to_string())]),
    )]);
    cfg.validate().expect("config com environments valida");
    cfg
}

async fn pipeline_id(pool: &SqlitePool, slug: &str) -> i64 {
    db::pipelines::list_pipelines(pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.slug == slug)
        .expect("pipeline exists")
        .id
}

#[tokio::test]
async fn environments_iniciais_sao_persistidos_e_listados() {
    use std::collections::BTreeMap;

    let pool = pool_test("env-inicial").await;
    let cfg = environments_cfg("antes");

    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("1a passada");
    assert_eq!(r.pipelines_created, 2, "should create both: {r:?}");
    assert_eq!(r.pipelines_updated, 0, "nothing to update: {r:?}");

    let esperado = BTreeMap::from([(
        "release".to_string(),
        BTreeMap::from([("FOO".to_string(), "antes".to_string())]),
    )]);
    let anime = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker");
    assert_eq!(anime.environments, esperado, "model should carry envs");
    assert_eq!(
        db::pipelines::environments_for_pipeline(&pool, anime.id)
            .await
            .expect("environments"),
        esperado
    );
    let nightly = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.slug == "nightly")
        .expect("nightly");
    assert!(
        nightly.environments.is_empty(),
        "nightly declares no environments: {:?}",
        nightly.environments
    );
}

#[tokio::test]
async fn mudanca_so_de_environment_vira_update_e_reconcilia() {
    use std::collections::BTreeMap;

    let pool = pool_test("env-update").await;
    provision::aplicar(&pool, &environments_cfg("velho"), false, false)
        .await
        .expect("1a");

    let cfg = environments_cfg("novo");
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("2a");
    assert_eq!(r.pipelines_created, 0, "no create: {r:?}");
    assert_eq!(
        r.pipelines_updated, 1,
        "env-only change must update once: {r:?}"
    );
    assert!(r.mudou(), "pipelines_updated counts in mudou(): {r:?}");

    let id = pipeline_id(&pool, "anime-tracker").await;
    let novo = BTreeMap::from([(
        "release".to_string(),
        BTreeMap::from([("FOO".to_string(), "novo".to_string())]),
    )]);
    let velho = BTreeMap::from([(
        "release".to_string(),
        BTreeMap::from([("FOO".to_string(), "velho".to_string())]),
    )]);
    let anime = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.id == id)
        .expect("anime-tracker");
    assert_eq!(anime.environments, novo, "model has the new map");
    assert_ne!(anime.environments, velho, "old map must be gone");
    let no_banco = db::pipelines::environments_for_pipeline(&pool, id)
        .await
        .expect("environments");
    assert_eq!(no_banco, novo, "database has the new map");
    assert_ne!(no_banco, velho, "old value must not remain in the bank");

    // Third pass with the same config is a no-op.
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("3a");
    assert!(!r.mudou(), "third pass changed something: {r:?}");
    assert_eq!(r.pipelines_updated, 0, "idempotent: {r:?}");
}

#[tokio::test]
async fn dry_run_reporta_mudanca_de_environment_sem_gravar() {
    use std::collections::BTreeMap;

    let pool = pool_test("env-dry-run").await;
    provision::aplicar(&pool, &environments_cfg("antes"), false, false)
        .await
        .expect("1a");
    let id = pipeline_id(&pool, "anime-tracker").await;

    let cfg = environments_cfg("depois-dry");
    let r = provision::aplicar(&pool, &cfg, true, false)
        .await
        .expect("dry-run");
    assert_eq!(r.pipelines_updated, 1, "dry-run reports update: {r:?}");
    assert!(r.mudou(), "dry-run changed summary: {r:?}");

    let antes = BTreeMap::from([(
        "release".to_string(),
        BTreeMap::from([("FOO".to_string(), "antes".to_string())]),
    )]);
    let depois = BTreeMap::from([(
        "release".to_string(),
        BTreeMap::from([("FOO".to_string(), "depois-dry".to_string())]),
    )]);
    let no_banco = db::pipelines::environments_for_pipeline(&pool, id)
        .await
        .expect("environments");
    assert_eq!(no_banco, antes, "dry-run must keep the old value");
    assert_ne!(no_banco, depois, "dry-run must not apply the new value");
    let anime = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.id == id)
        .expect("anime-tracker");
    assert_eq!(anime.environments, antes, "model keeps the old value");
    assert_ne!(anime.environments, depois, "model must not carry new");
}

#[tokio::test]
async fn nova_chave_de_environment_tambem_conta_update() {
    use std::collections::BTreeMap;

    let pool = pool_test("env-nova-chave").await;
    let mut cfg = environments_cfg("1");
    provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("1a");

    let anime = cfg
        .pipelines
        .iter_mut()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker");
    anime.environments.insert(
        "staging".to_string(),
        BTreeMap::from([("FOO".to_string(), "2".to_string())]),
    );
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("2a");
    assert_eq!(r.pipelines_updated, 1, "new key counts update: {r:?}");
    assert_eq!(r.pipelines_created, 0);

    let id = pipeline_id(&pool, "anime-tracker").await;
    let no_banco = db::pipelines::environments_for_pipeline(&pool, id)
        .await
        .expect("environments");
    assert_eq!(
        no_banco,
        BTreeMap::from([
            (
                "release".to_string(),
                BTreeMap::from([("FOO".to_string(), "1".to_string())])
            ),
            (
                "staging".to_string(),
                BTreeMap::from([("FOO".to_string(), "2".to_string())])
            ),
        ])
    );
    assert!(
        !no_banco.contains_key("outro"),
        "unexpected environment key: {no_banco:?}"
    );
}

#[tokio::test]
async fn pipeline_desabilitado_redeclarado_com_env_novo_reabilita_com_mapa_novo() {
    use std::collections::BTreeMap;

    let pool = pool_test("env-reenable").await;
    provision::aplicar(&pool, &environments_cfg("velho"), false, false)
        .await
        .expect("1a");

    let mut sem_anime = config();
    sem_pipeline(&mut sem_anime, "anime-tracker");
    let r = provision::aplicar(&pool, &sem_anime, false, false)
        .await
        .expect("disable");
    assert_eq!(r.pipelines_disabled, 1, "should disable: {r:?}");

    let cfg = environments_cfg("reabilitado");
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("re-enable");
    assert_eq!(
        r.pipelines_updated, 1,
        "re-enabled with changed env counts update: {r:?}"
    );
    let anime = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker");
    assert_eq!(anime.enabled, 1, "pipeline must be enabled again");
    let esperado = BTreeMap::from([(
        "release".to_string(),
        BTreeMap::from([("FOO".to_string(), "reabilitado".to_string())]),
    )]);
    assert_eq!(anime.environments, esperado);
    assert_eq!(
        db::pipelines::environments_for_pipeline(&pool, anime.id)
            .await
            .expect("environments"),
        esperado
    );
}

#[tokio::test]
async fn environments_invalido_nulo_ou_vazio_degrada_para_mapa_vazio() {
    let pool = pool_test("env-fallback").await;
    let cfg = environments_cfg("1");
    provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("1a");
    let id = pipeline_id(&pool, "anime-tracker").await;

    for raw in ["", "not-json"] {
        sqlx::query("UPDATE pipelines SET environments = ? WHERE id = ?")
            .bind(raw)
            .bind(id)
            .execute(&pool)
            .await
            .expect("update environments");
        let anime = db::pipelines::list_pipelines(&pool)
            .await
            .expect("list")
            .into_iter()
            .find(|p| p.id == id)
            .expect("anime-tracker");
        assert!(
            anime.environments.is_empty(),
            "raw {raw:?} should degrade to empty map: {:?}",
            anime.environments
        );
        assert!(
            db::pipelines::environments_for_pipeline(&pool, id)
                .await
                .expect("environments")
                .is_empty(),
            "helper should match the same fallback for {raw:?}"
        );
    }
}

#[tokio::test]
async fn primeira_passada_cria_e_a_segunda_nao_mexe() {
    let pool = pool_test("idempotente").await;
    let cfg = config();

    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("1a passada");
    assert_eq!(r.pipelines_created, 2, "should create both: {r:?}");
    assert_eq!(r.pipelines_updated, 0);
    assert_eq!(r.pipelines_disabled, 0);

    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("2a passada");
    assert!(!r.mudou(), "second pass changed something: {r:?}");
    assert_eq!(r.pipelines_created, 0);
    assert_eq!(r.pipelines_updated, 0);
    assert_eq!(r.pipelines_disabled, 0);

    let pipelines = db::pipelines::list_pipelines(&pool).await.expect("list");
    assert_eq!(pipelines.len(), 2);

    let anime = pipelines
        .iter()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker");
    assert_eq!(anime.name, "Anime tracker");
    assert_eq!(
        anime.description.as_deref(),
        Some("capture the published image, then deploy the service")
    );
    assert_eq!(anime.enabled, 1);
    assert_eq!(anime.stages.len(), 2);

    let capture = &anime.stages[0];
    assert_eq!(capture.name, "capture");
    assert_eq!(capture.command.as_deref(), Some("pipeline-capture"));
    assert_eq!(capture.timeout_ms, Some(60000));
    assert!(!capture.docker);
    assert_eq!(
        capture.outputs,
        vec![nervature::outputs::OutputSink {
            kind: "event".to_string(),
            topic: "pipeline.deployable".to_string(),
        }]
    );

    let deploy = &anime.stages[1];
    assert_eq!(deploy.command.as_deref(), Some("deploy"));
    assert!(deploy.docker, "docker flag must survive the round-trip");
    assert_eq!(deploy.env.len(), 3);
    assert_eq!(deploy.max_attempts, Some(3));
    assert_eq!(deploy.backoff_ms, Some(1000));
}

#[tokio::test]
async fn stage_alterada_no_file_vira_um_update() {
    let pool = pool_test("update").await;
    provision::aplicar(&pool, &config(), false, false)
        .await
        .expect("1a");

    let mut cfg = config();
    let anime = cfg
        .pipelines
        .iter_mut()
        .find(|p| p.slug == "anime-tracker")
        .expect("pipeline");
    anime.stages[1].command = Some("deploy-v2".to_string());
    anime.stages[1].env.push("DEPLOY_REGISTRY".to_string());

    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("2a");
    assert_eq!(r.pipelines_updated, 1, "should update exactly one: {r:?}");
    assert_eq!(r.pipelines_created, 0);
    assert!(r.mudou(), "pipelines_updated must count in mudou(): {r:?}");

    let depois = db::pipelines::list_pipelines(&pool).await.expect("list");
    let anime = depois
        .iter()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker");
    assert_eq!(anime.stages[1].command.as_deref(), Some("deploy-v2"));
    assert!(anime.stages[1].env.contains(&"DEPLOY_REGISTRY".to_string()));

    // And the file that no longer moves is stable again.
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("3a");
    assert!(!r.mudou(), "third pass changed something: {r:?}");
}

#[tokio::test]
async fn pipeline_removido_vira_enabled_zero_e_runs_preservados() {
    let pool = pool_test("disable").await;
    provision::aplicar(&pool, &config(), false, false)
        .await
        .expect("1a");

    let anime = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker");
    let run_id: i64 = sqlx::query_scalar(
        "INSERT INTO pipeline_runs (pipeline_id, trigger, trigger_key, status, created_at)
         VALUES (?, 'manual', 'manual:keep-me', 'succeeded', ?)
         RETURNING id",
    )
    .bind(anime.id)
    .bind(db::now())
    .fetch_one(&pool)
    .await
    .expect("insert run");

    let mut cfg = config();
    sem_pipeline(&mut cfg, "anime-tracker");
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("disable");

    assert_eq!(r.pipelines_disabled, 1, "should disable one: {r:?}");
    assert_eq!(r.pipelines_created, 0);
    assert_eq!(r.pipelines_updated, 0);

    let todas = db::pipelines::list_pipelines(&pool).await.expect("list");
    assert_eq!(
        todas.len(),
        2,
        "disable deleted a row instead of flagging it"
    );
    let saiu = todas
        .iter()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker");
    assert_eq!(saiu.enabled, 0, "should be disabled");
    assert_eq!(saiu.stages.len(), 2, "stages must survive the disable");

    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs WHERE id = ?")
        .bind(run_id)
        .fetch_one(&pool)
        .await
        .expect("count runs");
    assert_eq!(runs, 1, "run history must survive");

    // Re-running the reconcile changes nothing: the row is already disabled.
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("disable 2");
    assert!(!r.mudou(), "second reconcile changed something: {r:?}");

    // Declaring the slug again re-enables the same row (same id, history intact).
    let r = provision::aplicar(&pool, &config(), false, false)
        .await
        .expect("re-enable");
    assert_eq!(r.pipelines_updated, 1, "should re-enable: {r:?}");
    let voltou = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker");
    assert_eq!(voltou.enabled, 1);
    assert_eq!(voltou.id, anime.id, "re-enable must reuse the row");
}

#[tokio::test]
async fn config_without_pipelines_section_does_not_disable_anything() {
    let pool = pool_test("no-section").await;
    provision::aplicar(&pool, &config(), false, false)
        .await
        .expect("1a");

    // An old file (only topics) must not manage pipelines: nothing is disabled.
    let raw = r#"{
      "topics": {"pipeline.deployable": {"subscribers": []}},
      "default_topic": "pipeline.deployable"
    }"#;
    let cfg: EventsConfig = serde_json::from_str(raw).expect("old config must load");
    assert!(cfg.pipelines.is_empty(), "absent section = no pipelines");
    cfg.validate().expect("old config is valid");

    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("aplicar old");
    assert_eq!(r.pipelines_disabled, 0);
    let pipelines = db::pipelines::list_pipelines(&pool).await.expect("list");
    assert!(
        pipelines.iter().all(|p| p.enabled == 1),
        "an old file disabled pipelines: {pipelines:?}"
    );
}

#[tokio::test]
async fn config_com_apenas_pipelines_reconcilia_sem_topics() {
    // `topics` absent: the boot gate must still run the reconcile, and validation must accept a
    // pipeline that declares no output at all.
    let raw = r#"{
      "pipelines": [{
        "slug": "solo",
        "name": "Solo",
        "stages": [{"name": "run", "command": "solo-run"}]
      }]
    }"#;
    let cfg: EventsConfig = serde_json::from_str(raw).expect("config");
    assert!(cfg.topics.is_empty());
    assert!(
        cfg.has_declarative_section(),
        "pipelines-only must pass the boot gate"
    );
    cfg.validate().expect("pipelines-only config is valid");

    let pool = pool_test("only-pipelines").await;
    let r = provision::aplicar(&pool, &cfg, false, false)
        .await
        .expect("aplicar");
    assert_eq!(r.topics_criados, 0);
    assert_eq!(r.pipelines_created, 1);

    let pipelines = db::pipelines::list_pipelines(&pool).await.expect("list");
    assert_eq!(pipelines.len(), 1);
    assert_eq!(pipelines[0].slug, "solo");
}

fn validar(raw: &str) -> Result<(), String> {
    let cfg: EventsConfig = serde_json::from_str(raw).expect("config parses");
    cfg.validate()
}

#[test]
fn validation_refuses_duplicate_pipeline_slug() {
    let erro = validar(
        r#"{"pipelines": [
            {"slug": "same", "name": "A", "stages": [{"name": "run", "command": "a"}]},
            {"slug": "same", "name": "B", "stages": [{"name": "run", "command": "b"}]}
        ]}"#,
    )
    .expect_err("duplicate slug must be refused");
    assert!(
        erro.contains("same"),
        "message should name the slug: {erro}"
    );
}

#[test]
fn validation_refuses_bad_pipeline_slug() {
    let erro = validar(
        r#"{"pipelines": [
            {"slug": "Not_Valid", "name": "A", "stages": [{"name": "run", "command": "a"}]}
        ]}"#,
    )
    .expect_err("invalid slug must be refused");
    assert!(erro.contains("Not_Valid"), "message: {erro}");
}

#[test]
fn validation_refuses_duplicate_stage_name() {
    let erro = validar(
        r#"{"pipelines": [{"slug": "p", "name": "P", "stages": [
            {"name": "deploy", "command": "a"},
            {"name": "deploy", "command": "b"}
        ]}]}"#,
    )
    .expect_err("duplicate stage name must be refused");
    assert!(erro.contains("deploy"), "message: {erro}");
}

#[test]
fn validation_refuses_invalid_command() {
    for command in ["", "Deploy", "de ploy", "deploy;rm", "-leading"] {
        let raw = format!(
            r#"{{"pipelines": [{{"slug": "p", "name": "P", "stages": [{{"name": "run", "command": "{command}"}}]}}]}}"#
        );
        let erro =
            validar(&raw).unwrap_err_or_else(|| panic!("command {command:?} should be refused"));
        assert!(erro.contains("command"), "message for {command:?}: {erro}");
    }
}

#[test]
fn validation_refuses_empty_stages() {
    let erro = validar(r#"{"pipelines": [{"slug": "p", "name": "P", "stages": []}]}"#)
        .expect_err("empty pipeline must be refused");
    assert!(erro.contains("stage"), "message: {erro}");
}

#[test]
fn validation_refuses_output_on_missing_topic() {
    let erro = validar(
        r#"{
          "topics": {"known": {"subscribers": []}},
          "pipelines": [{"slug": "p", "name": "P", "stages": [
            {"name": "run", "command": "a",
             "outputs": [{"kind": "event", "topic": "not.declared"}]}
          ]}]
        }"#,
    )
    .expect_err("missing output topic must be refused");
    assert!(erro.contains("not.declared"), "message: {erro}");

    // And the same pipeline passes once the topic exists.
    validar(
        r#"{
          "topics": {"not.declared": {"subscribers": []}},
          "pipelines": [{"slug": "p", "name": "P", "stages": [
            {"name": "run", "command": "a",
             "outputs": [{"kind": "event", "topic": "not.declared"}]}
          ]}]
        }"#,
    )
    .expect("topic declared");
}

#[test]
fn validation_refuses_output_with_bad_kind() {
    let erro = validar(
        r#"{
          "topics": {"known": {"subscribers": []}},
          "pipelines": [{"slug": "p", "name": "P", "stages": [
            {"name": "run", "command": "a",
             "outputs": [{"kind": "webhook", "topic": "known"}]}
          ]}]
        }"#,
    )
    .expect_err("bad output kind must be refused");
    assert!(erro.contains("kind"), "message: {erro}");
}

#[tokio::test]
async fn only_one_running_run_per_pipeline() {
    let pool = pool_test("one-running").await;
    provision::aplicar(&pool, &config(), false, false)
        .await
        .expect("1a");
    let pipeline_id = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.slug == "anime-tracker")
        .expect("anime-tracker")
        .id;

    let inserir = |key: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query(
                "INSERT INTO pipeline_runs (pipeline_id, trigger, trigger_key, status, created_at)
                 VALUES (?, 'manual', ?, 'running', ?)",
            )
            .bind(pipeline_id)
            .bind(key)
            .bind(db::now())
            .execute(&pool)
            .await
        }
    };

    inserir("manual:first").await.expect("first running run");
    inserir("manual:second")
        .await
        .expect_err("a second running run for the same pipeline must fail");

    // Once the first one is no longer running the slot is free.
    sqlx::query("UPDATE pipeline_runs SET status = 'succeeded' WHERE trigger_key = 'manual:first'")
        .execute(&pool)
        .await
        .expect("finish first");
    inserir("manual:second")
        .await
        .expect("second run after the first finished");
}

/// Tiny helper so the validation loop reads as a single assertion.
trait UnwrapErrOrElse<E> {
    fn unwrap_err_or_else(self, f: impl FnOnce() -> E) -> E;
}

impl<E> UnwrapErrOrElse<E> for Result<(), E> {
    fn unwrap_err_or_else(self, f: impl FnOnce() -> E) -> E {
        match self {
            Ok(()) => f(),
            Err(e) => e,
        }
    }
}
