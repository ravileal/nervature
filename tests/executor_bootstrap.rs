//! Executor bootstrap (motor generico): com o mount de scripts vazio, os comandos
//! dos stages nao resolvem (exit 64 do runner); apos o bootstrap a partir da fonte
//! declarada no manifesto (ou do fallback da fonte persistida), os 3 comandos
//! resolvem para arquivos do clone — sem executar stub nenhum.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use nervature::db::nerv_sources::NervSource;
use nervature::executor_bootstrap::{
    command_resolves, ensure_executor_scripts, is_full_sha, BootstrapOutcome, GitCloner, RepoCloner,
};
use nervature::routes::ExecutorSourceConfig;

const COMMANDS: [&str; 3] = [
    "pipeline-provision-stack",
    "pipeline-sync-stack",
    "pipeline-verify-stack",
];

fn tmpdir(tag: &str) -> PathBuf {
    let mut dir = std::env::temp_dir();
    dir.push(format!(
        "nervature-executor-bootstrap-test-{}-{tag}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&dir).expect("tmpdir");
    dir
}

/// Fixture repo: `<dir>/executor/scripts/<cmd>.sh` stubs que gravam um marcador se
/// executados — o bootstrap nunca pode executa-los.
fn fixture_repo(root: &Path) -> PathBuf {
    let scripts = root.join("executor/scripts");
    std::fs::create_dir_all(&scripts).unwrap();
    for cmd in COMMANDS {
        std::fs::write(
            scripts.join(format!("{cmd}.sh")),
            format!(
                "#!/bin/bash\ntouch \"{}\"\n",
                root.join(format!("{cmd}.ran")).display()
            ),
        )
        .unwrap();
    }
    root.to_path_buf()
}

const RESOLVED_SHA_V1: &str = "1111111111111111111111111111111111111111";
const RESOLVED_SHA_V2: &str = "2222222222222222222222222222222222222222";

/// Cloner fake: copia a fixture para o destino como um `git clone` faria.
struct FakeCloner {
    source: PathBuf,
    calls: AtomicUsize,
    /// SHA que `resolve_ref` devolve para a ref mutavel; o teste avanca junto
    /// com o conteudo da fixture para simular a branch movendo no remoto.
    resolved_sha: std::sync::Mutex<String>,
}

impl RepoCloner for FakeCloner {
    fn clone_repo(
        &self,
        _url: &str,
        _git_ref: &str,
        _resolved_sha: &str,
        dest: &Path,
    ) -> Result<(), String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        copy_dir(&self.source, dest).map_err(|e| e.to_string())
    }

    fn resolve_ref(&self, _url: &str, _git_ref: &str) -> Result<String, String> {
        Ok(self.resolved_sha.lock().unwrap().clone())
    }
}

fn copy_dir(src: &Path, dest: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dest)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dest.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

struct FailingCloner;
impl RepoCloner for FailingCloner {
    fn clone_repo(
        &self,
        _url: &str,
        _git_ref: &str,
        _resolved_sha: &str,
        _dest: &Path,
    ) -> Result<(), String> {
        Err("network unreachable (fixture)".to_string())
    }

    fn resolve_ref(&self, _url: &str, _git_ref: &str) -> Result<String, String> {
        Ok(RESOLVED_SHA_V1.to_string())
    }
}

fn declared() -> ExecutorSourceConfig {
    ExecutorSourceConfig {
        url: "https://github.com/example/stack".to_string(),
        git_ref: Some("main".to_string()),
        scripts_path: None,
    }
}

fn persisted_source() -> NervSource {
    NervSource {
        name: "setup-apply".to_string(),
        kind: "github".to_string(),
        source: "https://raw.githubusercontent.com/example/stack/main/nerv.json".to_string(),
        git_ref: "main".to_string(),
        manifest_path: "nerv.json".to_string(),
        hash: "abc".to_string(),
        updated_at: "2026-01-01T00:00:00Z".to_string(),
    }
}

#[test]
fn t1_empty_mount_resolves_nothing_and_bootstrap_resolves_all_three() {
    let root = tmpdir("t1");
    let fixture = fixture_repo(&root.join("fixture-src"));
    let empty_mount = root.join("empty-scripts");
    std::fs::create_dir_all(&empty_mount).unwrap();
    let bootstrap_dir = root.join("bootstrap-cache");

    // RED (comportamento atual): mount vazio -> nenhum comando resolve.
    for cmd in COMMANDS {
        assert!(
            !command_resolves(&empty_mount, cmd),
            "{cmd} resolveu em mount vazio"
        );
    }

    let cloner = FakeCloner {
        source: fixture.clone(),
        calls: AtomicUsize::new(0),
        resolved_sha: std::sync::Mutex::new(RESOLVED_SHA_V1.to_string()),
    };
    let outcome = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect("bootstrap resolve a partir da fonte declarada");

    let BootstrapOutcome::Scripts {
        scripts: scripts_dir,
        ..
    } = outcome
    else {
        panic!("esperado Scripts{{..}}, veio outro outcome");
    };
    // GREEN: os 3 comandos resolvem para arquivos do clone.
    for cmd in COMMANDS {
        assert!(
            command_resolves(&scripts_dir, cmd),
            "{cmd} nao resolveu no clone"
        );
        assert!(scripts_dir.join(format!("{cmd}.sh")).is_file());
    }
    // Negativo: nenhum stub executou durante o bootstrap/resolucao.
    for cmd in COMMANDS {
        assert!(
            !fixture.join(format!("{cmd}.ran")).exists(),
            "{cmd} executou no bootstrap"
        );
    }
    assert_eq!(cloner.calls.load(Ordering::SeqCst), 1);

    // Cache: segunda chamada reusa, sem clonar de novo.
    let again = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect("cache reutilizado");
    assert!(matches!(again, BootstrapOutcome::Scripts { .. }));
    assert_eq!(
        cloner.calls.load(Ordering::SeqCst),
        1,
        "segunda chamada clonou de novo"
    );

    let _ = std::fs::remove_dir_all(&root);
}

/// Reescreve os stubs da fixture com um marcador de versao na primeira linha,
/// para o teste distinguir conteudo v1/v2 pelo arquivo servido pelo clone.
fn stamp_fixture_version(fixture: &Path, marker: &str) {
    for cmd in COMMANDS {
        std::fs::write(
            fixture.join("executor/scripts").join(format!("{cmd}.sh")),
            format!(
                "# {marker}\n#!/bin/bash\ntouch \"{}\"\n",
                fixture.join(format!("{cmd}.ran")).display()
            ),
        )
        .unwrap();
    }
}

#[test]
fn mutable_ref_advance_serves_new_clone_not_cached_old_scripts() {
    let root = tmpdir("mutable-advance");
    let fixture = fixture_repo(&root.join("fixture-src"));
    stamp_fixture_version(&fixture, "v1");
    let bootstrap_dir = root.join("bootstrap-cache");
    let cloner = FakeCloner {
        source: fixture.clone(),
        calls: AtomicUsize::new(0),
        resolved_sha: std::sync::Mutex::new(RESOLVED_SHA_V1.to_string()),
    };
    let declared_main = declared();

    // Antes: ref resolve para V1, clone serve os scripts v1.
    let outcome1 = ensure_executor_scripts(
        Some(&declared_main),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect("primeira resolucao serve o clone v1");
    let BootstrapOutcome::Scripts {
        scripts: scripts1,
        root: clone_root1,
        ..
    } = outcome1
    else {
        panic!("esperado Scripts{{..}}, veio outro outcome");
    };
    let content1 = std::fs::read_to_string(scripts1.join("pipeline-provision-stack.sh")).unwrap();
    assert!(content1.contains("# v1"), "clonado v1 esperado: {content1}");
    assert!(
        !content1.contains("# v2"),
        "v2 nao pode existir ainda: {content1}"
    );
    // Negativo antes do avanco: comando novo nao resolve no clone v1.
    assert!(!command_resolves(&scripts1, "pipeline-newcmd"));

    // Upstream avanca: fixture v2 ganha marcador novo + command novo, e a
    // resolucao da ref mutavel passa ao SHA v2.
    stamp_fixture_version(&fixture, "v2");
    std::fs::write(
        fixture.join("executor/scripts/pipeline-newcmd.sh"),
        format!(
            "# v2\n#!/bin/bash\ntouch \"{}\"\n",
            fixture.join("pipeline-newcmd.ran").display()
        ),
    )
    .unwrap();
    *cloner.resolved_sha.lock().unwrap() = RESOLVED_SHA_V2.to_string();

    let mut commands2: Vec<String> = COMMANDS.iter().map(|c| c.to_string()).collect();
    commands2.push("pipeline-newcmd".to_string());
    let outcome2 = ensure_executor_scripts(
        Some(&declared_main),
        None,
        &commands2,
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect("ref avancada deve servir o clone novo, nao o cache velho");
    let BootstrapOutcome::Scripts {
        scripts: scripts2,
        root: clone_root2,
        ..
    } = outcome2
    else {
        panic!("esperado Scripts{{..}}, veio outro outcome");
    };
    let content2 = std::fs::read_to_string(scripts2.join("pipeline-provision-stack.sh")).unwrap();
    assert!(
        content2.contains("# v2"),
        "clone novo v2 esperado: {content2}"
    );
    assert!(
        !content2.contains("# v1"),
        "script velho nao pode ser servido: {content2}"
    );
    assert!(
        command_resolves(&scripts2, "pipeline-newcmd"),
        "command novo da v2 deve resolver no clone novo"
    );
    assert_ne!(clone_root2, clone_root1, "avanco de SHA deve mudar o dest");
    // O dest antigo continua intacto para uma run que ja resolveu o v1.
    let old_content =
        std::fs::read_to_string(clone_root1.join("executor/scripts/pipeline-provision-stack.sh"))
            .unwrap();
    assert!(
        old_content.contains("# v1"),
        "clone v1 antigo alterado: {old_content}"
    );
    assert_eq!(
        cloner.calls.load(Ordering::SeqCst),
        2,
        "avanco da ref deve reclonar uma vez"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn t2_fallback_derives_url_and_ref_from_persisted_source() {
    let root = tmpdir("t2");
    let fixture = fixture_repo(&root.join("fixture-src"));
    let bootstrap_dir = root.join("bootstrap-cache");
    let cloner = FakeCloner {
        source: fixture,
        calls: AtomicUsize::new(0),
        resolved_sha: std::sync::Mutex::new(RESOLVED_SHA_V1.to_string()),
    };

    let outcome = ensure_executor_scripts(
        None,
        Some(&persisted_source()),
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect("fallback deriva da fonte persistida");
    assert!(matches!(outcome, BootstrapOutcome::Scripts { .. }));
    assert_eq!(cloner.calls.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn t3_declared_without_bootstrap_dir_is_named_error() {
    let root = tmpdir("t3a");
    let cloner = FakeCloner {
        source: root.clone(),
        calls: AtomicUsize::new(0),
        resolved_sha: std::sync::Mutex::new(RESOLVED_SHA_V1.to_string()),
    };
    let err = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        None,
        &cloner,
        None,
    )
    .expect_err("declarado sem diretorio deve falhar antes de qualquer stage");
    assert!(err.contains("bootstrap"), "erro sem nome: {err}");
    // New semantics (spec 8): the refusal now names the derivation path too.
    assert!(
        err.contains("--db"),
        "erro deve nomear a derivacao do --db: {err}"
    );
    assert_eq!(
        cloner.calls.load(Ordering::SeqCst),
        0,
        "clonou sem diretorio configurado"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn t3_clone_without_scripts_is_named_error_and_no_stage_file_appears() {
    let root = tmpdir("t3b");
    let empty_repo = root.join("empty-repo");
    std::fs::create_dir_all(&empty_repo).unwrap();
    let bootstrap_dir = root.join("bootstrap-cache");
    let cloner = FakeCloner {
        source: empty_repo,
        calls: AtomicUsize::new(0),
        resolved_sha: std::sync::Mutex::new(RESOLVED_SHA_V1.to_string()),
    };

    let err = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect_err("clone sem executor/scripts deve falhar com erro nomeado");
    assert!(err.contains("scripts"), "erro sem nome: {err}");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn t3_clone_failure_is_named_with_url_and_ref() {
    let root = tmpdir("t3c");
    let bootstrap_dir = root.join("bootstrap-cache");
    let err = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &FailingCloner,
        None,
    )
    .expect_err("falha de clone deve virar erro nomeado");
    assert!(err.contains("example/stack"), "erro sem url: {err}");
    assert!(err.contains("main"), "erro sem ref: {err}");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn t3_no_source_anywhere_keeps_legacy_behaviour() {
    let root = tmpdir("t3d");
    let cloner = FakeCloner {
        source: root.clone(),
        calls: AtomicUsize::new(0),
        resolved_sha: std::sync::Mutex::new(RESOLVED_SHA_V1.to_string()),
    };
    let outcome = ensure_executor_scripts(
        None,
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        None,
        &cloner,
        None,
    )
    .expect("sem fonte declarada nem persistida, comportamento legado intacto");
    assert!(matches!(outcome, BootstrapOutcome::Legacy));
    assert_eq!(cloner.calls.load(Ordering::SeqCst), 0);
    let _ = std::fs::remove_dir_all(&root);
}

/// Cloner que registra os destinos de staging e sincroniza as chamadas com uma
/// barreira: duas chamadas simultaneas ficam dentro do clone ao mesmo tempo.
struct BarrierCloner {
    source: PathBuf,
    dests: std::sync::Mutex<Vec<PathBuf>>,
    barrier: std::sync::Barrier,
}

impl RepoCloner for BarrierCloner {
    fn clone_repo(
        &self,
        _url: &str,
        _git_ref: &str,
        _resolved_sha: &str,
        dest: &Path,
    ) -> Result<(), String> {
        self.dests.lock().unwrap().push(dest.to_path_buf());
        let _ = self.barrier.wait();
        copy_dir(&self.source, dest).map_err(|e| e.to_string())
    }

    fn resolve_ref(&self, _url: &str, _git_ref: &str) -> Result<String, String> {
        // Ambas as threads resolvem o mesmo SHA: dest unico por commit,
        // staging continua unico por chamada (invariante do t4).
        Ok(RESOLVED_SHA_V1.to_string())
    }
}

#[test]
fn t4_concurrent_clones_use_distinct_staging_dirs() {
    let root = tmpdir("t4");
    let fixture = fixture_repo(&root.join("fixture-src"));
    let bootstrap_dir = root.join("bootstrap-cache");
    let cloner = std::sync::Arc::new(BarrierCloner {
        source: fixture,
        dests: std::sync::Mutex::new(Vec::new()),
        barrier: std::sync::Barrier::new(2),
    });
    let commands: Vec<String> = COMMANDS.iter().map(|c| c.to_string()).collect();
    let results: Vec<_> = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for _ in 0..2 {
            let cloner = cloner.clone();
            let declared = declared();
            let commands = commands.clone();
            let bootstrap_dir = bootstrap_dir.clone();
            handles.push(scope.spawn(move || {
                ensure_executor_scripts(
                    Some(&declared),
                    None,
                    &commands,
                    Some(&bootstrap_dir),
                    cloner.as_ref(),
                    None,
                )
            }));
        }
        handles
            .into_iter()
            .map(|h| h.join().expect("thread do bootstrap"))
            .collect()
    });
    // As duas chamadas terminam com scripts validos (uma publica o cache, a outra
    // reusa o clone vencedor apos o rename).
    for result in &results {
        let outcome = result.as_ref().expect("chamada concorrente deve resolver");
        assert!(matches!(outcome, BootstrapOutcome::Scripts { .. }));
    }
    let dests = cloner.dests.lock().unwrap();
    assert_eq!(dests.len(), 2, "esperados 2 clones concorrentes: {dests:?}");
    assert_ne!(
        dests[0], dests[1],
        "staging deve ser unico por chamada, ambos usaram {:?}",
        dests[0]
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn schema_executor_source_present_parses_and_absent_defaults_none() {
    let with_source = r#"{
      "version": 1, "namespace": "media-stack",
      "pipelines": [{
        "slug": "setup-apply", "name": "Setup",
        "executor_source": {"url": "https://github.com/example/stack", "ref": "main", "scripts_path": "executor/scripts"},
        "stages": [{"name": "provision", "command": "pipeline-provision-stack"}]
      }]
    }"#;
    let cfg = nervature::repo_config::parse(with_source).expect("parse com executor_source");
    nervature::repo_config::validate(&cfg, "media-stack").expect("valida com executor_source");
    let src = cfg.pipelines[0]
        .executor_source
        .as_ref()
        .expect("campo presente");
    assert_eq!(src.git_ref.as_deref(), Some("main"));
    assert_eq!(src.scripts_path_or_default(), "executor/scripts");

    let without = r#"{
      "version": 1, "namespace": "media-stack",
      "pipelines": [{
        "slug": "setup-apply", "name": "Setup",
        "stages": [{"name": "provision", "command": "pipeline-provision-stack"}]
      }]
    }"#;
    let cfg = nervature::repo_config::parse(without).expect("parse sem executor_source");
    nervature::repo_config::validate(&cfg, "media-stack").expect("valida sem executor_source");
    assert!(cfg.pipelines[0].executor_source.is_none());
    // Serializacao de manifesto antigo nao ganha o campo (hash canonico preservado).
    let rendered = serde_json::to_string(&cfg.pipelines[0]).unwrap();
    assert!(
        !rendered.contains("executor_source"),
        "rendered: {rendered}"
    );
}

#[test]
fn schema_executor_source_rejects_traversal_and_bad_ref_and_non_https() {
    let mk = |src: &str| {
        format!(
            r#"{{"version":1,"namespace":"media-stack","pipelines":[{{"slug":"setup-apply","name":"S","executor_source":{src},"stages":[{{"name":"provision","command":"pipeline-provision-stack"}}]}}]}}"#
        )
    };
    for bad in [
        r#"{"url":"https://github.com/example/stack","scripts_path":"../outside"}"#,
        r#"{"url":"https://github.com/example/stack","scripts_path":"/abs/path"}"#,
        r#"{"url":"https://github.com/example/stack","scripts_path":"executor/../../etc"}"#,
        r#"{"url":"https://github.com/example/stack","ref":"-main"}"#,
        r#"{"url":"https://github.com/example/stack","ref":"main; rm -rf /"}"#,
        r#"{"url":"https://github.com/example/stack","ref":"a..b"}"#,
        r#"{"url":"http://github.com/example/stack"}"#,
        r#"{"url":""}"#,
    ] {
        let cfg = nervature::repo_config::parse(&mk(bad)).expect("parse");
        assert!(
            nervature::repo_config::validate(&cfg, "media-stack").is_err(),
            "deveria rejeitar: {bad}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Spec 8: resolucao automatica do bootstrap dir no boot (flag > env > derivado do --db).
// ---------------------------------------------------------------------------------------------

#[test]
fn bootstrap_dir_resolution_flag_env_then_derived_from_db() {
    use nervature::executor_bootstrap::resolve_bootstrap_dir;
    use std::path::PathBuf;

    // Flag wins over env and derivation.
    assert_eq!(
        resolve_bootstrap_dir(
            "/flag/dir",
            Some("/env/dir"),
            Path::new("/data/nervature.db")
        ),
        Some(PathBuf::from("/flag/dir"))
    );
    // Env wins over derivation.
    assert_eq!(
        resolve_bootstrap_dir("", Some("/env/dir"), Path::new("/data/nervature.db")),
        Some(PathBuf::from("/env/dir"))
    );
    assert_eq!(
        resolve_bootstrap_dir("  ", Some(" /env/dir "), Path::new("/data/nervature.db")),
        Some(PathBuf::from("/env/dir"))
    );
    // Derived: sibling `executor-bootstrap` of the db file.
    assert_eq!(
        resolve_bootstrap_dir("", None, Path::new("/data/nervature.db")),
        Some(PathBuf::from("/data/executor-bootstrap"))
    );
    assert_eq!(
        resolve_bootstrap_dir(
            "",
            Some(""),
            Path::new("/home/x/.local/state/nervature/nervature.db")
        ),
        Some(PathBuf::from(
            "/home/x/.local/state/nervature/executor-bootstrap"
        ))
    );
    assert_eq!(
        resolve_bootstrap_dir("", None, Path::new("./event-hub.db")),
        Some(PathBuf::from("./executor-bootstrap"))
    );
    assert_eq!(
        resolve_bootstrap_dir("", None, Path::new("hub.db")),
        Some(PathBuf::from("executor-bootstrap"))
    );
    // Nothing derivable: empty db path keeps the named refusal upstream.
    assert_eq!(resolve_bootstrap_dir("", None, Path::new("")), None);
    assert_eq!(resolve_bootstrap_dir("", None, Path::new("/")), None);
}

/// Boot sem flag/env: o hub sobe logando o bootstrap dir derivado do --db e segue vivo.
#[test]
fn boot_without_flag_or_env_derives_bootstrap_dir_from_db() {
    use std::io::Read;
    use std::process::{Command, Stdio};

    let root = tmpdir("boot-derived");
    let db = root.join("nervature.db");
    let log_path = root.join("hub.log");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind porta livre");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);

    let log_file = std::fs::File::create(&log_path).expect("log file");
    let mut child = Command::new(env!("CARGO_BIN_EXE_nervature"))
        .env_remove("HUB_EXECUTOR_BOOTSTRAP_DIR")
        .args([
            "--db",
            db.to_str().expect("db path"),
            "--port",
            &port.to_string(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file.try_clone().expect("stdout clone")))
        .stderr(Stdio::from(log_file))
        .current_dir(&root)
        .spawn()
        .expect("spawn hub");

    let expected = root.join("executor-bootstrap");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let mut seen = String::new();
    let alive_when_logged = loop {
        let mut content = String::new();
        if let Ok(mut file) = std::fs::File::open(&log_path) {
            let _ = file.read_to_string(&mut content);
        }
        seen = content;
        if seen.contains(&expected.to_string_lossy().into_owned()) {
            break child.try_wait().expect("try_wait").is_none();
        }
        if std::time::Instant::now() >= deadline {
            break false;
        }
        if child.try_wait().expect("try_wait").is_some() {
            break false;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    };

    let _ = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status();
    let _ = child.wait();

    assert!(
        alive_when_logged,
        "hub nao logou o derivado (esperado {}) nem seguiu vivo; log: {seen}",
        expected.display()
    );
    let _ = std::fs::remove_dir_all(&root);
}

// Spec 12 (G1): o outcome carrega a raiz do clone, o ref resolvido e o commit lido do clone.
#[test]
fn bootstrap_outcome_carries_clone_root_ref_and_commit() {
    let root = tmpdir("g1-outcome");
    let fixture = fixture_repo(&root.join("fixture-src"));
    let cloner = FakeCloner {
        source: fixture,
        calls: AtomicUsize::new(0),
        resolved_sha: std::sync::Mutex::new(RESOLVED_SHA_V1.to_string()),
    };
    let outcome = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&root.join("cache")),
        &cloner,
        None,
    )
    .expect("bootstrap resolve");
    let BootstrapOutcome::Scripts {
        scripts,
        root: clone_root,
        url,
        git_ref,
        commit,
    } = outcome
    else {
        panic!("esperado Scripts{{..}}");
    };
    assert!(
        clone_root.is_dir(),
        "raiz do clone existe: {}",
        clone_root.display()
    );
    assert_eq!(scripts, clone_root.join("executor/scripts"));
    assert_eq!(git_ref, declared().git_ref.expect("ref declarado"));
    // O contrato do artifact do sync le `ref` como URL do clone.
    assert_eq!(url, declared().url);
    // FakeCloner nao cria .git, mas a resolucao ja devolveu o SHA: o outcome carrega o
    // SHA resolvido (nao inventa hash; a resolucao ja o conhece).
    assert_eq!(commit, RESOLVED_SHA_V1);
    let _ = std::fs::remove_dir_all(&root);
}

// ---------------------------------------------------------------------------------------------
// Impl 1 cache-fix: ref fixa por SHA completo reusa; mutavel resolve por run.
// ---------------------------------------------------------------------------------------------

#[test]
fn full_sha_ref_reuses_cache_without_reclone() {
    let root = tmpdir("full-sha-reuse");
    let fixture = fixture_repo(&root.join("fixture-src"));
    let bootstrap_dir = root.join("bootstrap-cache");
    let cloner = FakeCloner {
        source: fixture,
        calls: AtomicUsize::new(0),
        resolved_sha: std::sync::Mutex::new(RESOLVED_SHA_V1.to_string()),
    };
    let declared_sha = ExecutorSourceConfig {
        url: "https://github.com/example/stack".to_string(),
        git_ref: Some(RESOLVED_SHA_V1.to_string()),
        scripts_path: None,
    };
    let commands: Vec<String> = COMMANDS.iter().map(|c| c.to_string()).collect();
    let first = ensure_executor_scripts(
        Some(&declared_sha),
        None,
        &commands,
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect("primeira chamada clona por SHA");
    let second = ensure_executor_scripts(
        Some(&declared_sha),
        None,
        &commands,
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect("segunda chamada reusa o dest imutavel do SHA");
    let root_of = |outcome: &BootstrapOutcome| match outcome {
        BootstrapOutcome::Scripts { root, .. } => root.clone(),
        BootstrapOutcome::Legacy => panic!("esperado Scripts"),
    };
    assert_eq!(root_of(&first), root_of(&second), "mesmo dest por SHA");
    assert_eq!(
        cloner.calls.load(Ordering::SeqCst),
        1,
        "ref SHA fixo nao pode reclonar"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn is_full_sha_classifies_only_40hex_as_fixed() {
    assert!(is_full_sha(RESOLVED_SHA_V1));
    assert!(is_full_sha(&RESOLVED_SHA_V1.to_uppercase()));
    assert!(
        !is_full_sha(&RESOLVED_SHA_V1[..39]),
        "39hex nao e SHA completo"
    );
    assert!(
        !is_full_sha(&format!("{}g", &RESOLVED_SHA_V1[..39])),
        "40 chars com nao-hex nao e SHA"
    );
    assert!(!is_full_sha("main"));
    assert!(!is_full_sha(""));
}

#[test]
fn git_cloner_resolve_full_sha_short_circuits_without_network() {
    let cloner = GitCloner::default();
    // URL invalida de proposito: se houvesse ls-remote, falharia; o atalho
    // por SHA completo resolve localmente e normaliza p/ minusculas.
    let resolved = cloner
        .resolve_ref(
            "https://invalid.invalid/repo.git",
            &RESOLVED_SHA_V1.to_uppercase(),
        )
        .expect("SHA completo resolve sem rede");
    assert_eq!(resolved, RESOLVED_SHA_V1);
}

/// Roda git (argv) esperando sucesso; devolve stdout trimmed.
fn run_git_ok(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .expect("spawn git");
    assert!(
        out.status.success(),
        "git {args:?} falhou em {}: {}",
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// Escreve os scripts da fixture git com o marcador da versao, commita e
/// devolve o HEAD novo (o avanco do upstream simulado).
fn advance_git_repo(src: &Path, marker: &str, with_newcmd: bool) -> String {
    let scripts = src.join("executor/scripts");
    std::fs::create_dir_all(&scripts).unwrap();
    for cmd in COMMANDS {
        std::fs::write(
            scripts.join(format!("{cmd}.sh")),
            format!("# {marker}\n#!/bin/sh\necho {marker}\n"),
        )
        .unwrap();
    }
    if with_newcmd {
        std::fs::write(
            scripts.join("pipeline-newcmd.sh"),
            format!("# {marker}\n#!/bin/sh\necho {marker}\n"),
        )
        .unwrap();
    }
    run_git_ok(src, &["add", "-A"]);
    run_git_ok(src, &["commit", "-q", "-m", marker]);
    run_git_ok(src, &["rev-parse", "HEAD"])
}

/// Repo git real (branch develop) iniciado em `root/src-repo` no estado v1.
fn build_git_repo(root: &Path) -> PathBuf {
    let src = root.join("src-repo");
    run_git_ok(
        root,
        &["init", "-q", "-b", "develop", src.to_str().unwrap()],
    );
    run_git_ok(&src, &["config", "user.email", "t@t"]);
    run_git_ok(&src, &["config", "user.name", "t"]);
    advance_git_repo(&src, "v1", false);
    src
}

#[test]
fn git_cloner_file_url_resolves_branch_tag_and_clones_by_sha() {
    let root = tmpdir("gitcloner-file");
    let src = build_git_repo(&root);
    let sha1 = run_git_ok(&src, &["rev-parse", "HEAD"]);
    run_git_ok(&src, &["tag", "-a", "-m", "v1 tag", "atag1", &sha1]);
    let tag_object = run_git_ok(&src, &["rev-parse", "atag1"]);
    assert_ne!(tag_object, sha1, "tag anotada aponta p/ objeto proprio");
    let url = format!("file://{}", src.display());
    let cloner = GitCloner::default();

    assert_eq!(
        cloner.resolve_ref(&url, "develop").unwrap(),
        sha1,
        "branch resolve p/ o HEAD atual"
    );
    assert_eq!(
        cloner.resolve_ref(&url, "atag1").unwrap(),
        sha1,
        "tag anotada resolve p/ o commit peelado, nao o objeto da tag"
    );

    let sha2 = advance_git_repo(&src, "v2", true);
    assert_eq!(
        cloner.resolve_ref(&url, "develop").unwrap(),
        sha2,
        "branch avancada resolve p/ o SHA novo"
    );

    // Clone pela branch pos-avanco: HEAD conferido == resolvido, conteudo v2.
    let dest2 = root.join("clone-branch");
    cloner.clone_repo(&url, "develop", &sha2, &dest2).unwrap();
    assert_eq!(run_git_ok(&dest2, &["rev-parse", "HEAD"]), sha2);
    let content2 =
        std::fs::read_to_string(dest2.join("executor/scripts/pipeline-provision-stack.sh"))
            .unwrap();
    assert!(
        content2.contains("# v2"),
        "clone da branch deve ser v2: {content2}"
    );

    // Clone por SHA ancestral (nao e tip de nada): fetch do SHA + checkout.
    let dest1 = root.join("clone-sha1");
    cloner.clone_repo(&url, &sha1, &sha1, &dest1).unwrap();
    assert_eq!(run_git_ok(&dest1, &["rev-parse", "HEAD"]), sha1);
    let content1 =
        std::fs::read_to_string(dest1.join("executor/scripts/pipeline-provision-stack.sh"))
            .unwrap();
    assert!(
        content1.contains("# v1"),
        "clone por SHA deve ser v1: {content1}"
    );
    assert!(
        !content1.contains("# v2"),
        "clone por SHA nao pode ser v2: {content1}"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn ensure_with_real_git_cloner_serves_advanced_ref() {
    let root = tmpdir("ensure-real-git");
    let src = build_git_repo(&root);
    let sha1 = run_git_ok(&src, &["rev-parse", "HEAD"]);
    let url = format!("file://{}", src.display());
    let declared_develop = ExecutorSourceConfig {
        url: url.clone(),
        git_ref: Some("develop".to_string()),
        scripts_path: None,
    };
    let bootstrap_dir = root.join("bootstrap-cache");
    let cloner = GitCloner::default();
    let commands: Vec<String> = COMMANDS.iter().map(|c| c.to_string()).collect();

    let outcome1 = ensure_executor_scripts(
        Some(&declared_develop),
        None,
        &commands,
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect("bootstrap real resolve v1");
    let BootstrapOutcome::Scripts {
        scripts: scripts1,
        root: clone_root1,
        commit: commit1,
        ..
    } = outcome1
    else {
        panic!("esperado Scripts{{..}}");
    };
    assert_eq!(commit1, sha1, "outcome carrega o SHA resolvido v1");
    let content1 = std::fs::read_to_string(scripts1.join("pipeline-provision-stack.sh")).unwrap();
    assert!(content1.contains("# v1"), "v1 esperado: {content1}");
    assert!(!command_resolves(&scripts1, "pipeline-newcmd"));

    // Upstream avanca a develop: ensure deve servir o clone novo do SHA v2.
    let sha2 = advance_git_repo(&src, "v2", true);
    let mut commands2 = commands.clone();
    commands2.push("pipeline-newcmd".to_string());
    let outcome2 = ensure_executor_scripts(
        Some(&declared_develop),
        None,
        &commands2,
        Some(&bootstrap_dir),
        &cloner,
        None,
    )
    .expect("ref avancada serve o clone novo");
    let BootstrapOutcome::Scripts {
        scripts: scripts2,
        root: clone_root2,
        commit: commit2,
        ..
    } = outcome2
    else {
        panic!("esperado Scripts{{..}}");
    };
    assert_eq!(commit2, sha2, "outcome carrega o SHA resolvido v2");
    let content2 = std::fs::read_to_string(scripts2.join("pipeline-provision-stack.sh")).unwrap();
    assert!(content2.contains("# v2"), "v2 esperado: {content2}");
    assert!(
        !content2.contains("# v1"),
        "script velho nao pode ser servido: {content2}"
    );
    assert!(command_resolves(&scripts2, "pipeline-newcmd"));
    assert_ne!(clone_root2, clone_root1, "dest novo por SHA");
    let old_content =
        std::fs::read_to_string(clone_root1.join("executor/scripts/pipeline-provision-stack.sh"))
            .unwrap();
    assert!(
        old_content.contains("# v1"),
        "dest v1 antigo deve ficar intacto"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn pinned_commit_mismatch_is_named_error() {
    let root = tmpdir("pinned-mismatch");
    let fixture = fixture_repo(&root.join("fixture-src"));
    let bootstrap_dir = root.join("bootstrap-cache");
    let cloner = FakeCloner {
        source: fixture,
        calls: AtomicUsize::new(0),
        resolved_sha: std::sync::Mutex::new(RESOLVED_SHA_V1.to_string()),
    };
    let err = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &cloner,
        Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
    )
    .expect_err("mismatch must fail");
    assert!(err.contains("pinned_commit_mismatch"), "named error required: {err}");
    let _ = std::fs::remove_dir_all(&root);
}
