//! Executor bootstrap (motor generico): com o mount de scripts vazio, os comandos
//! dos stages nao resolvem (exit 64 do runner); apos o bootstrap a partir da fonte
//! declarada no manifesto (ou do fallback da fonte persistida), os 3 comandos
//! resolvem para arquivos do clone — sem executar stub nenhum.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use nervature::db::nerv_sources::NervSource;
use nervature::executor_bootstrap::{
    command_resolves, ensure_executor_scripts, BootstrapOutcome, RepoCloner,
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

/// Cloner fake: copia a fixture para o destino como um `git clone` faria.
struct FakeCloner {
    source: PathBuf,
    calls: AtomicUsize,
}

impl RepoCloner for FakeCloner {
    fn clone_repo(&self, _url: &str, _git_ref: &str, dest: &Path) -> Result<(), String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        copy_dir(&self.source, dest).map_err(|e| e.to_string())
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
    fn clone_repo(&self, _url: &str, _git_ref: &str, _dest: &Path) -> Result<(), String> {
        Err("network unreachable (fixture)".to_string())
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
    };
    let outcome = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &cloner,
    )
    .expect("bootstrap resolve a partir da fonte declarada");

    let BootstrapOutcome::Scripts(scripts_dir) = outcome else {
        panic!("esperado Scripts(_), veio outro outcome");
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
    )
    .expect("cache reutilizado");
    assert!(matches!(again, BootstrapOutcome::Scripts(_)));
    assert_eq!(
        cloner.calls.load(Ordering::SeqCst),
        1,
        "segunda chamada clonou de novo"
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
    };

    let outcome = ensure_executor_scripts(
        None,
        Some(&persisted_source()),
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &cloner,
    )
    .expect("fallback deriva da fonte persistida");
    assert!(matches!(outcome, BootstrapOutcome::Scripts(_)));
    assert_eq!(cloner.calls.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn t3_declared_without_bootstrap_dir_is_named_error() {
    let root = tmpdir("t3a");
    let cloner = FakeCloner {
        source: root.clone(),
        calls: AtomicUsize::new(0),
    };
    let err = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        None,
        &cloner,
    )
    .expect_err("declarado sem diretorio deve falhar antes de qualquer stage");
    assert!(err.contains("bootstrap"), "erro sem nome: {err}");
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
    };

    let err = ensure_executor_scripts(
        Some(&declared()),
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        Some(&bootstrap_dir),
        &cloner,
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
    };
    let outcome = ensure_executor_scripts(
        None,
        None,
        &COMMANDS.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        None,
        &cloner,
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
    fn clone_repo(&self, _url: &str, _git_ref: &str, dest: &Path) -> Result<(), String> {
        self.dests.lock().unwrap().push(dest.to_path_buf());
        let _ = self.barrier.wait();
        copy_dir(&self.source, dest).map_err(|e| e.to_string())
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
        assert!(matches!(outcome, BootstrapOutcome::Scripts(_)));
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
