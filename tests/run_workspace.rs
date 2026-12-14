//! Task 2 contract: per-run workspace isolation, project naming, typed
//! path translation and the anti-production destination policy. Written in
//! the no-compile round — executed only after the operator releases CPU
//! (see `.superpowers/sdd/provision-foundation/report.md`).

use std::fs;
use std::path::{Path, PathBuf};

use nervature::executor_bootstrap::BootstrapOutcome;
use nervature::provision_spec::EnvironmentSpec;
use nervature::run_workspace::{
    assert_destination_allowed, classify_path, local_project_name, project_name_for,
    translate_for_bind, PathKind, RunWorkspace, PRODUCTION_STACK_DIR,
};

fn source_tree(root: &Path) {
    let scripts = root.join("executor/scripts");
    fs::create_dir_all(&scripts).unwrap();
    fs::write(scripts.join("setup.sh"), "#!/bin/sh\necho setup\n").unwrap();
    fs::write(root.join("provision.yaml"), "schema: provision/v1\n").unwrap();
}

fn manual_workspace(host_root: PathBuf) -> RunWorkspace {
    RunWorkspace {
        host_root,
        container_root: PathBuf::from("/work"),
        project_name: "media-stack-7".to_string(),
    }
}

#[test]
fn project_name_defaults_to_media_stack_run_id() {
    assert_eq!(local_project_name(7), "media-stack-7");
    assert_eq!(project_name_for(None, 7), "media-stack-7");
}

#[test]
fn environment_project_name_wins_when_set() {
    let env = EnvironmentSpec {
        project_name: Some("anime2".to_string()),
        stack_dir: Some(PathBuf::from(PRODUCTION_STACK_DIR)),
    };
    assert_eq!(project_name_for(Some(&env), 7), "anime2");

    // An environment without a project_name falls back to the local name.
    let bare = EnvironmentSpec::default();
    assert_eq!(project_name_for(Some(&bare), 7), "media-stack-7");

    // Negative: a blank environment value never wins.
    let blank = EnvironmentSpec {
        project_name: Some("   ".to_string()),
        stack_dir: None,
    };
    assert_eq!(project_name_for(Some(&blank), 7), "media-stack-7");
}

#[test]
fn prepare_isolates_each_run_and_never_writes_the_source() {
    let source = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    source_tree(source.path());

    // ANTES: the source has no run artifacts and no workspace exists yet.
    assert!(!source.path().join(".env").exists());
    assert!(!base.path().join("runs/7-media-stack-7").exists());

    let first = RunWorkspace::prepare(source.path(), base.path(), 7, "media-stack-7").unwrap();
    assert_eq!(first.host_root, base.path().join("runs/7-media-stack-7"));
    assert_eq!(first.container_root, PathBuf::from("/work"));
    assert_eq!(first.project_name, "media-stack-7");

    // DURANTE/DEPOIS (positive): the copied tree is complete in the workspace.
    let copied = first.host_root.join("executor/scripts/setup.sh");
    assert_eq!(
        fs::read_to_string(&copied).unwrap(),
        "#!/bin/sh\necho setup\n"
    );
    assert!(first.host_root.join("provision.yaml").exists());

    // DURANTE: run-local artifacts land only in the first workspace.
    fs::write(first.host_root.join(".env"), "NGINX_HTTP_PORT=80\n").unwrap();
    fs::write(first.host_root.join(".provision-failure.json"), "{}\n").unwrap();

    // Negative: the immutable source never gained the run artifacts.
    assert!(!source.path().join(".env").exists());
    assert!(!source.path().join(".provision-failure.json").exists());

    // Same-SHA rerun: a fresh workspace sees the source, not run 7 leftovers.
    let second = RunWorkspace::prepare(source.path(), base.path(), 8, "media-stack-8").unwrap();
    assert!(second.host_root.join("executor/scripts/setup.sh").exists());
    assert!(!second.host_root.join(".env").exists());
    assert!(!second.host_root.join(".provision-failure.json").exists());

    // Negative: run 8 preparation did not touch run 7 either.
    assert!(first.host_root.join(".env").exists());
}

#[test]
fn prepare_reuses_same_run_root_and_refuses_unmarked_non_empty() {
    let source = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    source_tree(source.path());

    let first = RunWorkspace::prepare(source.path(), base.path(), 7, "media-stack-7").unwrap();
    fs::write(first.host_root.join(".env"), "NGINX_HTTP_PORT=80\n").unwrap();
    fs::write(first.host_root.join("sentinel.txt"), "keep me\n").unwrap();

    // Idempotent per run: stages/retries of run 7 re-prepare the same root
    // without copying over it — artifacts are preserved, not refused.
    let again = RunWorkspace::prepare(source.path(), base.path(), 7, "media-stack-7").unwrap();
    assert_eq!(again.host_root, first.host_root);
    assert_eq!(
        fs::read_to_string(first.host_root.join(".env")).unwrap(),
        "NGINX_HTTP_PORT=80\n"
    );
    assert_eq!(
        fs::read_to_string(first.host_root.join("sentinel.txt")).unwrap(),
        "keep me\n"
    );

    // Mesmo project_name fixo, run diferente: a raiz incorpora o run_id,
    // então o run 8 ganha root própria e isolada (não vê o .env do run 7).
    let same_name_other_run =
        RunWorkspace::prepare(source.path(), base.path(), 8, "media-stack-7").unwrap();
    assert_ne!(same_name_other_run.host_root, first.host_root);
    assert_eq!(
        same_name_other_run.host_root,
        base.path().join("runs/8-media-stack-7")
    );
    assert!(!same_name_other_run.host_root.join(".env").exists());

    // Marcador divergente continua erro: adulterar o marcador da raiz do
    // run 7 para outro run faz o re-prepare recusar a raiz.
    fs::write(
        first.host_root.join(".run-workspace.json"),
        "{\"run_id\":999,\"project_name\":\"media-stack-7\"}\n",
    )
    .unwrap();
    let err = RunWorkspace::prepare(source.path(), base.path(), 7, "media-stack-7")
        .unwrap_err()
        .to_string();
    assert!(err.contains("999"), "error names the owning run: {err}");

    // Run diferente com project_name próprio continua isolado.
    let other = RunWorkspace::prepare(source.path(), base.path(), 8, "media-stack-8").unwrap();
    assert_ne!(other.host_root, first.host_root);
    assert!(!other.host_root.join(".env").exists());

    // Destino não-vazio SEM marcador continua recusado (não é um workspace).
    let unmarked = base.path().join("runs/9-media-stack-9");
    fs::create_dir_all(&unmarked).unwrap();
    fs::write(unmarked.join("foreign.txt"), "not a workspace\n").unwrap();
    let err = RunWorkspace::prepare(source.path(), base.path(), 9, "media-stack-9")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("media-stack-9"),
        "error names the run root: {err}"
    );

    // An existing but empty destination is allowed fresh preparation.
    let empty = base.path().join("runs/10-media-stack-10");
    fs::create_dir_all(&empty).unwrap();
    let ok = RunWorkspace::prepare(source.path(), base.path(), 10, "media-stack-10").unwrap();
    assert!(ok.host_root.join("executor/scripts/setup.sh").exists());
}

#[test]
fn prepare_rejects_traversal_project_names_and_missing_source() {
    let source = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    source_tree(source.path());

    for bad in ["../evil", "a/b", "", "/abs"] {
        assert!(
            RunWorkspace::prepare(source.path(), base.path(), 1, bad).is_err(),
            "project name {bad:?} must be rejected"
        );
    }
    // Negative: nothing escaped the runs directory.
    assert!(!base.path().join("evil").exists());
    assert!(!base.path().join("runs").join("a").exists());

    let missing = base.path().join("does-not-exist");
    assert!(RunWorkspace::prepare(&missing, base.path(), 1, "media-stack-1").is_err());
}

#[test]
fn translate_for_bind_rejects_container_paths() {
    let ws = manual_workspace(PathBuf::from("/tmp/base/runs/media-stack-7"));

    // The pinned forbidden transition: a container-only path is never a
    // host bind source.
    let err = translate_for_bind(Path::new("/work/executor/scripts"), &ws)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("/work"),
        "error must name the container path: {err}"
    );
    assert!(translate_for_bind(Path::new("/work"), &ws).is_err());

    // Classification agrees with the rejection.
    assert_eq!(
        classify_path(Path::new("/work/executor/scripts"), &ws),
        PathKind::Container
    );
    assert_eq!(classify_path(Path::new("/workfoo"), &ws), PathKind::Host);
}

#[test]
fn translate_for_bind_accepts_host_and_run_relative_paths() {
    let host_root = PathBuf::from("/tmp/base/runs/media-stack-7");
    let ws = manual_workspace(host_root.clone());

    // Absolute host path inside the run root passes through unchanged.
    let inside = host_root.join("executor/scripts");
    assert_eq!(translate_for_bind(&inside, &ws).unwrap(), inside);
    assert_eq!(classify_path(&inside, &ws), PathKind::RunRoot);

    // Other absolute host paths (media dir, docker socket) stay host paths.
    let media = PathBuf::from("/data/media");
    assert_eq!(translate_for_bind(&media, &ws).unwrap(), media);
    assert_eq!(classify_path(&media, &ws), PathKind::Host);

    // Run-relative paths resolve against the run root (positive) and
    // traversal out of the root is rejected (negative).
    let relative = translate_for_bind(Path::new("executor/scripts"), &ws).unwrap();
    assert_eq!(relative, host_root.join("executor/scripts"));
    assert_eq!(
        classify_path(Path::new("executor/scripts"), &ws),
        PathKind::RunRoot
    );
    assert!(translate_for_bind(Path::new("../escape"), &ws).is_err());
    assert!(translate_for_bind(Path::new(""), &ws).is_err());

    // Absolute traversal: a path literally under the run root whose `..`
    // components escape it after lexical normalization is rejected.
    let escape = host_root.join("../escape");
    assert!(translate_for_bind(&escape, &ws).is_err());
    let deep_escape = Path::new("/tmp/base/runs/media-stack-7/sub/../../escape");
    assert!(translate_for_bind(deep_escape, &ws).is_err());

    // Positive: `..` that stays inside the root resolves to the clean,
    // normalized host path.
    let inside_after_pop = Path::new("/tmp/base/runs/media-stack-7/sub/../executor/scripts");
    assert_eq!(
        translate_for_bind(inside_after_pop, &ws).unwrap(),
        host_root.join("executor/scripts")
    );
}

#[test]
fn destination_policy_rejects_production_path_without_its_environment() {
    let production = Path::new(PRODUCTION_STACK_DIR);

    // Local runs always target the run root: production is forbidden.
    assert!(assert_destination_allowed(production, None).is_err());

    // The production environment accepts only its own stack_dir.
    assert!(assert_destination_allowed(production, Some(PRODUCTION_STACK_DIR)).is_ok());
    assert!(assert_destination_allowed(production, Some("/opt/stacks/other")).is_err());

    // Non-production destinations (run roots) are allowed for local runs.
    let run_root = Path::new("/tmp/base/runs/media-stack-7");
    assert!(assert_destination_allowed(run_root, None).is_ok());

    // Descendants of the production dir are production destinations too:
    // `/opt/stacks/anime2/.env` without an environment must fail, the
    // production environment (supplying exactly that stack_dir) passes,
    // and a different environment is refused.
    let env_file = Path::new("/opt/stacks/anime2/.env");
    assert!(assert_destination_allowed(env_file, None).is_err());
    assert!(assert_destination_allowed(env_file, Some(PRODUCTION_STACK_DIR)).is_ok());
    assert!(assert_destination_allowed(env_file, Some("/opt/stacks/other")).is_err());

    // Lexical normalization: `..` tricks cannot smuggle a descendant in.
    let sneaky = Path::new("/opt/stacks/anime2/../anime2/.env");
    assert!(assert_destination_allowed(sneaky, None).is_err());
    assert!(assert_destination_allowed(sneaky, Some(PRODUCTION_STACK_DIR)).is_ok());

    // Negative control: a sibling prefix is not a descendant.
    assert!(assert_destination_allowed(Path::new("/opt/stacks/anime2-other"), None).is_ok());
}

#[test]
fn bootstrap_outcome_exposes_the_clone_root_for_copy_out() {
    assert_eq!(BootstrapOutcome::Legacy.source_root(), None);

    let root = PathBuf::from("/cache/abc123");
    let outcome = BootstrapOutcome::Scripts {
        scripts: root.join("executor/scripts"),
        root: root.clone(),
        url: "https://example.invalid/repo.git".to_string(),
        git_ref: "develop".to_string(),
        commit: "abc123".to_string(),
    };
    assert_eq!(outcome.source_root(), Some(root));
}

#[cfg(unix)]
#[test]
fn prepare_rejects_symlink_escaping_the_source() {
    let source = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    source_tree(source.path());
    let secret = outside.path().join("secret.txt");
    fs::write(&secret, "outside the source\n").unwrap();
    std::os::unix::fs::symlink(&secret, source.path().join("escape-link")).unwrap();

    // Fail closed: a symlink resolving outside the source aborts the copy
    // instead of smuggling a host path into the workspace.
    let err = RunWorkspace::prepare(source.path(), base.path(), 7, "media-stack-7")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("escape-link"),
        "error must name the link: {err}"
    );
    let copied_link = base.path().join("runs/7-media-stack-7/escape-link");
    assert!(
        !copied_link.exists(),
        "the escaping link must not be copied"
    );

    // Relative escape (`../` out of the source root) fails closed too.
    let source2 = tempfile::tempdir().unwrap();
    source_tree(source2.path());
    std::os::unix::fs::symlink("../outside-secret", source2.path().join("rel-link")).unwrap();
    assert!(RunWorkspace::prepare(source2.path(), base.path(), 8, "media-stack-8").is_err());
    assert!(!base.path().join("runs/8-media-stack-8/rel-link").exists());
}

#[cfg(unix)]
#[test]
fn prepare_preserves_symlink_staying_inside_the_source() {
    let source = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    source_tree(source.path());
    std::os::unix::fs::symlink("provision.yaml", source.path().join("alias.yaml")).unwrap();

    let ws = RunWorkspace::prepare(source.path(), base.path(), 7, "media-stack-7").unwrap();
    let copied = ws.host_root.join("alias.yaml");
    assert!(copied.symlink_metadata().unwrap().file_type().is_symlink());
    assert_eq!(
        fs::read_to_string(&copied).unwrap(),
        "schema: provision/v1\n"
    );
}

#[cfg(unix)]
#[test]
fn prepare_rejects_dangling_symlink_fail_closed() {
    let source = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    source_tree(source.path());
    // Dangling link: the target does not exist, so canonicalization of the
    // link must fail and preparation must fail closed without recreating it.
    std::os::unix::fs::symlink("does-not-exist.txt", source.path().join("dangling-link")).unwrap();

    let err = RunWorkspace::prepare(source.path(), base.path(), 7, "media-stack-7")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("dangling-link"),
        "error must name the link: {err}"
    );
    let copied = base.path().join("runs/7-media-stack-7/dangling-link");
    assert!(
        copied.symlink_metadata().is_err(),
        "the dangling link must not be created in the workspace"
    );
}
