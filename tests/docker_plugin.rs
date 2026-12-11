//! Contract tests for the host-only nginx Docker plugin (T2).
//!
//! The gate has to be explicit: the plugin only becomes writable/recreative when
//! the host nerv runs with `--nginx-host-mode` **and** a Docker socket. Everything
//! else falls back to `NoOpDockerPlugin`, which refuses every operation with the
//! `disabled` error instead of silently touching the host.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use nervature::docker_plugin::{
    apply_bind_conf, host_mode_gate, plugin_for, validate_bind_path, ContainerInfo, DockerControl,
    DockerError, HostDockerPlugin, NoOpDockerPlugin,
};

// ---------------------------------------------------------------------------
// Fake Docker backend: records every call in order and lets each test shape the
// replies. It is the only Docker dependency the plugin logic needs, so the
// ordering contract is measured without a daemon.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct FakeDocker {
    calls: Mutex<Vec<String>>,
    written: Mutex<Vec<(PathBuf, String)>>,
    inspect_reply: Mutex<Option<Result<ContainerInfo, DockerError>>>,
    write_reply: Mutex<Option<Result<(), DockerError>>>,
    recreate_reply: Mutex<Option<Result<(), DockerError>>>,
    exec_replies: Mutex<Vec<Result<bool, DockerError>>>,
}

impl FakeDocker {
    /// Happy path: container found, write ok, both `nginx -t` checks pass.
    fn healthy() -> Arc<Self> {
        Arc::new(Self {
            inspect_reply: Mutex::new(Some(Ok(ContainerInfo {
                id: "cid123".to_string(),
                name: "anime2-nginx-1".to_string(),
                running: true,
            }))),
            write_reply: Mutex::new(Some(Ok(()))),
            recreate_reply: Mutex::new(Some(Ok(()))),
            exec_replies: Mutex::new(vec![Ok(true), Ok(true)]),
            ..Default::default()
        })
    }

    fn with_exec_replies(replies: Vec<Result<bool, DockerError>>) -> Arc<Self> {
        let fake = Self::healthy();
        *fake.exec_replies.lock().unwrap() = replies;
        fake
    }

    fn with_inspect(reply: Result<ContainerInfo, DockerError>) -> Arc<Self> {
        let fake = Self::healthy();
        *fake.inspect_reply.lock().unwrap() = Some(reply);
        fake
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn written(&self) -> Vec<(PathBuf, String)> {
        self.written.lock().unwrap().clone()
    }
}

impl DockerControl for FakeDocker {
    fn inspect<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
    ) -> nervature::docker_plugin::DockerFuture<'a, Result<ContainerInfo, DockerError>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("inspect:{project}/{service}"));
            self.inspect_reply
                .lock()
                .unwrap()
                .clone()
                .unwrap_or(Err(DockerError::Inspect("no reply".to_string())))
        })
    }

    fn write_bind_file<'a>(
        &'a self,
        path: &'a Path,
        content: &'a str,
    ) -> nervature::docker_plugin::DockerFuture<'a, Result<(), DockerError>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("write:{}", path.display()));
            let reply = self.write_reply.lock().unwrap().clone().unwrap_or(Ok(()));
            if reply.is_ok() {
                self.written
                    .lock()
                    .unwrap()
                    .push((path.to_path_buf(), content.to_string()));
            }
            reply
        })
    }

    fn recreate<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
    ) -> nervature::docker_plugin::DockerFuture<'a, Result<(), DockerError>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("recreate:{project}/{service}"));
            self.recreate_reply
                .lock()
                .unwrap()
                .clone()
                .unwrap_or(Ok(()))
        })
    }

    fn exec_ok<'a>(
        &'a self,
        project: &'a str,
        service: &'a str,
        cmd: &'a [&'a str],
    ) -> nervature::docker_plugin::DockerFuture<'a, Result<bool, DockerError>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("exec:{project}/{service}:{}", cmd.join(" ")));
            let mut replies = self.exec_replies.lock().unwrap();
            if replies.is_empty() {
                Err(DockerError::Exec("no reply".to_string()))
            } else {
                replies.remove(0)
            }
        })
    }
}

fn cfg_path() -> PathBuf {
    PathBuf::from("/opt/stacks/anime2/nginx/nginx.generated.conf")
}

fn test_cmd() -> Vec<&'static str> {
    vec!["nginx", "-t"]
}

// ---------------------------------------------------------------------------
// Gate: explicit host mode only.
// ---------------------------------------------------------------------------

#[test]
fn host_mode_gate_requires_both_flags() {
    assert!(
        !host_mode_gate(false, true),
        "socket without --nginx-host-mode must stay disabled"
    );
    assert!(
        !host_mode_gate(true, false),
        "--nginx-host-mode without a socket must stay disabled"
    );
    assert!(host_mode_gate(true, true));
}

#[tokio::test]
async fn noop_refuses_every_operation() {
    let noop = NoOpDockerPlugin;

    assert_eq!(
        noop.inspect("anime2", "nginx").await.unwrap_err(),
        DockerError::Disabled
    );
    assert_eq!(
        noop.write_bind_file(&cfg_path(), "server {}")
            .await
            .unwrap_err(),
        DockerError::Disabled
    );
    assert_eq!(
        noop.recreate("anime2", "nginx").await.unwrap_err(),
        DockerError::Disabled
    );
    assert_eq!(
        noop.exec_ok("anime2", "nginx", &["nginx", "-t"])
            .await
            .unwrap_err(),
        DockerError::Disabled
    );
}

#[tokio::test]
async fn noop_apply_never_reaches_docker() {
    let noop = NoOpDockerPlugin;

    let err = apply_bind_conf(
        &noop,
        "anime2",
        "nginx",
        &cfg_path(),
        "server {}\n",
        &test_cmd(),
    )
    .await
    .unwrap_err();

    assert_eq!(err, DockerError::Disabled);
    assert_eq!(err.code(), "disabled");
}

// ---------------------------------------------------------------------------
// Lifecycle ordering: inspect -> write -> nginx -t -> recreate -> nginx -t.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn apply_writes_and_recreates_in_contract_order() {
    let fake = FakeDocker::healthy();

    apply_bind_conf(
        fake.as_ref(),
        "anime2",
        "nginx",
        &cfg_path(),
        "server {}\n",
        &test_cmd(),
    )
    .await
    .expect("healthy fake must apply");

    assert_eq!(
        fake.calls(),
        vec![
            "inspect:anime2/nginx".to_string(),
            format!("write:{}", cfg_path().display()),
            "exec:anime2/nginx:nginx -t".to_string(),
            "recreate:anime2/nginx".to_string(),
            "exec:anime2/nginx:nginx -t".to_string(),
        ]
    );
    assert_eq!(
        fake.written(),
        vec![(cfg_path(), "server {}\n".to_string())]
    );
}

#[tokio::test]
async fn apply_aborts_before_recreate_when_config_test_fails() {
    let fake = FakeDocker::with_exec_replies(vec![Ok(false), Ok(true)]);

    let err = apply_bind_conf(
        fake.as_ref(),
        "anime2",
        "nginx",
        &cfg_path(),
        "server {}\n",
        &test_cmd(),
    )
    .await
    .unwrap_err();

    assert!(matches!(err, DockerError::ConfigTest(_)), "got {err:?}");
    let calls = fake.calls();
    assert_eq!(
        calls,
        vec![
            "inspect:anime2/nginx".to_string(),
            format!("write:{}", cfg_path().display()),
            "exec:anime2/nginx:nginx -t".to_string(),
        ],
        "recreate must not happen after a failed config test"
    );
    assert!(!calls.iter().any(|c| c.starts_with("recreate:")));
}

#[tokio::test]
async fn apply_aborts_before_write_when_container_is_missing() {
    let fake = FakeDocker::with_inspect(Err(DockerError::NotFound {
        project: "anime2".to_string(),
        service: "nginx".to_string(),
    }));

    let err = apply_bind_conf(
        fake.as_ref(),
        "anime2",
        "nginx",
        &cfg_path(),
        "server {}\n",
        &test_cmd(),
    )
    .await
    .unwrap_err();

    assert!(matches!(err, DockerError::NotFound { .. }), "got {err:?}");
    assert_eq!(
        fake.calls(),
        vec!["inspect:anime2/nginx".to_string()],
        "a missing container must stop before writing the conf"
    );
    assert!(fake.written().is_empty());
}

#[tokio::test]
async fn apply_aborts_before_recreate_when_write_fails() {
    let fake = FakeDocker::healthy();
    *fake.write_reply.lock().unwrap() = Some(Err(DockerError::Write("disk full".into())));

    let err = apply_bind_conf(
        fake.as_ref(),
        "anime2",
        "nginx",
        &cfg_path(),
        "server {}\n",
        &test_cmd(),
    )
    .await
    .unwrap_err();

    assert!(matches!(err, DockerError::Write(_)), "got {err:?}");
    let calls = fake.calls();
    assert!(!calls.iter().any(|c| c.starts_with("exec:")));
    assert!(!calls.iter().any(|c| c.starts_with("recreate:")));
}

#[tokio::test]
async fn apply_aborts_when_post_recreate_config_test_fails() {
    let fake = FakeDocker::with_exec_replies(vec![Ok(true), Ok(false)]);

    let err = apply_bind_conf(
        fake.as_ref(),
        "anime2",
        "nginx",
        &cfg_path(),
        "server {}\n",
        &test_cmd(),
    )
    .await
    .unwrap_err();

    assert!(matches!(err, DockerError::ConfigTest(_)), "got {err:?}");
    assert!(fake.calls().iter().any(|c| c.starts_with("recreate:")));
}

// ---------------------------------------------------------------------------
// Bind path confinement: the plugin writes only inside declared roots.
// ---------------------------------------------------------------------------

#[test]
fn validate_bind_path_accepts_paths_under_declared_roots() {
    let roots = vec![PathBuf::from("/opt/stacks/anime2/nginx")];

    assert!(validate_bind_path(&cfg_path(), &roots).is_ok());
    assert!(validate_bind_path(
        Path::new("/opt/stacks/anime2/nginx/conf.d/site.conf"),
        &roots
    )
    .is_ok());
}

#[test]
fn validate_bind_path_rejects_relative_and_escaping_paths() {
    let roots = vec![PathBuf::from("/opt/stacks/anime2/nginx")];

    assert!(matches!(
        validate_bind_path(Path::new("nginx.generated.conf"), &roots),
        Err(DockerError::PathNotAllowed(_))
    ));
    assert!(matches!(
        validate_bind_path(Path::new("/etc/passwd"), &roots),
        Err(DockerError::PathNotAllowed(_))
    ));
    assert!(matches!(
        validate_bind_path(
            Path::new("/opt/stacks/anime2/nginx/../../evil.conf"),
            &roots
        ),
        Err(DockerError::PathNotAllowed(_))
    ));
    assert!(matches!(
        validate_bind_path(Path::new("/opt/stacks/anime2/nginx2/x.conf"), &roots),
        Err(DockerError::PathNotAllowed(_))
    ));
    // The root directory itself is not a writable file target.
    assert!(matches!(
        validate_bind_path(Path::new("/opt/stacks/anime2/nginx"), &roots),
        Err(DockerError::PathNotAllowed(_))
    ));
}

#[test]
fn validate_bind_path_without_roots_rejects_everything() {
    assert!(matches!(
        validate_bind_path(&cfg_path(), &[]),
        Err(DockerError::PathNotAllowed(_))
    ));
}

// ---------------------------------------------------------------------------
// Selection: the host plugin is only reachable through the explicit gate.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn selection_falls_back_to_noop_without_host_mode() {
    let docker = bollard::Docker::connect_with_local_defaults()
        .expect("build a lazy docker client (no connection is made)");

    // host_mode off: even with a socket/client, operations must stay disabled.
    let plugin = plugin_for(
        false,
        Some(docker),
        vec![PathBuf::from("/opt/stacks/anime2/nginx")],
    );
    assert_eq!(
        plugin.recreate("anime2", "nginx").await.unwrap_err(),
        DockerError::Disabled
    );

    // host_mode on but no socket/client: still disabled.
    let plugin = plugin_for(true, None, vec![PathBuf::from("/opt/stacks/anime2/nginx")]);
    assert_eq!(
        plugin
            .write_bind_file(&cfg_path(), "server {}")
            .await
            .unwrap_err(),
        DockerError::Disabled
    );
}

#[tokio::test]
async fn host_plugin_refuses_bind_path_outside_roots() {
    let docker = bollard::Docker::connect_with_local_defaults()
        .expect("build a lazy docker client (no connection is made)");
    let plugin = HostDockerPlugin::new(docker, vec![PathBuf::from("/opt/stacks/anime2/nginx")]);

    let err = plugin
        .write_bind_file(Path::new("/etc/passwd"), "root:x:0:0")
        .await
        .unwrap_err();

    assert!(matches!(err, DockerError::PathNotAllowed(_)), "got {err:?}");
}

#[test]
fn docker_error_codes_are_stable() {
    assert_eq!(DockerError::Disabled.code(), "disabled");
    assert_eq!(
        DockerError::NotFound {
            project: "p".into(),
            service: "s".into()
        }
        .code(),
        "not_found"
    );
    assert_eq!(
        DockerError::PathNotAllowed("/x".into()).code(),
        "path_not_allowed"
    );
    assert_eq!(
        DockerError::ConfigTest("x".into()).code(),
        "config_test_failed"
    );
    assert_eq!(DockerError::Write("x".into()).code(), "write_failed");
    assert_eq!(DockerError::Recreate("x".into()).code(), "recreate_failed");
}
