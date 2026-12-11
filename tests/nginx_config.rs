//! Versioned `nginx` block of `.event-hub.json`/`.yml` (Task 1): parse, defaults, propagation to
//! `EventsConfig` and validation. A file written before the block existed must stay valid, and an
//! inert/incomplete block must never be silently accepted in `host-docker` mode.

use nervature::repo_config;
use nervature::routes::{EventsConfig, NginxConfig, NginxMode};

const VALID_BLOCK: &str = r#"{
  "mode": "host-docker",
  "instances": [
    {
      "name": "anime2",
      "compose_project": "anime2",
      "service": "nginx",
      "config_path": "/opt/stacks/anime2/nginx/nginx.generated.conf",
      "health_url": "http://127.0.0.1:8090/healthz"
    }
  ],
  "render": {
    "stack": "/opt/stacks/anime2",
    "player": "anime2",
    "lan_domain": "ravipc-cachy.local",
    "vpn_domain": "vpn.ravipc-cachy.local",
    "netns": "anime2",
    "name_prefix": "anime2",
    "headless": true
  }
}"#;

fn nginx_only(block: &str) -> repo_config::RepoConfigFile {
    let json = format!(r#"{{"version":1,"namespace":"a","nginx":{block}}}"#);
    repo_config::parse(&json).expect("config should parse")
}

fn validation_error(block: &str) -> String {
    let cfg = nginx_only(block);
    repo_config::validate(&cfg, "a")
        .expect_err("config should be rejected")
        .to_string()
}

/// Replaces the single instance of `VALID_BLOCK` with a mutated one, keeping mode/render valid.
fn block_with_instance(instance: &str) -> String {
    let render = r#""render":{"stack":"/opt/stacks/anime2","player":"anime2","lan_domain":"lan.local","vpn_domain":"vpn.local","netns":"anime2","name_prefix":"anime2","headless":false}"#;
    format!(r#"{{"mode":"host-docker","instances":[{instance}],{render}}}"#)
}

const GOOD_INSTANCE: &str = r#"{"name":"anime2","compose_project":"anime2","service":"nginx","config_path":"/opt/stacks/anime2/nginx/nginx.generated.conf","health_url":"http://127.0.0.1:8090/healthz"}"#;

#[test]
fn legacy_config_without_nginx_stays_valid() {
    let json = r#"{
      "version": 1,
      "namespace": "anime2",
      "topics": { "anime.downloaded": { "subscribers": [] } }
    }"#;
    let cfg = repo_config::parse(json).expect("legacy config must parse");
    repo_config::validate(&cfg, "anime2").expect("legacy config must validate");

    let events = repo_config::to_events_config(&cfg);
    assert_eq!(
        events.nginx.mode,
        NginxMode::Container,
        "absent block must default to the current container owner"
    );
    assert!(events.nginx.instances.is_empty());
    assert!(events.nginx.remote.is_none());
    assert!(!events.nginx.render.headless);
    assert!(events.nginx.render.stack.is_empty());
}

#[test]
fn nginx_block_parses_and_reaches_events_config() {
    let json = format!(r#"{{"version":1,"namespace":"anime2","nginx":{VALID_BLOCK}}}"#);
    let cfg = repo_config::parse(&json).expect("block must parse");

    assert_eq!(cfg.nginx.mode, NginxMode::HostDocker);
    assert_eq!(cfg.nginx.instances.len(), 1);
    let inst = &cfg.nginx.instances[0];
    assert_eq!(inst.name, "anime2");
    assert_eq!(inst.compose_project, "anime2");
    assert_eq!(inst.service, "nginx");
    assert_eq!(
        inst.config_path,
        "/opt/stacks/anime2/nginx/nginx.generated.conf"
    );
    assert_eq!(inst.health_url, "http://127.0.0.1:8090/healthz");
    assert_eq!(cfg.nginx.render.stack, "/opt/stacks/anime2");
    assert_eq!(cfg.nginx.render.player, "anime2");
    assert_eq!(cfg.nginx.render.lan_domain, "ravipc-cachy.local");
    assert_eq!(cfg.nginx.render.vpn_domain, "vpn.ravipc-cachy.local");
    assert_eq!(cfg.nginx.render.netns, "anime2");
    assert_eq!(cfg.nginx.render.name_prefix, "anime2");
    assert!(cfg.nginx.render.headless);

    repo_config::validate(&cfg, "anime2").expect("valid block must validate");
    let events = repo_config::to_events_config(&cfg);
    assert_eq!(
        events.nginx, cfg.nginx,
        "block must be propagated verbatim to EventsConfig"
    );
    events
        .validate()
        .expect("propagated block must pass the boot check");
}

#[test]
fn nginx_defaults_match_the_struct_default() {
    let default = NginxConfig::default();
    assert_eq!(default.mode, NginxMode::Container);
    assert!(default.instances.is_empty());
    assert!(default.remote.is_none());
    assert!(!default.render.headless);
    assert!(
        default.validate().is_ok(),
        "absent/empty block is inert and must not block boot"
    );
}

#[test]
fn unknown_mode_is_rejected_at_parse() {
    // Fail closed at parse time: an unknown mode never reaches validation with a defaulted owner.
    for mode in ["host", "remote", "HOST-DOCKER", ""] {
        let json = format!(
            r#"{{"version":1,"namespace":"a","nginx":{{"mode":"{mode}","instances":[]}}}}"#
        );
        let err = repo_config::parse(&json)
            .expect_err("unknown mode must be rejected")
            .to_string();
        assert!(
            err.contains("mode") || err.contains("host-docker"),
            "mode {mode:?}: {err}"
        );
    }
}

#[test]
fn unknown_field_in_nginx_block_is_rejected() {
    let block = r#"{"mode":"container","token":"literal-secret"}"#;
    let json = format!(r#"{{"version":1,"namespace":"a","nginx":{block}}}"#);
    let err = repo_config::parse(&json).expect_err("unknown field must be rejected");
    assert!(
        err.to_string().contains("unknown") || err.to_string().contains("token"),
        "message: {err}"
    );
}

#[test]
fn host_docker_without_instances_is_rejected() {
    let block = r#"{"mode":"host-docker","render":{"stack":"/opt/stacks/anime2","player":"anime2","lan_domain":"lan.local","vpn_domain":"vpn.local","netns":"anime2","name_prefix":"anime2","headless":false}}"#;
    let err = validation_error(block);
    assert!(err.contains("nginx"), "message: {err}");
    assert!(err.contains("instance"), "message: {err}");
}

#[test]
fn invalid_instance_names_are_rejected() {
    let long = "a".repeat(64);
    for name in ["Anime2", "with space", "", "émédia", long.as_str(), "a/b"] {
        let instance = format!(
            r#"{{"name":"{name}","compose_project":"anime2","service":"nginx","config_path":"/opt/stacks/anime2/nginx/nginx.generated.conf","health_url":"http://127.0.0.1:8090/healthz"}}"#
        );
        let err = validation_error(&block_with_instance(&instance));
        assert!(err.contains("name"), "name {name:?}: {err}");
    }
}

#[test]
fn duplicate_instance_names_are_rejected() {
    let block = block_with_instance(&format!("{GOOD_INSTANCE},{GOOD_INSTANCE}"));
    let err = validation_error(&block);
    assert!(err.contains("duplicate"), "message: {err}");
}

#[test]
fn relative_or_unsafe_config_paths_are_rejected() {
    // The NUL byte cannot even travel through JSON, so it is measured on the helper directly.
    assert!(!nervature::routes::nginx_config_path_valid("/opt/x\0y"));
    assert!(nervature::routes::nginx_config_path_valid(
        "/opt/stacks/anime2/nginx/nginx.generated.conf"
    ));
    for path in [
        "relative/nginx.conf",
        "",
        "/",
        "/opt/../etc/nginx/nginx.conf",
    ] {
        let instance = format!(
            r#"{{"name":"anime2","compose_project":"anime2","service":"nginx","config_path":"{path}","health_url":"http://127.0.0.1:8090/healthz"}}"#
        );
        let err = validation_error(&block_with_instance(&instance));
        assert!(err.contains("config_path"), "path {path:?}: {err}");
    }
}

#[test]
fn empty_or_non_http_health_url_is_rejected() {
    for url in ["", "ftp://127.0.0.1/healthz", "127.0.0.1:8090/healthz"] {
        let instance = format!(
            r#"{{"name":"anime2","compose_project":"anime2","service":"nginx","config_path":"/opt/stacks/anime2/nginx/nginx.generated.conf","health_url":"{url}"}}"#
        );
        let err = validation_error(&block_with_instance(&instance));
        assert!(err.contains("health_url"), "url {url:?}: {err}");
    }
}

#[test]
fn empty_compose_project_or_service_is_rejected() {
    for (project, service) in [("", "nginx"), ("anime2", "")] {
        let instance = format!(
            r#"{{"name":"anime2","compose_project":"{project}","service":"{service}","config_path":"/opt/stacks/anime2/nginx/nginx.generated.conf","health_url":"http://127.0.0.1:8090/healthz"}}"#
        );
        let err = validation_error(&block_with_instance(&instance));
        assert!(
            err.contains("compose_project") || err.contains("service"),
            "project {project:?} service {service:?}: {err}"
        );
    }
}

#[test]
fn remote_nerv_mode_requires_a_remote_block() {
    let block = r#"{"mode":"remote-nerv"}"#;
    let err = validation_error(block);
    assert!(err.contains("remote"), "message: {err}");
}

#[test]
fn remote_block_requires_exactly_one_target() {
    // Neither target: unusable.
    let err = validation_error(r#"{"mode":"remote-nerv","remote":{}}"#);
    assert!(err.contains("remote"), "message: {err}");

    // Both targets: ambiguous, refused instead of silently preferring one.
    let err = validation_error(
        r#"{"mode":"remote-nerv","remote":{"peer_name":"anime2","base_url":"http://10.0.0.2:8097"}}"#,
    );
    assert!(err.contains("remote"), "message: {err}");

    // A single target is valid in both flavours.
    repo_config::validate(
        &nginx_only(r#"{"mode":"remote-nerv","remote":{"peer_name":"anime2"}}"#),
        "a",
    )
    .expect("peer_name alone must be valid");
    repo_config::validate(
        &nginx_only(r#"{"mode":"remote-nerv","remote":{"base_url":"http://10.0.0.2:8097"}}"#),
        "a",
    )
    .expect("base_url alone must be valid");
}

#[test]
fn remote_base_url_must_be_http() {
    let err = validation_error(r#"{"mode":"remote-nerv","remote":{"base_url":"not a url"}}"#);
    assert!(err.contains("base_url"), "message: {err}");
}

#[test]
fn host_docker_requires_the_render_inputs_from_the_schema() {
    // No implicit `.env`: host-docker cannot render with an empty/missing input.
    let render = r#""render":{"stack":"/opt/stacks/anime2","player":"","lan_domain":"lan.local","vpn_domain":"vpn.local","netns":"anime2","name_prefix":"anime2","headless":false}"#;
    let block = format!(r#"{{"mode":"host-docker","instances":[{GOOD_INSTANCE}],{render}}}"#);
    let err = validation_error(&block);
    assert!(err.contains("player"), "message: {err}");

    let render = r#""render":{"stack":"relative/stack","player":"anime2","lan_domain":"lan.local","vpn_domain":"vpn.local","netns":"anime2","name_prefix":"anime2","headless":false}"#;
    let block = format!(r#"{{"mode":"host-docker","instances":[{GOOD_INSTANCE}],{render}}}"#);
    let err = validation_error(&block);
    assert!(err.contains("stack"), "message: {err}");
}

#[test]
fn container_mode_does_not_require_instances_or_render() {
    // Compatibility mode: setup.sh keeps ownership; the hub only reports drift when it knows
    // an instance. An empty block must stay inert.
    repo_config::validate(&nginx_only(r#"{"mode":"container"}"#), "a")
        .expect("container mode with no instance must be valid");
}

#[test]
fn events_config_validate_also_checks_the_nginx_block() {
    let mut events: EventsConfig =
        serde_json::from_str(r#"{"producers":{},"topics":{}}"#).expect("config");
    assert!(events.nginx.validate().is_ok(), "absent block is inert");

    events.nginx = NginxConfig {
        mode: NginxMode::RemoteNerv,
        ..NginxConfig::default()
    };
    let err = events
        .validate()
        .expect_err("remote-nerv without target must fail the boot check");
    assert!(err.contains("remote"), "message: {err}");
}

#[test]
fn nginx_only_file_is_not_a_provisioning_section() {
    // Owned by the plugin, not by provisioning: an nginx-only file must never enter
    // `provision::aplicar` (an mdns-only file behaves the same way).
    let cfg = nginx_only(VALID_BLOCK);
    let events = repo_config::to_events_config(&cfg);
    assert!(!events.has_declarative_section());
}

#[test]
fn yaml_block_parses_too() {
    let yaml =
        "version: 1\nnamespace: a\nnginx:\n  mode: remote-nerv\n  remote:\n    peer_name: anime2\n";
    let cfg = repo_config::parse(yaml).expect("yaml block must parse");
    repo_config::validate(&cfg, "a").expect("yaml block must validate");
    assert_eq!(cfg.nginx.mode, NginxMode::RemoteNerv);
    assert_eq!(
        cfg.nginx
            .remote
            .as_ref()
            .and_then(|r| r.peer_name.as_deref()),
        Some("anime2")
    );
}

#[test]
fn mode_serializes_kebab_case() {
    // Fixed wire names: CLI/API (`--peer`, status payloads) rely on these exact strings.
    for (mode, wire) in [
        (NginxMode::HostDocker, "host-docker"),
        (NginxMode::Container, "container"),
        (NginxMode::RemoteNerv, "remote-nerv"),
    ] {
        assert_eq!(serde_json::to_value(mode).unwrap(), serde_json::json!(wire));
    }
}
