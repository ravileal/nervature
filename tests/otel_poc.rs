//! Task 1 — config do POC OpenTelemetry (RED antes do GREEN).

use nervature::otel_poc::{enabled, endpoint, sampler_ratio};
use std::ffi::OsString;
use std::sync::Mutex;

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn with_env<F: FnOnce()>(key: &str, value: Option<&str>, test: F) {
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let previous: Option<OsString> = std::env::var_os(key);
    match value {
        Some(value) => std::env::set_var(key, value),
        None => std::env::remove_var(key),
    }
    test();
    match previous {
        Some(value) => std::env::set_var(key, value),
        None => std::env::remove_var(key),
    }
}

#[test]
fn opt_in_is_off_by_default_and_on_with_flag() {
    with_env("NERVATURE_OTEL_POC", None, || {
        assert!(!enabled(), "sem opt-in o hub deve seguir como hoje");
    });
    with_env("NERVATURE_OTEL_POC", Some("1"), || {
        assert!(enabled(), "NERVATURE_OTEL_POC=1 deve ligar o POC");
    });
}

#[test]
fn sampler_ratio_defaults_overrides_and_falls_back() {
    with_env("NERVATURE_OTEL_SAMPLE", None, || {
        assert!((sampler_ratio() - 0.01).abs() < f64::EPSILON);
    });
    with_env("NERVATURE_OTEL_SAMPLE", Some("0.5"), || {
        assert!((sampler_ratio() - 0.5).abs() < f64::EPSILON);
    });
    with_env("NERVATURE_OTEL_SAMPLE", Some("lixo"), || {
        assert!(
            (sampler_ratio() - 0.01).abs() < f64::EPSILON,
            "inválido cai no padrão"
        );
    });
}

#[test]
fn span_names_are_wired_in_both_handlers() {
    let source = include_str!("../src/api.rs");
    assert!(source.contains("name = \"nervature.get_trace\""));
    assert!(source.contains("name = \"nervature.ingest_event\""));
}

#[test]
fn endpoint_defaults_and_overrides() {
    with_env("NERVATURE_OTEL_ENDPOINT", None, || {
        assert_eq!(endpoint(), "http://127.0.0.1:4317");
    });
    with_env(
        "NERVATURE_OTEL_ENDPOINT",
        Some("http://jaeger:4317"),
        || {
            assert_eq!(endpoint(), "http://jaeger:4317");
        },
    );
}
