//! Task 1 — config, resource e spans comportamentais do POC OpenTelemetry.

use axum::body::Body;
use axum::http::{Method, Request};
use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh;
use nervature::otel::{
    configure, enabled, endpoint, executor_span, inject_current, resolve_enabled, resolve_endpoint,
    resolve_sample, resource_service_name, sampler_ratio, service_name, traceparent_flags,
    traceparent_pair,
};
use opentelemetry::propagation::{Extractor, Injector};
use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use sqlx::SqlitePool;
use std::collections::HashMap;
use std::ffi::OsString;
use std::sync::{Arc, Mutex};
use tower::ServiceExt;
use tracing::subscriber::with_default;
use tracing_opentelemetry::{OpenTelemetryLayer, OpenTelemetrySpanExt};
use tracing_subscriber::{
    layer::Context, layer::SubscriberExt, registry::LookupSpan, Layer, Registry,
};

static ENV_LOCK: Mutex<()> = Mutex::new(());
static OTEL_STATE_LOCK: Mutex<()> = Mutex::new(());

fn with_envs<F: FnOnce()>(pairs: &[(&str, Option<&str>)], test: F) {
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let previous: Vec<(&str, Option<OsString>)> = pairs
        .iter()
        .map(|(key, _)| (*key, std::env::var_os(key)))
        .collect();
    for (key, value) in pairs {
        match value {
            Some(value) => std::env::set_var(key, value),
            None => std::env::remove_var(key),
        }
    }
    test();
    for (key, value) in previous {
        match value {
            Some(value) => std::env::set_var(key, value),
            None => std::env::remove_var(key),
        }
    }
}

fn with_env<F: FnOnce()>(key: &str, value: Option<&str>, test: F) {
    with_envs(&[(key, value)], test);
}

/// Serializa os testes que mexem no estado global do OTel.
fn with_state_lock<F: FnOnce()>(test: F) {
    let _lock = OTEL_STATE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    test();
}

#[test]
fn opt_in_is_off_by_default_and_on_with_flag() {
    with_env("NERVATURE_OTEL_POC", None, || {
        assert!(
            !resolve_enabled(false),
            "sem opt-in o hub deve seguir como hoje"
        );
    });
    with_env("NERVATURE_OTEL_POC", Some("1"), || {
        assert!(
            resolve_enabled(false),
            "NERVATURE_OTEL_POC=1 deve ligar o POC"
        );
        assert!(resolve_enabled(true), "flag liga independente do env");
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
    with_env("NERVATURE_OTEL_SAMPLE", Some("-0.1"), || {
        assert!(
            (sampler_ratio() - 0.01).abs() < f64::EPSILON,
            "fora de [0,1] cai no padrão"
        );
    });
    with_env("NERVATURE_OTEL_SAMPLE", Some("1.5"), || {
        assert!(
            (sampler_ratio() - 0.01).abs() < f64::EPSILON,
            "fora de [0,1] cai no padrão"
        );
    });
}

#[test]
fn service_name_is_canonical() {
    assert_eq!(service_name(), "nervature");
    assert_eq!(
        resource_service_name().as_deref(),
        Some("nervature"),
        "o atributo service.name real do Resource deve ser nervature"
    );
}

#[test]
fn endpoint_follows_standard_env_with_nervature_fallback() {
    with_envs(
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", None),
            ("NERVATURE_OTEL_ENDPOINT", None),
        ],
        || {
            assert!(
                endpoint().is_none(),
                "sem override o SDK deve usar o default"
            );
        },
    );
    with_envs(
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", None),
            ("NERVATURE_OTEL_ENDPOINT", Some("http://nervature:4317")),
        ],
        || {
            assert_eq!(endpoint().as_deref(), Some("http://nervature:4317"));
        },
    );
    with_envs(
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", Some("http://standard:4317")),
            ("NERVATURE_OTEL_ENDPOINT", None),
        ],
        || {
            assert_eq!(endpoint().as_deref(), Some("http://standard:4317"));
        },
    );
    with_envs(
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", Some("   ")),
            ("NERVATURE_OTEL_ENDPOINT", Some("\t")),
        ],
        || {
            assert!(
                endpoint().is_none(),
                "endpoint em branco não pode virar override"
            );
        },
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SpanEvent {
    New,
    Enter,
    Close,
}

#[derive(Clone, Copy, Debug)]
struct Observed {
    name: &'static str,
    event: SpanEvent,
    at: std::time::Instant,
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<Observed>>>);

impl<S> Layer<S> for Capture
where
    S: tracing::Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        _id: &tracing::Id,
        _ctx: Context<'_, S>,
    ) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Observed {
                name: attrs.metadata().name(),
                event: SpanEvent::New,
                at: std::time::Instant::now(),
            });
    }

    fn on_enter(&self, id: &tracing::Id, ctx: Context<'_, S>) {
        let name = ctx
            .span(id)
            .map(|span| span.metadata().name())
            .unwrap_or("unknown");
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Observed {
                name,
                event: SpanEvent::Enter,
                at: std::time::Instant::now(),
            });
    }

    fn on_close(&self, id: tracing::Id, ctx: Context<'_, S>) {
        let name = ctx
            .span(&id)
            .map(|span| span.metadata().name())
            .unwrap_or("unknown");
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Observed {
                name,
                event: SpanEvent::Close,
                at: std::time::Instant::now(),
            });
    }
}

fn state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

async fn call_instrumented_routes() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = db::init(dir.path().join("otel.db").to_str().expect("path"))
        .await
        .expect("db");
    let app = api::router(state(pool));

    let trace = Request::builder()
        .uri("/trace?tvdb=1")
        .body(Body::empty())
        .expect("request");
    let _ = app.clone().oneshot(trace).await;

    let ingest = Request::builder()
        .method(Method::POST)
        .uri("/events/probe")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"text":"probe"}"#))
        .expect("request");
    let _ = app.oneshot(ingest).await;
}

fn captured_events() -> Vec<Observed> {
    let capture = Capture::default();
    let subscriber = Registry::default().with(capture.clone());
    with_default(subscriber, || {
        let runtime = tokio::runtime::Runtime::new().expect("runtime de teste");
        runtime.block_on(async { call_instrumented_routes().await });
    });
    let events = capture.0.lock().unwrap_or_else(|p| p.into_inner()).clone();
    events
}

fn assert_full_duration(events: &[Observed], name: &'static str) {
    let opened = events
        .iter()
        .find(|event| event.name == name && event.event == SpanEvent::New)
        .unwrap_or_else(|| panic!("span {name} não foi aberto: {events:?}"));
    let closed = events
        .iter()
        .find(|event| event.name == name && event.event == SpanEvent::Close)
        .unwrap_or_else(|| panic!("span {name} não foi fechado: {events:?}"));
    let duration = closed.at.duration_since(opened.at);
    eprintln!("span {name} duração observada: {duration:?}");
    assert!(closed.at > opened.at, "close anterior ao open de {name}");
    assert!(
        duration > std::time::Duration::from_micros(100),
        "span {name} durou menos que o trabalho do handler: {duration:?}"
    );
}

fn assert_entered(events: &[Observed], name: &'static str) {
    assert!(
        events
            .iter()
            .any(|event| event.name == name && event.event == SpanEvent::Enter),
        "span {name} nunca foi entered (logs/filhos não seriam parented): {events:?}"
    );
}

fn canonical_events(events: &[Observed]) -> Vec<&Observed> {
    events
        .iter()
        .filter(|event| event.name.starts_with("nervature."))
        .collect()
}

#[test]
fn no_spans_are_emitted_when_poc_is_off() {
    with_state_lock(|| {
        configure(false, None, 1.0).expect("configure");
        let events = captured_events();
        let canonical = canonical_events(&events);
        assert!(
            canonical.is_empty(),
            "sem opt-in não pode emitir spans nervature.*: {canonical:?}"
        );
        assert!(
            executor_span("echo").is_none(),
            "sem opt-in não há span do executor"
        );
        with_client_span(|_span| {
            assert!(
                traceparent_pair().is_none(),
                "sem opt-in não pode haver par de traceparent"
            );
        });
    });
}

struct MapInjector<'a>(&'a mut HashMap<String, String>);

impl Injector for MapInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.to_ascii_lowercase(), value);
    }
}

struct MapExtractor<'a>(&'a HashMap<String, String>);

impl Extractor for MapExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(&key.to_ascii_lowercase()).map(String::as_str)
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(String::as_str).collect()
    }
}

fn with_client_span<F: FnOnce(&tracing::Span)>(f: F) {
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOn)
        .build();
    let layer = OpenTelemetryLayer::new(provider.tracer("otel-poc-test"));
    with_default(Registry::default().with(layer), || {
        let span = tracing::info_span!("nervature.proxy.client");
        let _entered = span.enter();
        f(&span);
    });
}

#[test]
fn otel_on_spans_and_traceparent() {
    let _lock = OTEL_STATE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    // ANTES: sem configure(true) o propagator global é noop — nenhum traceparent é emitido.
    with_client_span(|_span| {
        let mut map = HashMap::new();
        inject_current(&mut MapInjector(&mut map));
        assert!(
            map.get("traceparent").is_none(),
            "sem propagator não pode haver traceparent: {map:?}"
        );
    });

    // DEPOIS: configure(true) com opt-in instala o TraceContextPropagator.
    let runtime = tokio::runtime::Runtime::new().expect("runtime para o exporter SQLite");
    let _runtime_guard = runtime.enter();
    let guard = configure(true, None, 1.0)
        .expect("configure do POC")
        .expect("guard do POC");
    // Acionar o runtime: o writer precisa estar escalado para responder ao ACK do shutdown.
    runtime.block_on(async { tokio::task::yield_now().await });
    assert!(enabled());

    let executor = executor_span("echo").expect("span do executor com opt-in");
    assert_eq!(
        executor.metadata().map(|meta| meta.name()),
        Some("nervature.executor.run")
    );
    {
        let _entered = executor.enter();
        let (trace_id, span_id) = traceparent_pair().expect("par com opt-in");
        assert_eq!(trace_id.len(), 32, "trace_id W3C inválido: {trace_id}");
        assert_eq!(span_id.len(), 16, "span_id W3C inválido: {span_id}");
        assert!(trace_id.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(span_id.chars().all(|c| c.is_ascii_hexdigit()));
        let own = executor.context();
        let own_span = own.span();
        let own_context = own_span.span_context();
        assert_eq!(trace_id, own_context.trace_id().to_string());
        assert_eq!(span_id, own_context.span_id().to_string());
        assert_eq!(traceparent_flags(), Some(1), "sampler 1.0 deve marcar 01");
    }
    drop(executor);

    // Sampler AlwaysOff: IDs válidos, mas flags 00 — o container não pode ser dito "sampled".
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOff)
        .build();
    let layer = OpenTelemetryLayer::new(provider.tracer("unsampled-test"));
    with_default(Registry::default().with(layer), || {
        let span = tracing::info_span!("nervature.executor.run");
        let _entered = span.enter();
        assert_eq!(traceparent_flags(), Some(0), "não amostrado deve marcar 00");
    });

    let events = captured_events();
    assert_full_duration(&events, "nervature.get_trace");
    assert_full_duration(&events, "nervature.ingest_event");
    assert_entered(&events, "nervature.get_trace");
    assert_entered(&events, "nervature.ingest_event");

    with_client_span(|span| {
        let span_context = span.context().span().span_context().clone();
        let trace_id = span_context.trace_id().to_string();
        let span_id = span_context.span_id().to_string();

        let mut map = HashMap::new();
        inject_current(&mut MapInjector(&mut map));
        let traceparent = map
            .get("traceparent")
            .unwrap_or_else(|| panic!("traceparent ausente: {map:?}"));
        assert!(
            traceparent.contains(&trace_id),
            "trace_id do client ausente no traceparent: {traceparent}"
        );

        let extracted = opentelemetry::global::get_text_map_propagator(|propagator| {
            propagator.extract(&MapExtractor(&map))
        });
        let extracted_span = extracted.span();
        let extracted_context = extracted_span.span_context();
        assert_eq!(extracted_context.trace_id().to_string(), trace_id);
        assert_eq!(
            extracted_context.span_id().to_string(),
            span_id,
            "o parent_id extraído deve ser o span_id do client"
        );
        assert!(
            !traceparent.contains("00000000000000000000000000000000"),
            "trace_id inválido no traceparent: {traceparent}"
        );
    });
    drop(guard);

    // DEPOIS do drop: o propagator volta a noop e nenhum header vaza para outro dono.
    with_client_span(|_span| {
        let mut map = HashMap::new();
        inject_current(&mut MapInjector(&mut map));
        assert!(
            map.get("traceparent").is_none(),
            "drop do guard deve restaurar o propagator noop: {map:?}"
        );
    });
}

#[test]
fn flags_win_over_env_for_enabled_endpoint_and_sample() {
    with_envs(
        &[
            ("NERVATURE_OTEL_POC", Some("0")),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", Some("http://env:4317")),
            ("NERVATURE_OTEL_SAMPLE", Some("0.7")),
        ],
        || {
            assert!(resolve_enabled(true), "flag --otel-enabled vence env=0");
            assert!(!resolve_enabled(false), "env=0 não liga sozinho");
            assert_eq!(
                resolve_endpoint(Some("http://flag:4317")).as_deref(),
                Some("http://flag:4317")
            );
            assert_eq!(
                resolve_endpoint(None).as_deref(),
                Some("http://env:4317"),
                "sem flag o env é usado"
            );
            assert!((resolve_sample(Some("0.2")) - 0.2).abs() < f64::EPSILON);
            assert!((resolve_sample(None) - 0.7).abs() < f64::EPSILON);
            assert!(
                (resolve_sample(Some("lixo")) - 0.7).abs() < f64::EPSILON,
                "flag inválida é ignorada e o env válido assume"
            );
        },
    );
    with_env("NERVATURE_OTEL_SAMPLE", None, || {
        assert!(
            (resolve_sample(Some("lixo")) - 0.01).abs() < f64::EPSILON,
            "sem env válido, flag inválida cai no padrão"
        );
    });
}

#[test]
fn configure_false_installs_neither_propagator_nor_state() {
    let _lock = OTEL_STATE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    opentelemetry::global::set_text_map_propagator(
        opentelemetry::trace::noop::NoopTextMapPropagator::new(),
    );
    assert!(configure(false, None, 1.0).expect("configure").is_none());
    assert!(!enabled());
    with_client_span(|_span| {
        let mut map = HashMap::new();
        inject_current(&mut MapInjector(&mut map));
        assert!(
            map.get("traceparent").is_none(),
            "configure(false) não pode instalar propagator: {map:?}"
        );
    });
}

#[test]
fn configure_false_preserves_caller_propagator() {
    let _lock = OTEL_STATE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
    assert!(configure(false, None, 1.0).expect("configure").is_none());
    with_client_span(|_span| {
        let mut map = HashMap::new();
        inject_current(&mut MapInjector(&mut map));
        assert!(
            map.get("traceparent").is_some(),
            "configure(false) não pode substituir o propagator instalado pelo chamador: {map:?}"
        );
    });
    opentelemetry::global::set_text_map_propagator(
        opentelemetry::trace::noop::NoopTextMapPropagator::new(),
    );
}
