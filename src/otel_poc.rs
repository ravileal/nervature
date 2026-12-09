//! POC OpenTelemetry — config opt-in e provider OTLP gRPC (spike descartável).

use opentelemetry::trace::TracerProvider as _;
use opentelemetry::Key;
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use opentelemetry_sdk::Resource;
use tracing_opentelemetry::{OpenTelemetryLayer, OpenTelemetrySpanExt};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer as _};

pub const DEFAULT_SAMPLE: f64 = 0.01;
pub const SERVICE_NAME: &str = "nervature";

/// Opt-in: `NERVATURE_OTEL_POC=1`. Com a variável ausente, nada muda no hub.
pub fn enabled() -> bool {
    std::env::var("NERVATURE_OTEL_POC")
        .map(|value| value == "1")
        .unwrap_or(false)
}

/// Razão do sampler head-based; `NERVATURE_OTEL_SAMPLE` sobrepõe o padrão.
/// Valores inválidos ou fora de [0,1] caem no padrão.
pub fn sampler_ratio() -> f64 {
    std::env::var("NERVATURE_OTEL_SAMPLE")
        .ok()
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|ratio| (0.0..=1.0).contains(ratio))
        .unwrap_or(DEFAULT_SAMPLE)
}

/// Endpoint OTLP: variável padrão do SDK tem precedência; `NERVATURE_OTEL_ENDPOINT`
/// é fallback. `None` deixa o SDK usar o próprio default (sem `with_endpoint`).
pub fn endpoint() -> Option<String> {
    std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .ok()
        .or_else(|| std::env::var("NERVATURE_OTEL_ENDPOINT").ok())
        .filter(|value| !value.trim().is_empty())
}

pub fn service_name() -> &'static str {
    SERVICE_NAME
}

/// Resource exatamente como instalado por `init()`; usado também no teste comportamental.
fn resource() -> Resource {
    Resource::builder()
        .with_service_name(service_name())
        .build()
}

/// Valor real do atributo `service.name` no `Resource`, para teste comportamental.
pub fn resource_service_name() -> Option<String> {
    resource()
        .get(&Key::new("service.name"))
        .map(|value| value.to_string())
}

/// Injeta o contexto do span de tracing atual (ex.: `nervature.proxy.client`) no `Injector`.
/// Sem `init()` o propagator global é noop e nada é escrito.
pub fn inject_current(injector: &mut dyn opentelemetry::propagation::Injector) {
    let context = tracing::Span::current().context();
    opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&context, injector)
    });
}

/// Span client do proxy, criado apenas com o opt-in.
pub fn proxy_client_span() -> Option<tracing::Span> {
    enabled().then(|| tracing::info_span!("nervature.proxy.client"))
}

/// Guard de span que permanece aberto até o fim do handler.
/// Com o POC desligado não cria span algum (opt-in).
pub fn get_trace_span() -> Option<tracing::Span> {
    enabled().then(|| tracing::info_span!("nervature.get_trace"))
}

/// Guard de span que permanece aberto até o fim do handler.
pub fn ingest_event_span() -> Option<tracing::Span> {
    enabled().then(|| tracing::info_span!("nervature.ingest_event"))
}

/// Guarda o provider; o flush acontece no `Drop`, inclusive em early `Err`.
pub struct PocGuard {
    provider: SdkTracerProvider,
}

impl PocGuard {
    fn shutdown(&self) {
        if let Err(err) = self.provider.shutdown() {
            tracing::warn!(error = %err, "otel poc shutdown failed");
        }
    }
}

impl Drop for PocGuard {
    fn drop(&mut self) {
        self.shutdown();
        // O propagator é global: ao encerrar o opt-in ele volta a noop, para que
        // nenhum `traceparent` continue vazando depois do guard.
        opentelemetry::global::set_text_map_propagator(
            opentelemetry::trace::noop::NoopTextMapPropagator::new(),
        );
    }
}

/// Instala exporter OTLP gRPC, sampler `ParentBased(TraceIdRatioBased(ratio))`,
/// `Resource` com service.name e a camada `OpenTelemetryLayer`.
pub fn init() -> anyhow::Result<PocGuard> {
    // Opt-in: sem init() o propagator global continua noop e nenhum header é injetado.
    opentelemetry::global::set_text_map_propagator(
        opentelemetry_sdk::propagation::TraceContextPropagator::new(),
    );
    let mut exporter_builder = SpanExporter::builder().with_tonic();
    if let Some(endpoint) = endpoint() {
        exporter_builder = exporter_builder.with_endpoint(endpoint);
    }
    let exporter = exporter_builder.build()?;
    let provider = SdkTracerProvider::builder()
        .with_resource(resource())
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            sampler_ratio(),
        ))))
        .with_batch_exporter(exporter)
        .build();
    let tracer = provider.tracer(service_name());
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_filter(filter))
        .with(OpenTelemetryLayer::new(tracer))
        .try_init()?;
    Ok(PocGuard { provider })
}
