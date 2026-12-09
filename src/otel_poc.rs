//! POC OpenTelemetry — config opt-in e provider OTLP gRPC (spike descartável).

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer as _};

pub const DEFAULT_SAMPLE: f64 = 0.01;
pub const DEFAULT_ENDPOINT: &str = "http://127.0.0.1:4317";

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

/// Endpoint OTLP gRPC; `NERVATURE_OTEL_ENDPOINT` sobrepõe o padrão.
pub fn endpoint() -> String {
    std::env::var("NERVATURE_OTEL_ENDPOINT")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_ENDPOINT.to_string())
}

/// Guarda o provider para `shutdown()` explícito na saída do main.
pub struct PocGuard {
    provider: SdkTracerProvider,
}

impl PocGuard {
    pub fn shutdown(&self) {
        if let Err(err) = self.provider.shutdown() {
            tracing::warn!(error = %err, "otel poc shutdown failed");
        }
    }
}

/// Instala exporter OTLP gRPC, sampler `ParentBased(TraceIdRatioBased(ratio))` e
/// a camada `OpenTelemetryLayer` sobre o subscriber de texto atual.
pub fn init() -> anyhow::Result<PocGuard> {
    let exporter = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint())
        .build()?;
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            sampler_ratio(),
        ))))
        .with_batch_exporter(exporter)
        .build();
    let tracer = provider.tracer("nervature");
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_filter(filter))
        .with(OpenTelemetryLayer::new(tracer))
        .try_init()?;
    Ok(PocGuard { provider })
}
