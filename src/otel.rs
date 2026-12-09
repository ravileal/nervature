//! OpenTelemetry do hub — feature opt-in, provider OTLP gRPC e propagação W3C.
//!
//! Elevado do spike `otel_poc`: a decisão de habilitar vem de `--otel-enabled` ou
//! `NERVATURE_OTEL_POC=1`; endpoint e sampler são resolvidos aqui com precedência
//! flag > env, e o estado global fica num `AtomicBool` preservado pelo `OtelGuard`.

use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
use opentelemetry::Key;
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use opentelemetry_sdk::Resource;
use std::sync::atomic::{AtomicBool, Ordering};
use tracing_opentelemetry::{OpenTelemetryLayer, OpenTelemetrySpanExt};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer as _};

pub const DEFAULT_SAMPLE: f64 = 0.01;
pub const SERVICE_NAME: &str = "nervature";

static ENABLED: AtomicBool = AtomicBool::new(false);

/// Estado efetivo depois de `configure` (flag/env já resolvidos pelo chamador).
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// `flag --otel-enabled || env NERVATURE_OTEL_POC=="1"`.
pub fn resolve_enabled(flag: bool) -> bool {
    flag || std::env::var("NERVATURE_OTEL_POC")
        .map(|value| value == "1")
        .unwrap_or(false)
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.trim().is_empty())
}

/// `--otel-endpoint > OTEL_EXPORTER_OTLP_ENDPOINT > NERVATURE_OTEL_ENDPOINT`.
/// `None` = sem `with_endpoint` (o SDK decide o default).
pub fn resolve_endpoint(flag: Option<&str>) -> Option<String> {
    non_empty(flag.map(str::to_string))
        .or_else(|| non_empty(std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok()))
        .or_else(|| non_empty(std::env::var("NERVATURE_OTEL_ENDPOINT").ok()))
}

/// `--otel-sample > NERVATURE_OTEL_SAMPLE > 0.01`. Inválido ou fora de [0,1] cai no padrão.
pub fn resolve_sample(flag: Option<&str>) -> f64 {
    let valid = |value: Option<String>| {
        value
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|ratio| (0.0..=1.0).contains(ratio))
    };
    valid(flag.map(str::to_string))
        .or_else(|| valid(std::env::var("NERVATURE_OTEL_SAMPLE").ok()))
        .unwrap_or(DEFAULT_SAMPLE)
}

/// Compatibilidade com os callers que ainda não passam flag: resolução só por env.
pub fn endpoint() -> Option<String> {
    resolve_endpoint(None)
}

pub fn sampler_ratio() -> f64 {
    resolve_sample(None)
}

pub fn service_name() -> &'static str {
    SERVICE_NAME
}

fn resource() -> Resource {
    Resource::builder()
        .with_service_name(service_name())
        .build()
}

pub fn resource_service_name() -> Option<String> {
    resource()
        .get(&Key::new("service.name"))
        .map(|value| value.to_string())
}

/// Injeta o contexto do span de tracing atual no `Injector` (um `traceparent` por request).
pub fn inject_current(injector: &mut dyn opentelemetry::propagation::Injector) {
    let context = tracing::Span::current().context();
    opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&context, injector)
    });
}

/// `(trace_id, span_id)` do span atual, para `TRACEPARENT` do executor. `None` sem span válido.
pub fn traceparent_pair() -> Option<(String, String)> {
    if !enabled() {
        return None;
    }
    let context = tracing::Span::current().context();
    let span = context.span();
    let span_context = span.span_context();
    if span_context.is_valid() {
        Some((
            span_context.trace_id().to_string(),
            span_context.span_id().to_string(),
        ))
    } else {
        None
    }
}

/// Flags W3C reais do `SpanContext` atual (`01` amostrado, `00` não amostrado).
pub fn traceparent_flags() -> Option<u8> {
    if !enabled() {
        return None;
    }
    let context = tracing::Span::current().context();
    let span = context.span();
    let span_context = span.span_context();
    if span_context.is_valid() {
        Some(span_context.trace_flags().to_u8())
    } else {
        None
    }
}

pub fn proxy_client_span() -> Option<tracing::Span> {
    enabled().then(|| tracing::info_span!("nervature.proxy.client"))
}

/// Span do run do executor, com campos preenchidos pelo chamador depois do `execute`.
pub fn executor_span(command: &str) -> Option<tracing::Span> {
    enabled().then(|| {
        tracing::info_span!(
            "nervature.executor.run",
            "executor.command" = command,
            "executor.image" = tracing::field::Empty,
            "status" = tracing::field::Empty,
            "error.message" = tracing::field::Empty,
        )
    })
}

pub fn get_trace_span() -> Option<tracing::Span> {
    enabled().then(|| tracing::info_span!("nervature.get_trace"))
}

pub fn ingest_event_span() -> Option<tracing::Span> {
    enabled().then(|| tracing::info_span!("nervature.ingest_event"))
}

/// Guarda o provider; no `Drop` flusha e devolve o propagator global para noop.
pub struct OtelGuard {
    provider: SdkTracerProvider,
}

impl OtelGuard {
    fn shutdown(&self) {
        if let Err(err) = self.provider.shutdown() {
            tracing::warn!(error = %err, "otel shutdown failed");
        }
    }
}

impl Drop for OtelGuard {
    fn drop(&mut self) {
        self.shutdown();
        opentelemetry::global::set_text_map_propagator(
            opentelemetry::trace::noop::NoopTextMapPropagator::new(),
        );
        ENABLED.store(false, Ordering::Relaxed);
    }
}

/// Único ponto que instala propagator, exporter e subscriber. Com `enabled=false`
/// não toca em nada e devolve `None`.
pub fn configure(
    enabled: bool,
    endpoint: Option<String>,
    sample: f64,
) -> anyhow::Result<Option<OtelGuard>> {
    if !enabled {
        // Caminho desligado é inerte: não mexe no propagator nem no subscriber do chamador.
        ENABLED.store(false, Ordering::Relaxed);
        return Ok(None);
    }

    let sample = if (0.0..=1.0).contains(&sample) {
        sample
    } else {
        DEFAULT_SAMPLE
    };
    opentelemetry::global::set_text_map_propagator(
        opentelemetry_sdk::propagation::TraceContextPropagator::new(),
    );

    let build = || -> anyhow::Result<SdkTracerProvider> {
        let mut builder = SpanExporter::builder().with_tonic();
        if let Some(endpoint) = non_empty(endpoint) {
            builder = builder.with_endpoint(endpoint);
        }
        Ok(SdkTracerProvider::builder()
            .with_resource(resource())
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                sample,
            ))))
            .with_batch_exporter(builder.build()?)
            .build())
    };

    let provider = match build() {
        Ok(provider) => provider,
        Err(err) => {
            opentelemetry::global::set_text_map_propagator(
                opentelemetry::trace::noop::NoopTextMapPropagator::new(),
            );
            return Err(err);
        }
    };
    let tracer = provider.tracer(service_name());
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_filter(filter))
        .with(OpenTelemetryLayer::new(tracer))
        .try_init()
        .is_err()
    {
        if let Err(err) = provider.shutdown() {
            tracing::warn!(error = %err, "otel shutdown after install failure failed");
        }
        opentelemetry::global::set_text_map_propagator(
            opentelemetry::trace::noop::NoopTextMapPropagator::new(),
        );
        ENABLED.store(false, Ordering::Relaxed);
        anyhow::bail!(
            "subscriber de tracing já instalado; configure do OTel não pode substituí-lo"
        );
    }
    ENABLED.store(true, Ordering::Relaxed);
    Ok(Some(OtelGuard { provider }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_argument_is_the_only_source_for_with_endpoint() {
        assert!(non_empty(None).is_none());
        assert!(non_empty(Some("   ".to_string())).is_none());
        assert_eq!(
            non_empty(Some("http://flag:4317".to_string())).as_deref(),
            Some("http://flag:4317")
        );
    }
}
