//! Mock HTTP da POC OTel — downstream falso para provar propagação de `traceparent`.
//!
//! `/echo` devolve o header recebido SEM criar span (modo A).
//! `/child` extrai o contexto, cria o span `nervature.mock.server` com esse pai e devolve
//! `trace_id`/`span_id`/`parent_id` (modo C). Roda só na lane; nunca em produção.

use axum::routing::get;
use axum::Json;
use opentelemetry::propagation::Extractor;
use opentelemetry::trace::TraceContextExt;
use serde_json::{json, Value};
use tracing_opentelemetry::OpenTelemetrySpanExt;

struct HeaderExtractor<'a>(&'a axum::http::HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|key| key.as_str()).collect()
    }
}

fn extract_context(headers: &axum::http::HeaderMap) -> opentelemetry::context::Context {
    opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(headers))
    })
}

async fn echo(headers: axum::http::HeaderMap) -> Json<Value> {
    let traceparent = headers
        .get("traceparent")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    Json(json!({ "traceparent": traceparent }))
}

async fn child(headers: axum::http::HeaderMap) -> Json<Value> {
    let context = extract_context(&headers);
    let parent_id = {
        let remote = context.span();
        remote.span_context().span_id().to_string()
    };

    let span = tracing::info_span!("nervature.mock.server");
    let _ = span.set_parent(context);
    let _entered = span.enter();
    let own = span.context();
    let own_span = own.span();
    let span_context = own_span.span_context();

    Json(json!({
        "trace_id": span_context.trace_id().to_string(),
        "span_id": span_context.span_id().to_string(),
        "parent_id": parent_id,
    }))
}

fn router() -> axum::Router {
    axum::Router::new()
        .route("/echo", get(echo))
        .route("/child", get(child))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let enabled = nervature::otel::resolve_enabled(false);
    let endpoint = nervature::otel::resolve_endpoint(None);
    let sample = nervature::otel::resolve_sample(None);
    let _guard = nervature::otel::configure(enabled, endpoint, sample)?;
    let port: u16 = std::env::var("OTEL_POC_MOCK_PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(18098);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    axum::serve(listener, router()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use tower::ServiceExt;
    use tracing::subscriber::with_default;
    use tracing_opentelemetry::OpenTelemetryLayer;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::{layer::Context as LayerContext, Layer, Registry};

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<&'static str>>>);

    impl<S> Layer<S> for Capture
    where
        S: tracing::Subscriber + for<'lookup> tracing_subscriber::registry::LookupSpan<'lookup>,
    {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            _id: &tracing::Id,
            _ctx: LayerContext<'_, S>,
        ) {
            self.0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(attrs.metadata().name());
        }
    }

    #[test]
    fn echo_returns_header_without_span_and_child_creates_linked_span() {
        std::env::set_var("NERVATURE_OTEL_POC", "1");
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let _runtime = runtime.enter();
        let _guard = nervature::otel::configure(true, None, 1.0)
            .expect("configure do mock")
            .expect("guard do mock");
        std::env::remove_var("NERVATURE_OTEL_POC");

        let provider = SdkTracerProvider::builder()
            .with_sampler(Sampler::AlwaysOn)
            .build();
        let otel = OpenTelemetryLayer::new(provider.tracer("mock-test"));
        let capture = Capture::default();
        let subscriber = Registry::default().with(otel).with(capture.clone());

        with_default(subscriber, || {
            let span = tracing::info_span!("nervature.proxy.client");
            let _entered = span.enter();
            let mut headers: HashMap<String, String> = HashMap::new();
            nervature::otel::inject_current(&mut headers);
            let traceparent = headers
                .get("traceparent")
                .expect("traceparent injetado pelo client")
                .clone();
            let parts: Vec<&str> = traceparent.split('-').collect();
            let trace_id = parts[1].to_string();
            let parent_id = parts[2].to_string();
            drop(_entered);

            runtime.block_on(async {
                let echo = Request::builder()
                    .uri("/echo")
                    .header("traceparent", &traceparent)
                    .body(Body::empty())
                    .expect("request echo");
                let response = router().oneshot(echo).await.expect("echo");
                let body = axum::body::to_bytes(response.into_body(), 1024)
                    .await
                    .expect("body echo");
                let value: Value = serde_json::from_slice(&body).expect("json echo");
                assert_eq!(value["traceparent"], traceparent);
                let names = capture.0.lock().unwrap_or_else(|p| p.into_inner()).clone();
                assert!(
                    !names.contains(&"nervature.mock.server"),
                    "/echo não pode criar span: {names:?}"
                );

                let child = Request::builder()
                    .uri("/child")
                    .header("traceparent", &traceparent)
                    .body(Body::empty())
                    .expect("request child");
                let response = router().oneshot(child).await.expect("child");
                let body = axum::body::to_bytes(response.into_body(), 1024)
                    .await
                    .expect("body child");
                let value: Value = serde_json::from_slice(&body).expect("json child");
                assert_eq!(value["trace_id"], trace_id);
                assert_eq!(value["parent_id"], parent_id);
                assert_ne!(value["span_id"], parent_id);
                let names = capture.0.lock().unwrap_or_else(|p| p.into_inner()).clone();
                assert!(
                    names.contains(&"nervature.mock.server"),
                    "/child deve criar span filho: {names:?}"
                );
            });
        });
    }
}
