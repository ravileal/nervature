//! Read-only API for durable pipeline events: cursor list + SSE stream.

use axum::extract::{Query, State};
use axum::http::{header::CACHE_CONTROL, HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::stream;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::json;
use std::convert::Infallible;
use std::time::Duration;
use tokio::sync::broadcast;

use crate::api::AppState;
use crate::db;
use crate::pipeline_events::{PipelineEvent, PipelineEventFilter};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/pipeline-events", get(list))
        .route("/pipeline-events/stream", get(stream_events))
}

#[derive(Debug, Deserialize, Default)]
struct EventsQuery {
    since: Option<String>,
    limit: Option<String>,
    pipeline: Option<String>,
    service: Option<String>,
    stack: Option<String>,
    environment: Option<String>,
    run_id: Option<String>,
    status: Option<String>,
    #[serde(rename = "type")]
    r#type: Option<String>,
    stage: Option<String>,
}

fn parse_i64(name: &str, raw: Option<&str>, default: i64) -> Result<i64, String> {
    let Some(raw) = raw else { return Ok(default); };
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(default);
    }
    raw.parse::<i64>()
        .map_err(|_| format!("invalid {name}: {raw}"))
}

fn normalize_opt(v: Option<String>) -> Option<String> {
    v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn parse_filter(q: &EventsQuery, last_event_id: Option<i64>) -> Result<PipelineEventFilter, String> {
    let since_q = parse_i64("since", q.since.as_deref(), 0)?;
    let since = last_event_id.unwrap_or(since_q);
    let limit = parse_i64("limit", q.limit.as_deref(), 100)?;
    if limit <= 0 {
        return Err("invalid limit: must be > 0".to_string());
    }
    let run_id = match normalize_opt(q.run_id.clone()) {
        Some(v) => Some(v.parse::<i64>().map_err(|_| format!("invalid run_id: {v}"))?),
        None => None,
    };
    Ok(PipelineEventFilter {
        since,
        limit,
        pipeline: normalize_opt(q.pipeline.clone()),
        service: normalize_opt(q.service.clone()),
        stack: normalize_opt(q.stack.clone()),
        environment: normalize_opt(q.environment.clone()),
        run_id,
        status: normalize_opt(q.status.clone()),
        r#type: normalize_opt(q.r#type.clone()),
        stage: normalize_opt(q.stage.clone()),
    })
}

fn bad(msg: String) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": msg}))).into_response()
}

fn event_to_sse(event: &PipelineEvent) -> Event {
    let data = serde_json::to_string(event).unwrap_or_else(|_| "{}".to_string());
    Event::default()
        .event("message")
        .id(event.id.to_string())
        .data(data)
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<EventsQuery>,
) -> Response {
    let filter = match parse_filter(&query, None) {
        Ok(f) => f,
        Err(e) => return bad(e),
    };
    match db::pipeline_events::list_events(&state.pool, &filter).await {
        Ok(page) => (
            StatusCode::OK,
            Json(json!({
                "events": page.events,
                "next_since": page.next_since,
                "has_more": page.has_more,
            })),
        )
            .into_response(),
        Err(err) => {
            tracing::error!(error = %err, "pipeline-events: list failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "internal_error"})),
            )
                .into_response()
        }
    }
}

async fn stream_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<EventsQuery>,
) -> Response {
    let last_event_id = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<i64>().ok());
    let mut filter = match parse_filter(&query, last_event_id) {
        Ok(f) => f,
        Err(e) => return bad(e),
    };

    // Subscribe BEFORE replay so no event in the window is missed.
    let mut rx = state.pipeline_events.subscribe();

    // Replay from durable log.
    let mut replay: Vec<PipelineEvent> = Vec::new();
    let mut since = filter.since;
    loop {
        filter.since = since;
        filter.limit = filter.limit.min(500);
        let page = match db::pipeline_events::list_events(&state.pool, &filter).await {
            Ok(p) => p,
            Err(err) => {
                tracing::error!(error = %err, "pipeline-events: replay failed");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": "internal_error"})),
                )
                    .into_response();
            }
        };
        let done = !page.has_more;
        for ev in page.events {
            since = ev.id;
            replay.push(ev);
        }
        if done {
            break;
        }
        // continue until has_more is false; replay pages use original limit cap
        if replay.len() > 10_000 {
            break; // safety cap
        }
    }

    let last_sent = replay.last().map(|e| e.id).unwrap_or(since);
    let ready = Event::default()
        .event("ready")
        .data(json!({"since": last_sent}).to_string());
    let ready_stream = stream::once(async move { Ok::<_, Infallible>(ready) });
    let replay_stream = stream::iter(replay.into_iter().map(|ev| Ok::<_, Infallible>(event_to_sse(&ev))));

    let filter_live = filter.clone();
    let live = stream::unfold((rx, last_sent, filter_live), |(mut rx, mut last_sent, filter_live)| async move {
        loop {
            match rx.recv().await {
                Ok(event) => {
                    if event.id <= last_sent {
                        continue; // dedupe replay/live window
                    }
                    if !filter_live.matches(&event) {
                        last_sent = event.id; // advance to avoid re-check loops
                        continue;
                    }
                    last_sent = event.id;
                    return Some((Ok::<_, Infallible>(event_to_sse(&event)), (rx, last_sent, filter_live)));
                }
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    let data = json!({
                        "skipped": skipped,
                        "hint": "the client fell behind; resync by since/Last-Event-ID",
                    })
                    .to_string();
                    let ev = Event::default().event("lag").data(data);
                    return Some((Ok::<_, Infallible>(ev), (rx, last_sent, filter_live)));
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });

    let mut response = Sse::new(ready_stream.chain(replay_stream).chain(live))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("ping"))
        .into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    response
}
