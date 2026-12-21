//! API for pipeline event subscriptions (chat/http).

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::api::AppState;
use crate::db;
use crate::db::pipeline_events::{NewSubscription, SubscriptionFilters};

pub fn router() -> Router<AppState> {
    Router::new().route("/pipeline-events/subscriptions", get(list))
}

/// Write routes (token-fail-closed when configured) mounted separately with auth layer.
pub fn write_router() -> Router<AppState> {
    Router::new()
        .route("/pipeline-events/subscriptions", post(create))
        .route("/pipeline-events/subscriptions/{id}", delete(remove))
}

#[derive(Debug, Deserialize)]
struct CreateBody {
    name: Option<String>,
    channel_kind: String,
    channel: String,
    #[serde(default)]
    filters: Option<Value>,
    secret: Option<String>,
    idempotency_key: Option<String>,
}

fn bad(msg: impl Into<String>) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": msg.into()}))).into_response()
}

fn is_known_event_type(t: &str) -> bool {
    t.starts_with("pipeline.") || t.starts_with("deploy.")
}

fn validate_filters(filters: &Value) -> Result<SubscriptionFilters, String> {
    let parsed: SubscriptionFilters = serde_json::from_value(filters.clone())
        .map_err(|_| "invalid filters".to_string())?;
    if let Some(types) = &parsed.types {
        for t in types {
            if !is_known_event_type(t) {
                return Err(format!("unknown event type: {t}"));
            }
        }
    }
    // reject unknown keys by checking allowed set
    if let Some(obj) = filters.as_object() {
        let allowed = ["pipeline", "service", "stack", "environment", "run_id", "status", "types"];
        for k in obj.keys() {
            if !allowed.contains(&k.as_str()) {
                return Err(format!("unknown filter: {k}"));
            }
        }
    } else if !filters.is_null() {
        return Err("filters must be an object".to_string());
    }
    Ok(parsed.normalized())
}

fn validate_http_url(channel: &str) -> Result<(), String> {
    let url = reqwest::Url::parse(channel).map_err(|_| "invalid http url".to_string())?;
    match url.scheme() {
        "http" | "https" => Ok(()),
        _ => Err("http channel must use http or https".to_string()),
    }
}

async fn create(
    State(state): State<AppState>,
    Json(body): Json<CreateBody>,
) -> Response {
    let channel_kind = body.channel_kind.trim().to_string();
    if channel_kind != "chat" && channel_kind != "http" {
        return bad("channel_kind must be chat or http");
    }
    let channel = body.channel.trim().to_string();
    if channel.is_empty() {
        return bad("channel is required");
    }
    if channel_kind == "chat" {
        if let Err(e) = crate::agent_chat::validate_channel(&channel) {
            return bad(e.to_string());
        }
    } else {
        if let Err(msg) = validate_http_url(&channel) {
            return bad(msg);
        }
    }

    let filters_value = body.filters.unwrap_or_else(|| json!({}));
    let filters = match validate_filters(&filters_value) {
        Ok(f) => f,
        Err(msg) => return bad(msg),
    };
    let filters_json = serde_json::to_value(&filters).unwrap_or_else(|_| json!({}));

    let name = body.name.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    let idempotency_key = body.idempotency_key.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    let secret = body.secret.filter(|s| !s.is_empty());

    let new = NewSubscription {
        name,
        channel_kind,
        channel,
        filters: filters_json,
        secret,
        idempotency_key,
    };

    match db::pipeline_events::create_subscription(&state.pool, &db::now(), &new).await {
        Ok((sub, created)) => {
            let status = if created { StatusCode::CREATED } else { StatusCode::OK };
            (status, Json(serde_json::to_value(&sub).unwrap_or_else(|_| json!({})))).into_response()
        }
        Err(err) => {
            tracing::error!(error = %err, "pipeline-event-subscriptions: create failed");
            (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "internal_error"}))).into_response()
        }
    }
}

async fn list(State(state): State<AppState>) -> Response {
    match db::pipeline_events::list_subscriptions(&state.pool).await {
        Ok(subs) => {
            let items: Vec<Value> = subs
                .iter()
                .map(|s| serde_json::to_value(s).unwrap_or_else(|_| json!({})))
                .collect();
            (StatusCode::OK, Json(json!({"subscriptions": items}))).into_response()
        }
        Err(err) => {
            tracing::error!(error = %err, "pipeline-event-subscriptions: list failed");
            (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "internal_error"}))).into_response()
        }
    }
}

async fn remove(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Response {
    match db::pipeline_events::delete_subscription(&state.pool, id).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => (StatusCode::NOT_FOUND, Json(json!({"error": "not_found"}))).into_response(),
        Err(err) => {
            tracing::error!(error = %err, subscription_id = id, "pipeline-event-subscriptions: delete failed");
            (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "internal_error"}))).into_response()
        }
    }
}
