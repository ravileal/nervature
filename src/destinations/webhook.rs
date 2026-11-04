use std::time::Instant;

use crate::signature::sign;
use crate::cache::CachedSubscriber;
use crate::models::Event;

use super::Outcome;

/// Delivery HTTP identica the version anterior: same `reqwest` (timeout of 10s,
/// configurado in `dispatcher`), mesmos headers `X-Event-Hub-*` and same HMAC.
pub async fn deliver(
    cliente: &reqwest::Client,
    event: &Event,
    subscriber: &CachedSubscriber,
    attempt_number: i64,
) -> Outcome {
    let Some(url) = subscriber.url.as_deref() else {
        return Outcome {
            ok: false,
            code: None,
            detail: "subscriber kind=webhook without url".to_string(),
            ms: 0,
            stdout: None,
        };
    };

    let mut request = cliente
        .post(url)
        .header("Content-Type", "application/json")
        .header("X-Event-Hub-Event", event.id.to_string())
        .header("X-Event-Hub-Attempt", attempt_number.to_string())
        .body(event.payload.clone());

    if let Some(secret) = subscriber.secret.as_deref() {
        if !secret.is_empty() {
            request = request.header(
                "X-Event-Hub-Signature",
                sign(secret.as_bytes(), event.payload.as_bytes()),
            );
        }
    }

    let start = Instant::now();
    let response = request.send().await;
    let ms = start.elapsed().as_millis() as u64;

    match response {
        Ok(response) => {
            let status = response.status();
            let code = status.as_u16() as i32;
            if status.is_success() {
                Outcome {
                    ok: true,
                    code: Some(code),
                    detail: String::new(),
                    ms,
                    stdout: None,
                }
            } else {
                Outcome {
                    ok: false,
                    code: Some(code),
                    detail: format!("HTTP {code}"),
                    ms,
                    stdout: None,
                }
            }
        }
        Err(e) => Outcome {
            ok: false,
            code: None,
            detail: e.to_string(),
            ms,
            stdout: None,
        },
    }
}
