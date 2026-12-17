use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use serde_json::{Value, json};

use crate::auth::github::{
    GithubClaim, GithubDeliveryStatus, claim_github_delivery, finish_github_delivery,
    verify_github_signature,
};
use crate::error::RouterError;
use crate::protocols::ProtocolState;
use crate::util::now_unix_secs;

const INBOX_TTL: Duration = Duration::from_secs(7 * 24 * 3600);
const BOT_SELF_MARKER: &str = "<!-- grandkeep-bot -->";

pub fn router() -> Router<ProtocolState> {
    Router::new().route("/api/webhooks/github", post(handle_github_webhook))
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn is_self_loop(payload: &Value, bot_usernames: &[String]) -> bool {
    let candidate_logins = [
        payload
            .get("sender")
            .and_then(|s| s.get("login"))
            .and_then(Value::as_str),
        payload
            .get("comment")
            .and_then(|c| c.get("user"))
            .and_then(|u| u.get("login"))
            .and_then(Value::as_str),
        payload
            .get("review")
            .and_then(|r| r.get("user"))
            .and_then(|u| u.get("login"))
            .and_then(Value::as_str),
    ];

    for login in candidate_logins.into_iter().flatten() {
        if bot_usernames
            .iter()
            .any(|b| b.eq_ignore_ascii_case(login.trim()))
        {
            return true;
        }
    }

    let body_texts = [
        payload
            .get("comment")
            .and_then(|c| c.get("body"))
            .and_then(Value::as_str),
        payload
            .get("review")
            .and_then(|r| r.get("body"))
            .and_then(Value::as_str),
    ];

    body_texts
        .into_iter()
        .flatten()
        .any(|text| text.contains(BOT_SELF_MARKER))
}

async fn handle_github_webhook(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Result<(StatusCode, Json<Value>), RouterError> {
    let secret = state.auth.webhook_hmac().ok_or_else(|| {
        RouterError::Unauthorized("GitHub webhook HMAC secret not configured".into())
    })?;
    let sig_header = header_str(&headers, "x-hub-signature-256");
    verify_github_signature(secret, &raw_body, sig_header)?;

    let delivery_id = header_str(&headers, "x-github-delivery")
        .ok_or_else(|| RouterError::BadRequest("missing X-GitHub-Delivery header".into()))?;
    let event_name = header_str(&headers, "x-github-event").unwrap_or("unknown");

    let ver = match claim_github_delivery(&state.auth.replay_repo, delivery_id).await? {
        GithubClaim::DuplicateDone => {
            return Ok((
                StatusCode::OK,
                Json(json!({
                    "status": "duplicate_ignored",
                    "delivery": delivery_id,
                })),
            ));
        }
        GithubClaim::Proceed(v) => v,
    };

    let payload: Value = match serde_json::from_slice(&raw_body) {
        Ok(v) => v,
        Err(e) => {
            let _ = finish_github_delivery(
                &state.auth.replay_repo,
                delivery_id,
                ver,
                GithubDeliveryStatus::Failed,
            )
            .await;
            return Err(RouterError::BadRequest(format!(
                "invalid GitHub webhook JSON: {e}"
            )));
        }
    };

    if is_self_loop(&payload, &state.bot_usernames) {
        finish_github_delivery(
            &state.auth.replay_repo,
            delivery_id,
            ver,
            GithubDeliveryStatus::Done,
        )
        .await?;
        return Ok((
            StatusCode::OK,
            Json(json!({
                "status": "ignored_self_loop",
                "delivery": delivery_id,
            })),
        ));
    }

    let inbox_id = format!("gh:{delivery_id}");
    let item = json!({
        "id": inbox_id,
        "kind": "github_webhook",
        "status": "pending",
        "event": event_name,
        "delivery": delivery_id,
        "payload": payload,
        "created_at": now_unix_secs(),
    });

    if let Err(e) = state
        .inbox
        .put_item(&inbox_id, item.clone(), Some(INBOX_TTL))
        .await
    {
        let _ = finish_github_delivery(
            &state.auth.replay_repo,
            delivery_id,
            ver,
            GithubDeliveryStatus::Failed,
        )
        .await;
        return Err(RouterError::from(e));
    }

    if let Some(publisher) = state.wake_publisher.read().await.clone() {
        let _ = publisher.publish_wake("github_webhook", None, item).await;
    }

    finish_github_delivery(
        &state.auth.replay_repo,
        delivery_id,
        ver,
        GithubDeliveryStatus::Done,
    )
    .await?;

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "status": "accepted",
            "inbox_id": inbox_id,
            "delivery": delivery_id,
        })),
    ))
}
