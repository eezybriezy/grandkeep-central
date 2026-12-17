use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::edge::sse::{DEFAULT_SSE_KEEPALIVE, raw_sse_response};
use crate::error::RouterError;
use crate::protocols::ProtocolState;

struct OpenAiErr(RouterError);

impl IntoResponse for OpenAiErr {
    fn into_response(self) -> Response {
        self.0.into_openai_response()
    }
}

pub fn router() -> Router<ProtocolState> {
    Router::new()
        .route("/v1/models", get(list_models))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/embeddings", post(embeddings))
        .route("/v1/images/generations", post(images_generations))
}

fn rate_limit_key(headers: &HeaderMap) -> String {
    headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("v1-default")
        .to_string()
}

fn parse_json_body(bytes: &Bytes) -> Result<Value, OpenAiErr> {
    serde_json::from_slice::<Value>(bytes)
        .map_err(|e| OpenAiErr(RouterError::BadRequest(format!("invalid JSON body: {e}"))))
}

async fn list_models(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
) -> Result<Json<Value>, OpenAiErr> {
    let rate_key = rate_limit_key(&headers);
    state
        .auth
        .verify_v1_request(&headers, &rate_key)
        .await
        .map_err(OpenAiErr)?;

    let models = state.tiers.list_models().await;
    let data: Vec<Value> = models
        .into_iter()
        .map(|m| {
            json!({
                "id": m.id,
                "object": "model",
                "owned_by": m.provider,
                "capabilities": m.caps,
                "health": m.health,
            })
        })
        .collect();

    Ok(Json(json!({
        "object": "list",
        "data": data,
    })))
}

async fn chat_completions(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Result<Response, OpenAiErr> {
    let rate_key = rate_limit_key(&headers);
    state
        .auth
        .verify_v1_request(&headers, &rate_key)
        .await
        .map_err(OpenAiErr)?;

    let body = parse_json_body(&raw_body)?;
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string);
    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);

    if stream {
        let req_id = headers
            .get("x-request-id")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        let upstream = state
            .tiers
            .chat_stream(model.as_deref(), body, &req_id)
            .await
            .map_err(OpenAiErr)?;
        Ok(raw_sse_response(
            upstream,
            state.shutdown.long_poll_token(),
            DEFAULT_SSE_KEEPALIVE,
        ))
    } else {
        let raw = state
            .tiers
            .chat(model.as_deref(), body)
            .await
            .map_err(OpenAiErr)?;
        Ok((raw.status, [(CONTENT_TYPE, "application/json")], raw.body).into_response())
    }
}

async fn embeddings(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Result<Response, OpenAiErr> {
    let rate_key = rate_limit_key(&headers);
    state
        .auth
        .verify_v1_request(&headers, &rate_key)
        .await
        .map_err(OpenAiErr)?;

    let body = parse_json_body(&raw_body)?;
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string);
    let raw = state
        .tiers
        .embeddings(model.as_deref(), body)
        .await
        .map_err(OpenAiErr)?;
    Ok((raw.status, [(CONTENT_TYPE, "application/json")], raw.body).into_response())
}

async fn images_generations(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Result<Response, OpenAiErr> {
    let rate_key = rate_limit_key(&headers);
    state
        .auth
        .verify_v1_request(&headers, &rate_key)
        .await
        .map_err(OpenAiErr)?;

    let body = parse_json_body(&raw_body)?;
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string);
    let raw = state
        .tiers
        .images(model.as_deref(), body)
        .await
        .map_err(OpenAiErr)?;
    Ok((raw.status, [(CONTENT_TYPE, "application/json")], raw.body).into_response())
}
