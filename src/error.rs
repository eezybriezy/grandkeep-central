use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use thiserror::Error;

/// Top-level startup and lifecycle errors.
#[derive(Debug, Error)]
pub enum AppError {
    #[error("configuration error: {0}")]
    Config(String),
    #[error("secret loading error: {0}")]
    Secret(String),
    #[error("store error: {0}")]
    Store(String),
    #[error("bind error: {0}")]
    Bind(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Typed request/routing errors replacing legacy stringly-typed prefixes.
#[derive(Debug, Error)]
pub enum RouterError {
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("model '{requested}' not found")]
    ModelNotFound {
        requested: String,
        available: Vec<String>,
    },
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("payload exceeds maximum of {max_bytes} bytes")]
    PayloadTooLarge { max_bytes: usize },
    #[error("rate limit exceeded")]
    RateLimited,
    #[error("upstream timed out")]
    UpstreamTimeout,
    #[error("upstream unavailable: {0}")]
    UpstreamUnavailable(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl RouterError {
    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            Self::Forbidden(_) => StatusCode::FORBIDDEN,
            Self::ModelNotFound { .. } | Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::Conflict(_) => StatusCode::CONFLICT,
            Self::PayloadTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
            Self::RateLimited => StatusCode::TOO_MANY_REQUESTS,
            Self::UpstreamTimeout => StatusCode::GATEWAY_TIMEOUT,
            Self::UpstreamUnavailable(_) => StatusCode::BAD_GATEWAY,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn code_str(&self) -> &'static str {
        match self {
            Self::BadRequest(_) => "bad_request",
            Self::Unauthorized(_) => "unauthorized",
            Self::Forbidden(_) => "forbidden",
            Self::ModelNotFound { .. } => "model_not_found",
            Self::NotFound(_) => "not_found",
            Self::Conflict(_) => "conflict",
            Self::PayloadTooLarge { .. } => "payload_too_large",
            Self::RateLimited => "rate_limited",
            Self::UpstreamTimeout => "upstream_timeout",
            Self::UpstreamUnavailable(_) => "upstream_unavailable",
            Self::Internal(_) => "internal_error",
        }
    }

    fn jsonrpc_code(&self) -> i64 {
        match self {
            Self::BadRequest(_) => -32602,
            Self::Unauthorized(_) => -32001,
            Self::Forbidden(_) => -32003,
            Self::ModelNotFound { .. } => -32601,
            Self::NotFound(_) => -32004,
            Self::Conflict(_) => -32009,
            Self::PayloadTooLarge { .. } => -32013,
            Self::RateLimited => -32029,
            Self::UpstreamTimeout => -32054,
            Self::UpstreamUnavailable(_) => -32052,
            Self::Internal(_) => -32603,
        }
    }

    fn sanitized_message(&self) -> String {
        match self {
            Self::Internal(detail) => {
                tracing::error!(detail = %detail, "internal router error");
                "internal server error".to_string()
            }
            other => other.to_string(),
        }
    }

    /// Formats the error according to the OpenAI `/v1/*` error envelope.
    pub fn into_openai_response(self) -> Response {
        let status = self.status_code();
        let code = self.code_str();
        let message = self.sanitized_message();
        let err_type = match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => "authentication_error",
            StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
            StatusCode::BAD_REQUEST
            | StatusCode::NOT_FOUND
            | StatusCode::CONFLICT
            | StatusCode::PAYLOAD_TOO_LARGE => "invalid_request_error",
            _ => "server_error",
        };
        let extra = match &self {
            Self::ModelNotFound { available, .. } => json!({ "available_models": available }),
            _ => Value::Null,
        };
        let mut error_obj = json!({
            "message": message,
            "type": err_type,
            "code": code,
        });
        if !extra.is_null()
            && let Some(map) = error_obj.as_object_mut()
        {
            map.insert(
                "available_models".to_string(),
                extra["available_models"].clone(),
            );
        }
        (status, Json(json!({ "error": error_obj }))).into_response()
    }

    /// Formats the error as a JSON-RPC 2.0 error envelope for `/a2a`, `/mcp`, and `/ws/acp`.
    pub fn into_jsonrpc_response(self, id: Value) -> Response {
        let status = self.status_code();
        let code = self.jsonrpc_code();
        let message = self.sanitized_message();
        let data = match &self {
            Self::ModelNotFound {
                requested,
                available,
            } => json!({
                "requested": requested,
                "available_models": available,
            }),
            _ => json!({ "kind": self.code_str() }),
        };
        (
            status,
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {
                    "code": code,
                    "message": message,
                    "data": data,
                }
            })),
        )
            .into_response()
    }
}

impl IntoResponse for RouterError {
    fn into_response(self) -> Response {
        let status = self.status_code();
        let code = self.code_str();
        let message = self.sanitized_message();
        let body = match &self {
            Self::ModelNotFound {
                requested,
                available,
            } => json!({
                "error": {
                    "code": code,
                    "message": message,
                    "requested": requested,
                    "available_models": available,
                }
            }),
            _ => json!({
                "error": {
                    "code": code,
                    "message": message,
                }
            }),
        };
        (status, Json(body)).into_response()
    }
}
