use std::time::Duration;

use axum::http::HeaderMap;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::auth::tokens::Audience;
use crate::error::RouterError;
use crate::store::repos::ReplayRepo;
use crate::util::{hex_encode, random_bytes_32};

pub const WS_TICKET_TTL_SECS: u64 = 30;
pub const WS_TICKET_SUBPROTOCOL_PREFIX: &str = "grandkeep.ticket.";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TicketMeta {
    pub aud: Audience,
    pub sub: String,
    pub scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

pub fn ticket_sha256_hex(ticket: &str) -> String {
    let digest = Sha256::digest(ticket.as_bytes());
    hex_encode(&digest)
}

pub async fn mint_ws_ticket(replay: &ReplayRepo, meta: TicketMeta) -> Result<String, RouterError> {
    let raw = random_bytes_32();
    let ticket = URL_SAFE_NO_PAD.encode(raw);
    let hash_hex = ticket_sha256_hex(&ticket);
    let payload = serde_json::to_value(&meta)
        .map_err(|e| RouterError::Internal(format!("serialize ticket meta: {e}")))?;
    replay
        .insert_ticket_hash(&hash_hex, payload, Duration::from_secs(WS_TICKET_TTL_SECS))
        .await
        .map_err(RouterError::from)?;
    Ok(ticket)
}

pub fn validate_ws_origin(
    headers: &HeaderMap,
    allowed_origins: &[String],
    require_browser_origin: bool,
) -> Result<(), RouterError> {
    match headers.get(axum::http::header::ORIGIN) {
        Some(origin_val) => {
            let origin = origin_val
                .to_str()
                .map_err(|_| RouterError::Forbidden("invalid Origin header".into()))?
                .trim();
            let allowed = allowed_origins
                .iter()
                .any(|o| o == "*" || o.eq_ignore_ascii_case(origin));
            if !allowed {
                return Err(RouterError::Forbidden(format!(
                    "WebSocket origin '{origin}' not allowed"
                )));
            }
            Ok(())
        }
        None => {
            if require_browser_origin {
                Err(RouterError::Forbidden(
                    "Origin header required for browser WebSocket path".into(),
                ))
            } else {
                Ok(())
            }
        }
    }
}

/// Extracts single-use WS ticket from `Sec-WebSocket-Protocol` (or `Authorization: Bearer` for native workers).
/// Explicitly forbids `?token=` / `?ticket=` query parameters to prevent URL log leaks.
pub fn extract_ws_ticket(
    uri_query: Option<&str>,
    headers: &HeaderMap,
    allow_bearer: bool,
) -> Result<(String, Option<String>), RouterError> {
    if let Some(q) = uri_query {
        for pair in q.split('&') {
            let key = pair.split('=').next().unwrap_or("");
            if matches!(key, "token" | "ticket" | "auth") {
                return Err(RouterError::Unauthorized(
                    "query parameter tokens are forbidden; use Sec-WebSocket-Protocol".into(),
                ));
            }
        }
    }

    for val in headers.get_all(axum::http::header::SEC_WEBSOCKET_PROTOCOL) {
        let Ok(raw) = val.to_str() else {
            continue;
        };
        for proto in raw.split(',').map(str::trim) {
            if let Some(ticket) = proto.strip_prefix(WS_TICKET_SUBPROTOCOL_PREFIX)
                && !ticket.is_empty()
            {
                return Ok((ticket.to_string(), Some(proto.to_string())));
            }
        }
    }

    if allow_bearer
        && let Some(auth_val) = headers.get(axum::http::header::AUTHORIZATION)
        && let Ok(raw) = auth_val.to_str()
        && let Some(token) = raw.strip_prefix("Bearer ").map(str::trim)
        && !token.is_empty()
    {
        return Ok((token.to_string(), None));
    }

    Err(RouterError::Unauthorized(
        "missing single-use WebSocket ticket".into(),
    ))
}

/// Validates CSWSH Origin and atomically redeems a single-use WS ticket via `Store::take`.
#[allow(clippy::too_many_arguments)]
pub async fn redeem_ws_ticket(
    replay: &ReplayRepo,
    headers: &HeaderMap,
    uri_query: Option<&str>,
    expected_aud: Audience,
    allowed_origins: &[String],
    require_browser_origin: bool,
    allow_bearer: bool,
) -> Result<(TicketMeta, Option<String>), RouterError> {
    validate_ws_origin(headers, allowed_origins, require_browser_origin)?;
    let (ticket, subproto) = extract_ws_ticket(uri_query, headers, allow_bearer)?;
    let hash_hex = ticket_sha256_hex(&ticket);
    let rec = replay
        .take_ticket_hash(&hash_hex)
        .await
        .map_err(RouterError::from)?
        .ok_or_else(|| {
            RouterError::Unauthorized("invalid, expired, or already used WS ticket".into())
        })?;
    let meta: TicketMeta = serde_json::from_value(rec.payload)
        .map_err(|e| RouterError::Internal(format!("corrupt ticket payload: {e}")))?;
    if meta.aud != expected_aud {
        return Err(RouterError::Forbidden("WS ticket audience mismatch".into()));
    }
    Ok((meta, subproto))
}
