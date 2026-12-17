use std::convert::Infallible;
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::{HeaderName, HeaderValue};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::Event;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::auth::Audience;
use crate::dispatch::DispatchRequest;
use crate::edge::sse::{DEFAULT_SSE_KEEPALIVE, sse_response};
use crate::error::RouterError;
use crate::protocols::ProtocolState;
use crate::util::now_unix_secs;

pub const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const MCP_SESSION_HEADER: &str = "mcp-session-id";
const MCP_VERSION_HEADER: &str = "mcp-protocol-version";
const SESSION_TTL: Duration = Duration::from_secs(3600);
const MAILBOX_TTL: Duration = Duration::from_secs(24 * 3600);

pub fn router() -> Router<ProtocolState> {
    Router::new().route("/mcp", post(handle_mcp_post).get(handle_mcp_get))
}

fn jsonrpc_ok(id: Value, result: Value) -> Response {
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    }))
    .into_response()
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "list_nodes",
            "description": "List sanitized public worker node capabilities",
            "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false }
        },
        {
            "name": "dispatch",
            "description": "Dispatch an HTTP/tunnel task request to a registered node",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "node_id": { "type": "string" },
                    "method": { "type": "string" },
                    "path": { "type": "string" },
                    "body": {},
                    "wake": { "type": "boolean" }
                },
                "required": ["node_id"]
            }
        },
        {
            "name": "mailbox_say",
            "description": "Post a persistent agent mailbox message into ReviewInbox",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "from": { "type": "string" },
                    "to": { "type": "string" },
                    "message": { "type": "string" }
                },
                "required": ["message"]
            }
        },
        {
            "name": "mailbox_read",
            "description": "Read or long-poll persistent mailbox messages",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "to": { "type": "string" },
                    "limit": { "type": "integer" },
                    "wait_secs": { "type": "integer" }
                }
            }
        },
        {
            "name": "rust_exec",
            "description": "Run local/worker Rust sandbox execution (no LLM fallback)",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "node_id": { "type": "string" },
                    "command": { "type": "string" },
                    "args": { "type": "array", "items": { "type": "string" } }
                }
            }
        }
    ])
}

async fn read_mailbox_messages(
    state: &ProtocolState,
    to_filter: Option<&str>,
    limit: usize,
) -> Result<Vec<Value>, RouterError> {
    let page = state
        .inbox
        .list(None, limit.clamp(1, 200))
        .await
        .map_err(RouterError::from)?;
    let mut out = Vec::new();
    for (_k, rec) in page.records {
        if rec.payload.get("kind").and_then(Value::as_str) != Some("mailbox") {
            continue;
        }
        if let Some(target) = to_filter
            && rec.payload.get("to").and_then(Value::as_str) != Some(target)
        {
            continue;
        }
        out.push(rec.payload);
    }
    Ok(out)
}

async fn execute_tool(
    state: &ProtocolState,
    name: &str,
    args: Value,
) -> Result<Value, RouterError> {
    match name {
        "list_nodes" => {
            let nodes = state.registry.list_public().await;
            Ok(json!({ "nodes": nodes }))
        }
        "dispatch" => {
            let node_id = args
                .get("node_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| RouterError::BadRequest("dispatch requires node_id".into()))?;
            let method = args
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or("POST")
                .to_string();
            let path = args
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("/dispatch")
                .to_string();
            let wake = args.get("wake").and_then(Value::as_bool).unwrap_or(false);
            if wake && let Some(publisher) = state.wake_publisher.read().await.clone() {
                let _ = publisher
                    .publish_wake("mcp_dispatch", Some(node_id), args.clone())
                    .await;
            }
            let mut headers = Vec::new();
            let body = args.get("body").map(|b| {
                headers.push(("content-type".into(), "application/json".into()));
                Bytes::from(serde_json::to_vec(b).unwrap_or_default())
            });
            let resp = state
                .dispatcher
                .forward(
                    node_id,
                    DispatchRequest {
                        method,
                        path,
                        headers,
                        body,
                        timeout: Duration::from_secs(30),
                    },
                )
                .await?;
            Ok(json!({
                "status": resp.status,
                "body": String::from_utf8_lossy(&resp.body),
            }))
        }
        "mailbox_say" => {
            let message = args
                .get("message")
                .or_else(|| args.get("body"))
                .and_then(Value::as_str)
                .ok_or_else(|| RouterError::BadRequest("mailbox_say requires message".into()))?;
            let from = args.get("from").and_then(Value::as_str).unwrap_or("agent");
            let to = args
                .get("to")
                .and_then(Value::as_str)
                .unwrap_or("broadcast");
            let id = format!("mb:{}", Uuid::now_v7());
            let item = json!({
                "id": id,
                "kind": "mailbox",
                "status": "unread",
                "from": from,
                "to": to,
                "message": message,
                "created_at": now_unix_secs(),
            });
            state
                .inbox
                .put_item(&id, item.clone(), Some(MAILBOX_TTL))
                .await
                .map_err(RouterError::from)?;
            let _ = state.mailbox_tx.send(id);
            Ok(item)
        }
        "mailbox_read" => {
            let to = args.get("to").and_then(Value::as_str);
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(50);
            let wait_secs = args
                .get("wait_secs")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                .min(30);

            let initial = read_mailbox_messages(state, to, limit).await?;
            if !initial.is_empty() || wait_secs == 0 {
                return Ok(json!({ "messages": initial, "aborted": false }));
            }

            let mut rx = state.mailbox_tx.subscribe();
            let second_check = read_mailbox_messages(state, to, limit).await?;
            if !second_check.is_empty() {
                return Ok(json!({ "messages": second_check, "aborted": false }));
            }

            let deadline = tokio::time::sleep(Duration::from_secs(wait_secs));
            tokio::pin!(deadline);
            let token = state.shutdown.long_poll_token();

            let mut aborted = false;
            loop {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => {
                        aborted = true;
                        break;
                    }
                    _ = &mut deadline => {
                        break;
                    }
                    recv = rx.recv() => {
                        if recv.is_ok() {
                            let msgs = read_mailbox_messages(state, to, limit).await?;
                            if !msgs.is_empty() {
                                return Ok(json!({ "messages": msgs, "aborted": false }));
                            }
                        }
                    }
                }
            }
            let msgs = read_mailbox_messages(state, to, limit).await?;
            Ok(json!({ "messages": msgs, "aborted": aborted }))
        }
        "rust_exec" => {
            if let Some(exec) = state.rust_executor.read().await.clone() {
                return exec.exec(args).await;
            }
            if let Some(node_id) = args
                .get("node_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let body = serde_json::to_vec(&args).ok().map(Bytes::from);
                let resp = state
                    .dispatcher
                    .forward(
                        node_id,
                        DispatchRequest {
                            method: "POST".into(),
                            path: "/rust_exec".into(),
                            headers: vec![("content-type".into(), "application/json".into())],
                            body,
                            timeout: Duration::from_secs(60),
                        },
                    )
                    .await?;
                return Ok(json!({
                    "status": resp.status,
                    "body": String::from_utf8_lossy(&resp.body),
                }));
            }
            Err(RouterError::UpstreamUnavailable(
                "rust_exec requires attached local executor or registered worker node_id (never falls back to LLM)"
                    .into(),
            ))
        }
        other => Err(RouterError::NotFound(format!("unknown MCP tool '{other}'"))),
    }
}

async fn handle_mcp_post(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Response {
    if let Err(err) = state
        .auth
        .verify_vault_request(&headers, Audience::Mcp, Some("mcp:invoke"), true)
        .await
    {
        return err.into_jsonrpc_response(Value::Null);
    }

    if let Some(ver) = headers
        .get(MCP_VERSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        && ver != MCP_PROTOCOL_VERSION
    {
        return RouterError::BadRequest(format!(
            "unsupported MCP-Protocol-Version '{ver}'; expected '{MCP_PROTOCOL_VERSION}'"
        ))
        .into_jsonrpc_response(Value::Null);
    }

    let req: Value = match serde_json::from_slice(&raw_body) {
        Ok(v) => v,
        Err(e) => {
            return RouterError::BadRequest(format!("invalid JSON-RPC body: {e}"))
                .into_jsonrpc_response(Value::Null);
        }
    };

    // Notifications omit `id` -> return 202 Accepted with no Mcp-Session-Id.
    let Some(id) = req.get("id").cloned() else {
        return StatusCode::ACCEPTED.into_response();
    };

    let Some(method) = req.get("method").and_then(Value::as_str) else {
        return RouterError::BadRequest("missing JSON-RPC method".into()).into_jsonrpc_response(id);
    };
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    match method {
        "initialize" => {
            let client_ver = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if client_ver != MCP_PROTOCOL_VERSION {
                return RouterError::BadRequest(format!(
                    "unsupported MCP protocolVersion '{client_ver}'; expected '{MCP_PROTOCOL_VERSION}'"
                ))
                .into_jsonrpc_response(id);
            }

            let mut resp = jsonrpc_ok(
                id.clone(),
                json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {
                        "tools": { "listChanged": false }
                    },
                    "serverInfo": {
                        "name": "grandkeep-central",
                        "version": state.build_info.version
                    }
                }),
            );

            if state.mcp_stateful {
                let sid = Uuid::new_v4().to_string();
                let meta = json!({
                    "protocol": MCP_PROTOCOL_VERSION,
                    "created_at": now_unix_secs(),
                });
                if let Err(e) = state.sessions.put_mcp(&sid, meta, Some(SESSION_TTL)).await {
                    return RouterError::from(e).into_jsonrpc_response(id);
                }
                if let Ok(hv) = HeaderValue::from_str(&sid) {
                    resp.headers_mut()
                        .insert(HeaderName::from_static(MCP_SESSION_HEADER), hv);
                }
            }
            resp
        }
        "ping" => jsonrpc_ok(id, json!({})),
        "tools/list" => jsonrpc_ok(id, json!({ "tools": tool_definitions() })),
        "tools/call" => {
            let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
                return RouterError::BadRequest("tools/call requires 'name'".into())
                    .into_jsonrpc_response(id);
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            match execute_tool(&state, tool_name, args).await {
                Ok(val) => {
                    let text = serde_json::to_string_pretty(&val).unwrap_or_default();
                    jsonrpc_ok(
                        id,
                        json!({
                            "content": [{ "type": "text", "text": text }],
                            "structuredContent": val,
                            "isError": false
                        }),
                    )
                }
                Err(e) => e.into_jsonrpc_response(id),
            }
        }
        other => RouterError::BadRequest(format!("unknown MCP method '{other}'"))
            .into_jsonrpc_response(id),
    }
}

async fn handle_mcp_get(State(state): State<ProtocolState>, headers: HeaderMap) -> Response {
    if let Err(err) = state
        .auth
        .verify_vault_request(&headers, Audience::Mcp, Some("mcp:invoke"), false)
        .await
    {
        return err.into_response();
    }

    if !state.mcp_stateful {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            Json(json!({
                "error": {
                    "code": "method_not_allowed",
                    "message": "GET /mcp SSE stream is disabled in stateless mode; set mcp_stateful=true"
                }
            })),
        )
            .into_response();
    }

    let Some(sid) = headers
        .get(MCP_SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return RouterError::BadRequest("missing Mcp-Session-Id header".into()).into_response();
    };

    match state.sessions.get_mcp(sid).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return RouterError::NotFound(format!("MCP session '{sid}' not found")).into_response();
        }
        Err(e) => return RouterError::from(e).into_response(),
    }

    let sid_owned = sid.to_string();
    let initial = stream::once(async move {
        Ok::<Event, Infallible>(Event::default().event("session").data(
            json!({ "sessionId": sid_owned, "protocolVersion": MCP_PROTOCOL_VERSION }).to_string(),
        ))
    });
    let full = initial.chain(stream::pending());
    sse_response(
        full,
        state.shutdown.long_poll_token(),
        DEFAULT_SSE_KEEPALIVE,
    )
}
