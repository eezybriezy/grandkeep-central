use std::time::Duration;

use axum::Router;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::extract::{RawQuery, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::auth::Audience;
use crate::auth::tickets::{TicketMeta, redeem_ws_ticket};
use crate::error::RouterError;
use crate::protocols::ProtocolState;
use crate::protocols::a2a::update_task_status;
use crate::store::repos::{AcpSessionRecord, MAX_ACP_TURNS};
use crate::util::now_unix_secs;

const SESSION_TTL: Duration = Duration::from_secs(7 * 24 * 3600);
const PERMISSION_TTL: Duration = Duration::from_secs(3600);

pub fn router() -> Router<ProtocolState> {
    Router::new().route("/ws/acp", get(handle_acp_ws))
}

async fn handle_acp_ws(
    State(state): State<ProtocolState>,
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    raw_query: RawQuery,
) -> Response {
    let (meta, subproto) = match redeem_ws_ticket(
        &state.auth.replay_repo,
        &headers,
        raw_query.0.as_deref(),
        Audience::Acp,
        &state.auth.allowed_ws_origins,
        true,
        false,
    )
    .await
    {
        Ok(res) => res,
        Err(err) => return err.into_response(),
    };

    let ws = if let Some(proto) = subproto {
        ws.protocols([proto])
    } else {
        ws
    };

    ws.on_upgrade(move |socket| handle_acp_socket(socket, state, meta))
}

async fn send_json(tx: &mpsc::Sender<Message>, payload: Value) {
    let text = payload.to_string();
    let _ = tx.send(Message::Text(text.into())).await;
}

fn rpc_error_value(id: Value, err: RouterError) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": -32000,
            "message": err.to_string(),
        }
    })
}

async fn handle_acp_socket(socket: WebSocket, state: ProtocolState, meta: TicketMeta) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(64);
    let mut close_rx = state.shutdown.subscribe_ws_close();

    let writer_handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = close_rx.recv() => {
                    let _ = ws_tx
                        .send(Message::Close(Some(CloseFrame {
                            code: 1001,
                            reason: Utf8Bytes::from_static("server draining"),
                        })))
                        .await;
                    let _ = ws_tx.close().await;
                    break;
                }
                maybe_msg = out_rx.recv() => {
                    match maybe_msg {
                        Some(msg) => {
                            if ws_tx.send(msg).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    });

    while let Some(Ok(frame)) = ws_rx.next().await {
        let text = match frame {
            Message::Text(t) => t,
            Message::Ping(p) => {
                let _ = out_tx.send(Message::Pong(p)).await;
                continue;
            }
            Message::Close(_) => break,
            _ => continue,
        };

        let req: Value = match serde_json::from_str(text.as_str()) {
            Ok(v) => v,
            Err(e) => {
                send_json(
                    &out_tx,
                    rpc_error_value(
                        Value::Null,
                        RouterError::BadRequest(format!("bad JSON: {e}")),
                    ),
                )
                .await;
                continue;
            }
        };

        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let Some(method) = req.get("method").and_then(Value::as_str) else {
            send_json(
                &out_tx,
                rpc_error_value(id, RouterError::BadRequest("missing method".into())),
            )
            .await;
            continue;
        };
        let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

        match method {
            "session/new" => {
                let session_id = params
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .unwrap_or_else(|| Uuid::now_v7().to_string());
                let rec = AcpSessionRecord {
                    session_id: session_id.clone(),
                    turns: Vec::new(),
                    updated_at: now_unix_secs(),
                };
                match state.sessions.put_acp(&rec, Some(SESSION_TTL)).await {
                    Ok(_) => {
                        send_json(
                            &out_tx,
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "sessionId": session_id,
                                    "maxTurns": MAX_ACP_TURNS,
                                    "sub": meta.sub,
                                }
                            }),
                        )
                        .await;
                    }
                    Err(e) => {
                        send_json(&out_tx, rpc_error_value(id, RouterError::from(e))).await;
                    }
                }
            }
            "session/load" => {
                let Some(session_id) = params.get("sessionId").and_then(Value::as_str) else {
                    send_json(
                        &out_tx,
                        rpc_error_value(id, RouterError::BadRequest("missing sessionId".into())),
                    )
                    .await;
                    continue;
                };
                match state.sessions.get_acp(session_id).await {
                    Ok(Some(rec)) => {
                        send_json(
                            &out_tx,
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "sessionId": rec.session_id,
                                    "turns": rec.turns,
                                    "updatedAt": rec.updated_at,
                                }
                            }),
                        )
                        .await;
                    }
                    Ok(None) => {
                        send_json(
                            &out_tx,
                            rpc_error_value(
                                id,
                                RouterError::NotFound(format!(
                                    "ACP session '{session_id}' not found"
                                )),
                            ),
                        )
                        .await;
                    }
                    Err(e) => {
                        send_json(&out_tx, rpc_error_value(id, RouterError::from(e))).await;
                    }
                }
            }
            "session/list" => {
                let after = params
                    .get("cursor")
                    .and_then(Value::as_str)
                    .map(String::from);
                let limit = params
                    .get("limit")
                    .and_then(Value::as_u64)
                    .map(|n| (n as usize).clamp(1, 200))
                    .unwrap_or(50);
                match state.sessions.list_sessions(after, limit).await {
                    Ok(page) => {
                        let mut sessions = Vec::new();
                        for (k, rec) in page.records {
                            if !k.starts_with("acp:") {
                                continue;
                            }
                            if let Ok(parsed) =
                                serde_json::from_value::<AcpSessionRecord>(rec.payload)
                            {
                                sessions.push(json!({
                                    "sessionId": parsed.session_id,
                                    "turnCount": parsed.turns.len(),
                                    "updatedAt": parsed.updated_at,
                                }));
                            }
                        }
                        send_json(
                            &out_tx,
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "sessions": sessions,
                                    "nextCursor": page.cursor,
                                }
                            }),
                        )
                        .await;
                    }
                    Err(e) => {
                        send_json(&out_tx, rpc_error_value(id, RouterError::from(e))).await;
                    }
                }
            }
            "session/prompt" => {
                let Some(session_id) = params.get("sessionId").and_then(Value::as_str) else {
                    send_json(
                        &out_tx,
                        rpc_error_value(id, RouterError::BadRequest("missing sessionId".into())),
                    )
                    .await;
                    continue;
                };
                let mut rec = match state.sessions.get_acp(session_id).await {
                    Ok(Some(r)) => r,
                    Ok(None) => {
                        send_json(
                            &out_tx,
                            rpc_error_value(
                                id,
                                RouterError::NotFound(format!(
                                    "ACP session '{session_id}' not found"
                                )),
                            ),
                        )
                        .await;
                        continue;
                    }
                    Err(e) => {
                        send_json(&out_tx, rpc_error_value(id, RouterError::from(e))).await;
                        continue;
                    }
                };

                let prompt_val = params.get("prompt").cloned().unwrap_or_else(|| json!(""));
                let reply_val = if let Some(model) = params.get("model").and_then(Value::as_str) {
                    let chat_body = json!({
                        "messages": [{ "role": "user", "content": prompt_val }],
                        "stream": false
                    });
                    match state.tiers.chat(Some(model), chat_body).await {
                        Ok(raw) => serde_json::from_slice(&raw.body).unwrap_or_else(
                            |_| json!({ "raw": String::from_utf8_lossy(&raw.body) }),
                        ),
                        Err(e) => {
                            send_json(&out_tx, rpc_error_value(id, e)).await;
                            continue;
                        }
                    }
                } else {
                    json!({ "text": format!("ack: {prompt_val}") })
                };

                send_json(
                    &out_tx,
                    json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {
                                "sessionUpdate": "agent_thought_chunk",
                                "content": { "type": "text", "text": "processing turn" }
                            }
                        }
                    }),
                )
                .await;
                let reply_text = reply_val
                    .get("choices")
                    .and_then(|c| c.get(0))
                    .and_then(|c| c.get("message"))
                    .and_then(|m| m.get("content"))
                    .and_then(Value::as_str)
                    .or_else(|| reply_val.get("text").and_then(Value::as_str))
                    .or_else(|| reply_val.get("raw").and_then(Value::as_str))
                    .map(String::from)
                    .unwrap_or_else(|| reply_val.to_string());

                send_json(
                    &out_tx,
                    json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": { "type": "text", "text": reply_text }
                            }
                        }
                    }),
                )
                .await;

                let now = now_unix_secs();
                rec.push_turn(
                    json!({
                        "prompt": prompt_val,
                        "response": reply_val,
                        "ts": now,
                    }),
                    now,
                );
                if let Err(e) = state.sessions.put_acp(&rec, Some(SESSION_TTL)).await {
                    send_json(&out_tx, rpc_error_value(id, RouterError::from(e))).await;
                    continue;
                }

                send_json(
                    &out_tx,
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "sessionId": rec.session_id,
                            "stopReason": "end_turn",
                            "turnCount": rec.turns.len(),
                            "response": reply_val,
                        }
                    }),
                )
                .await;
            }
            "session/request_permission" => {
                // Never auto-grant: persist pending InboxRepo item, move linked A2A task to `input-required`,
                // and suspend JSON-RPC response until resolved via POST /api/inbox/{id}/resolve.
                let perm_id = format!("perm:{}", Uuid::now_v7());
                let session_id = params
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let task_id = params
                    .get("taskId")
                    .or_else(|| params.get("task_id"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let tool_call = params.get("toolCall").cloned().unwrap_or_else(|| json!({}));

                let item = json!({
                    "id": perm_id,
                    "kind": "acp_permission",
                    "status": "pending",
                    "session_id": session_id,
                    "task_id": task_id,
                    "tool_call": tool_call,
                    "requested_by": meta.sub,
                    "created_at": now_unix_secs(),
                });

                if let Err(e) = state
                    .inbox
                    .put_item(&perm_id, item, Some(PERMISSION_TTL))
                    .await
                {
                    send_json(&out_tx, rpc_error_value(id, RouterError::from(e))).await;
                    continue;
                }

                if let Some(ref tid) = task_id
                    && let Ok(Some(_)) = state.tasks.get(tid).await
                {
                    let _ = update_task_status(&state, tid, "input-required", None, None).await;
                }

                let mut rx = state.approvals.register(&perm_id);

                send_json(
                    &out_tx,
                    json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {
                                "sessionUpdate": "permission_pending",
                                "status": "input-required",
                                "permissionId": perm_id,
                                "taskId": task_id,
                            }
                        }
                    }),
                )
                .await;

                let out_tx_wait = out_tx.clone();
                let state_wait = state.clone();
                let perm_id_wait = perm_id.clone();
                let shutdown_tok = state.shutdown.long_poll_token();

                tokio::spawn(async move {
                    loop {
                        let current = rx.borrow().clone();
                        if let Some(res) = current {
                            send_json(
                                &out_tx_wait,
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "permissionId": perm_id_wait,
                                        "outcome": res.get("decision").cloned().unwrap_or_else(|| json!("approved")),
                                        "resolution": res,
                                    }
                                }),
                            )
                            .await;
                            state_wait.approvals.clear(&perm_id_wait);
                            break;
                        }
                        tokio::select! {
                            biased;
                            _ = shutdown_tok.cancelled() => break,
                            changed = rx.changed() => {
                                if changed.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
            other => {
                send_json(
                    &out_tx,
                    rpc_error_value(
                        id,
                        RouterError::BadRequest(format!("unknown ACP method '{other}'")),
                    ),
                )
                .await;
            }
        }
    }

    drop(out_tx);
    let _ = writer_handle.await;
}
