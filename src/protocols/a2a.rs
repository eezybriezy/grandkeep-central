use std::convert::Infallible;
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::sse::Event;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::auth::Audience;
use crate::dispatch::DispatchRequest;
use crate::edge::sse::{DEFAULT_SSE_KEEPALIVE, sse_response};
use crate::error::RouterError;
use crate::protocols::ProtocolState;
use crate::store::StoreError;
use crate::store::repos::TaskRepo;
use crate::util::now_unix_secs;

const TASK_TTL: Duration = Duration::from_secs(7 * 24 * 3600);

pub fn router() -> Router<ProtocolState> {
    Router::new()
        .route("/.well-known/agent-card.json", get(agent_card))
        .route("/.well-known/agent.json", get(agent_card))
        .route("/a2a", post(handle_a2a))
}

async fn agent_card(State(state): State<ProtocolState>) -> Json<Value> {
    // PublicNodeSummary strictly strips private LAN base_url and IPs.
    let public_nodes = state.registry.list_public().await;
    Json(json!({
        "name": "grandkeep-central",
        "description": "Grandkeep distributed AI hub and node orchestration plane",
        "url": "/a2a",
        "version": state.build_info.version,
        "profile": state.build_info.profile,
        "capabilities": {
            "streaming": true,
            "pushNotifications": false,
            "stateTransitionHistory": true
        },
        "defaultInputModes": ["text/plain", "application/json"],
        "defaultOutputModes": ["text/plain", "application/json"],
        "skills": [
            { "id": "dispatch", "name": "Node Dispatch", "description": "Forward signed task work to registered worker nodes" },
            { "id": "inference", "name": "Tiered Model Inference", "description": "Route prompts to explicit configured model tiers" }
        ],
        "nodes": public_nodes
    }))
}

fn jsonrpc_ok(id: Value, result: Value) -> Response {
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    }))
    .into_response()
}

fn is_terminal_state(s: &str) -> bool {
    matches!(s, "completed" | "canceled" | "failed")
}

fn extract_task_id(params: &Value) -> Result<String, RouterError> {
    params
        .get("id")
        .or_else(|| params.get("taskId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .ok_or_else(|| RouterError::BadRequest("missing task id".into()))
}

fn extract_message_id(params: &Value) -> Option<String> {
    params
        .get("message")
        .and_then(|m| m.get("messageId"))
        .or_else(|| params.get("messageId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

fn extract_prompt_text(params: &Value) -> String {
    if let Some(parts) = params
        .get("message")
        .and_then(|m| m.get("parts"))
        .and_then(Value::as_array)
    {
        let texts: Vec<&str> = parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect();
        if !texts.is_empty() {
            return texts.join("\n");
        }
    }
    params
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or("ok")
        .to_string()
}

pub(crate) async fn update_task_status(
    state: &ProtocolState,
    task_id: &str,
    new_state: &str,
    artifact: Option<Value>,
    error_msg: Option<String>,
) -> Result<Value, RouterError> {
    for _attempt in 0..4 {
        let Some(mut rec) = state.tasks.get(task_id).await.map_err(RouterError::from)? else {
            return Err(RouterError::NotFound(format!("task '{task_id}' not found")));
        };
        if let Some(obj) = rec.payload.as_object_mut() {
            obj.insert(
                "status".to_string(),
                json!({
                    "state": new_state,
                    "timestamp": now_unix_secs(),
                }),
            );
            if let Some(ref art) = artifact {
                let entry = obj
                    .entry("artifacts".to_string())
                    .or_insert_with(|| Value::Array(Vec::new()));
                if let Some(arr) = entry.as_array_mut() {
                    arr.push(art.clone());
                }
            }
            if let Some(ref err) = error_msg {
                obj.insert("error".to_string(), Value::String(err.clone()));
            }
        }
        match state
            .tasks
            .update_cas(task_id, rec.version, rec.payload.clone(), Some(TASK_TTL))
            .await
        {
            Ok(_) => {
                let is_final = is_terminal_state(new_state);
                let event = if let Some(ref art) = artifact {
                    json!({
                        "kind": "artifact-update",
                        "taskId": task_id,
                        "status": rec.payload["status"],
                        "artifact": art,
                        "artifacts": rec.payload["artifacts"],
                        "final": is_final,
                        "task": rec.payload,
                    })
                } else {
                    json!({
                        "kind": "status-update",
                        "taskId": task_id,
                        "status": rec.payload["status"],
                        "artifacts": rec.payload["artifacts"],
                        "final": is_final,
                        "task": rec.payload,
                    })
                };
                state.task_events.publish(task_id, event);
                return Ok(rec.payload);
            }
            Err(StoreError::Conflict) => continue,
            Err(e) => return Err(RouterError::from(e)),
        }
    }
    Err(RouterError::Conflict(format!(
        "CAS conflict updating task '{task_id}'"
    )))
}

fn meta_str<'a>(gk: &'a Value, flat: &'a Value, keys: &[&str]) -> Option<String> {
    for &k in keys {
        if let Some(s) = gk
            .get(k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
        if let Some(s) = flat
            .get(k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
    }
    None
}

fn meta_bool(gk: &Value, flat: &Value, key: &str) -> bool {
    gk.get(key)
        .and_then(Value::as_bool)
        .or_else(|| flat.get(key).and_then(Value::as_bool))
        .unwrap_or(false)
}

async fn execute_a2a_task(
    state: ProtocolState,
    task_id: String,
    params: Value,
    cancel: CancellationToken,
) -> Result<Value, RouterError> {
    if cancel.is_cancelled() {
        return update_task_status(&state, &task_id, "canceled", None, None).await;
    }

    update_task_status(&state, &task_id, "working", None, None).await?;

    let flat_meta = params.get("metadata").cloned().unwrap_or_else(|| json!({}));
    let gk = flat_meta
        .get("grandkeep")
        .cloned()
        .unwrap_or_else(|| json!({}));

    let node_id = meta_str(&gk, &flat_meta, &["node_id", "nodeId"]);
    let model = meta_str(&gk, &flat_meta, &["model"]);
    let wake = meta_bool(&gk, &flat_meta, "wake");

    if wake && let Some(publisher) = state.wake_publisher.read().await.clone() {
        let _ = publisher
            .publish_wake("a2a", node_id.as_deref(), flat_meta.clone())
            .await;
    }

    let exec_result: Result<Value, RouterError> = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            state.task_events.clear_cancel(&task_id);
            return update_task_status(&state, &task_id, "canceled", None, None).await;
        }
        res = async {
            if let Some(nid) = node_id {
                let method = meta_str(&gk, &flat_meta, &["method"]).unwrap_or_else(|| "POST".to_string());
                let path = meta_str(&gk, &flat_meta, &["path"]).unwrap_or_else(|| "/dispatch".to_string());
                let body_bytes = serde_json::to_vec(&params).ok().map(Bytes::from);
                let resp = state
                    .dispatcher
                    .forward(
                        &nid,
                        DispatchRequest {
                            method,
                            path,
                            headers: vec![("content-type".into(), "application/json".into())],
                            body: body_bytes,
                            timeout: Duration::from_secs(30),
                        },
                    )
                    .await?;
                Ok(json!({
                    "name": "dispatch-result",
                    "parts": [{
                        "kind": "data",
                        "data": {
                            "status": resp.status,
                            "body": String::from_utf8_lossy(&resp.body),
                        }
                    }]
                }))
            } else if let Some(m) = model {
                let prompt = extract_prompt_text(&params);
                let resp = state
                    .tiers
                    .chat(
                        Some(&m),
                        json!({
                            "messages": [{ "role": "user", "content": prompt }],
                            "stream": false
                        }),
                    )
                    .await?;
                let parsed: Value = serde_json::from_slice(&resp.body)
                    .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&resp.body) }));
                Ok(json!({
                    "name": "model-response",
                    "parts": [{ "kind": "data", "data": parsed }]
                }))
            } else {
                let prompt = extract_prompt_text(&params);
                Ok(json!({
                    "name": "response",
                    "parts": [{ "kind": "text", "text": format!("accepted: {prompt}") }]
                }))
            }
        } => res,
    };

    state.task_events.clear_cancel(&task_id);
    match exec_result {
        Ok(artifact) => {
            update_task_status(&state, &task_id, "completed", Some(artifact), None).await
        }
        Err(err) => {
            update_task_status(&state, &task_id, "failed", None, Some(err.to_string())).await
        }
    }
}

async fn handle_a2a(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Response {
    if let Err(err) = state
        .auth
        .verify_vault_request(&headers, Audience::A2a, Some("a2a:invoke"), true)
        .await
    {
        return err.into_jsonrpc_response(Value::Null);
    }

    let req: Value = match serde_json::from_slice(&raw_body) {
        Ok(v) => v,
        Err(e) => {
            return RouterError::BadRequest(format!("invalid JSON-RPC body: {e}"))
                .into_jsonrpc_response(Value::Null);
        }
    };
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let Some(method) = req.get("method").and_then(Value::as_str) else {
        return RouterError::BadRequest("missing JSON-RPC method".into()).into_jsonrpc_response(id);
    };
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    match method {
        "message/send" => {
            let msg_id = extract_message_id(&params);
            let task_id = msg_id
                .as_ref()
                .map(|m| format!("msg:{m}"))
                .unwrap_or_else(TaskRepo::new_task_id);
            let initial = json!({
                "id": task_id,
                "messageId": msg_id,
                "status": { "state": "submitted", "timestamp": now_unix_secs() },
                "artifacts": [],
                "metadata": params.get("metadata").cloned().unwrap_or_else(|| json!({})),
            });
            match state
                .tasks
                .create_idempotent(&task_id, initial, Some(TASK_TTL))
                .await
            {
                Ok((existing, false)) => jsonrpc_ok(id, existing.payload),
                Ok((_, true)) => {
                    let cancel = state.task_events.register_cancel(&task_id);
                    match execute_a2a_task(state.clone(), task_id, params, cancel).await {
                        Ok(task) => jsonrpc_ok(id, task),
                        Err(e) => e.into_jsonrpc_response(id),
                    }
                }
                Err(e) => RouterError::from(e).into_jsonrpc_response(id),
            }
        }
        "message/stream" => {
            let msg_id = extract_message_id(&params);
            let task_id = msg_id
                .as_ref()
                .map(|m| format!("msg:{m}"))
                .unwrap_or_else(TaskRepo::new_task_id);
            let rx = state.task_events.subscribe(&task_id);
            let cancel = state.task_events.register_cancel(&task_id);
            let initial = json!({
                "id": task_id,
                "messageId": msg_id,
                "status": { "state": "submitted", "timestamp": now_unix_secs() },
                "artifacts": [],
                "metadata": params.get("metadata").cloned().unwrap_or_else(|| json!({})),
            });
            match state
                .tasks
                .create_idempotent(&task_id, initial.clone(), Some(TASK_TTL))
                .await
            {
                Ok((existing, created)) => {
                    if created {
                        let st = state.clone();
                        let tid = task_id.clone();
                        tokio::spawn(async move {
                            let _ = execute_a2a_task(st, tid, params, cancel).await;
                        });
                    }
                    build_task_sse_stream(
                        id,
                        existing.payload,
                        rx,
                        state.shutdown.long_poll_token(),
                    )
                }
                Err(e) => {
                    state.task_events.clear_cancel(&task_id);
                    RouterError::from(e).into_jsonrpc_response(id)
                }
            }
        }
        "tasks/get" => {
            let tid = match extract_task_id(&params) {
                Ok(t) => t,
                Err(e) => return e.into_jsonrpc_response(id),
            };
            match state.tasks.get(&tid).await {
                Ok(Some(rec)) => jsonrpc_ok(id, rec.payload),
                Ok(None) => RouterError::NotFound(format!("task '{tid}' not found"))
                    .into_jsonrpc_response(id),
                Err(e) => RouterError::from(e).into_jsonrpc_response(id),
            }
        }
        "tasks/list" => {
            let after = params
                .get("cursor")
                .or_else(|| params.get("after"))
                .and_then(Value::as_str)
                .map(String::from);
            let limit = params
                .get("limit")
                .and_then(Value::as_u64)
                .map(|n| (n as usize).clamp(1, 200))
                .unwrap_or(50);
            match state.tasks.list(after, limit).await {
                Ok(page) => {
                    let tasks: Vec<Value> =
                        page.records.into_iter().map(|(_, r)| r.payload).collect();
                    jsonrpc_ok(
                        id,
                        json!({
                            "tasks": tasks,
                            "nextCursor": page.cursor,
                        }),
                    )
                }
                Err(e) => RouterError::from(e).into_jsonrpc_response(id),
            }
        }
        "tasks/cancel" => {
            let tid = match extract_task_id(&params) {
                Ok(t) => t,
                Err(e) => return e.into_jsonrpc_response(id),
            };
            state.task_events.cancel(&tid);
            match update_task_status(&state, &tid, "canceled", None, None).await {
                Ok(task) => jsonrpc_ok(id, task),
                Err(e) => e.into_jsonrpc_response(id),
            }
        }
        "tasks/resubscribe" => {
            let tid = match extract_task_id(&params) {
                Ok(t) => t,
                Err(e) => return e.into_jsonrpc_response(id),
            };
            // Subscribe BEFORE Store::get so live updates between snapshot read and stream loop are never lost.
            let rx = state.task_events.subscribe(&tid);
            match state.tasks.get(&tid).await {
                Ok(Some(rec)) => {
                    build_task_sse_stream(id, rec.payload, rx, state.shutdown.long_poll_token())
                }
                Ok(None) => RouterError::NotFound(format!("task '{tid}' not found"))
                    .into_jsonrpc_response(id),
                Err(e) => RouterError::from(e).into_jsonrpc_response(id),
            }
        }
        other => RouterError::BadRequest(format!("unknown A2A method '{other}'"))
            .into_jsonrpc_response(id),
    }
}

fn build_task_sse_stream(
    rpc_id: Value,
    snapshot: Value,
    rx: broadcast::Receiver<Value>,
    shutdown_token: CancellationToken,
) -> Response {
    let terminal = snapshot
        .get("status")
        .and_then(|s| s.get("state"))
        .and_then(Value::as_str)
        .is_some_and(is_terminal_state);

    let task_id = snapshot
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let initial_result = json!({
        "kind": "status-update",
        "taskId": task_id,
        "status": snapshot["status"],
        "artifacts": snapshot["artifacts"],
        "final": terminal,
        "task": snapshot,
    });
    let initial_payload = json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "result": initial_result,
    });
    let initial_event = Ok::<Event, Infallible>(
        Event::default()
            .event("task")
            .data(initial_payload.to_string()),
    );

    if terminal {
        return sse_response(
            stream::once(async move { initial_event }),
            shutdown_token,
            DEFAULT_SSE_KEEPALIVE,
        );
    }

    let rpc_id_tail = rpc_id.clone();
    let tail = stream::unfold((rx, false), move |(mut rx, finished)| {
        let id = rpc_id_tail.clone();
        async move {
            if finished {
                return None;
            }
            loop {
                match rx.recv().await {
                    Ok(ev) => {
                        let done = ev
                            .get("status")
                            .and_then(|s| s.get("state"))
                            .and_then(Value::as_str)
                            .is_some_and(is_terminal_state);
                        let payload = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": ev,
                        });
                        let sse_ev = Event::default().event("task").data(payload.to_string());
                        return Some((Ok(sse_ev), (rx, done)));
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        }
    });

    let full = stream::once(async move { initial_event }).chain(tail);
    sse_response(full, shutdown_token, DEFAULT_SSE_KEEPALIVE)
}
