use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::auth::Audience;
use crate::dispatch::DispatchRequest;
use crate::dispatch::registry::NodeInfo;
use crate::error::RouterError;
use crate::protocols::ProtocolState;
use crate::protocols::a2a::update_task_status;
use crate::util::now_unix_secs;

const INBOX_TTL: Duration = Duration::from_secs(7 * 24 * 3600);

pub fn router() -> Router<ProtocolState> {
    Router::new()
        .route("/api/inbox", get(list_inbox))
        .route("/api/inbox/{id}", get(get_inbox_item))
        .route("/api/inbox/{id}/resolve", post(resolve_inbox_item))
        .route("/nodes", get(list_nodes))
        .route("/nodes/register", post(register_node))
        .route("/nodes/{id}", get(get_node).delete(delete_node))
        .route("/dispatch", post(dispatch_node))
}

#[derive(Debug, Deserialize)]
struct InboxQuery {
    after: Option<String>,
    limit: Option<usize>,
    status: Option<String>,
    kind: Option<String>,
}

async fn list_inbox(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    Query(q): Query<InboxQuery>,
) -> Result<Json<Value>, RouterError> {
    state
        .auth
        .verify_vault_request(&headers, Audience::Inbox, Some("inbox:read"), false)
        .await?;

    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let page = state
        .inbox
        .list(q.after, limit)
        .await
        .map_err(RouterError::from)?;

    let mut items = Vec::new();
    for (_id, rec) in page.records {
        if let Some(ref st) = q.status
            && rec.payload.get("status").and_then(Value::as_str) != Some(st.as_str())
        {
            continue;
        }
        if let Some(ref kd) = q.kind
            && rec.payload.get("kind").and_then(Value::as_str) != Some(kd.as_str())
        {
            continue;
        }
        items.push(rec.payload);
    }

    Ok(Json(json!({
        "items": items,
        "nextCursor": page.cursor,
    })))
}

async fn get_inbox_item(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, RouterError> {
    state
        .auth
        .verify_vault_request(&headers, Audience::Inbox, Some("inbox:read"), false)
        .await?;

    let rec = state
        .inbox
        .get_item(&id)
        .await
        .map_err(RouterError::from)?
        .ok_or_else(|| RouterError::NotFound(format!("inbox item '{id}' not found")))?;
    Ok(Json(rec.payload))
}

#[derive(Debug, Default, Deserialize)]
struct ResolveRequest {
    decision: Option<String>,
    approved: Option<bool>,
    note: Option<String>,
}

async fn resolve_inbox_item(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<ResolveRequest>,
) -> Result<Json<Value>, RouterError> {
    let claims = state
        .auth
        .verify_vault_request(&headers, Audience::Inbox, Some("inbox:write"), true)
        .await?;

    let mut rec = state
        .inbox
        .get_item(&id)
        .await
        .map_err(RouterError::from)?
        .ok_or_else(|| RouterError::NotFound(format!("inbox item '{id}' not found")))?;

    let decision = match (body.decision.as_deref(), body.approved) {
        (Some(d), _) => d.trim().to_ascii_lowercase(),
        (None, Some(true)) => "approved".to_string(),
        (None, Some(false)) => "denied".to_string(),
        (None, None) => "approved".to_string(),
    };
    let is_denied = matches!(decision.as_str(), "denied" | "rejected" | "deny" | "reject");

    let now = now_unix_secs();
    let resolution = json!({
        "id": id,
        "decision": decision,
        "resolvedBy": claims.sub,
        "resolvedAt": now,
        "note": body.note,
    });

    if let Some(obj) = rec.payload.as_object_mut() {
        obj.insert("status".to_string(), Value::String("resolved".into()));
        obj.insert("resolution".to_string(), resolution.clone());
    }

    state
        .inbox
        .update_cas(&id, rec.version, rec.payload.clone(), Some(INBOX_TTL))
        .await
        .map_err(RouterError::from)?;

    if let Some(tid) = rec
        .payload
        .get("task_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        && let Ok(Some(_)) = state.tasks.get(tid).await
    {
        let next_state = if is_denied { "canceled" } else { "working" };
        let _ = update_task_status(&state, tid, next_state, None, None).await;
    }

    state.approvals.resolve(&id, resolution);
    Ok(Json(rec.payload))
}

async fn list_nodes(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
) -> Result<Json<Value>, RouterError> {
    state
        .auth
        .verify_vault_request(&headers, Audience::Nodes, Some("nodes:read"), false)
        .await?;

    let nodes = state.registry.list_public().await;
    Ok(Json(json!({ "nodes": nodes })))
}

async fn get_node(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, RouterError> {
    state
        .auth
        .verify_vault_request(&headers, Audience::Nodes, Some("nodes:read"), false)
        .await?;

    let handle = state
        .registry
        .get(&id)
        .ok_or_else(|| RouterError::NotFound(format!("node '{id}' not found")))?;
    let info = handle.info.read().await.clone();
    Ok(Json(json!(info.public_summary())))
}

async fn register_node(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    Json(info): Json<NodeInfo>,
) -> Result<(StatusCode, Json<Value>), RouterError> {
    state
        .auth
        .verify_vault_request(&headers, Audience::Nodes, Some("nodes:register"), true)
        .await?;

    let public = info.public_summary();
    state.registry.register(info).await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "registered": true,
            "node": public,
        })),
    ))
}

async fn delete_node(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, RouterError> {
    state
        .auth
        .verify_vault_request(&headers, Audience::Nodes, Some("nodes:register"), true)
        .await?;

    let deleted = state.registry.unregister(&id).await?;
    if !deleted {
        return Err(RouterError::NotFound(format!("node '{id}' not found")));
    }
    Ok(Json(json!({
        "deleted": true,
        "node_id": id,
    })))
}

#[derive(Debug, Deserialize)]
struct DispatchHttpBody {
    node_id: String,
    method: Option<String>,
    path: Option<String>,
    headers: Option<Vec<(String, String)>>,
    body: Option<Value>,
    timeout_secs: Option<u64>,
}

async fn dispatch_node(
    State(state): State<ProtocolState>,
    headers: HeaderMap,
    Json(req): Json<DispatchHttpBody>,
) -> Result<Json<Value>, RouterError> {
    state
        .auth
        .verify_vault_request(&headers, Audience::Dispatch, Some("dispatch:invoke"), true)
        .await?;

    let mut fwd_headers = req.headers.unwrap_or_default();
    let has_content_type = fwd_headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("content-type"));
    let raw_body = req
        .body
        .map(|v| {
            if !has_content_type {
                fwd_headers.push(("content-type".to_string(), "application/json".to_string()));
            }
            serde_json::to_vec(&v).unwrap_or_default()
        })
        .map(Bytes::from);
    let timeout = Duration::from_secs(req.timeout_secs.unwrap_or(30).clamp(1, 300));
    let resp = state
        .dispatcher
        .forward(
            &req.node_id,
            DispatchRequest {
                method: req.method.unwrap_or_else(|| "POST".to_string()),
                path: req.path.unwrap_or_else(|| "/dispatch".to_string()),
                headers: fwd_headers,
                body: raw_body,
                timeout,
            },
        )
        .await?;

    let parsed_body = serde_json::from_slice::<Value>(&resp.body)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&resp.body).into_owned()));

    Ok(Json(json!({
        "status": resp.status,
        "headers": resp.headers,
        "body": parsed_body,
    })))
}
