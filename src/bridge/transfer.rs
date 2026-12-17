use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;

use crate::auth::{Audience, AuthService};
use crate::bridge::frames::{StreamKind, TransferMeta};
use crate::bridge::tunnel::{InboundStreamEvent, OpenStreamParams, WorkerTunnelHub};
use crate::error::RouterError;
use crate::protocols::WakePublisher;
use crate::util::hex_encode;

const OFFLINE_GCS_HINT: &str = "gs://grandkeep-hosted-temp-junk";

#[derive(Clone)]
pub struct TransferRouteState {
    pub auth: Arc<AuthService>,
    pub hub: Arc<WorkerTunnelHub>,
    pub wake_publisher: Arc<RwLock<Option<Arc<dyn WakePublisher>>>>,
}

pub fn router(state: TransferRouteState) -> Router {
    Router::new()
        .route(
            "/transfer/{node_id}",
            get(handle_transfer_get)
                .put(handle_transfer_put)
                .post(handle_transfer_put),
        )
        .route("/transfer/fleet", post(handle_transfer_fleet))
        .with_state(state)
}

#[derive(Debug, Default, Deserialize)]
struct TransferQuery {
    path: String,
    #[serde(default)]
    offset: u64,
    #[serde(default)]
    wake_if_offline: bool,
    #[serde(default)]
    max_bytes: Option<u64>,
}

async fn resolve_online_conn(
    state: &TransferRouteState,
    node_id: &str,
    wake_if_offline: bool,
    path: &str,
) -> Result<String, RouterError> {
    if let Some(cid) = state.hub.conn_id_for_node(node_id).await {
        return Ok(cid);
    }

    if wake_if_offline && let Some(publisher) = state.wake_publisher.read().await.clone() {
        let _ = publisher
            .publish_wake("transfer", Some(node_id), json!({ "path": path }))
            .await;
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if let Some(cid) = state.hub.conn_id_for_node(node_id).await {
                return Ok(cid);
            }
        }
    }

    Err(RouterError::UpstreamUnavailable(format!(
        "node '{node_id}' is offline; wake via swarm-wake or stage async handoff in {OFFLINE_GCS_HINT}"
    )))
}

fn validate_rel_path(path: &str) -> Result<String, RouterError> {
    let trimmed = path.trim();
    if trimmed.is_empty()
        || trimmed.contains('\0')
        || trimmed.starts_with('/')
        || trimmed.contains("..")
    {
        return Err(RouterError::Forbidden(
            "invalid transfer relative path (absolute, null, or parent traversal forbidden)".into(),
        ));
    }
    Ok(trimmed.to_string())
}

async fn handle_transfer_get(
    State(state): State<TransferRouteState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Query(q): Query<TransferQuery>,
) -> Response {
    if let Err(e) = state
        .auth
        .verify_vault_request(&headers, Audience::Dispatch, Some("transfer:read"), false)
        .await
    {
        return e.into_response();
    }

    let rel_path = match validate_rel_path(&q.path) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };

    let conn_id = match resolve_online_conn(&state, &node_id, q.wake_if_offline, &rel_path).await {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "error": {
                        "code": "node_offline",
                        "message": e.to_string(),
                        "async_fallback": OFFLINE_GCS_HINT,
                    }
                })),
            )
                .into_response();
        }
    };

    let mut stream = match state
        .hub
        .open_duplex_stream(
            &conn_id,
            OpenStreamParams {
                kind: StreamKind::FileTransfer,
                method: "GET".into(),
                path: format!("/transfer/{node_id}"),
                headers: Vec::new(),
                timeout_ms: 120_000,
                transfer_meta: Some(TransferMeta {
                    path: rel_path,
                    offset: q.offset,
                    expected_size: None,
                    max_bytes: q.max_bytes,
                }),
            },
        )
        .await
    {
        Ok(s) => s,
        Err(e) => return e.into_response(),
    };

    let head = match tokio::time::timeout(Duration::from_secs(30), &mut stream.head_rx).await {
        Ok(Ok(h)) => h,
        Ok(Err(_)) => {
            return RouterError::UpstreamUnavailable("worker closed before transfer head".into())
                .into_response();
        }
        Err(_) => {
            stream.cancel("transfer head timeout").await;
            return RouterError::UpstreamTimeout.into_response();
        }
    };

    let status = StatusCode::from_u16(head.status).unwrap_or(StatusCode::OK);
    let mut header_sha: Option<String> = None;
    for (k, v) in &head.headers {
        if k.eq_ignore_ascii_case("x-content-sha256") {
            header_sha = Some(v.clone());
        }
    }

    // Stream chunks straight out of the tunnel into Axum Body with zero full-file RAM buffering
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(16);
    tokio::spawn(async move {
        let mut hasher = Sha256::new();
        let mut total_bytes: u64 = 0;

        while let Some(ev) = stream.events_rx.recv().await {
            match ev {
                InboundStreamEvent::Data { data, eof } => {
                    let len = data.len();
                    if len > 0 {
                        hasher.update(&data);
                        total_bytes += len as u64;
                        if tx.send(Ok(data)).await.is_err() {
                            stream.cancel("client disconnected").await;
                            return;
                        }
                        let _ = stream.send_window_update(len as u32).await;
                    }
                    if eof {
                        // Continue briefly to allow TrailerSha256 verification if queued
                    }
                }
                InboundStreamEvent::Trailer(trailer) => {
                    stream.mark_finished();
                    let actual = hex_encode(&hasher.finalize());
                    if !trailer.sha256_hex.is_empty()
                        && !actual.eq_ignore_ascii_case(&trailer.sha256_hex)
                    {
                        let _ = tx
                            .send(Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!(
                                    "transfer sha256 mismatch: expected {}, got {actual}",
                                    trailer.sha256_hex
                                ),
                            )))
                            .await;
                    } else if trailer.total_bytes != total_bytes {
                        let _ = tx
                            .send(Err(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                format!(
                                    "transfer byte count mismatch: expected {}, got {total_bytes}",
                                    trailer.total_bytes
                                ),
                            )))
                            .await;
                    }
                    return;
                }
                InboundStreamEvent::Canceled(reason) => {
                    stream.mark_finished();
                    let _ = tx
                        .send(Err(std::io::Error::other(format!(
                            "worker canceled transfer: {reason}"
                        ))))
                        .await;
                    return;
                }
            }
        }
    });

    let body_stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    let mut resp = Response::new(Body::from_stream(body_stream));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    if let Some(sha) = header_sha
        && let Ok(hv) = HeaderValue::from_str(&sha)
    {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-content-sha256"), hv);
    }
    resp
}

async fn handle_transfer_put(
    State(state): State<TransferRouteState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Query(q): Query<TransferQuery>,
    body: Body,
) -> Response {
    if let Err(e) = state
        .auth
        .verify_vault_request(&headers, Audience::Dispatch, Some("transfer:write"), true)
        .await
    {
        return e.into_response();
    }

    let rel_path = match validate_rel_path(&q.path) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };

    let conn_id = match resolve_online_conn(&state, &node_id, q.wake_if_offline, &rel_path).await {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "error": {
                        "code": "node_offline",
                        "message": e.to_string(),
                        "async_fallback": OFFLINE_GCS_HINT,
                    }
                })),
            )
                .into_response();
        }
    };

    let expected_size = headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());

    let mut stream = match state
        .hub
        .open_duplex_stream(
            &conn_id,
            OpenStreamParams {
                kind: StreamKind::FileTransfer,
                method: "PUT".into(),
                path: format!("/transfer/{node_id}"),
                headers: Vec::new(),
                timeout_ms: 120_000,
                transfer_meta: Some(TransferMeta {
                    path: rel_path.clone(),
                    offset: q.offset,
                    expected_size,
                    max_bytes: q.max_bytes,
                }),
            },
        )
        .await
    {
        Ok(s) => s,
        Err(e) => return e.into_response(),
    };

    let mut data_stream = body.into_data_stream();
    let mut hasher = Sha256::new();
    let mut total_bytes: u64 = 0;

    while let Some(chunk_res) = data_stream.next().await {
        let chunk = match chunk_res {
            Ok(c) => c,
            Err(e) => {
                stream.cancel(format!("client stream error: {e}")).await;
                return RouterError::BadRequest(format!("body stream error: {e}")).into_response();
            }
        };
        if let Some(limit) = q.max_bytes
            && total_bytes.saturating_add(chunk.len() as u64) > limit
        {
            stream.cancel("transfer quota exceeded").await;
            return RouterError::PayloadTooLarge {
                max_bytes: limit as usize,
            }
            .into_response();
        }
        hasher.update(&chunk);
        total_bytes += chunk.len() as u64;
        if let Err(e) = stream.send_chunk(chunk, false).await {
            return e.into_response();
        }
    }

    // Signal EOF and send TrailerSha256
    if let Err(e) = stream.send_chunk(Bytes::new(), true).await {
        return e.into_response();
    }
    let sha256_hex = hex_encode(&hasher.finalize());
    if let Err(e) = stream.send_trailer(sha256_hex.clone(), total_bytes).await {
        return e.into_response();
    }

    let head = match tokio::time::timeout(Duration::from_secs(30), &mut stream.head_rx).await {
        Ok(Ok(h)) => {
            stream.mark_finished();
            h
        }
        Ok(Err(_)) => {
            return RouterError::UpstreamUnavailable("worker closed before transfer ack".into())
                .into_response();
        }
        Err(_) => {
            stream.cancel("transfer ack timeout").await;
            return RouterError::UpstreamTimeout.into_response();
        }
    };

    let status = StatusCode::from_u16(head.status).unwrap_or(StatusCode::OK);
    (
        status,
        Json(json!({
            "node_id": node_id,
            "path": rel_path,
            "bytes": total_bytes,
            "sha256": sha256_hex,
            "status": head.status,
        })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct FleetTransferRequest {
    node_ids: Vec<String>,
    path: String,
    data_b64: String,
    #[serde(default)]
    wake_if_offline: bool,
}

async fn handle_transfer_fleet(
    State(state): State<TransferRouteState>,
    headers: HeaderMap,
    Json(req): Json<FleetTransferRequest>,
) -> Result<Json<Value>, RouterError> {
    state
        .auth
        .verify_vault_request(&headers, Audience::Dispatch, Some("transfer:write"), true)
        .await?;

    let rel_path = validate_rel_path(&req.path)?;
    use base64::Engine;
    let payload = Bytes::from(
        base64::engine::general_purpose::STANDARD
            .decode(&req.data_b64)
            .map_err(|e| RouterError::BadRequest(format!("invalid data_b64: {e}")))?,
    );
    let sha256_hex = hex_encode(&Sha256::digest(&payload));
    let total_bytes = payload.len() as u64;

    let mut handles = Vec::with_capacity(req.node_ids.len());
    for node_id in req.node_ids {
        let st = state.clone();
        let path = rel_path.clone();
        let bytes = payload.clone();
        let sha = sha256_hex.clone();
        let wake = req.wake_if_offline;

        handles.push(tokio::spawn(async move {
            let conn_id = match resolve_online_conn(&st, &node_id, wake, &path).await {
                Ok(c) => c,
                Err(e) => {
                    return json!({
                        "node_id": node_id,
                        "status": 503,
                        "bytes": 0,
                        "sha256": null,
                        "error": e.to_string(),
                    });
                }
            };
            let mut stream = match st
                .hub
                .open_duplex_stream(
                    &conn_id,
                    OpenStreamParams {
                        kind: StreamKind::FileTransfer,
                        method: "PUT".into(),
                        path: format!("/transfer/{node_id}"),
                        headers: Vec::new(),
                        timeout_ms: 60_000,
                        transfer_meta: Some(TransferMeta {
                            path: path.clone(),
                            offset: 0,
                            expected_size: Some(total_bytes),
                            max_bytes: None,
                        }),
                    },
                )
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    return json!({
                        "node_id": node_id,
                        "status": e.status_code().as_u16(),
                        "bytes": 0,
                        "sha256": null,
                        "error": e.to_string(),
                    });
                }
            };

            if let Err(e) = stream.send_chunk(bytes, true).await {
                return json!({ "node_id": node_id, "status": 502, "error": e.to_string() });
            }
            if let Err(e) = stream.send_trailer(sha.clone(), total_bytes).await {
                return json!({ "node_id": node_id, "status": 502, "error": e.to_string() });
            }
            match tokio::time::timeout(Duration::from_secs(30), &mut stream.head_rx).await {
                Ok(Ok(head)) => {
                    stream.mark_finished();
                    json!({
                        "node_id": node_id,
                        "status": head.status,
                        "bytes": total_bytes,
                        "sha256": sha,
                    })
                }
                _ => json!({
                    "node_id": node_id,
                    "status": 504,
                    "bytes": 0,
                    "error": "worker transfer ack timeout",
                }),
            }
        }));
    }

    let mut results = Vec::with_capacity(handles.len());
    for h in handles {
        if let Ok(r) = h.await {
            results.push(r);
        }
    }

    Ok(Json(json!({ "results": results })))
}
