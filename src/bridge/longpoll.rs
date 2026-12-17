use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use bytes::Bytes;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};

use crate::auth::{Audience, AuthService};
use crate::dispatch::DispatchResponse;
use crate::edge::shutdown::ShutdownCoordinator;
use crate::error::RouterError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LongPollTask {
    pub stream_id: u64,
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body_b64: Option<String>,
}

struct NodeQueue {
    tasks: std::sync::Mutex<VecDeque<LongPollTask>>,
    notify: Notify,
}

impl NodeQueue {
    fn new() -> Self {
        Self {
            tasks: std::sync::Mutex::new(VecDeque::new()),
            notify: Notify::new(),
        }
    }
}

pub struct LongPollBroker {
    next_stream_id: AtomicU64,
    queues: DashMap<String, Arc<NodeQueue>>,
    waiters: DashMap<u64, oneshot::Sender<DispatchResponse>>,
}

impl Default for LongPollBroker {
    fn default() -> Self {
        Self::new()
    }
}

impl LongPollBroker {
    pub fn new() -> Self {
        Self {
            next_stream_id: AtomicU64::new(1),
            queues: DashMap::new(),
            waiters: DashMap::new(),
        }
    }

    pub fn enqueue(
        &self,
        node_id: &str,
        method: String,
        path: String,
        headers: Vec<(String, String)>,
        body: Option<Bytes>,
    ) -> (u64, oneshot::Receiver<DispatchResponse>) {
        use base64::Engine;
        let stream_id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.waiters.insert(stream_id, tx);

        let body_b64 = body
            .filter(|b| !b.is_empty())
            .map(|b| base64::engine::general_purpose::STANDARD.encode(b));

        let queue = self
            .queues
            .entry(node_id.to_string())
            .or_insert_with(|| Arc::new(NodeQueue::new()))
            .clone();
        queue.tasks.lock().unwrap().push_back(LongPollTask {
            stream_id,
            method,
            path,
            headers,
            body_b64,
        });
        queue.notify.notify_one();
        (stream_id, rx)
    }

    pub async fn poll(
        &self,
        node_id: &str,
        wait: Duration,
        shutdown: &ShutdownCoordinator,
    ) -> Vec<LongPollTask> {
        let queue = self
            .queues
            .entry(node_id.to_string())
            .or_insert_with(|| Arc::new(NodeQueue::new()))
            .clone();

        let drain_now = |q: &NodeQueue| -> Vec<LongPollTask> {
            let mut guard = q.tasks.lock().unwrap();
            guard.drain(..).collect()
        };

        let notified = queue.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let immediate = drain_now(&queue);
        if !immediate.is_empty() || wait.is_zero() {
            return immediate;
        }

        let token = shutdown.long_poll_token();
        let sleep = tokio::time::sleep(wait);
        tokio::pin!(sleep);

        tokio::select! {
            biased;
            _ = token.cancelled() => Vec::new(),
            _ = &mut notified => drain_now(&queue),
            _ = &mut sleep => drain_now(&queue),
        }
    }

    pub fn respond(&self, stream_id: u64, resp: DispatchResponse) -> Result<(), RouterError> {
        let Some((_, tx)) = self.waiters.remove(&stream_id) else {
            return Err(RouterError::NotFound(format!(
                "long-poll stream_id {stream_id} not found or timed out"
            )));
        };
        let _ = tx.send(resp);
        Ok(())
    }
}

#[derive(Clone)]
pub struct LongPollRouteState {
    pub auth: Arc<AuthService>,
    pub shutdown: ShutdownCoordinator,
    pub broker: Arc<LongPollBroker>,
}

pub fn router(state: LongPollRouteState) -> Router {
    Router::new()
        .route("/worker/poll", post(handle_worker_poll))
        .route("/worker/respond/{stream_id}", post(handle_worker_respond))
        .with_state(state)
}

#[derive(Debug, Default, Deserialize)]
struct PollRequest {
    node_id: Option<String>,
    wait_secs: Option<u64>,
}

async fn handle_worker_poll(
    State(state): State<LongPollRouteState>,
    headers: HeaderMap,
    Json(req): Json<PollRequest>,
) -> Response {
    let claims = match state
        .auth
        .verify_vault_request(&headers, Audience::Worker, None, false)
        .await
    {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };

    let node_id = req
        .node_id
        .or(claims.node_id)
        .unwrap_or_else(|| claims.sub.clone());
    let wait = Duration::from_secs(req.wait_secs.unwrap_or(25).min(30));

    let tasks = state.broker.poll(&node_id, wait, &state.shutdown).await;
    if tasks.is_empty() {
        return StatusCode::NO_CONTENT.into_response();
    }
    Json(json!({ "tasks": tasks })).into_response()
}

#[derive(Debug, Deserialize)]
struct RespondRequest {
    status: u16,
    #[serde(default)]
    headers: Vec<(String, String)>,
    #[serde(default)]
    body_b64: Option<String>,
    #[serde(default)]
    body_text: Option<String>,
}

async fn handle_worker_respond(
    State(state): State<LongPollRouteState>,
    headers: HeaderMap,
    Path(stream_id): Path<u64>,
    Json(req): Json<RespondRequest>,
) -> Result<Json<Value>, RouterError> {
    state
        .auth
        .verify_vault_request(&headers, Audience::Worker, None, false)
        .await?;

    let body = if let Some(b64) = req.body_b64 {
        use base64::Engine;
        Bytes::from(
            base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map_err(|e| RouterError::BadRequest(format!("invalid body_b64: {e}")))?,
        )
    } else if let Some(txt) = req.body_text {
        Bytes::from(txt)
    } else {
        Bytes::new()
    };

    state.broker.respond(
        stream_id,
        DispatchResponse {
            status: req.status,
            headers: req.headers,
            body,
        },
    )?;

    Ok(Json(json!({ "accepted": true, "stream_id": stream_id })))
}
