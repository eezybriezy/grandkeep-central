use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::extract::{RawQuery, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use uuid::Uuid;

use crate::auth::tickets::redeem_ws_ticket;
use crate::auth::{Audience, AuthService};
use crate::bridge::frames::{
    DEFAULT_STREAM_WINDOW, FlowWindow, StreamKind, TRANSFER_CHUNK_SIZE, TransferMeta, TunnelFrame,
};
use crate::dispatch::registry::{NodeInfo, NodeRegistry, NodeTransport};
use crate::dispatch::{DispatchRequest, DispatchResponse, TunnelForwarder};
use crate::edge::shutdown::ShutdownCoordinator;
use crate::error::RouterError;
use crate::util::now_unix_secs;

#[derive(Debug, Clone)]
pub struct OpenStreamParams {
    pub kind: StreamKind,
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub timeout_ms: u64,
    pub transfer_meta: Option<TransferMeta>,
}

#[derive(Debug, Clone)]
pub struct ResponseHeadInfo {
    pub status: u16,
    pub headers: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct TrailerInfo {
    pub sha256_hex: String,
    pub total_bytes: u64,
}

#[derive(Debug)]
pub enum InboundStreamEvent {
    Data { data: Bytes, eof: bool },
    Trailer(TrailerInfo),
    Canceled(String),
}

struct ActiveStream {
    head_tx: std::sync::Mutex<Option<oneshot::Sender<ResponseHeadInfo>>>,
    event_tx: mpsc::Sender<InboundStreamEvent>,
    send_window: Arc<FlowWindow>,
}

struct WorkerConn {
    conn_id: String,
    node_id: String,
    outbound_tx: mpsc::Sender<TunnelFrame>,
    streams: DashMap<u64, Arc<ActiveStream>>,
    last_activity: std::sync::Mutex<Instant>,
}

impl WorkerConn {
    fn touch(&self) {
        *self.last_activity.lock().unwrap() = Instant::now();
    }

    fn last_activity(&self) -> Instant {
        *self.last_activity.lock().unwrap()
    }
}

/// Maximum response bytes buffered by unary `TunnelForwarder::forward_tunnel` (10 MiB; use `/transfer/*` for larger streams).
pub const MAX_DISPATCH_RESPONSE_BYTES: usize = 10 * 1024 * 1024;

/// Duplex handle returned to callers (`/transfer/*`, streaming dispatch) for a multiplexed tunnel stream.
pub struct DuplexTunnelStream {
    pub stream_id: u64,
    conn: Arc<WorkerConn>,
    send_window: Arc<FlowWindow>,
    next_seq: u64,
    finished: bool,
    pub head_rx: oneshot::Receiver<ResponseHeadInfo>,
    pub events_rx: mpsc::Receiver<InboundStreamEvent>,
}

impl DuplexTunnelStream {
    pub fn mark_finished(&mut self) {
        self.finished = true;
    }

    /// Sends a raw data chunk honoring `FlowWindow` backpressure (`<= TRANSFER_CHUNK_SIZE` slices).
    pub async fn send_chunk(&mut self, data: Bytes, eof: bool) -> Result<(), RouterError> {
        if data.is_empty() {
            let seq = self.next_seq;
            self.next_seq += 1;
            self.conn.touch();
            return self
                .conn
                .outbound_tx
                .send(TunnelFrame::DataChunk {
                    stream_id: self.stream_id,
                    seq,
                    data,
                    eof,
                })
                .await
                .map_err(|_| RouterError::UpstreamUnavailable("worker tunnel closed".into()));
        }

        let mut offset = 0usize;
        while offset < data.len() {
            let remaining = data.len() - offset;
            let want = remaining.min(TRANSFER_CHUNK_SIZE);
            let granted = self.send_window.acquire(want).await;
            let end = offset + granted;
            let is_last = eof && end == data.len();
            let slice = data.slice(offset..end);
            let seq = self.next_seq;
            self.next_seq += 1;
            self.conn.touch();
            self.conn
                .outbound_tx
                .send(TunnelFrame::DataChunk {
                    stream_id: self.stream_id,
                    seq,
                    data: slice,
                    eof: is_last,
                })
                .await
                .map_err(|_| RouterError::UpstreamUnavailable("worker tunnel closed".into()))?;
            offset = end;
        }
        Ok(())
    }

    pub async fn send_trailer(
        &self,
        sha256_hex: String,
        total_bytes: u64,
    ) -> Result<(), RouterError> {
        self.conn.touch();
        self.conn
            .outbound_tx
            .send(TunnelFrame::TrailerSha256 {
                stream_id: self.stream_id,
                sha256_hex,
                total_bytes,
            })
            .await
            .map_err(|_| RouterError::UpstreamUnavailable("worker tunnel closed".into()))
    }

    pub async fn send_window_update(&self, credit_bytes: u32) -> Result<(), RouterError> {
        self.conn.touch();
        self.conn
            .outbound_tx
            .send(TunnelFrame::WindowUpdate {
                stream_id: self.stream_id,
                credit_bytes,
            })
            .await
            .map_err(|_| RouterError::UpstreamUnavailable("worker tunnel closed".into()))
    }

    pub async fn cancel(&mut self, reason: impl Into<String>) {
        self.finished = true;
        self.conn.streams.remove(&self.stream_id);
        let _ = self
            .conn
            .outbound_tx
            .send(TunnelFrame::CancelStream {
                stream_id: self.stream_id,
                reason: reason.into(),
            })
            .await;
    }
}

impl Drop for DuplexTunnelStream {
    fn drop(&mut self) {
        self.conn.streams.remove(&self.stream_id);
        if !self.finished {
            let _ = self.conn.outbound_tx.try_send(TunnelFrame::CancelStream {
                stream_id: self.stream_id,
                reason: "stream dropped by caller".into(),
            });
        }
    }
}

pub struct WorkerTunnelHub {
    registry: Arc<NodeRegistry>,
    conns: DashMap<String, Arc<WorkerConn>>,
    next_stream_id: AtomicU64,
    ws_idle_close: Option<Duration>,
}

impl WorkerTunnelHub {
    pub fn new(registry: Arc<NodeRegistry>, ws_idle_close: Option<Duration>) -> Self {
        Self {
            registry,
            conns: DashMap::new(),
            next_stream_id: AtomicU64::new(1),
            ws_idle_close,
        }
    }

    pub fn active_connection_count(&self) -> usize {
        self.conns.len()
    }

    pub async fn conn_id_for_node(&self, node_id: &str) -> Option<String> {
        let handle = self.registry.get(node_id)?;
        match &handle.info.read().await.transport {
            NodeTransport::OutboundWs { conn_id } => Some(conn_id.clone()),
            NodeTransport::DirectHttp { .. } => None,
        }
    }

    pub async fn open_duplex_stream(
        &self,
        conn_id: &str,
        params: OpenStreamParams,
    ) -> Result<DuplexTunnelStream, RouterError> {
        let conn = self
            .conns
            .get(conn_id)
            .map(|e| e.value().clone())
            .ok_or_else(|| {
                RouterError::UpstreamUnavailable(format!(
                    "worker tunnel connection '{conn_id}' offline"
                ))
            })?;

        let stream_id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let (head_tx, head_rx) = oneshot::channel();
        let (event_tx, events_rx) = mpsc::channel(64);
        let send_window = Arc::new(FlowWindow::new(DEFAULT_STREAM_WINDOW));

        let active = Arc::new(ActiveStream {
            head_tx: std::sync::Mutex::new(Some(head_tx)),
            event_tx,
            send_window: send_window.clone(),
        });
        conn.streams.insert(stream_id, active);
        conn.touch();

        let open_frame = TunnelFrame::OpenStream {
            stream_id,
            kind: params.kind,
            method: params.method,
            path: params.path,
            headers: params.headers,
            timeout_ms: params.timeout_ms,
            transfer_meta: params.transfer_meta,
        };
        if conn.outbound_tx.send(open_frame).await.is_err() {
            conn.streams.remove(&stream_id);
            return Err(RouterError::UpstreamUnavailable(
                "worker tunnel disconnected while opening stream".into(),
            ));
        }

        Ok(DuplexTunnelStream {
            stream_id,
            conn,
            send_window,
            next_seq: 0,
            finished: false,
            head_rx,
            events_rx,
        })
    }

    async fn register_conn(
        &self,
        node_id: String,
        capabilities: Vec<String>,
        outbound_tx: mpsc::Sender<TunnelFrame>,
    ) -> Result<Arc<WorkerConn>, RouterError> {
        let conn_id = Uuid::now_v7().to_string();
        let conn = Arc::new(WorkerConn {
            conn_id: conn_id.clone(),
            node_id: node_id.clone(),
            outbound_tx,
            streams: DashMap::new(),
            last_activity: std::sync::Mutex::new(Instant::now()),
        });
        self.conns.insert(conn_id.clone(), conn.clone());

        self.registry
            .register(NodeInfo {
                node_id: node_id.clone(),
                name: node_id,
                capabilities,
                transport: NodeTransport::OutboundWs { conn_id },
                max_concurrency: 16,
                last_seen: now_unix_secs(),
            })
            .await?;

        Ok(conn)
    }

    async fn unregister_conn(&self, conn: &WorkerConn) {
        self.conns.remove(&conn.conn_id);
        // Cancel any streams still waiting on this worker
        let ids: Vec<u64> = conn.streams.iter().map(|e| *e.key()).collect();
        for sid in ids {
            if let Some((_, st)) = conn.streams.remove(&sid) {
                let _ = st
                    .event_tx
                    .try_send(InboundStreamEvent::Canceled("worker disconnected".into()));
            }
        }
        // Only remove node registration if it still points to this conn_id
        if let Some(handle) = self.registry.get(&conn.node_id) {
            let matches_conn = matches!(
                &handle.info.read().await.transport,
                NodeTransport::OutboundWs { conn_id } if conn_id == &conn.conn_id
            );
            if matches_conn {
                let _ = self.registry.unregister(&conn.node_id).await;
            }
        }
    }
}

impl TunnelForwarder for WorkerTunnelHub {
    fn forward_tunnel<'a>(
        &'a self,
        conn_id: &'a str,
        req: DispatchRequest,
    ) -> Pin<Box<dyn Future<Output = Result<DispatchResponse, RouterError>> + Send + 'a>> {
        Box::pin(async move {
            let timeout = req.timeout;
            let mut stream = self
                .open_duplex_stream(
                    conn_id,
                    OpenStreamParams {
                        kind: StreamKind::HttpDispatch,
                        method: req.method,
                        path: req.path,
                        headers: req.headers,
                        timeout_ms: timeout.as_millis() as u64,
                        transfer_meta: None,
                    },
                )
                .await?;

            let body = req.body.unwrap_or_default();
            stream.send_chunk(body, true).await?;

            let head = tokio::time::timeout(timeout, &mut stream.head_rx)
                .await
                .map_err(|_| RouterError::UpstreamTimeout)?
                .map_err(|_| {
                    RouterError::UpstreamUnavailable("worker closed before response head".into())
                })?;

            let mut out = Vec::new();
            loop {
                match tokio::time::timeout(timeout, stream.events_rx.recv()).await {
                    Ok(Some(InboundStreamEvent::Data { data, eof })) => {
                        let len = data.len();
                        if out.len().saturating_add(len) > MAX_DISPATCH_RESPONSE_BYTES {
                            stream.cancel("dispatch response exceeded 10 MiB cap").await;
                            return Err(RouterError::PayloadTooLarge {
                                max_bytes: MAX_DISPATCH_RESPONSE_BYTES,
                            });
                        }
                        out.extend_from_slice(&data);
                        if len > 0 {
                            let _ = stream.send_window_update(len as u32).await;
                        }
                        if eof {
                            break;
                        }
                    }
                    Ok(Some(InboundStreamEvent::Trailer(_))) => break,
                    Ok(Some(InboundStreamEvent::Canceled(reason))) => {
                        stream.mark_finished();
                        return Err(RouterError::UpstreamUnavailable(format!(
                            "worker canceled stream: {reason}"
                        )));
                    }
                    Ok(None) => break,
                    Err(_) => {
                        stream.cancel("dispatch timeout").await;
                        return Err(RouterError::UpstreamTimeout);
                    }
                }
            }
            stream.mark_finished();

            Ok(DispatchResponse {
                status: head.status,
                headers: head.headers,
                body: Bytes::from(out),
            })
        })
    }
}

#[derive(Clone)]
pub struct WorkerTunnelRouteState {
    pub auth: Arc<AuthService>,
    pub shutdown: ShutdownCoordinator,
    pub hub: Arc<WorkerTunnelHub>,
}

pub fn router(state: WorkerTunnelRouteState) -> Router {
    Router::new()
        .route("/ws/worker", get(handle_worker_ws))
        .with_state(state)
}

async fn handle_worker_ws(
    State(state): State<WorkerTunnelRouteState>,
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    raw_query: RawQuery,
) -> Response {
    // Native Rust workers may omit Origin; bearer fallback is permitted on /ws/worker.
    let (meta, subproto) = match redeem_ws_ticket(
        &state.auth.replay_repo,
        &headers,
        raw_query.0.as_deref(),
        Audience::Worker,
        &state.auth.allowed_ws_origins,
        false,
        true,
    )
    .await
    {
        Ok(res) => res,
        Err(err) => return err.into_response(),
    };

    // Ticket-bound `meta.node_id` is authoritative; header `x-grandkeep-node-id` may NEVER override it.
    let header_node_id = headers
        .get("x-grandkeep-node-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let node_id = match (meta.node_id.as_deref(), header_node_id) {
        (Some(bound), Some(hdr)) if bound != hdr => {
            return RouterError::Forbidden(format!(
                "x-grandkeep-node-id '{hdr}' does not match signed WS ticket node_id '{bound}'"
            ))
            .into_response();
        }
        (Some(bound), _) => bound.to_string(),
        (None, Some(hdr)) => hdr.to_string(),
        (None, None) => meta.sub.clone(),
    };

    let capabilities = headers
        .get("x-grandkeep-capabilities")
        .and_then(|v| v.to_str().ok())
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| vec!["dispatch".into(), "transfer".into()]);

    let ws = if let Some(proto) = subproto {
        ws.protocols([proto])
    } else {
        ws
    };

    ws.on_upgrade(move |socket| handle_worker_socket(socket, state, node_id, capabilities))
}

async fn handle_worker_socket(
    socket: WebSocket,
    state: WorkerTunnelRouteState,
    node_id: String,
    capabilities: Vec<String>,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<TunnelFrame>(128);

    let conn = match state
        .hub
        .register_conn(node_id.clone(), capabilities, out_tx.clone())
        .await
    {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(node_id = %node_id, error = %e, "failed to register worker tunnel");
            return;
        }
    };

    let mut close_rx = state.shutdown.subscribe_ws_close();
    let idle_limit = state.hub.ws_idle_close;
    let conn_writer = conn.clone();

    let writer_handle = tokio::spawn(async move {
        let check_period = idle_limit
            .map(|d| (d / 4).max(Duration::from_millis(25)))
            .unwrap_or(Duration::from_secs(30));
        let mut ticker = tokio::time::interval(check_period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await; // consume immediate tick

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
                _ = ticker.tick() => {
                    if let Some(limit) = idle_limit {
                        if conn_writer.streams.is_empty() && conn_writer.last_activity().elapsed() >= limit {
                            let _ = ws_tx
                                .send(Message::Close(Some(CloseFrame {
                                    code: 1000,
                                    reason: Utf8Bytes::from_static("idle close — wake via Pub/Sub"),
                                })))
                                .await;
                            let _ = ws_tx.close().await;
                            break;
                        }
                    } else {
                        // VM profile: periodic keepalive Ping, no idle close
                        let ping = TunnelFrame::Ping { ts_ms: now_unix_secs() * 1000 };
                        if let Ok(raw) = ping.encode_binary()
                            && ws_tx.send(Message::Binary(raw)).await.is_err()
                        {
                            break;
                        }
                    }
                }
                maybe_frame = out_rx.recv() => {
                    match maybe_frame {
                        Some(frame) => {
                            if let Ok(raw) = frame.encode_binary()
                                && ws_tx.send(Message::Binary(raw)).await.is_err()
                            {
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    });

    while let Some(Ok(msg)) = ws_rx.next().await {
        let frame = match msg {
            Message::Binary(raw) => match TunnelFrame::decode_binary(&raw) {
                Ok(f) => f,
                Err(_) => continue,
            },
            Message::Text(txt) => match TunnelFrame::decode_text(txt.as_str()) {
                Ok(f) => f,
                Err(_) => continue,
            },
            Message::Ping(p) => {
                // Axum/tungstenite auto-pongs control pings; also touch activity
                let _ = p;
                conn.touch();
                continue;
            }
            Message::Close(_) => break,
            _ => continue,
        };

        conn.touch();
        match frame {
            TunnelFrame::Ping { ts_ms } => {
                let _ = out_tx.send(TunnelFrame::Pong { ts_ms }).await;
            }
            TunnelFrame::Pong { .. } => {}
            TunnelFrame::ResponseHead {
                stream_id,
                status,
                headers,
            } => {
                if let Some(st) = conn.streams.get(&stream_id)
                    && let Some(tx) = st.head_tx.lock().unwrap().take()
                {
                    let _ = tx.send(ResponseHeadInfo { status, headers });
                }
            }
            TunnelFrame::DataChunk {
                stream_id,
                data,
                eof,
                ..
            } => {
                if let Some(st) = conn.streams.get(&stream_id) {
                    let tx = st.event_tx.clone();
                    drop(st);
                    if let Err(err) = tx.try_send(InboundStreamEvent::Data { data, eof }) {
                        let reason = match err {
                            mpsc::error::TrySendError::Full(_) => {
                                "stream consumer backpressure exceeded"
                            }
                            mpsc::error::TrySendError::Closed(_) => "stream consumer closed",
                        };
                        conn.streams.remove(&stream_id);
                        let _ = out_tx.try_send(TunnelFrame::CancelStream {
                            stream_id,
                            reason: reason.into(),
                        });
                    }
                }
            }
            TunnelFrame::WindowUpdate {
                stream_id,
                credit_bytes,
            } => {
                if let Some(st) = conn.streams.get(&stream_id) {
                    st.send_window.add_credit(credit_bytes as usize);
                }
            }
            TunnelFrame::TrailerSha256 {
                stream_id,
                sha256_hex,
                total_bytes,
            } => {
                if let Some(st) = conn.streams.get(&stream_id) {
                    let tx = st.event_tx.clone();
                    drop(st);
                    if tx
                        .try_send(InboundStreamEvent::Trailer(TrailerInfo {
                            sha256_hex,
                            total_bytes,
                        }))
                        .is_err()
                    {
                        conn.streams.remove(&stream_id);
                        let _ = out_tx.try_send(TunnelFrame::CancelStream {
                            stream_id,
                            reason: "stream consumer closed/full on trailer".into(),
                        });
                    }
                }
            }
            TunnelFrame::CancelStream { stream_id, reason } => {
                if let Some((_, st)) = conn.streams.remove(&stream_id) {
                    let _ = st.event_tx.try_send(InboundStreamEvent::Canceled(reason));
                }
            }
            TunnelFrame::OpenStream { .. } => {
                // Hub does not accept worker-initiated OpenStream in v1
            }
        }
    }

    drop(out_tx);
    let _ = writer_handle.await;
    state.hub.unregister_conn(&conn).await;
}
