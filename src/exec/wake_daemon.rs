use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::fs::{self, File};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::bridge::frames::TRANSFER_CHUNK_SIZE;
use crate::bridge::pubsub_wake::{PubSubWakeBus, WakeMessage};
use crate::error::RouterError;
use crate::util::hex_encode;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DaemonState {
    Sleeping,
    Waking,
    Active,
    Draining,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeDecision {
    Ignore,
    Pong,
    WakeAndConnect { reason: String },
    Sleep,
}

/// Extensible classifier hook for `WakeSleepDaemon`: deterministic attribute rules by default,
/// with an optional contained local `llama.cpp` JSON classifier for ambiguous mailbox payloads.
pub trait WakeIntentClassifier: Send + Sync {
    fn classify<'a>(
        &'a self,
        msg: &'a WakeMessage,
    ) -> Pin<Box<dyn Future<Output = WakeDecision> + Send + 'a>>;
}

#[derive(Debug, Default, Clone)]
pub struct DeterministicClassifier;

impl WakeIntentClassifier for DeterministicClassifier {
    fn classify<'a>(
        &'a self,
        msg: &'a WakeMessage,
    ) -> Pin<Box<dyn Future<Output = WakeDecision> + Send + 'a>> {
        Box::pin(async move {
            match msg.kind.trim().to_ascii_lowercase().as_str() {
                "ping" => WakeDecision::Pong,
                "sleep" | "park" => WakeDecision::Sleep,
                "wake" | "dispatch" | "transfer" | "a2a" | "mcp_dispatch" | "github_webhook" => {
                    WakeDecision::WakeAndConnect {
                        reason: msg.kind.clone(),
                    }
                }
                _ => WakeDecision::Ignore,
            }
        })
    }
}

/// Root-jailed, atomic disk file store serving `/transfer/*` streams on a local worker.
/// Enforces canonical root confinement (blocks `..`, absolute paths, null bytes, and symlink escapes),
/// per-file byte quota, and atomic `.part.<uuid>` write + SHA-256 verification before rename.
#[derive(Debug, Clone)]
pub struct LocalTransferStore {
    roots: Vec<PathBuf>,
    max_file_bytes: u64,
}

impl LocalTransferStore {
    pub fn new(roots: Vec<PathBuf>, max_file_bytes: u64) -> Result<Self, RouterError> {
        let mut canonical_roots = Vec::with_capacity(roots.len());
        for root in roots {
            std::fs::create_dir_all(&root).map_err(|e| {
                RouterError::Internal(format!("create transfer root {}: {e}", root.display()))
            })?;
            let canon = root.canonicalize().map_err(|e| {
                RouterError::Internal(format!("canonicalize root {}: {e}", root.display()))
            })?;
            canonical_roots.push(canon);
        }
        if canonical_roots.is_empty() {
            return Err(RouterError::Forbidden(
                "no transfer_roots configured on worker".into(),
            ));
        }
        Ok(Self {
            roots: canonical_roots,
            max_file_bytes,
        })
    }

    fn validate_relative_path(rel_path: &str) -> Result<PathBuf, RouterError> {
        let trimmed = rel_path.trim();
        if trimmed.is_empty() || trimmed.contains('\0') {
            return Err(RouterError::Forbidden("invalid transfer path".into()));
        }
        let p = Path::new(trimmed);
        if p.is_absolute() {
            return Err(RouterError::Forbidden(
                "absolute transfer paths are forbidden".into(),
            ));
        }
        let mut clean = PathBuf::new();
        for comp in p.components() {
            match comp {
                Component::Normal(seg) => clean.push(seg),
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(RouterError::Forbidden(
                        "path traversal outside transfer_roots is forbidden".into(),
                    ));
                }
            }
        }
        if clean.as_os_str().is_empty() {
            return Err(RouterError::Forbidden("empty transfer path".into()));
        }
        Ok(clean)
    }

    fn resolve_confined(&self, rel_path: &str, for_write: bool) -> Result<PathBuf, RouterError> {
        let clean = Self::validate_relative_path(rel_path)?;
        let root = &self.roots[0];
        let candidate = root.join(&clean);

        // Walk existing ancestor path to detect symlink escapes BEFORE creating/opening anything
        let mut probe = candidate.as_path();
        while !probe.exists() {
            if let Some(parent) = probe.parent() {
                probe = parent;
            } else {
                break;
            }
        }
        let probe_canon = probe.canonicalize().map_err(|e| {
            RouterError::Forbidden(format!("cannot canonicalize transfer path: {e}"))
        })?;
        if !self.roots.iter().any(|r| probe_canon.starts_with(r)) {
            return Err(RouterError::Forbidden(
                "symlink or path escapes allowlisted transfer_roots".into(),
            ));
        }

        if !for_write {
            if !candidate.exists() {
                return Err(RouterError::NotFound(format!(
                    "transfer file '{}' not found",
                    rel_path
                )));
            }
            let target_canon = candidate.canonicalize().map_err(|e| {
                RouterError::Forbidden(format!("cannot canonicalize target file: {e}"))
            })?;
            if !self.roots.iter().any(|r| target_canon.starts_with(r)) {
                return Err(RouterError::Forbidden(
                    "target symlink escapes allowlisted transfer_roots".into(),
                ));
            }
            return Ok(target_canon);
        }

        // For writes, also reject if the destination itself is an existing symlink pointing outside root
        if let Ok(meta) = std::fs::symlink_metadata(&candidate)
            && meta.file_type().is_symlink()
        {
            return Err(RouterError::Forbidden(
                "refusing to write through symlink inside transfer_roots".into(),
            ));
        }
        Ok(candidate)
    }

    /// Reads a confined file from `offset` in `64 KiB` chunks and returns `(chunks, sha256_hex, total_bytes)`.
    pub async fn read_file_chunks(
        &self,
        rel_path: &str,
        offset: u64,
    ) -> Result<(Vec<Bytes>, String, u64), RouterError> {
        let target = self.resolve_confined(rel_path, false)?;
        let mut file = File::open(&target)
            .await
            .map_err(|e| RouterError::Internal(format!("open {}: {e}", target.display())))?;
        if offset > 0 {
            file.seek(SeekFrom::Start(offset))
                .await
                .map_err(|e| RouterError::BadRequest(format!("invalid offset {offset}: {e}")))?;
        }

        let mut chunks = Vec::new();
        let mut hasher = Sha256::new();
        let mut total = 0u64;
        let mut buf = vec![0u8; TRANSFER_CHUNK_SIZE];

        loop {
            let n = file
                .read(&mut buf)
                .await
                .map_err(|e| RouterError::Internal(format!("read error: {e}")))?;
            if n == 0 {
                break;
            }
            total = total.saturating_add(n as u64);
            if total > self.max_file_bytes {
                return Err(RouterError::PayloadTooLarge {
                    max_bytes: self.max_file_bytes as usize,
                });
            }
            hasher.update(&buf[..n]);
            chunks.push(Bytes::copy_from_slice(&buf[..n]));
        }

        Ok((chunks, hex_encode(&hasher.finalize()), total))
    }

    /// Atomically writes chunks into `<target>.part.<uuid>`, verifies SHA-256 against `expected_sha256`,
    /// and renames into place. On mismatch or quota violation, deletes `.part` leaving target untouched.
    pub async fn write_file_atomic(
        &self,
        rel_path: &str,
        chunks: &[Bytes],
        expected_sha256: &str,
    ) -> Result<(PathBuf, u64), RouterError> {
        let target = self.resolve_confined(rel_path, true)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)
                .await
                .map_err(|e| RouterError::Internal(format!("create parent dir: {e}")))?;
            // Re-verify canonical parent stays inside transfer_roots
            let parent_canon = parent.canonicalize().map_err(|e| {
                RouterError::Forbidden(format!("canonicalize parent dir failed: {e}"))
            })?;
            if !self.roots.iter().any(|r| parent_canon.starts_with(r)) {
                return Err(RouterError::Forbidden(
                    "parent directory escapes transfer_roots".into(),
                ));
            }
        }

        let file_name = target
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| RouterError::Forbidden("invalid target file name".into()))?;
        let part_path = target.with_file_name(format!("{file_name}.part.{}", Uuid::new_v4()));

        let write_result: Result<(String, u64), RouterError> = async {
            let mut file = File::create(&part_path)
                .await
                .map_err(|e| RouterError::Internal(format!("create part file: {e}")))?;
            let mut hasher = Sha256::new();
            let mut total = 0u64;
            for chunk in chunks {
                total = total.saturating_add(chunk.len() as u64);
                if total > self.max_file_bytes {
                    return Err(RouterError::PayloadTooLarge {
                        max_bytes: self.max_file_bytes as usize,
                    });
                }
                hasher.update(chunk);
                file.write_all(chunk)
                    .await
                    .map_err(|e| RouterError::Internal(format!("write part file: {e}")))?;
            }
            file.flush()
                .await
                .map_err(|e| RouterError::Internal(format!("flush part file: {e}")))?;
            file.sync_all()
                .await
                .map_err(|e| RouterError::Internal(format!("sync part file: {e}")))?;
            Ok((hex_encode(&hasher.finalize()), total))
        }
        .await;

        let (actual_sha, total_bytes) = match write_result {
            Ok(res) => res,
            Err(err) => {
                let _ = fs::remove_file(&part_path).await;
                return Err(err);
            }
        };

        if !actual_sha.eq_ignore_ascii_case(expected_sha256.trim()) {
            let _ = fs::remove_file(&part_path).await;
            return Err(RouterError::BadRequest(format!(
                "transfer sha256 mismatch: expected {expected_sha256}, got {actual_sha}"
            )));
        }

        fs::rename(&part_path, &target).await.map_err(|e| {
            let p = part_path.clone();
            tokio::spawn(async move {
                let _ = fs::remove_file(p).await;
            });
            RouterError::Internal(format!("atomic rename failed: {e}"))
        })?;

        Ok((target, total_bytes))
    }
}

/// Local fleet wake/sleep controller pulling `swarm-wake-local` with strict ack-after-handling.
pub struct WakeSleepDaemon {
    pub node_id: String,
    pub role: String,
    pub subscription: String,
    state: RwLock<DaemonState>,
    bus: Arc<PubSubWakeBus>,
    classifier: Arc<dyn WakeIntentClassifier>,
    pub transfer_store: Arc<LocalTransferStore>,
}

impl WakeSleepDaemon {
    pub fn new(
        node_id: impl Into<String>,
        role: impl Into<String>,
        subscription: impl Into<String>,
        bus: Arc<PubSubWakeBus>,
        classifier: Arc<dyn WakeIntentClassifier>,
        transfer_store: Arc<LocalTransferStore>,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            role: role.into(),
            subscription: subscription.into(),
            state: RwLock::new(DaemonState::Sleeping),
            bus,
            classifier,
            transfer_store,
        }
    }

    pub async fn state(&self) -> DaemonState {
        *self.state.read().await
    }

    pub async fn set_state(&self, next: DaemonState) {
        *self.state.write().await = next;
    }

    /// Pulls a batch of wake events, classifies and processes each one, and calls
    /// `PubSubWakeBus::acknowledge` ONLY AFTER handling succeeds.
    pub async fn poll_once<F, Fut>(
        &self,
        mut on_decision: F,
    ) -> Result<Vec<WakeDecision>, RouterError>
    where
        F: FnMut(WakeDecision, WakeMessage) -> Fut,
        Fut: Future<Output = Result<(), RouterError>>,
    {
        let (actionable, auto_ack) = self
            .bus
            .pull_and_filter(&self.subscription, &self.role, Some(&self.node_id), 10)
            .await?;

        if !auto_ack.is_empty() {
            let _ = self.bus.acknowledge(&self.subscription, &auto_ack).await;
        }

        let mut decisions = Vec::with_capacity(actionable.len());
        let mut handled_acks = Vec::new();

        for msg in actionable {
            let decision = self.classifier.classify(&msg).await;
            match &decision {
                WakeDecision::Pong => {
                    let _ = self
                        .bus
                        .publish_wake(
                            &self.role,
                            "pong",
                            None,
                            serde_json::json!({ "node_id": self.node_id }),
                        )
                        .await;
                }
                WakeDecision::WakeAndConnect { .. } => {
                    self.set_state(DaemonState::Waking).await;
                }
                WakeDecision::Sleep => {
                    self.set_state(DaemonState::Draining).await;
                }
                WakeDecision::Ignore => {}
            }

            let ack_id = msg.ack_id.clone();
            on_decision(decision.clone(), msg).await?;

            if matches!(decision, WakeDecision::Sleep) {
                self.set_state(DaemonState::Sleeping).await;
            }

            // Strictly ack ONLY after handler succeeded
            handled_acks.push(ack_id);
            decisions.push(decision);
        }

        if !handled_acks.is_empty() {
            self.bus
                .acknowledge(&self.subscription, &handled_acks)
                .await?;
        }

        Ok(decisions)
    }

    /// Connects outbound to the hub's `/ws/worker` using a freshly minted single-use WS ticket,
    /// multiplexing incoming `HttpDispatch` and `FileTransfer` streams until `shutdown` triggers.
    #[cfg(feature = "worker-tunnel")]
    pub async fn run_tunnel_session(
        &self,
        hub_http_base: &str,
        bootstrap_secret: &str,
        stop_token: tokio_util::sync::CancellationToken,
    ) -> Result<(), RouterError> {
        use crate::auth::tickets::WS_TICKET_SUBPROTOCOL_PREFIX;
        use crate::bridge::frames::{StreamKind, TunnelFrame};
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message as WsMessage;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        self.set_state(DaemonState::Waking).await;
        let client = reqwest::Client::new();
        let base = hub_http_base.trim_end_matches('/');

        let tok_resp: serde_json::Value = client
            .post(format!("{base}/auth/token"))
            .bearer_auth(bootstrap_secret)
            .json(&serde_json::json!({
                "aud": "worker",
                "scopes": ["worker:connect"],
                "node_id": self.node_id,
            }))
            .send()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("worker auth/token: {e}")))?
            .json()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("worker token JSON: {e}")))?;
        let vault_tok = tok_resp["token"]
            .as_str()
            .ok_or_else(|| RouterError::Unauthorized("hub returned no worker token".into()))?;

        let ticket_resp: serde_json::Value = client
            .post(format!("{base}/auth/ws-ticket"))
            .bearer_auth(vault_tok)
            .json(&serde_json::json!({
                "aud": "worker",
                "scopes": ["worker:connect"],
                "node_id": self.node_id,
            }))
            .send()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("worker ws-ticket: {e}")))?
            .json()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("worker ticket JSON: {e}")))?;
        let ticket = ticket_resp["ticket"]
            .as_str()
            .ok_or_else(|| RouterError::Unauthorized("hub returned no ws-ticket".into()))?;

        let ws_url = if let Some(rest) = base.strip_prefix("https://") {
            format!("wss://{rest}/ws/worker")
        } else if let Some(rest) = base.strip_prefix("http://") {
            format!("ws://{rest}/ws/worker")
        } else {
            format!("{base}/ws/worker")
        };

        let mut req = ws_url
            .into_client_request()
            .map_err(|e| RouterError::Internal(format!("build WS request: {e}")))?;
        req.headers_mut().insert(
            axum::http::header::SEC_WEBSOCKET_PROTOCOL,
            axum::http::HeaderValue::from_str(&format!("{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket}"))
                .map_err(|e| RouterError::Internal(format!("subprotocol header: {e}")))?,
        );
        req.headers_mut().insert(
            "x-grandkeep-node-id",
            axum::http::HeaderValue::from_str(&self.node_id)
                .map_err(|e| RouterError::Internal(format!("node_id header: {e}")))?,
        );

        let (ws, _) = tokio_tungstenite::connect_async(req)
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("connect /ws/worker: {e}")))?;

        self.set_state(DaemonState::Active).await;

        let (mut ws_tx, mut ws_rx) = ws.split();
        let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<TunnelFrame>(128);
        let writer = tokio::spawn(async move {
            while let Some(frame) = out_rx.recv().await {
                if let Ok(raw) = frame.encode_binary()
                    && ws_tx.send(WsMessage::Binary(raw)).await.is_err()
                {
                    break;
                }
            }
        });

        let mut active_puts: std::collections::HashMap<u64, (String, Vec<Bytes>)> =
            std::collections::HashMap::new();
        let mut active_dispatches: std::collections::HashMap<u64, (String, Vec<u8>)> =
            std::collections::HashMap::new();
        let mut get_windows: std::collections::HashMap<
            u64,
            Arc<crate::bridge::frames::FlowWindow>,
        > = std::collections::HashMap::new();

        loop {
            tokio::select! {
                biased;
                _ = stop_token.cancelled() => {
                    self.set_state(DaemonState::Draining).await;
                    break;
                }
                maybe_msg = ws_rx.next() => {
                    let Some(Ok(msg)) = maybe_msg else { break; };
                    let frame = match msg {
                        WsMessage::Binary(raw) => match TunnelFrame::decode_binary(&raw) {
                            Ok(f) => f,
                            Err(_) => continue,
                        },
                        WsMessage::Close(_) => break,
                        _ => continue,
                    };
                    match frame {
                        TunnelFrame::OpenStream { stream_id, kind, method, path, transfer_meta, .. } => {
                            match kind {
                                StreamKind::HttpDispatch => {
                                    active_dispatches.insert(stream_id, (path, Vec::new()));
                                }
                                StreamKind::FileTransfer => {
                                    let meta = transfer_meta.unwrap_or(crate::bridge::frames::TransferMeta {
                                        path: String::new(),
                                        offset: 0,
                                        expected_size: None,
                                        max_bytes: None,
                                    });
                                    if method == "PUT" {
                                        active_puts.insert(stream_id, (meta.path, Vec::new()));
                                    } else if method == "GET" {
                                        let store = self.transfer_store.clone();
                                        let tx = out_tx.clone();
                                        let win = Arc::new(crate::bridge::frames::FlowWindow::new(
                                            crate::bridge::frames::DEFAULT_STREAM_WINDOW,
                                        ));
                                        get_windows.insert(stream_id, win.clone());
                                        tokio::spawn(async move {
                                            match store.read_file_chunks(&meta.path, meta.offset).await {
                                                Ok((chunks, sha, total)) => {
                                                    let _ = tx.send(TunnelFrame::ResponseHead {
                                                        stream_id,
                                                        status: 200,
                                                        headers: vec![("x-content-sha256".into(), sha.clone())],
                                                    }).await;
                                                    let len = chunks.len();
                                                    for (seq, chunk) in chunks.into_iter().enumerate() {
                                                        let mut off = 0usize;
                                                        while off < chunk.len() {
                                                            let granted = win.acquire(chunk.len() - off).await;
                                                            let end = off + granted;
                                                            let is_last = seq + 1 == len && end == chunk.len();
                                                            let _ = tx.send(TunnelFrame::DataChunk {
                                                                stream_id,
                                                                seq: seq as u64,
                                                                data: chunk.slice(off..end),
                                                                eof: is_last,
                                                            }).await;
                                                            off = end;
                                                        }
                                                    }
                                                    let _ = tx.send(TunnelFrame::TrailerSha256 {
                                                        stream_id,
                                                        sha256_hex: sha,
                                                        total_bytes: total,
                                                    }).await;
                                                }
                                                Err(e) => {
                                                    let _ = tx.send(TunnelFrame::ResponseHead {
                                                        stream_id,
                                                        status: e.status_code().as_u16(),
                                                        headers: Vec::new(),
                                                    }).await;
                                                    let _ = tx.send(TunnelFrame::CancelStream {
                                                        stream_id,
                                                        reason: e.to_string(),
                                                    }).await;
                                                }
                                            }
                                        });
                                    }
                                }
                                StreamKind::LlmProxy => {}
                            }
                        }
                        TunnelFrame::DataChunk { stream_id, data, eof, .. } => {
                            let len = data.len() as u32;
                            if let Some((_path, chunks)) = active_puts.get_mut(&stream_id) {
                                if !data.is_empty() {
                                    chunks.push(data);
                                }
                                if len > 0 {
                                    let _ = out_tx.send(TunnelFrame::WindowUpdate {
                                        stream_id,
                                        credit_bytes: len,
                                    }).await;
                                }
                            } else if let Some((_path, buf)) = active_dispatches.get_mut(&stream_id) {
                                buf.extend_from_slice(&data);
                                if eof {
                                    let (p, body) = active_dispatches.remove(&stream_id).unwrap();
                                    let tx = out_tx.clone();
                                    let node = self.node_id.clone();
                                    tokio::spawn(async move {
                                        let reply = serde_json::json!({
                                            "node_id": node,
                                            "path": p,
                                            "received_bytes": body.len(),
                                        }).to_string();
                                        let _ = tx.send(TunnelFrame::ResponseHead {
                                            stream_id,
                                            status: 200,
                                            headers: vec![("content-type".into(), "application/json".into())],
                                        }).await;
                                        let _ = tx.send(TunnelFrame::DataChunk {
                                            stream_id,
                                            seq: 0,
                                            data: Bytes::from(reply),
                                            eof: true,
                                        }).await;
                                    });
                                }
                            }
                        }
                        TunnelFrame::TrailerSha256 { stream_id, sha256_hex, .. } => {
                            if let Some((path, chunks)) = active_puts.remove(&stream_id) {
                                let store = self.transfer_store.clone();
                                let tx = out_tx.clone();
                                tokio::spawn(async move {
                                    let status = match store.write_file_atomic(&path, &chunks, &sha256_hex).await {
                                        Ok(_) => 200,
                                        Err(e) => e.status_code().as_u16(),
                                    };
                                    let _ = tx.send(TunnelFrame::ResponseHead {
                                        stream_id,
                                        status,
                                        headers: Vec::new(),
                                    }).await;
                                });
                            }
                        }
                        TunnelFrame::WindowUpdate { stream_id, credit_bytes } => {
                            if let Some(win) = get_windows.get(&stream_id) {
                                win.add_credit(credit_bytes as usize);
                            }
                        }
                        TunnelFrame::CancelStream { stream_id, .. } => {
                            active_puts.remove(&stream_id);
                            active_dispatches.remove(&stream_id);
                            get_windows.remove(&stream_id);
                        }
                        TunnelFrame::Ping { ts_ms } => {
                            let _ = out_tx.send(TunnelFrame::Pong { ts_ms }).await;
                        }
                        _ => {}
                    }
                }
            }
        }

        drop(out_tx);
        let _ = writer.await;
        self.set_state(DaemonState::Sleeping).await;
        Ok(())
    }
}
