use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::error::RouterError;

/// Default chunk size for `/transfer/*` streaming (`64 KiB`).
pub const TRANSFER_CHUNK_SIZE: usize = 64 * 1024;
/// Default per-stream flow-control credit window (`1 MiB` = 16 x 64 KiB chunks).
pub const DEFAULT_STREAM_WINDOW: usize = 1024 * 1024;

const BINARY_TAG_CONTROL_JSON: u8 = 0x00;
const BINARY_TAG_DATA_CHUNK: u8 = 0x01;
const FLAG_EOF: u8 = 0x01;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamKind {
    HttpDispatch,
    LlmProxy,
    FileTransfer,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferMeta {
    pub path: String,
    #[serde(default)]
    pub offset: u64,
    #[serde(default)]
    pub expected_size: Option<u64>,
    #[serde(default)]
    pub max_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TunnelFrame {
    OpenStream {
        stream_id: u64,
        kind: StreamKind,
        method: String,
        path: String,
        #[serde(default)]
        headers: Vec<(String, String)>,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        transfer_meta: Option<TransferMeta>,
    },
    ResponseHead {
        stream_id: u64,
        status: u16,
        #[serde(default)]
        headers: Vec<(String, String)>,
    },
    #[serde(skip)]
    DataChunk {
        stream_id: u64,
        seq: u64,
        data: Bytes,
        eof: bool,
    },
    WindowUpdate {
        stream_id: u64,
        credit_bytes: u32,
    },
    TrailerSha256 {
        stream_id: u64,
        sha256_hex: String,
        total_bytes: u64,
    },
    CancelStream {
        stream_id: u64,
        reason: String,
    },
    Ping {
        ts_ms: u64,
    },
    Pong {
        ts_ms: u64,
    },
}

fn default_timeout_ms() -> u64 {
    30_000
}

impl TunnelFrame {
    pub fn stream_id(&self) -> Option<u64> {
        match self {
            Self::OpenStream { stream_id, .. }
            | Self::ResponseHead { stream_id, .. }
            | Self::DataChunk { stream_id, .. }
            | Self::WindowUpdate { stream_id, .. }
            | Self::TrailerSha256 { stream_id, .. }
            | Self::CancelStream { stream_id, .. } => Some(*stream_id),
            Self::Ping { .. } | Self::Pong { .. } => None,
        }
    }

    /// Encodes `DataChunk` into a compact binary wire frame (zero base64 inflation):
    /// `[u8 0x01][u64 stream_id BE][u64 seq BE][u8 flags][raw bytes]`.
    /// Encodes all control frames as `[u8 0x00][utf8 JSON]`.
    pub fn encode_binary(&self) -> Result<Bytes, RouterError> {
        match self {
            Self::DataChunk {
                stream_id,
                seq,
                data,
                eof,
            } => {
                let mut buf = BytesMut::with_capacity(1 + 8 + 8 + 1 + data.len());
                buf.put_u8(BINARY_TAG_DATA_CHUNK);
                buf.put_u64(*stream_id);
                buf.put_u64(*seq);
                buf.put_u8(if *eof { FLAG_EOF } else { 0 });
                buf.extend_from_slice(data);
                Ok(buf.freeze())
            }
            control => {
                let json = serde_json::to_vec(control)
                    .map_err(|e| RouterError::Internal(format!("encode TunnelFrame: {e}")))?;
                let mut buf = BytesMut::with_capacity(1 + json.len());
                buf.put_u8(BINARY_TAG_CONTROL_JSON);
                buf.extend_from_slice(&json);
                Ok(buf.freeze())
            }
        }
    }

    /// Decodes a binary frame emitted by [`Self::encode_binary`].
    pub fn decode_binary(raw: &[u8]) -> Result<Self, RouterError> {
        let Some((&tag, rest)) = raw.split_first() else {
            return Err(RouterError::BadRequest("empty tunnel binary frame".into()));
        };
        match tag {
            BINARY_TAG_CONTROL_JSON => serde_json::from_slice(rest)
                .map_err(|e| RouterError::BadRequest(format!("invalid tunnel control JSON: {e}"))),
            BINARY_TAG_DATA_CHUNK => {
                if rest.len() < 17 {
                    return Err(RouterError::BadRequest(
                        "truncated tunnel DataChunk frame".into(),
                    ));
                }
                let stream_id = u64::from_be_bytes(rest[0..8].try_into().unwrap());
                let seq = u64::from_be_bytes(rest[8..16].try_into().unwrap());
                let flags = rest[16];
                let eof = (flags & FLAG_EOF) != 0;
                let data = Bytes::copy_from_slice(&rest[17..]);
                Ok(Self::DataChunk {
                    stream_id,
                    seq,
                    data,
                    eof,
                })
            }
            other => Err(RouterError::BadRequest(format!(
                "unknown tunnel binary tag 0x{other:02x}"
            ))),
        }
    }

    /// Decodes a UTF-8 JSON control frame (accepted on WS Text frames).
    pub fn decode_text(text: &str) -> Result<Self, RouterError> {
        serde_json::from_str(text)
            .map_err(|e| RouterError::BadRequest(format!("invalid tunnel text frame: {e}")))
    }
}

/// Credit-based per-stream flow control window preventing slow consumers from OOMing the hub.
#[derive(Debug)]
pub struct FlowWindow {
    available: AtomicUsize,
    notify: Notify,
}

impl FlowWindow {
    pub fn new(initial_bytes: usize) -> Self {
        Self {
            available: AtomicUsize::new(initial_bytes),
            notify: Notify::new(),
        }
    }

    pub fn available(&self) -> usize {
        self.available.load(Ordering::Acquire)
    }

    pub fn add_credit(&self, bytes: usize) {
        self.available.fetch_add(bytes, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Consumes up to `want` bytes of send credit, waiting asynchronously if the window is empty.
    /// Registers and enables the `Notify` waiter BEFORE checking `available` to eliminate lost wakeups.
    pub async fn acquire(&self, want: usize) -> usize {
        if want == 0 {
            return 0;
        }
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let cur = self.available.load(Ordering::Acquire);
            if cur > 0 {
                let take = cur.min(want);
                if self
                    .available
                    .compare_exchange_weak(cur, cur - take, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return take;
                }
                continue;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_codec_roundtrips_data_chunk_and_control_frames() {
        let chunk = TunnelFrame::DataChunk {
            stream_id: 42,
            seq: 7,
            data: Bytes::from_static(b"hello-64k-chunk"),
            eof: true,
        };
        let encoded = chunk.encode_binary().unwrap();
        assert_eq!(encoded[0], BINARY_TAG_DATA_CHUNK);
        match TunnelFrame::decode_binary(&encoded).unwrap() {
            TunnelFrame::DataChunk {
                stream_id,
                seq,
                data,
                eof,
            } => {
                assert_eq!(stream_id, 42);
                assert_eq!(seq, 7);
                assert_eq!(data.as_ref(), b"hello-64k-chunk");
                assert!(eof);
            }
            other => panic!("unexpected frame: {other:?}"),
        }

        let open = TunnelFrame::OpenStream {
            stream_id: 9,
            kind: StreamKind::FileTransfer,
            method: "PUT".into(),
            path: "/transfer/pc-1".into(),
            headers: vec![("x-test".into(), "1".into())],
            timeout_ms: 15_000,
            transfer_meta: Some(TransferMeta {
                path: "notes/a.txt".into(),
                offset: 0,
                expected_size: Some(1024),
                max_bytes: Some(2048),
            }),
        };
        let enc_open = open.encode_binary().unwrap();
        assert_eq!(enc_open[0], BINARY_TAG_CONTROL_JSON);
        let dec = TunnelFrame::decode_binary(&enc_open).unwrap();
        assert_eq!(dec.stream_id(), Some(9));
    }

    #[tokio::test]
    async fn flow_window_blocks_until_credit_added() {
        let win = std::sync::Arc::new(FlowWindow::new(100));
        assert_eq!(win.acquire(100).await, 100);
        assert_eq!(win.available(), 0);

        let w2 = win.clone();
        let handle = tokio::spawn(async move { w2.acquire(64).await });
        tokio::task::yield_now().await;
        assert!(!handle.is_finished());

        win.add_credit(32);
        assert_eq!(handle.await.unwrap(), 32);
    }
}
