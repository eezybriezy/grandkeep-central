use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::StatusCode;
use bytes::Bytes;
use serde_json::{Value, json};

use crate::error::RouterError;
use crate::providers::{
    ChatRequest, ModelDescriptor, ProviderCaps, RawByteStream, RawJsonResponse,
};

#[derive(Debug, Clone)]
pub enum MockBehavior {
    Ok(Value),
    Stream(Vec<Bytes>),
    FailWithStatus { status: u16, then_ok: Value },
    StallAfterFirstChunk { first: Bytes, stall: Duration },
    CanaryFailEmbeddingsOnly,
}

pub struct MockProvider {
    behavior: MockBehavior,
    caps: ProviderCaps,
    key_count: usize,
    chunk_idle_timeout: Duration,
    attempts: AtomicUsize,
    key_attempts: Mutex<Vec<usize>>,
}

impl MockProvider {
    pub fn new(
        behavior: MockBehavior,
        caps: ProviderCaps,
        key_count: usize,
        chunk_idle_timeout: Duration,
    ) -> Self {
        Self {
            behavior,
            caps,
            key_count: key_count.max(1),
            chunk_idle_timeout,
            attempts: AtomicUsize::new(0),
            key_attempts: Mutex::new(Vec::new()),
        }
    }

    pub fn caps(&self) -> ProviderCaps {
        self.caps
    }

    pub fn key_count(&self) -> usize {
        self.key_count
    }

    pub fn total_attempts(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }

    pub fn key_attempt_history(&self) -> Vec<usize> {
        self.key_attempts.lock().unwrap().clone()
    }

    fn record_attempt(&self, key_idx: usize) -> usize {
        self.key_attempts.lock().unwrap().push(key_idx);
        self.attempts.fetch_add(1, Ordering::SeqCst)
    }

    pub async fn chat(
        &self,
        req: &ChatRequest,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        let attempt = self.record_attempt(key_idx);
        match &self.behavior {
            MockBehavior::Ok(val) => Ok(RawJsonResponse {
                status: StatusCode::OK,
                body: Bytes::from(serde_json::to_vec(val).unwrap()),
            }),
            MockBehavior::FailWithStatus { status, then_ok } => {
                if attempt == 0 {
                    match *status {
                        429 => Err(RouterError::RateLimited),
                        504 => Err(RouterError::UpstreamTimeout),
                        s => Err(RouterError::UpstreamUnavailable(format!("mock status {s}"))),
                    }
                } else {
                    Ok(RawJsonResponse {
                        status: StatusCode::OK,
                        body: Bytes::from(serde_json::to_vec(then_ok).unwrap()),
                    })
                }
            }
            MockBehavior::Stream(_) | MockBehavior::StallAfterFirstChunk { .. } => {
                Ok(RawJsonResponse {
                    status: StatusCode::OK,
                    body: Bytes::from(
                        serde_json::to_vec(&json!({
                            "model": req.model,
                            "choices": [{ "message": { "role": "assistant", "content": "mock-ok" } }]
                        }))
                        .unwrap(),
                    ),
                })
            }
            MockBehavior::CanaryFailEmbeddingsOnly => Err(RouterError::UpstreamUnavailable(
                "mock embeddings-only server".into(),
            )),
        }
    }

    pub async fn chat_stream(
        &self,
        _req: &ChatRequest,
        key_idx: usize,
    ) -> Result<RawByteStream, RouterError> {
        let attempt = self.record_attempt(key_idx);
        match &self.behavior {
            MockBehavior::Stream(chunks) => {
                let items: Vec<Result<Bytes, std::io::Error>> =
                    chunks.iter().cloned().map(Ok).collect();
                Ok(Box::pin(futures_util::stream::iter(items)))
            }
            MockBehavior::FailWithStatus { status, .. } => {
                if attempt == 0 {
                    match *status {
                        429 => Err(RouterError::RateLimited),
                        504 => Err(RouterError::UpstreamTimeout),
                        s => Err(RouterError::UpstreamUnavailable(format!("mock status {s}"))),
                    }
                } else {
                    let items: Vec<Result<Bytes, std::io::Error>> = vec![
                        Ok(Bytes::from_static(
                            b"data: {\"choices\":[{\"delta\":{\"content\":\"recovered\"}}]}\n\n",
                        )),
                        Ok(Bytes::from_static(b"data: [DONE]\n\n")),
                    ];
                    Ok(Box::pin(futures_util::stream::iter(items)))
                }
            }
            MockBehavior::StallAfterFirstChunk { first, stall } => {
                let first = first.clone();
                let stall = *stall;
                let timeout = self.chunk_idle_timeout;
                let stream = futures_util::stream::unfold(0u8, move |stage| {
                    let first = first.clone();
                    async move {
                        match stage {
                            0 => Some((Ok(first), 1u8)),
                            1 => match tokio::time::timeout(timeout, tokio::time::sleep(stall))
                                .await
                            {
                                Ok(()) => Some((Ok(Bytes::from_static(b"data: [DONE]\n\n")), 2u8)),
                                Err(_) => Some((
                                    Err(std::io::Error::new(
                                        std::io::ErrorKind::TimedOut,
                                        "mock chunk idle timeout",
                                    )),
                                    2u8,
                                )),
                            },
                            _ => None,
                        }
                    }
                });
                Ok(Box::pin(stream))
            }
            MockBehavior::Ok(val) => {
                let payload = format!("data: {}\n\ndata: [DONE]\n\n", val);
                Ok(Box::pin(futures_util::stream::iter(vec![Ok(Bytes::from(
                    payload,
                ))])))
            }
            MockBehavior::CanaryFailEmbeddingsOnly => Err(RouterError::UpstreamUnavailable(
                "mock embeddings-only server".into(),
            )),
        }
    }

    pub async fn embeddings(
        &self,
        _body: &Value,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        let _ = self.record_attempt(key_idx);
        Ok(RawJsonResponse {
            status: StatusCode::OK,
            body: Bytes::from_static(br#"{"data":[{"embedding":[0.1,0.2]}]}"#),
        })
    }

    pub async fn images(
        &self,
        _body: &Value,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        let _ = self.record_attempt(key_idx);
        Ok(RawJsonResponse {
            status: StatusCode::OK,
            body: Bytes::from_static(br#"{"data":[{"b64_json":"AAAA"}]}"#),
        })
    }

    pub async fn models(&self, model_id: &str) -> Result<Vec<ModelDescriptor>, RouterError> {
        Ok(vec![ModelDescriptor {
            id: model_id.to_string(),
            provider: "mock".to_string(),
            caps: self.caps,
            health: "healthy",
        }])
    }

    pub async fn probe_canary(&self) -> Result<(), String> {
        match &self.behavior {
            MockBehavior::CanaryFailEmbeddingsOnly => {
                Err("8081-style embeddings-only response on chat canary".into())
            }
            _ => Ok(()),
        }
    }
}
