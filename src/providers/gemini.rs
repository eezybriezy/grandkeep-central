use std::time::Duration;

use futures_util::StreamExt;
use reqwest::StatusCode;
use serde_json::{Value, json};

use crate::error::RouterError;
use crate::providers::{
    ChatRequest, ModelDescriptor, ProviderCaps, RawByteStream, RawJsonResponse,
};
use crate::secret::SecretString;

pub const DEFAULT_GEMINI_BASE_URL: &str = "https://generativelanguage.googleapis.com";

#[derive(Clone)]
pub struct GeminiProvider {
    base_url: String,
    upstream_model: String,
    keys: Vec<SecretString>,
    caps: ProviderCaps,
    sync_client: reqwest::Client,
    stream_client: reqwest::Client,
    chunk_idle_timeout: Duration,
}

impl GeminiProvider {
    pub fn new(
        upstream_model: impl Into<String>,
        keys: Vec<SecretString>,
        caps: ProviderCaps,
    ) -> Self {
        Self::with_base_url(
            DEFAULT_GEMINI_BASE_URL,
            upstream_model,
            keys,
            caps,
            Duration::from_secs(60),
        )
    }

    pub fn with_base_url(
        base_url: impl Into<String>,
        upstream_model: impl Into<String>,
        keys: Vec<SecretString>,
        caps: ProviderCaps,
        chunk_idle_timeout: Duration,
    ) -> Self {
        let sync_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let stream_client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            upstream_model: upstream_model.into(),
            keys,
            caps,
            sync_client,
            stream_client,
            chunk_idle_timeout,
        }
    }

    pub fn caps(&self) -> ProviderCaps {
        self.caps
    }

    pub fn key_count(&self) -> usize {
        self.keys.len().max(1)
    }

    fn key_at(&self, key_idx: usize) -> Result<&SecretString, RouterError> {
        self.keys
            .get(key_idx)
            .ok_or_else(|| RouterError::UpstreamUnavailable("no Gemini API key configured".into()))
    }

    fn rewrite_body(&self, body: &Value, stream: Option<bool>) -> Value {
        let mut cloned = body.clone();
        if let Some(map) = cloned.as_object_mut() {
            map.insert(
                "model".to_string(),
                Value::String(self.upstream_model.clone()),
            );
            if let Some(s) = stream {
                map.insert("stream".to_string(), Value::Bool(s));
            }
        }
        cloned
    }

    fn map_upstream_error(status: StatusCode, text: &str) -> RouterError {
        match status {
            StatusCode::TOO_MANY_REQUESTS => RouterError::RateLimited,
            StatusCode::GATEWAY_TIMEOUT | StatusCode::REQUEST_TIMEOUT => {
                RouterError::UpstreamTimeout
            }
            s if s.is_server_error() => {
                RouterError::UpstreamUnavailable(format!("Gemini upstream HTTP {s}"))
            }
            s => RouterError::BadRequest(format!("Gemini HTTP {s}: {text}")),
        }
    }

    pub async fn chat(
        &self,
        req: &ChatRequest,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        if !self.caps.supports_chat {
            return Err(RouterError::BadRequest(format!(
                "model '{}' does not support chat",
                req.model
            )));
        }
        let key = self.key_at(key_idx)?;
        let url = format!("{}/v1beta/openai/chat/completions", self.base_url);
        let payload = self.rewrite_body(&req.body, Some(false));
        let resp = self
            .sync_client
            .post(url)
            .header("x-goog-api-key", key.expose())
            .bearer_auth(key.expose())
            .json(&payload)
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    RouterError::UpstreamTimeout
                } else {
                    RouterError::UpstreamUnavailable(format!("Gemini connect/send failed: {e}"))
                }
            })?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("Gemini read failed: {e}")))?;
        if !status.is_success() {
            return Err(Self::map_upstream_error(
                status,
                &String::from_utf8_lossy(&body),
            ));
        }
        Ok(RawJsonResponse { status, body })
    }

    pub async fn chat_stream(
        &self,
        req: &ChatRequest,
        key_idx: usize,
    ) -> Result<RawByteStream, RouterError> {
        if !self.caps.supports_chat {
            return Err(RouterError::BadRequest(format!(
                "model '{}' does not support chat streaming",
                req.model
            )));
        }
        let key = self.key_at(key_idx)?;
        let url = format!("{}/v1beta/openai/chat/completions", self.base_url);
        let payload = self.rewrite_body(&req.body, Some(true));
        let resp = self
            .stream_client
            .post(url)
            .header("x-goog-api-key", key.expose())
            .bearer_auth(key.expose())
            .json(&payload)
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    RouterError::UpstreamTimeout
                } else {
                    RouterError::UpstreamUnavailable(format!("Gemini stream connect failed: {e}"))
                }
            })?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(Self::map_upstream_error(status, &body));
        }

        let idle_timeout = self.chunk_idle_timeout;
        let inner = resp.bytes_stream();
        let timed = futures_util::stream::unfold(Box::pin(inner), move |mut s| async move {
            match tokio::time::timeout(idle_timeout, s.next()).await {
                Ok(Some(Ok(bytes))) => Some((Ok(bytes), s)),
                Ok(Some(Err(e))) => Some((Err(std::io::Error::other(e)), s)),
                Ok(None) => None,
                Err(_) => Some((
                    Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "Gemini stream chunk idle timeout",
                    )),
                    s,
                )),
            }
        });
        Ok(Box::pin(timed))
    }

    pub async fn embeddings(
        &self,
        body: &Value,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        if !self.caps.supports_embeddings {
            return Err(RouterError::BadRequest(
                "model does not support embeddings".into(),
            ));
        }
        let key = self.key_at(key_idx)?;
        let url = format!("{}/v1beta/openai/embeddings", self.base_url);
        let payload = self.rewrite_body(body, None);
        let resp = self
            .sync_client
            .post(url)
            .header("x-goog-api-key", key.expose())
            .bearer_auth(key.expose())
            .json(&payload)
            .send()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("Gemini embeddings: {e}")))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("Gemini read: {e}")))?;
        if !status.is_success() {
            return Err(Self::map_upstream_error(
                status,
                &String::from_utf8_lossy(&bytes),
            ));
        }
        Ok(RawJsonResponse {
            status,
            body: bytes,
        })
    }

    /// Native Gemini image generation (`v1beta/models/{model}:generateContent` with TEXT+IMAGE modalities).
    pub async fn images(
        &self,
        body: &Value,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        if !self.caps.supports_images {
            return Err(RouterError::BadRequest(
                "model does not support image generation".into(),
            ));
        }
        let key = self.key_at(key_idx)?;
        let url = format!(
            "{}/v1beta/models/{}:generateContent",
            self.base_url, self.upstream_model
        );
        let payload = if body.get("contents").is_some() {
            body.clone()
        } else {
            let prompt = body.get("prompt").and_then(Value::as_str).ok_or_else(|| {
                RouterError::BadRequest("images request requires 'prompt'".into())
            })?;
            json!({
                "contents": [{ "parts": [{ "text": prompt }] }],
                "generationConfig": { "responseModalities": ["TEXT", "IMAGE"] }
            })
        };

        let resp = self
            .sync_client
            .post(url)
            .header("x-goog-api-key", key.expose())
            .json(&payload)
            .send()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("Gemini images: {e}")))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("Gemini read: {e}")))?;
        if !status.is_success() {
            return Err(Self::map_upstream_error(
                status,
                &String::from_utf8_lossy(&bytes),
            ));
        }
        Ok(RawJsonResponse {
            status,
            body: bytes,
        })
    }

    pub async fn models(&self, model_id: &str) -> Result<Vec<ModelDescriptor>, RouterError> {
        Ok(vec![ModelDescriptor {
            id: model_id.to_string(),
            provider: "gemini".to_string(),
            caps: self.caps,
            health: "healthy",
        }])
    }

    /// Zero-token health probe (`/v1beta/models`); never burns paid credits idling.
    pub async fn probe_models(&self) -> Result<(), String> {
        let key = self
            .keys
            .first()
            .ok_or_else(|| "no Gemini API key configured".to_string())?;
        let url = format!("{}/v1beta/models", self.base_url);
        let resp = self
            .sync_client
            .get(url)
            .header("x-goog-api-key", key.expose())
            .send()
            .await
            .map_err(|e| format!("Gemini models probe failed: {e}"))?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(format!("Gemini models probe HTTP {}", resp.status()))
        }
    }
}
