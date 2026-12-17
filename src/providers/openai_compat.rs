use std::time::Duration;

use futures_util::StreamExt;
use reqwest::StatusCode;
use serde_json::{Value, json};

use crate::error::RouterError;
use crate::providers::{
    ChatRequest, ModelDescriptor, ProviderCaps, RawByteStream, RawJsonResponse,
};
use crate::secret::SecretString;

#[derive(Clone)]
pub struct OpenAiCompatProvider {
    base_url: String,
    upstream_model: String,
    keys: Vec<SecretString>,
    caps: ProviderCaps,
    sync_client: reqwest::Client,
    stream_client: reqwest::Client,
    chunk_idle_timeout: Duration,
}

impl OpenAiCompatProvider {
    pub fn new(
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
        // Dedicated streaming client with NO total request timeout; per-chunk idle timeout guards stalls.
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

    fn apply_auth(&self, req: reqwest::RequestBuilder, key_idx: usize) -> reqwest::RequestBuilder {
        if let Some(key) = self.keys.get(key_idx) {
            req.bearer_auth(key.expose())
        } else {
            req
        }
    }

    fn map_status(status: StatusCode, text: &str) -> RouterError {
        match status {
            StatusCode::TOO_MANY_REQUESTS => RouterError::RateLimited,
            StatusCode::GATEWAY_TIMEOUT | StatusCode::REQUEST_TIMEOUT => {
                RouterError::UpstreamTimeout
            }
            s if s.is_server_error() => {
                RouterError::UpstreamUnavailable(format!("OpenAI-compat upstream HTTP {s}"))
            }
            s => RouterError::BadRequest(format!("OpenAI-compat HTTP {s}: {text}")),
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
        let url = format!("{}/v1/chat/completions", self.base_url);
        let payload = self.rewrite_body(&req.body, Some(false));
        let builder = self.apply_auth(self.sync_client.post(url).json(&payload), key_idx);
        let resp = builder.send().await.map_err(|e| {
            if e.is_timeout() {
                RouterError::UpstreamTimeout
            } else {
                RouterError::UpstreamUnavailable(format!("OpenAI-compat send failed: {e}"))
            }
        })?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("read failed: {e}")))?;
        if !status.is_success() {
            return Err(Self::map_status(status, &String::from_utf8_lossy(&body)));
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
        let url = format!("{}/v1/chat/completions", self.base_url);
        let payload = self.rewrite_body(&req.body, Some(true));
        let builder = self.apply_auth(self.stream_client.post(url).json(&payload), key_idx);
        let resp = builder.send().await.map_err(|e| {
            if e.is_timeout() {
                RouterError::UpstreamTimeout
            } else {
                RouterError::UpstreamUnavailable(format!("stream connect failed: {e}"))
            }
        })?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(Self::map_status(status, &text));
        }

        let idle_timeout = self.chunk_idle_timeout;
        let inner = resp.bytes_stream();
        // Raw byte passthrough without re-marshaling SSE payloads; guards stalls via per-chunk idle timeout.
        let timed = futures_util::stream::unfold(Box::pin(inner), move |mut s| async move {
            match tokio::time::timeout(idle_timeout, s.next()).await {
                Ok(Some(Ok(bytes))) => Some((Ok(bytes), s)),
                Ok(Some(Err(e))) => Some((Err(std::io::Error::other(e)), s)),
                Ok(None) => None,
                Err(_) => Some((
                    Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "upstream stream chunk idle timeout",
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
        let url = format!("{}/v1/embeddings", self.base_url);
        let payload = self.rewrite_body(body, None);
        let builder = self.apply_auth(self.sync_client.post(url).json(&payload), key_idx);
        let resp = builder
            .send()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("embeddings failed: {e}")))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("read failed: {e}")))?;
        if !status.is_success() {
            return Err(Self::map_status(status, &String::from_utf8_lossy(&bytes)));
        }
        Ok(RawJsonResponse {
            status,
            body: bytes,
        })
    }

    pub async fn images(
        &self,
        body: &Value,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        if !self.caps.supports_images {
            return Err(RouterError::BadRequest(
                "model does not support images".into(),
            ));
        }
        let url = format!("{}/v1/images/generations", self.base_url);
        let payload = self.rewrite_body(body, None);
        let builder = self.apply_auth(self.sync_client.post(url).json(&payload), key_idx);
        let resp = builder
            .send()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("images failed: {e}")))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("read failed: {e}")))?;
        if !status.is_success() {
            return Err(Self::map_status(status, &String::from_utf8_lossy(&bytes)));
        }
        Ok(RawJsonResponse {
            status,
            body: bytes,
        })
    }

    pub async fn models(&self, model_id: &str) -> Result<Vec<ModelDescriptor>, RouterError> {
        Ok(vec![ModelDescriptor {
            id: model_id.to_string(),
            provider: "openai_compat".to_string(),
            caps: self.caps,
            health: "healthy",
        }])
    }

    /// 1-token local chat canary quarantining misconfigured embeddings-only servers (the `:8081` bug).
    pub async fn probe_local_chat_canary(&self) -> Result<(), String> {
        let url = format!("{}/v1/chat/completions", self.base_url);
        let payload = json!({
            "model": self.upstream_model,
            "messages": [{ "role": "user", "content": "ping" }],
            "max_tokens": 1,
            "stream": false
        });
        let req = self.apply_auth(
            self.sync_client
                .post(url)
                .timeout(Duration::from_secs(5))
                .json(&payload),
            0,
        );
        let resp = req
            .send()
            .await
            .map_err(|e| format!("local chat canary request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("local chat canary HTTP {}", resp.status()));
        }
        let body: Value = resp
            .json()
            .await
            .map_err(|e| format!("local chat canary non-JSON response: {e}"))?;
        let has_choices = body
            .get("choices")
            .and_then(Value::as_array)
            .is_some_and(|arr| !arr.is_empty());
        if !has_choices {
            return Err(
                "local chat canary missing choices (embeddings-only or invalid server)".into(),
            );
        }
        Ok(())
    }
}
