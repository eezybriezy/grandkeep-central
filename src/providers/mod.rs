use std::pin::Pin;
use std::sync::Arc;

use axum::http::StatusCode;
use bytes::Bytes;
use futures_util::Stream;
use serde::Serialize;
use serde_json::Value;

use crate::error::RouterError;

#[cfg(feature = "comfy")]
pub mod comfy;
pub mod gemini;
pub mod mock;
pub mod openai_compat;
pub mod tier;
#[cfg(feature = "vertex")]
pub mod vertex;

pub type RawByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ProviderCaps {
    pub supports_chat: bool,
    pub supports_embeddings: bool,
    pub supports_images: bool,
    pub supports_tools: bool,
}

impl Default for ProviderCaps {
    fn default() -> Self {
        Self {
            supports_chat: true,
            supports_embeddings: false,
            supports_images: false,
            supports_tools: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HealthState {
    Healthy,
    Degraded {
        consecutive_failures: u32,
        open_until: u64,
    },
    Quarantined {
        reason: String,
        retry_after: u64,
    },
}

impl HealthState {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded { .. } => "degraded",
            Self::Quarantined { .. } => "quarantined",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ModelDescriptor {
    pub id: String,
    pub provider: String,
    pub caps: ProviderCaps,
    pub health: &'static str,
}

#[derive(Debug, Clone)]
pub struct RawJsonResponse {
    pub status: StatusCode,
    pub body: Bytes,
}

#[derive(Debug, Clone)]
pub struct ChatRequest {
    pub model: String,
    pub stream: bool,
    pub body: Value,
}

/// Edition 2024 enum-dispatched Provider backend (sized to the 6 operations needed).
#[derive(Clone)]
pub enum ProviderBackend {
    Gemini(Arc<gemini::GeminiProvider>),
    OpenAiCompat(Arc<openai_compat::OpenAiCompatProvider>),
    Mock(Arc<mock::MockProvider>),
    #[cfg(feature = "vertex")]
    Vertex(Arc<vertex::VertexProvider>),
    #[cfg(feature = "comfy")]
    Comfy(Arc<comfy::ComfyProvider>),
}

impl ProviderBackend {
    pub fn provider_name(&self) -> &'static str {
        match self {
            Self::Gemini(_) => "gemini",
            Self::OpenAiCompat(_) => "openai_compat",
            Self::Mock(_) => "mock",
            #[cfg(feature = "vertex")]
            Self::Vertex(_) => "vertex",
            #[cfg(feature = "comfy")]
            Self::Comfy(_) => "comfy",
        }
    }

    pub fn caps(&self) -> ProviderCaps {
        match self {
            Self::Gemini(p) => p.caps(),
            Self::OpenAiCompat(p) => p.caps(),
            Self::Mock(p) => p.caps(),
            #[cfg(feature = "vertex")]
            Self::Vertex(p) => p.caps(),
            #[cfg(feature = "comfy")]
            Self::Comfy(p) => p.caps(),
        }
    }

    pub fn key_count(&self) -> usize {
        match self {
            Self::Gemini(p) => p.key_count(),
            Self::OpenAiCompat(p) => p.key_count(),
            Self::Mock(p) => p.key_count(),
            #[cfg(feature = "vertex")]
            Self::Vertex(_) => 1,
            #[cfg(feature = "comfy")]
            Self::Comfy(_) => 1,
        }
    }

    pub async fn chat(
        &self,
        req: &ChatRequest,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        match self {
            Self::Gemini(p) => p.chat(req, key_idx).await,
            Self::OpenAiCompat(p) => p.chat(req, key_idx).await,
            Self::Mock(p) => p.chat(req, key_idx).await,
            #[cfg(feature = "vertex")]
            Self::Vertex(p) => p.chat(req).await,
            #[cfg(feature = "comfy")]
            Self::Comfy(p) => p.chat(req).await,
        }
    }

    pub async fn chat_stream(
        &self,
        req: &ChatRequest,
        key_idx: usize,
    ) -> Result<RawByteStream, RouterError> {
        match self {
            Self::Gemini(p) => p.chat_stream(req, key_idx).await,
            Self::OpenAiCompat(p) => p.chat_stream(req, key_idx).await,
            Self::Mock(p) => p.chat_stream(req, key_idx).await,
            #[cfg(feature = "vertex")]
            Self::Vertex(p) => p.chat_stream(req).await,
            #[cfg(feature = "comfy")]
            Self::Comfy(p) => p.chat_stream(req).await,
        }
    }

    pub async fn embeddings(
        &self,
        body: &Value,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        match self {
            Self::Gemini(p) => p.embeddings(body, key_idx).await,
            Self::OpenAiCompat(p) => p.embeddings(body, key_idx).await,
            Self::Mock(p) => p.embeddings(body, key_idx).await,
            #[cfg(feature = "vertex")]
            Self::Vertex(p) => p.embeddings(body).await,
            #[cfg(feature = "comfy")]
            Self::Comfy(p) => p.embeddings(body).await,
        }
    }

    pub async fn images(
        &self,
        body: &Value,
        key_idx: usize,
    ) -> Result<RawJsonResponse, RouterError> {
        match self {
            Self::Gemini(p) => p.images(body, key_idx).await,
            Self::OpenAiCompat(p) => p.images(body, key_idx).await,
            Self::Mock(p) => p.images(body, key_idx).await,
            #[cfg(feature = "vertex")]
            Self::Vertex(p) => p.images(body).await,
            #[cfg(feature = "comfy")]
            Self::Comfy(p) => p.images(body).await,
        }
    }

    pub async fn models(&self, model_id: &str) -> Result<Vec<ModelDescriptor>, RouterError> {
        match self {
            Self::Gemini(p) => p.models(model_id).await,
            Self::OpenAiCompat(p) => p.models(model_id).await,
            Self::Mock(p) => p.models(model_id).await,
            #[cfg(feature = "vertex")]
            Self::Vertex(p) => p.models(model_id).await,
            #[cfg(feature = "comfy")]
            Self::Comfy(p) => p.models(model_id).await,
        }
    }

    pub async fn health_probe(&self) -> Result<(), String> {
        match self {
            Self::Gemini(p) => p.probe_models().await,
            Self::OpenAiCompat(p) => p.probe_local_chat_canary().await,
            Self::Mock(p) => p.probe_canary().await,
            #[cfg(feature = "vertex")]
            Self::Vertex(_) => Ok(()),
            #[cfg(feature = "comfy")]
            Self::Comfy(_) => Ok(()),
        }
    }
}
