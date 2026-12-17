use serde_json::Value;

use crate::error::RouterError;
use crate::providers::{
    ChatRequest, ModelDescriptor, ProviderCaps, RawByteStream, RawJsonResponse,
};

#[derive(Clone, Default)]
pub struct VertexProvider;

impl VertexProvider {
    pub fn caps(&self) -> ProviderCaps {
        ProviderCaps {
            supports_chat: true,
            supports_embeddings: true,
            supports_images: true,
            supports_tools: true,
        }
    }

    pub async fn chat(&self, _req: &ChatRequest) -> Result<RawJsonResponse, RouterError> {
        Err(RouterError::UpstreamUnavailable(
            "VertexProvider is a Phase 2 seam (not configured in v1)".into(),
        ))
    }

    pub async fn chat_stream(&self, _req: &ChatRequest) -> Result<RawByteStream, RouterError> {
        Err(RouterError::UpstreamUnavailable(
            "VertexProvider is a Phase 2 seam (not configured in v1)".into(),
        ))
    }

    pub async fn embeddings(&self, _body: &Value) -> Result<RawJsonResponse, RouterError> {
        Err(RouterError::UpstreamUnavailable(
            "VertexProvider is a Phase 2 seam (not configured in v1)".into(),
        ))
    }

    pub async fn images(&self, _body: &Value) -> Result<RawJsonResponse, RouterError> {
        Err(RouterError::UpstreamUnavailable(
            "VertexProvider is a Phase 2 seam (not configured in v1)".into(),
        ))
    }

    pub async fn models(&self, model_id: &str) -> Result<Vec<ModelDescriptor>, RouterError> {
        Ok(vec![ModelDescriptor {
            id: model_id.to_string(),
            provider: "vertex".to_string(),
            caps: self.caps(),
            health: "degraded",
        }])
    }
}
