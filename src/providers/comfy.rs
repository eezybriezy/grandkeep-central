use serde_json::Value;

use crate::error::RouterError;
use crate::providers::{
    ChatRequest, ModelDescriptor, ProviderCaps, RawByteStream, RawJsonResponse,
};

#[derive(Clone, Default)]
pub struct ComfyProvider;

impl ComfyProvider {
    pub fn caps(&self) -> ProviderCaps {
        ProviderCaps {
            supports_chat: false,
            supports_embeddings: false,
            supports_images: true,
            supports_tools: false,
        }
    }

    pub async fn chat(&self, _req: &ChatRequest) -> Result<RawJsonResponse, RouterError> {
        Err(RouterError::BadRequest(
            "ComfyProvider does not support chat".into(),
        ))
    }

    pub async fn chat_stream(&self, _req: &ChatRequest) -> Result<RawByteStream, RouterError> {
        Err(RouterError::BadRequest(
            "ComfyProvider does not support chat".into(),
        ))
    }

    pub async fn embeddings(&self, _body: &Value) -> Result<RawJsonResponse, RouterError> {
        Err(RouterError::BadRequest(
            "ComfyProvider does not support embeddings".into(),
        ))
    }

    pub async fn images(&self, _body: &Value) -> Result<RawJsonResponse, RouterError> {
        Err(RouterError::UpstreamUnavailable(
            "ComfyProvider is a Phase 2 seam (local/tunnel workflow)".into(),
        ))
    }

    pub async fn models(&self, model_id: &str) -> Result<Vec<ModelDescriptor>, RouterError> {
        Ok(vec![ModelDescriptor {
            id: model_id.to_string(),
            provider: "comfy".to_string(),
            caps: self.caps(),
            health: "degraded",
        }])
    }
}
