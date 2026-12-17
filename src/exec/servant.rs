use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::auth::keyring::Keyring;
use crate::auth::tokens::{Audience, mint_token};
use crate::dispatch::{DispatchRequest, Dispatcher};
use crate::error::RouterError;
use crate::exec::{ExecRequest, ExecResult};
use crate::util::now_unix_secs;

/// Client adapter for `rust-servant` (`0.0.0.0:8788` or tunneled worker node) managing
/// per-session `aud=servant, scope=exec:session` token minting and session lifecycle.
pub struct ServantClient {
    node_id: String,
    dispatcher: Arc<Dispatcher>,
    keyring: Keyring,
}

impl ServantClient {
    pub fn new(node_id: impl Into<String>, dispatcher: Arc<Dispatcher>, keyring: Keyring) -> Self {
        Self {
            node_id: node_id.into(),
            dispatcher,
            keyring,
        }
    }

    fn mint_session_token(&self, session_id: &str) -> Result<String, RouterError> {
        let (token, _) = mint_token(
            &self.keyring,
            format!("servant-client:{}", self.node_id),
            Audience::Servant,
            vec!["exec:session".to_string()],
            300,
            Some(session_id.to_string()),
            Some(self.node_id.clone()),
            now_unix_secs(),
        )?;
        Ok(token)
    }

    pub async fn create_session(&self, session_id: Option<&str>) -> Result<String, RouterError> {
        let sid = session_id
            .map(String::from)
            .unwrap_or_else(|| Uuid::now_v7().to_string());
        let tok = self.mint_session_token(&sid)?;
        let body = serde_json::to_vec(&json!({ "session_id": sid }))
            .map_err(|e| RouterError::Internal(format!("serialize servant session: {e}")))?;
        let resp = self
            .dispatcher
            .forward_with_bearer(
                &self.node_id,
                DispatchRequest {
                    method: "POST".into(),
                    path: "/sessions".into(),
                    headers: vec![("content-type".into(), "application/json".into())],
                    body: Some(Bytes::from(body)),
                    timeout: Duration::from_secs(15),
                },
                Some(tok),
            )
            .await?;
        if resp.status >= 400 {
            return Err(RouterError::UpstreamUnavailable(format!(
                "rust-servant create_session HTTP {}",
                resp.status
            )));
        }
        Ok(sid)
    }

    pub async fn execute(&self, mut req: ExecRequest) -> Result<ExecResult, RouterError> {
        let sid = req
            .session_id
            .clone()
            .unwrap_or_else(|| Uuid::now_v7().to_string());
        req.session_id = Some(sid.clone());
        let tok = self.mint_session_token(&sid)?;
        let body = serde_json::to_vec(&req)
            .map_err(|e| RouterError::Internal(format!("serialize ExecRequest: {e}")))?;

        let timeout = Duration::from_secs(req.timeout_secs.unwrap_or(120).clamp(1, 600));
        let resp = self
            .dispatcher
            .forward_with_bearer(
                &self.node_id,
                DispatchRequest {
                    method: "POST".into(),
                    path: format!("/sessions/{sid}/exec"),
                    headers: vec![("content-type".into(), "application/json".into())],
                    body: Some(Bytes::from(body)),
                    timeout,
                },
                Some(tok),
            )
            .await?;

        if resp.status >= 400 {
            return Err(RouterError::UpstreamUnavailable(format!(
                "rust-servant exec HTTP {}: {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            )));
        }

        serde_json::from_slice::<ExecResult>(&resp.body)
            .map_err(|e| RouterError::Internal(format!("decode ExecResult: {e}")))
    }

    pub async fn close_session(&self, session_id: &str) -> Result<Value, RouterError> {
        let tok = self.mint_session_token(session_id)?;
        let resp = self
            .dispatcher
            .forward_with_bearer(
                &self.node_id,
                DispatchRequest {
                    method: "DELETE".into(),
                    path: format!("/sessions/{session_id}"),
                    headers: Vec::new(),
                    body: None,
                    timeout: Duration::from_secs(15),
                },
                Some(tok),
            )
            .await?;
        if resp.status >= 400 {
            return Err(RouterError::UpstreamUnavailable(format!(
                "rust-servant close_session HTTP {}",
                resp.status
            )));
        }
        Ok(serde_json::from_slice(&resp.body).unwrap_or_else(|_| json!({ "closed": true })))
    }
}
