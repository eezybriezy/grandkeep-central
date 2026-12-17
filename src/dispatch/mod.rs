use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use reqwest::Method;
use tokio::sync::RwLock;

use crate::dispatch::registry::{NodeRegistry, NodeTransport};
use crate::error::RouterError;

pub mod registry;

#[derive(Debug, Clone)]
pub struct DispatchRequest {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<Bytes>,
    pub timeout: Duration,
}

#[derive(Debug, Clone)]
pub struct DispatchResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

/// Extension seam implemented in Slice 6 (`WorkerTunnelHub`) for `OutboundWs` node forwarding.
pub trait TunnelForwarder: Send + Sync {
    fn forward_tunnel<'a>(
        &'a self,
        conn_id: &'a str,
        req: DispatchRequest,
    ) -> Pin<Box<dyn Future<Output = Result<DispatchResponse, RouterError>> + Send + 'a>>;
}

pub struct Dispatcher {
    pub registry: Arc<NodeRegistry>,
    client: reqwest::Client,
    tunnel: RwLock<Option<Arc<dyn TunnelForwarder>>>,
}

impl Dispatcher {
    pub fn new(registry: Arc<NodeRegistry>) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            registry,
            client,
            tunnel: RwLock::new(None),
        }
    }

    pub async fn attach_tunnel(&self, tunnel: Arc<dyn TunnelForwarder>) {
        *self.tunnel.write().await = Some(tunnel);
    }

    /// Dispatches to `node_id` in a spawned task outside any mailbox (zero head-of-line blocking).
    /// Strips caller hub credentials and never attaches bodies to `GET`/`HEAD` requests.
    pub async fn forward(
        &self,
        node_id: &str,
        req: DispatchRequest,
    ) -> Result<DispatchResponse, RouterError> {
        self.forward_with_bearer(node_id, req, None).await
    }

    /// Same as [`Self::forward`], additionally injecting a freshly minted downstream bearer token
    /// (e.g. `aud=servant`) AFTER stripping any caller hub `Authorization` / `Cookie` headers.
    pub async fn forward_with_bearer(
        &self,
        node_id: &str,
        mut req: DispatchRequest,
        downstream_bearer: Option<String>,
    ) -> Result<DispatchResponse, RouterError> {
        let handle = self
            .registry
            .get(node_id)
            .ok_or_else(|| RouterError::NotFound(format!("node '{node_id}' not registered")))?;

        let transport = handle.info.read().await.transport.clone();
        let semaphore = handle.semaphore.clone();
        let client = self.client.clone();
        let tunnel = self.tunnel.read().await.clone();

        tokio::spawn(async move {
            let _permit = semaphore
                .acquire_owned()
                .await
                .map_err(|_| RouterError::Internal("node semaphore closed".into()))?;

            match transport {
                NodeTransport::DirectHttp { base_url } => {
                    forward_direct_http(&client, &base_url, req, downstream_bearer.as_deref()).await
                }
                NodeTransport::OutboundWs { conn_id } => {
                    let Some(fwd) = tunnel else {
                        return Err(RouterError::UpstreamUnavailable(format!(
                            "no active worker tunnel for conn '{conn_id}'"
                        )));
                    };
                    // Strip caller hub credentials before sending over tunnel; inject downstream bearer if provided.
                    req.headers.retain(|(k, _)| {
                        !matches!(
                            k.to_ascii_lowercase().as_str(),
                            "authorization" | "cookie" | "host" | "content-length"
                        )
                    });
                    if let Some(tok) = downstream_bearer {
                        req.headers
                            .push(("authorization".to_string(), format!("Bearer {tok}")));
                    }
                    fwd.forward_tunnel(&conn_id, req).await
                }
            }
        })
        .await
        .map_err(|e| RouterError::Internal(format!("dispatch task panicked: {e}")))?
    }
}

async fn forward_direct_http(
    client: &reqwest::Client,
    base_url: &str,
    req: DispatchRequest,
    downstream_bearer: Option<&str>,
) -> Result<DispatchResponse, RouterError> {
    let method = Method::from_bytes(req.method.trim().to_ascii_uppercase().as_bytes())
        .map_err(|_| RouterError::BadRequest(format!("invalid HTTP method '{}'", req.method)))?;

    let rel = req.path.trim_start_matches('/');
    let url = format!("{}/{}", base_url.trim_end_matches('/'), rel);
    let mut builder = client.request(method.clone(), url).timeout(req.timeout);

    // Strip hub credentials (`authorization`, `cookie`) before forwarding downstream.
    for (k, v) in req.headers {
        let lower = k.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "authorization" | "cookie" | "host" | "content-length"
        ) {
            continue;
        }
        builder = builder.header(k, v);
    }
    if let Some(tok) = downstream_bearer {
        builder = builder.bearer_auth(tok);
    }

    // Never attach a JSON/body payload on GET or HEAD (fixes SREVAR GET-body bug).
    if !matches!(method, Method::GET | Method::HEAD)
        && let Some(body) = req.body
        && !body.is_empty()
    {
        builder = builder.body(body);
    }

    let resp = builder.send().await.map_err(|e| {
        if e.is_timeout() {
            RouterError::UpstreamTimeout
        } else {
            RouterError::UpstreamUnavailable(format!("node HTTP forward failed: {e}"))
        }
    })?;

    let status = resp.status().as_u16();
    let headers = resp
        .headers()
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|s| (k.as_str().to_string(), s.to_string()))
        })
        .collect();
    let body = resp
        .bytes()
        .await
        .map_err(|e| RouterError::UpstreamUnavailable(format!("node response read failed: {e}")))?;

    Ok(DispatchResponse {
        status,
        headers,
        body,
    })
}
