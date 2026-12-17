use std::sync::Arc;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, Semaphore};

use crate::error::RouterError;
use crate::store::repos::NodeRepo;
use crate::util::now_unix_secs;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NodeTransport {
    DirectHttp { base_url: String },
    OutboundWs { conn_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub node_id: String,
    pub name: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    pub transport: NodeTransport,
    #[serde(default = "default_concurrency")]
    pub max_concurrency: usize,
    #[serde(default)]
    pub last_seen: u64,
}

fn default_concurrency() -> usize {
    8
}

/// Sanitized public summary used by `agent-card.json` — strictly strips private LAN URLs/IPs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublicNodeSummary {
    pub node_id: String,
    pub name: String,
    pub capabilities: Vec<String>,
    pub online: bool,
    pub last_seen: u64,
}

impl NodeInfo {
    pub fn public_summary(&self) -> PublicNodeSummary {
        PublicNodeSummary {
            node_id: self.node_id.clone(),
            name: self.name.clone(),
            capabilities: self.capabilities.clone(),
            online: true,
            last_seen: self.last_seen,
        }
    }
}

pub struct NodeHandle {
    pub info: RwLock<NodeInfo>,
    pub semaphore: Arc<Semaphore>,
}

pub struct NodeRegistry {
    handles: DashMap<String, Arc<NodeHandle>>,
    repo: NodeRepo,
}

impl NodeRegistry {
    pub fn new(repo: NodeRepo) -> Self {
        Self {
            handles: DashMap::new(),
            repo,
        }
    }

    pub async fn register(&self, mut info: NodeInfo) -> Result<(), RouterError> {
        if info.node_id.trim().is_empty() {
            return Err(RouterError::BadRequest("node_id cannot be empty".into()));
        }
        if info.last_seen == 0 {
            info.last_seen = now_unix_secs();
        }
        let concurrency = info.max_concurrency.max(1);
        let payload = serde_json::to_value(&info)
            .map_err(|e| RouterError::Internal(format!("serialize NodeInfo: {e}")))?;
        self.repo
            .upsert(&info.node_id, payload)
            .await
            .map_err(RouterError::from)?;

        if let Some(existing) = self.handles.get(&info.node_id) {
            *existing.info.write().await = info;
        } else {
            let node_id = info.node_id.clone();
            self.handles.insert(
                node_id,
                Arc::new(NodeHandle {
                    info: RwLock::new(info),
                    semaphore: Arc::new(Semaphore::new(concurrency)),
                }),
            );
        }
        Ok(())
    }

    pub async fn unregister(&self, node_id: &str) -> Result<bool, RouterError> {
        self.handles.remove(node_id);
        self.repo.delete(node_id).await.map_err(RouterError::from)
    }

    pub fn get(&self, node_id: &str) -> Option<Arc<NodeHandle>> {
        self.handles.get(node_id).map(|entry| entry.value().clone())
    }

    pub async fn list_infos(&self) -> Vec<NodeInfo> {
        let handles: Vec<Arc<NodeHandle>> =
            self.handles.iter().map(|e| e.value().clone()).collect();
        let mut out = Vec::with_capacity(handles.len());
        for h in handles {
            out.push(h.info.read().await.clone());
        }
        out.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        out
    }

    pub async fn list_public(&self) -> Vec<PublicNodeSummary> {
        self.list_infos()
            .await
            .into_iter()
            .map(|n| n.public_summary())
            .collect()
    }

    pub async fn hydrate_from_store(&self) -> Result<usize, RouterError> {
        let mut cursor: Option<String> = None;
        let mut count = 0usize;
        loop {
            let page = self
                .repo
                .list(cursor, 200)
                .await
                .map_err(RouterError::from)?;
            for (node_id, rec) in page.records {
                if let Ok(info) = serde_json::from_value::<NodeInfo>(rec.payload) {
                    let concurrency = info.max_concurrency.max(1);
                    self.handles.insert(
                        node_id,
                        Arc::new(NodeHandle {
                            info: RwLock::new(info),
                            semaphore: Arc::new(Semaphore::new(concurrency)),
                        }),
                    );
                    count += 1;
                }
            }
            cursor = page.cursor;
            if cursor.is_none() {
                break;
            }
        }
        Ok(count)
    }
}
