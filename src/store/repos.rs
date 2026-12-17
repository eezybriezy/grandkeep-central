use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::store::{Expect, Namespace, Page, Store, StoreError, StoredRecord, Version};

pub const MAX_ACP_TURNS: usize = 12;

#[derive(Clone)]
pub struct NodeRepo {
    store: Arc<Store>,
}

impl NodeRepo {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    pub async fn upsert(&self, node_id: &str, payload: Value) -> Result<Version, StoreError> {
        self.store
            .put(Namespace::Nodes, node_id, StoredRecord::new(payload), None)
            .await
    }

    pub async fn get(&self, node_id: &str) -> Result<Option<StoredRecord>, StoreError> {
        self.store.get(Namespace::Nodes, node_id).await
    }

    pub async fn list(&self, after: Option<String>, limit: usize) -> Result<Page, StoreError> {
        self.store.list(Namespace::Nodes, after, limit).await
    }

    pub async fn delete(&self, node_id: &str) -> Result<bool, StoreError> {
        self.store.delete(Namespace::Nodes, node_id).await
    }
}

#[derive(Clone)]
pub struct TaskRepo {
    store: Arc<Store>,
}

impl TaskRepo {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    pub fn new_task_id() -> String {
        Uuid::now_v7().to_string()
    }

    /// Creates a task idempotently using `Expect::Absent` on immutable `task_id` (returns existing record on conflict).
    pub async fn create_idempotent(
        &self,
        task_id: &str,
        payload: Value,
        ttl: Option<Duration>,
    ) -> Result<(StoredRecord, bool), StoreError> {
        let rec = StoredRecord::new(payload.clone());
        match self
            .store
            .put_expecting(Namespace::A2aTasks, task_id, Expect::Absent, rec, ttl)
            .await
        {
            Ok(version) => Ok((
                StoredRecord {
                    version,
                    expires_at: None,
                    payload,
                },
                true,
            )),
            Err(StoreError::Conflict) => {
                let existing = self
                    .store
                    .get(Namespace::A2aTasks, task_id)
                    .await?
                    .ok_or(StoreError::NotFound)?;
                Ok((existing, false))
            }
            Err(e) => Err(e),
        }
    }

    pub async fn get(&self, task_id: &str) -> Result<Option<StoredRecord>, StoreError> {
        self.store.get(Namespace::A2aTasks, task_id).await
    }

    pub async fn update_cas(
        &self,
        task_id: &str,
        expected: Version,
        payload: Value,
        ttl: Option<Duration>,
    ) -> Result<Version, StoreError> {
        self.store
            .put_expecting(
                Namespace::A2aTasks,
                task_id,
                Expect::Version(expected),
                StoredRecord::new(payload),
                ttl,
            )
            .await
    }

    pub async fn list(&self, after: Option<String>, limit: usize) -> Result<Page, StoreError> {
        self.store.list(Namespace::A2aTasks, after, limit).await
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AcpSessionRecord {
    pub session_id: String,
    pub turns: Vec<Value>,
    pub updated_at: u64,
}

impl AcpSessionRecord {
    pub fn push_turn(&mut self, turn: Value, now: u64) {
        self.turns.push(turn);
        if self.turns.len() > MAX_ACP_TURNS {
            let overflow = self.turns.len() - MAX_ACP_TURNS;
            self.turns.drain(0..overflow);
        }
        self.updated_at = now;
    }
}

#[derive(Clone)]
pub struct SessionRepo {
    store: Arc<Store>,
}

impl SessionRepo {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    pub fn acp_key(session_id: &str) -> String {
        format!("acp:{session_id}")
    }

    pub fn mcp_key(session_id: &str) -> String {
        format!("mcp:{session_id}")
    }

    pub async fn put_acp(
        &self,
        session: &AcpSessionRecord,
        ttl: Option<Duration>,
    ) -> Result<Version, StoreError> {
        let payload = serde_json::to_value(session)
            .map_err(|e| StoreError::Backend(format!("serialize ACP session: {e}")))?;
        self.store
            .put(
                Namespace::Sessions,
                &Self::acp_key(&session.session_id),
                StoredRecord::new(payload),
                ttl,
            )
            .await
    }

    pub async fn get_acp(&self, session_id: &str) -> Result<Option<AcpSessionRecord>, StoreError> {
        let Some(rec) = self
            .store
            .get(Namespace::Sessions, &Self::acp_key(session_id))
            .await?
        else {
            return Ok(None);
        };
        let session: AcpSessionRecord = serde_json::from_value(rec.payload)
            .map_err(|e| StoreError::Backend(format!("deserialize ACP session: {e}")))?;
        Ok(Some(session))
    }

    pub async fn list_sessions(
        &self,
        after: Option<String>,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.store.list(Namespace::Sessions, after, limit).await
    }

    pub async fn put_mcp(
        &self,
        session_id: &str,
        payload: Value,
        ttl: Option<Duration>,
    ) -> Result<Version, StoreError> {
        self.store
            .put(
                Namespace::Sessions,
                &Self::mcp_key(session_id),
                StoredRecord::new(payload),
                ttl,
            )
            .await
    }

    pub async fn get_mcp(&self, session_id: &str) -> Result<Option<StoredRecord>, StoreError> {
        self.store
            .get(Namespace::Sessions, &Self::mcp_key(session_id))
            .await
    }
}

#[derive(Clone)]
pub struct InboxRepo {
    store: Arc<Store>,
}

impl InboxRepo {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    pub async fn put_item(
        &self,
        id: &str,
        payload: Value,
        ttl: Option<Duration>,
    ) -> Result<Version, StoreError> {
        self.store
            .put(Namespace::ReviewInbox, id, StoredRecord::new(payload), ttl)
            .await
    }

    pub async fn get_item(&self, id: &str) -> Result<Option<StoredRecord>, StoreError> {
        self.store.get(Namespace::ReviewInbox, id).await
    }

    pub async fn update_cas(
        &self,
        id: &str,
        expected: Version,
        payload: Value,
        ttl: Option<Duration>,
    ) -> Result<Version, StoreError> {
        self.store
            .put_expecting(
                Namespace::ReviewInbox,
                id,
                Expect::Version(expected),
                StoredRecord::new(payload),
                ttl,
            )
            .await
    }

    pub async fn list(&self, after: Option<String>, limit: usize) -> Result<Page, StoreError> {
        self.store.list(Namespace::ReviewInbox, after, limit).await
    }
}

#[derive(Clone)]
pub struct ReplayRepo {
    store: Arc<Store>,
}

impl ReplayRepo {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    pub fn ticket_key(sha256_hex: &str) -> String {
        format!("ticket:{sha256_hex}")
    }

    pub fn jti_key(jti: &str) -> String {
        format!("jti:{jti}")
    }

    pub fn github_key(delivery_id: &str) -> String {
        format!("gh:{delivery_id}")
    }

    pub async fn insert_ticket_hash(
        &self,
        sha256_hex: &str,
        meta: Value,
        ttl: Duration,
    ) -> Result<Version, StoreError> {
        self.store
            .put_expecting(
                Namespace::JtiReplay,
                &Self::ticket_key(sha256_hex),
                Expect::Absent,
                StoredRecord::new(meta),
                Some(ttl),
            )
            .await
    }

    pub async fn take_ticket_hash(
        &self,
        sha256_hex: &str,
    ) -> Result<Option<StoredRecord>, StoreError> {
        self.store
            .take(
                Namespace::JtiReplay,
                &Self::ticket_key(sha256_hex),
                Expect::Any,
            )
            .await
    }

    pub async fn record_jti(&self, jti: &str, ttl: Duration) -> Result<Version, StoreError> {
        self.store
            .put_expecting(
                Namespace::JtiReplay,
                &Self::jti_key(jti),
                Expect::Absent,
                StoredRecord::new(serde_json::json!({ "used": true })),
                Some(ttl),
            )
            .await
    }

    pub async fn get_github_delivery(
        &self,
        delivery_id: &str,
    ) -> Result<Option<StoredRecord>, StoreError> {
        self.store
            .get(Namespace::JtiReplay, &Self::github_key(delivery_id))
            .await
    }

    pub async fn put_github_delivery(
        &self,
        delivery_id: &str,
        expect: Expect,
        payload: Value,
        ttl: Duration,
    ) -> Result<Version, StoreError> {
        self.store
            .put_expecting(
                Namespace::JtiReplay,
                &Self::github_key(delivery_id),
                expect,
                StoredRecord::new(payload),
                Some(ttl),
            )
            .await
    }
}
