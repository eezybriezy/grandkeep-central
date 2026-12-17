use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::error::{AppError, RouterError};
use crate::util::now_unix_secs;

#[cfg(feature = "store-firestore")]
pub mod firestore;
#[cfg(feature = "store-redb")]
pub mod redb_store;
pub mod repos;

pub const MAX_KEY_BYTES: usize = 1500;
pub const MAX_PAYLOAD_BYTES: usize = 900 * 1024;
pub const MAX_PAGE_LIMIT: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Namespace {
    Nodes,
    A2aTasks,
    Sessions,
    ReviewInbox,
    JtiReplay,
}

impl Namespace {
    pub const ALL: [Self; 5] = [
        Self::Nodes,
        Self::A2aTasks,
        Self::Sessions,
        Self::ReviewInbox,
        Self::JtiReplay,
    ];

    pub fn collection_name(self) -> &'static str {
        match self {
            Self::Nodes => "nodes",
            Self::A2aTasks => "a2a_tasks",
            Self::Sessions => "sessions",
            Self::ReviewInbox => "review_inbox",
            Self::JtiReplay => "jti_replay",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Version(pub String);

#[derive(Debug, Clone, PartialEq)]
pub struct StoredRecord {
    pub version: Version,
    pub expires_at: Option<u64>,
    pub payload: Value,
}

impl StoredRecord {
    pub fn new(payload: Value) -> Self {
        Self {
            version: Version::default(),
            expires_at: None,
            payload,
        }
    }

    pub fn with_expires_at(payload: Value, expires_at: Option<u64>) -> Self {
        Self {
            version: Version::default(),
            expires_at,
            payload,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expect {
    Absent,
    Version(Version),
    Any,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Page {
    pub records: Vec<(String, StoredRecord)>,
    pub cursor: Option<String>,
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("record not found")]
    NotFound,
    #[error("version or existence conflict")]
    Conflict,
    #[error("invalid store key: {0}")]
    InvalidKey(String),
    #[error("payload size {0} bytes exceeds {MAX_PAYLOAD_BYTES} byte limit")]
    PayloadTooLarge(usize),
    #[error("invalid page limit {0} (must be 1..={MAX_PAGE_LIMIT})")]
    InvalidLimit(usize),
    #[error("store backend error: {0}")]
    Backend(String),
}

impl From<StoreError> for AppError {
    fn from(err: StoreError) -> Self {
        Self::Store(err.to_string())
    }
}

impl From<StoreError> for RouterError {
    fn from(err: StoreError) -> Self {
        match err {
            StoreError::NotFound => Self::NotFound("record not found".into()),
            StoreError::Conflict => Self::Conflict("optimistic concurrency conflict".into()),
            StoreError::InvalidKey(msg) => Self::BadRequest(format!("invalid key: {msg}")),
            StoreError::PayloadTooLarge(_) => Self::PayloadTooLarge {
                max_bytes: MAX_PAYLOAD_BYTES,
            },
            StoreError::InvalidLimit(n) => {
                Self::BadRequest(format!("invalid pagination limit {n}"))
            }
            StoreError::Backend(msg) => Self::Internal(format!("store backend error: {msg}")),
        }
    }
}

/// Validates key parity rules across both backends:
/// non-empty, <= 1500 UTF-8 bytes, no `/`, `.`, `..`, or `__.*__`.
pub fn validate_key(key: &str) -> Result<(), StoreError> {
    if key.is_empty() {
        return Err(StoreError::InvalidKey("key cannot be empty".into()));
    }
    if key.len() > MAX_KEY_BYTES {
        return Err(StoreError::InvalidKey(format!(
            "key length {} exceeds {} UTF-8 bytes",
            key.len(),
            MAX_KEY_BYTES
        )));
    }
    if key.contains('/') {
        return Err(StoreError::InvalidKey("key cannot contain '/'".into()));
    }
    if key == "." || key == ".." {
        return Err(StoreError::InvalidKey(format!(
            "key cannot be reserved path '{key}'"
        )));
    }
    if key.starts_with("__") && key.ends_with("__") {
        return Err(StoreError::InvalidKey(
            "key cannot match reserved pattern '__.*__'".into(),
        ));
    }
    Ok(())
}

pub fn encode_payload_json(payload: &Value) -> Result<String, StoreError> {
    let encoded = serde_json::to_string(payload)
        .map_err(|e| StoreError::Backend(format!("payload serialize failed: {e}")))?;
    if encoded.len() > MAX_PAYLOAD_BYTES {
        return Err(StoreError::PayloadTooLarge(encoded.len()));
    }
    Ok(encoded)
}

pub fn effective_expires_at(rec: &StoredRecord, ttl: Option<Duration>, now: u64) -> Option<u64> {
    ttl.map(|d| now.saturating_add(d.as_secs()))
        .or(rec.expires_at)
}

pub fn is_expired(expires_at: Option<u64>, now: u64) -> bool {
    expires_at.is_some_and(|ts| ts <= now)
}

/// Unified Store backend using Edition 2024 zero-cost enum dispatch.
#[derive(Clone)]
pub enum Store {
    #[cfg(feature = "store-firestore")]
    Firestore(firestore::FsStore),
    #[cfg(feature = "store-redb")]
    Redb(redb_store::RedbStore),
}

impl Store {
    pub async fn get(&self, ns: Namespace, key: &str) -> Result<Option<StoredRecord>, StoreError> {
        validate_key(key)?;
        let now = now_unix_secs();
        match self {
            #[cfg(feature = "store-firestore")]
            Self::Firestore(fs) => fs.get(ns, key, now).await,
            #[cfg(feature = "store-redb")]
            Self::Redb(db) => db.get(ns, key, now).await,
        }
    }

    pub async fn put(
        &self,
        ns: Namespace,
        key: &str,
        rec: StoredRecord,
        ttl: Option<Duration>,
    ) -> Result<Version, StoreError> {
        self.put_expecting(ns, key, Expect::Any, rec, ttl).await
    }

    pub async fn put_expecting(
        &self,
        ns: Namespace,
        key: &str,
        expect: Expect,
        rec: StoredRecord,
        ttl: Option<Duration>,
    ) -> Result<Version, StoreError> {
        validate_key(key)?;
        let payload_json = encode_payload_json(&rec.payload)?;
        let now = now_unix_secs();
        let expires_at = effective_expires_at(&rec, ttl, now);
        match self {
            #[cfg(feature = "store-firestore")]
            Self::Firestore(fs) => {
                fs.put_expecting(ns, key, expect, expires_at, payload_json)
                    .await
            }
            #[cfg(feature = "store-redb")]
            Self::Redb(db) => {
                db.put_expecting(ns, key, expect, expires_at, payload_json, now)
                    .await
            }
        }
    }

    pub async fn delete(&self, ns: Namespace, key: &str) -> Result<bool, StoreError> {
        validate_key(key)?;
        let now = now_unix_secs();
        match self {
            #[cfg(feature = "store-firestore")]
            Self::Firestore(fs) => fs.delete(ns, key).await,
            #[cfg(feature = "store-redb")]
            Self::Redb(db) => db.delete(ns, key, now).await,
        }
    }

    pub async fn take(
        &self,
        ns: Namespace,
        key: &str,
        expect: Expect,
    ) -> Result<Option<StoredRecord>, StoreError> {
        validate_key(key)?;
        let now = now_unix_secs();
        match self {
            #[cfg(feature = "store-firestore")]
            Self::Firestore(fs) => fs.take(ns, key, expect, now).await,
            #[cfg(feature = "store-redb")]
            Self::Redb(db) => db.take(ns, key, expect, now).await,
        }
    }

    pub async fn list(
        &self,
        ns: Namespace,
        after: Option<String>,
        limit: usize,
    ) -> Result<Page, StoreError> {
        if limit == 0 || limit > MAX_PAGE_LIMIT {
            return Err(StoreError::InvalidLimit(limit));
        }
        if let Some(ref cursor) = after {
            validate_key(cursor)?;
        }
        let now = now_unix_secs();
        match self {
            #[cfg(feature = "store-firestore")]
            Self::Firestore(fs) => fs.list(ns, after, limit, now).await,
            #[cfg(feature = "store-redb")]
            Self::Redb(db) => db.list(ns, after, limit, now).await,
        }
    }

    pub async fn sweep_expired(&self, ns: Namespace, now: u64) -> Result<usize, StoreError> {
        match self {
            #[cfg(feature = "store-firestore")]
            Self::Firestore(fs) => fs.sweep_expired(ns, now).await,
            #[cfg(feature = "store-redb")]
            Self::Redb(db) => db.sweep_expired(ns, now).await,
        }
    }
}
