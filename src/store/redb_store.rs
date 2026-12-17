use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::store::{Expect, Namespace, Page, StoreError, StoredRecord, Version, is_expired};

const META_SEQ_TABLE: TableDefinition<&str, u64> = TableDefinition::new("__meta_seq");
const SEQ_KEY: &str = "version_seq";

#[derive(Debug, Serialize, Deserialize)]
struct RedbEnvelope {
    version: u64,
    expires_at: Option<u64>,
    payload_json: String,
}

fn table_def(ns: Namespace) -> TableDefinition<'static, &'static str, &'static str> {
    TableDefinition::new(ns.collection_name())
}

#[derive(Clone)]
pub struct RedbStore {
    db: Arc<Database>,
}

impl RedbStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| StoreError::Backend(format!("create_dir_all failed: {e}")))?;
        }
        let db = Database::create(path)
            .map_err(|e| StoreError::Backend(format!("redb open failed: {e}")))?;

        // Initialize all tables upfront so read transactions never fail with TableDoesNotExist.
        let write_txn = db
            .begin_write()
            .map_err(|e| StoreError::Backend(format!("redb init txn failed: {e}")))?;
        {
            let _ = write_txn
                .open_table(META_SEQ_TABLE)
                .map_err(|e| StoreError::Backend(format!("open meta table failed: {e}")))?;
            for ns in Namespace::ALL {
                let _ = write_txn
                    .open_table(table_def(ns))
                    .map_err(|e| StoreError::Backend(format!("open table failed: {e}")))?;
            }
        }
        write_txn
            .commit()
            .map_err(|e| StoreError::Backend(format!("redb init commit failed: {e}")))?;

        Ok(Self { db: Arc::new(db) })
    }

    pub async fn get(
        &self,
        ns: Namespace,
        key: &str,
        now: u64,
    ) -> Result<Option<StoredRecord>, StoreError> {
        let db = self.db.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || {
            let read_txn = db
                .begin_read()
                .map_err(|e| StoreError::Backend(format!("begin_read: {e}")))?;
            let table = read_txn
                .open_table(table_def(ns))
                .map_err(|e| StoreError::Backend(format!("open_table: {e}")))?;
            let Some(guard) = table
                .get(key.as_str())
                .map_err(|e| StoreError::Backend(format!("table.get: {e}")))?
            else {
                return Ok(None);
            };
            let env: RedbEnvelope = serde_json::from_str(guard.value())
                .map_err(|e| StoreError::Backend(format!("decode envelope: {e}")))?;
            if is_expired(env.expires_at, now) {
                return Ok(None);
            }
            let payload: Value = serde_json::from_str(&env.payload_json)
                .map_err(|e| StoreError::Backend(format!("decode payload: {e}")))?;
            Ok(Some(StoredRecord {
                version: Version(env.version.to_string()),
                expires_at: env.expires_at,
                payload,
            }))
        })
        .await
        .map_err(|e| StoreError::Backend(format!("blocking join failed: {e}")))?
    }

    pub async fn put_expecting(
        &self,
        ns: Namespace,
        key: &str,
        expect: Expect,
        expires_at: Option<u64>,
        payload_json: String,
        now: u64,
    ) -> Result<Version, StoreError> {
        let db = self.db.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || {
            let write_txn = db
                .begin_write()
                .map_err(|e| StoreError::Backend(format!("begin_write: {e}")))?;

            let next_ver = {
                let mut seq_table = write_txn
                    .open_table(META_SEQ_TABLE)
                    .map_err(|e| StoreError::Backend(format!("open meta: {e}")))?;
                let cur = seq_table
                    .get(SEQ_KEY)
                    .map_err(|e| StoreError::Backend(format!("read seq: {e}")))?
                    .map(|g| g.value())
                    .unwrap_or(0);
                let next = cur.saturating_add(1);
                seq_table
                    .insert(SEQ_KEY, next)
                    .map_err(|e| StoreError::Backend(format!("write seq: {e}")))?;
                next
            };

            {
                let mut table = write_txn
                    .open_table(table_def(ns))
                    .map_err(|e| StoreError::Backend(format!("open_table: {e}")))?;

                let existing: Option<RedbEnvelope> = match table
                    .get(key.as_str())
                    .map_err(|e| StoreError::Backend(format!("table.get: {e}")))?
                {
                    Some(g) => {
                        let env: RedbEnvelope = serde_json::from_str(g.value())
                            .map_err(|e| StoreError::Backend(format!("decode env: {e}")))?;
                        if is_expired(env.expires_at, now) {
                            None
                        } else {
                            Some(env)
                        }
                    }
                    None => None,
                };

                match &expect {
                    Expect::Absent => {
                        if existing.is_some() {
                            return Err(StoreError::Conflict);
                        }
                    }
                    Expect::Version(expected) => {
                        let Some(cur) = existing else {
                            return Err(StoreError::Conflict);
                        };
                        if cur.version.to_string() != expected.0 {
                            return Err(StoreError::Conflict);
                        }
                    }
                    Expect::Any => {}
                }

                let env = RedbEnvelope {
                    version: next_ver,
                    expires_at,
                    payload_json,
                };
                let serialized = serde_json::to_string(&env)
                    .map_err(|e| StoreError::Backend(format!("encode env: {e}")))?;
                table
                    .insert(key.as_str(), serialized.as_str())
                    .map_err(|e| StoreError::Backend(format!("table.insert: {e}")))?;
            }

            write_txn
                .commit()
                .map_err(|e| StoreError::Backend(format!("commit: {e}")))?;
            Ok(Version(next_ver.to_string()))
        })
        .await
        .map_err(|e| StoreError::Backend(format!("blocking join failed: {e}")))?
    }

    pub async fn delete(&self, ns: Namespace, key: &str, now: u64) -> Result<bool, StoreError> {
        let db = self.db.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || {
            let write_txn = db
                .begin_write()
                .map_err(|e| StoreError::Backend(format!("begin_write: {e}")))?;
            let existed = {
                let mut table = write_txn
                    .open_table(table_def(ns))
                    .map_err(|e| StoreError::Backend(format!("open_table: {e}")))?;
                if let Some(guard) = table
                    .remove(key.as_str())
                    .map_err(|e| StoreError::Backend(format!("table.remove: {e}")))?
                {
                    let env: RedbEnvelope = serde_json::from_str(guard.value())
                        .map_err(|e| StoreError::Backend(format!("decode env: {e}")))?;
                    !is_expired(env.expires_at, now)
                } else {
                    false
                }
            };
            write_txn
                .commit()
                .map_err(|e| StoreError::Backend(format!("commit: {e}")))?;
            Ok(existed)
        })
        .await
        .map_err(|e| StoreError::Backend(format!("blocking join failed: {e}")))?
    }

    pub async fn take(
        &self,
        ns: Namespace,
        key: &str,
        expect: Expect,
        now: u64,
    ) -> Result<Option<StoredRecord>, StoreError> {
        let db = self.db.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || {
            let write_txn = db
                .begin_write()
                .map_err(|e| StoreError::Backend(format!("begin_write: {e}")))?;
            let (result, expired_conflict) = {
                let mut table = write_txn
                    .open_table(table_def(ns))
                    .map_err(|e| StoreError::Backend(format!("open_table: {e}")))?;
                let existing = match table
                    .get(key.as_str())
                    .map_err(|e| StoreError::Backend(format!("table.get: {e}")))?
                {
                    Some(g) => Some(
                        serde_json::from_str::<RedbEnvelope>(g.value())
                            .map_err(|e| StoreError::Backend(format!("decode env: {e}")))?,
                    ),
                    None => None,
                };

                match existing {
                    None => (None, false),
                    Some(env) if is_expired(env.expires_at, now) => {
                        let _ = table
                            .remove(key.as_str())
                            .map_err(|e| StoreError::Backend(format!("remove expired: {e}")))?;
                        (None, matches!(expect, Expect::Version(_)))
                    }
                    Some(env) => {
                        if let Expect::Version(ref expected) = expect
                            && env.version.to_string() != expected.0
                        {
                            return Err(StoreError::Conflict);
                        }
                        let _ = table
                            .remove(key.as_str())
                            .map_err(|e| StoreError::Backend(format!("table.remove: {e}")))?;
                        let payload: Value = serde_json::from_str(&env.payload_json)
                            .map_err(|e| StoreError::Backend(format!("decode payload: {e}")))?;
                        (
                            Some(StoredRecord {
                                version: Version(env.version.to_string()),
                                expires_at: env.expires_at,
                                payload,
                            }),
                            false,
                        )
                    }
                }
            };
            write_txn
                .commit()
                .map_err(|e| StoreError::Backend(format!("commit: {e}")))?;
            if expired_conflict {
                return Err(StoreError::Conflict);
            }
            Ok(result)
        })
        .await
        .map_err(|e| StoreError::Backend(format!("blocking join failed: {e}")))?
    }

    pub async fn list(
        &self,
        ns: Namespace,
        after: Option<String>,
        limit: usize,
        now: u64,
    ) -> Result<Page, StoreError> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let read_txn = db
                .begin_read()
                .map_err(|e| StoreError::Backend(format!("begin_read: {e}")))?;
            let table = read_txn
                .open_table(table_def(ns))
                .map_err(|e| StoreError::Backend(format!("open_table: {e}")))?;

            let iter = match after.as_deref() {
                Some(cursor) => table.range((Bound::Excluded(cursor), Bound::Unbounded)),
                None => table.range(..),
            }
            .map_err(|e| StoreError::Backend(format!("table.range: {e}")))?;

            let mut records = Vec::with_capacity(limit);
            let mut has_more = false;
            for item in iter {
                let (k_guard, v_guard) =
                    item.map_err(|e| StoreError::Backend(format!("range item: {e}")))?;
                let env: RedbEnvelope = serde_json::from_str(v_guard.value())
                    .map_err(|e| StoreError::Backend(format!("decode env: {e}")))?;
                if is_expired(env.expires_at, now) {
                    continue;
                }
                if records.len() == limit {
                    has_more = true;
                    break;
                }
                let payload: Value = serde_json::from_str(&env.payload_json)
                    .map_err(|e| StoreError::Backend(format!("decode payload: {e}")))?;
                records.push((
                    k_guard.value().to_string(),
                    StoredRecord {
                        version: Version(env.version.to_string()),
                        expires_at: env.expires_at,
                        payload,
                    },
                ));
            }
            let cursor = if has_more {
                records.last().map(|(k, _)| k.clone())
            } else {
                None
            };
            Ok(Page { records, cursor })
        })
        .await
        .map_err(|e| StoreError::Backend(format!("blocking join failed: {e}")))?
    }

    pub async fn sweep_expired(&self, ns: Namespace, now: u64) -> Result<usize, StoreError> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let write_txn = db
                .begin_write()
                .map_err(|e| StoreError::Backend(format!("begin_write: {e}")))?;
            let expired_keys = {
                let table = write_txn
                    .open_table(table_def(ns))
                    .map_err(|e| StoreError::Backend(format!("open_table: {e}")))?;
                let mut keys = Vec::new();
                for item in table
                    .range(..)
                    .map_err(|e| StoreError::Backend(format!("table.range: {e}")))?
                {
                    let (k_guard, v_guard) =
                        item.map_err(|e| StoreError::Backend(format!("range item: {e}")))?;
                    let env: RedbEnvelope = serde_json::from_str(v_guard.value())
                        .map_err(|e| StoreError::Backend(format!("decode env: {e}")))?;
                    if is_expired(env.expires_at, now) {
                        keys.push(k_guard.value().to_string());
                    }
                }
                keys
            };
            let removed = expired_keys.len();
            if removed > 0 {
                let mut table = write_txn
                    .open_table(table_def(ns))
                    .map_err(|e| StoreError::Backend(format!("open_table: {e}")))?;
                for key in expired_keys {
                    let _ = table
                        .remove(key.as_str())
                        .map_err(|e| StoreError::Backend(format!("remove expired: {e}")))?;
                }
            }
            write_txn
                .commit()
                .map_err(|e| StoreError::Backend(format!("commit: {e}")))?;
            Ok(removed)
        })
        .await
        .map_err(|e| StoreError::Backend(format!("blocking join failed: {e}")))?
    }
}
