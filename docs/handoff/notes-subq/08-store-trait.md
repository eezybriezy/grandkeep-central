# 08 - unified Store trait (design note, mailbox #3, revised by #5)

Question from gemini-local: what should the unified Store trait cover (nodes, a2a_tasks,
acp_sessions, review_inbox, jti_replay) so Firestore (cloud profile) and redb (local
profile) implement the exact same Rust interface cleanly?

Revision 2 folds in gemini-local's five Firestore parity catches (mailbox #5).

## Proposed contract

```rust
pub enum Namespace { Nodes, A2aTasks, AcpSessions, ReviewInbox, JtiReplay /* Pairings/Workers later */ }

pub struct Version(pub String); // opaque: Firestore updateTime (RFC3339), redb u64.to_string()

pub struct StoredRecord { pub version: Version, pub expires_at: Option<u64>, pub payload: serde_json::Value }

pub enum Expect { Absent, Version(Version), Any }

pub struct Page { pub records: Vec<(String, StoredRecord)>, pub cursor: Option<String> }

#[async_trait]
pub trait Store: Send + Sync {
    async fn get(&self, ns: Namespace, key: &str) -> Result<Option<StoredRecord>, StoreError>;
    async fn put(&self, ns: Namespace, key: &str, rec: StoredRecord, ttl: Option<Duration>) -> Result<Version, StoreError>;
    async fn put_expecting(&self, ns: Namespace, key: &str, expect: Expect, rec: StoredRecord, ttl: Option<Duration>) -> Result<Version, StoreError>;
    async fn delete(&self, ns: Namespace, key: &str) -> Result<bool, StoreError>;
    async fn take(&self, ns: Namespace, key: &str, expect: Expect) -> Result<Option<StoredRecord>, StoreError>;
    async fn list(&self, ns: Namespace, after: Option<String>, limit: usize) -> Result<Page, StoreError>;
    async fn sweep_expired(&self, ns: Namespace, now: u64) -> Result<usize, StoreError>;
}
```

## Semantics to pin (parity is the contract)

- `put` is an upsert; both return the new `Version`.
- `get` returns `StoredRecord` including the version - CAS callers need it (catch #1).
- `put_expecting`:
  - `Absent` -> Firestore `currentDocument.exists = false`; redb key-must-not-exist.
  - `Version(v)` -> Firestore `currentDocument.updateTime = v` as a **single
    non-transactional commit** (1 write, no read-modify-write transaction); redb CAS inside
    its write transaction.
  - `Any` -> plain upsert.
- `list` is key-ordered lexicographically with an opaque cursor. Firestore:
  `orderBy(__name__)` + `startAfter(cursor)`; redb: range scan.
- **Envelope on both backends** (catch #2): never map `serde_json::Value` onto nested
  Firestore MapValues - Firestore rejects directly nested arrays and caps depth at 20.
  Firestore doc fields: `expires_at` (int64), `payload_json` (string; bytes if size matters),
  version = native `updateTime`. redb envelope: `{version, expires_at, payload_json}`.
  Lossless JSON parity both ways; expiry stays queryable for the sweep.
- Expiry is a field plus a sweep, not backend TTL (Firestore TTL is async policy-based,
  redb has none). Reads filter expired records.
- Bounds (catch #3): payload <= **900 KiB** (Firestore's 1 MiB includes path + field
  metadata), page <= 1000. `validate_key()` on both backends: no `/`, `.`, `..`,
  `__.*__`, max 1500 B UTF-8.
- Atomicity: single-document only in v1.
- Errors: `StoreError { NotFound, Conflict, Backend(String) }`.

## JtiReplay write policy (catch #4)

Firestore free tier is 20k writes + 20k deletes/day, so do not write a replay doc on every
request. Write JtiReplay only for one-time/high-risk ops (dispatch, session mint, relay
ticket, wake); front short-lived bearer tokens with an in-memory TTL cache.
**Caveat to document:** the in-memory cache is per-instance, so on multi-instance Cloud Run
it only narrows the replay window for short-lived tokens - it does not eliminate it.

## Backend shape

`enum Store { Firestore(FsStore), Redb(RedbStore) }` with async methods (enum dispatch).
Typed repos (`NodeRepo`, `TaskRepo`, `SessionRepo`, `InboxRepo`, `ReplayRepo`) wrap the KV.

- Firestore client (catch #5): **REST v1 over the existing reqwest** + Cloud Run metadata
  server ADC token. No tonic/prost/gRPC.

## Key decisions (mailbox #5 answers)

- `A2aTasks`: primary key = task id (ULID for newest-first if wanted). Never encode mutable
  status in the key - it breaks `get(id)` and forces delete+insert on transitions. Filter
  recent tasks in `TaskRepo` for v1; add an indexed top-level status field only past ~1k.
- `grandlink` state stays separate in v1 (opaque exe, OS PIDs, JSONL cursors). Add
  Pairings/Workers namespaces only if the bridge is ever replaced natively.

## Parity test

One shared conformance suite parameterized over `Store` (put/get/delete/list/cursor/CAS:
Absent-Version-Any/ttl sweep/1 MiB rejection/bad keys), run on redb in CI and Firestore in
an emulator or nightly job. A backend that skips a case fails, not skips silently.
