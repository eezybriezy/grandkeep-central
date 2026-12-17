# Slice 1 (Layer 7) — Unified `Store` Enum & Typed Repositories

**Architectural Layer:** Layer 7 — State, Persistence & Storage (`08-store-trait.md`, `05-messaging-pubsub-storage.md`, `07-joint-blueprint.md §3`)  
**Depends On:** Slice 0 (`config`, `secret`, `error`)  
**Unlocks:** Slice 2 (`JtiReplay` tickets/webhooks), Slice 4 (`Nodes`), Slice 5 (`A2aTasks`, `Sessions`, `ReviewInbox`)

---

## 1. Planned Modules & Cargo Features
- `src/store/mod.rs` — `Namespace`, `Version`, `StoredRecord`, `Expect`, `Page`, `StoreError`, `validate_key`, envelope codec, `enum Store`.
- `src/store/redb_store.rs` — `RedbStore` (`#[cfg(feature = "store-redb")]`).
- `src/store/firestore.rs` — `FsStore` (`#[cfg(feature = "store-firestore")]`), pure REST v1 over `reqwest` + `AdcTokenProvider` (zero `tonic`/`prost`).
- `src/store/repos.rs` — `NodeRepo`, `TaskRepo`, `SessionRepo`, `InboxRepo`, `ReplayRepo`.

---

## 2. Capabilities Provided
1. **100% Backend Parity:** Identical CAS, atomic `take`, ordered cursor pagination, key validation, and 900 KiB payload guards across local `redb` (`<data_dir>/state.redb`) and Cloud Run `Firestore (default)` (`us-central1`, `FREE_TIER: True`).
2. **Firestore Depth/Array Safety:** Flat envelope `{ expires_at, payload_json }` prevents Firestore rejections on nested arrays and depth-20 JSON payloads while keeping `expires_at` indexed for sweeps.
3. **Single-Winner Multi-Instance `take`:** `Store::take` guarantees atomic single-use WS ticket redemption across concurrent Cloud Run instances.
4. **Free-Tier Budget Discipline:** Typed `ReplayRepo` patterns keep `JtiReplay` writes scoped to mutating/high-risk ops, protecting the 20k writes + 20k deletes/day Always Free limit.

---

## 3. Exact Types, Contracts & Functions

### `src/store/mod.rs`
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Namespace {
    Nodes,       // collection/table: "nodes"
    A2aTasks,    // collection/table: "a2a_tasks"
    Sessions,    // collection/table: "sessions" (keys prefixed "acp:<id>" or "mcp:<id>")
    ReviewInbox, // collection/table: "review_inbox"
    JtiReplay,   // collection/table: "jti_replay" (keys prefixed "ticket:<sha256>", "jti:<id>", "gh:<delivery>")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version(pub String); // Firestore: updateTime RFC3339; redb: monotonic u64.to_string()

#[derive(Debug, Clone, PartialEq)]
pub struct StoredRecord {
    pub version: Version,
    pub expires_at: Option<u64>, // UNIX epoch seconds
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expect {
    Absent,
    Version(Version),
    Any,
}

#[derive(Debug, Clone)]
pub struct Page {
    pub records: Vec<(String, StoredRecord)>,
    pub cursor: Option<String>,
}
```
- **Parity Validation (`validate_key` & Envelope Codec):**
  - `validate_key(key: &str) -> Result<(), StoreError>`:
    - Reject empty keys or `key.len() > 1500` UTF-8 bytes (`StoreError::InvalidKey`).
    - Reject `'/'`, `"."`, `".."`, and keys matching `__.*__` (`starts_with("__") && ends_with("__")`).
  - `encode_envelope(payload: &serde_json::Value, expires_at: Option<u64>) -> Result<EncodedEnvelope, StoreError>`:
    - Serializes `payload` to compact JSON string `payload_json`.
    - Enforces **`payload_json.len() <= 900 * 1024` (900 KiB)** (`StoreError::PayloadTooLarge`) to leave Firestore document/path metadata headroom below 1 MiB.
- **`enum Store` (Edition 2024 enum dispatch):**
  - `get(&self, ns: Namespace, key: &str) -> Result<Option<StoredRecord>, StoreError>` (returns `None` if `expires_at <= now()`).
  - `put(&self, ns: Namespace, key: &str, rec: StoredRecord, ttl: Option<Duration>) -> Result<Version, StoreError>` (upsert).
  - `put_expecting(&self, ns: Namespace, key: &str, expect: Expect, rec: StoredRecord, ttl: Option<Duration>) -> Result<Version, StoreError>`.
  - `delete(&self, ns: Namespace, key: &str) -> Result<bool, StoreError>`.
  - **`take(&self, ns: Namespace, key: &str, expect: Expect) -> Result<Option<StoredRecord>, StoreError>`** (atomic get + delete; expired items return `None` while deleting stale entry).
  - `list(&self, ns: Namespace, after: Option<String>, limit: usize) -> Result<Page, StoreError>` (`limit` clamped/validated `<= 1000`, lexicographic key order, excludes expired records).
  - `sweep_expired(&self, ns: Namespace, now: u64) -> Result<usize, StoreError>`.

### `src/store/redb_store.rs`
- Uses `redb::Database::create(&data_dir.join("state.redb"))` with one `TableDefinition<&str, &str>` per `Namespace` + `"__meta_seq"` table for monotonic `u64` versions.
- Runs blocking `redb` transaction work via `tokio::task::spawn_blocking`.
- Serializes `{ version: u64, expires_at: Option<u64>, payload_json: String }` per key.
- `put_expecting`:
  - `Absent` -> fails with `StoreError::Conflict` if key exists (unless existing entry is already expired—treat expired entry as absent).
  - `Version(v)` -> verifies current stored version `== v` inside the write transaction, else `StoreError::Conflict`.
- `take`: reads and removes key inside one ACID write transaction; returns `Ok(None)` if absent or expired, `Err(StoreError::Conflict)` if `Expect::Version` mismatches.

### `src/store/firestore.rs`
- Base URL: `https://firestore.googleapis.com/v1/projects/{project}/databases/(default)/documents`.
- Document name helper: percent-encodes `key` (`percent_encoding::NON_ALPHANUMERIC`) so arbitrary valid keys map safely into REST paths.
- Document fields (flat parity):
  - `expires_at`: `{ "integerValue": "<i64>" }` (or `nullValue` when `None`).
  - `payload_json`: `{ "stringValue": "<compact JSON>" }`.
  - `Version`: mapped directly from Firestore's native top-level `updateTime` string.
- `put_expecting`:
  - Uses `POST :commit` with a single `writes` item (1 RPC, no `beginTransaction`):
    - `Absent` -> `currentDocument: { exists: false }` (`409` / `ALREADY_EXISTS` -> `StoreError::Conflict`).
    - `Version(v)` -> `currentDocument: { updateTime: v }` (`400`/`409`/`FAILED_PRECONDITION`/`NOT_FOUND` -> `StoreError::Conflict`).
    - `Any` -> omits `currentDocument`.
  - Reads `writeResults[0].updateTime` from the `:commit` response as the returned `Version`.
- `take(ns, key, expect)`:
  - Calls `GET` to retrieve `{ version, expires_at, payload }` (returns `Ok(None)` on `404` or expired).
  - Checks `expect` against retrieved record (`Expect::Version(v)` mismatch -> `Err(StoreError::Conflict)`).
  - Issues 1-RPC `:commit` `{ delete: doc_path, currentDocument: { updateTime: fetched.version.0 } }`.
  - If `:commit` fails with `FAILED_PRECONDITION` / `NOT_FOUND` (another Cloud Run instance took it concurrently), returns `Ok(None)` for `Expect::Any`/`Expect::Absent` or `Err(StoreError::Conflict)` for `Expect::Version`.
- `list`: `POST :runQuery` with `from: [{ collectionId }]`, `orderBy: [{ field: { fieldPath: "__name__" }, direction: "ASCENDING" }]`, `startAt` cursor (`before: false`), `limit`.
- `sweep_expired(ns, now)`: `:runQuery` where `expires_at <= now` (`limit: 500`), followed by batched `:commit` deletes (keeps write/delete counts bounded).

### `src/store/repos.rs`
- `NodeRepo(Arc<Store>)`: `upsert_node`, `get_node`, `list_nodes`, `delete_node`.
- `TaskRepo(Arc<Store>)`: primary key = `task_id` (UUIDv7 for newest-first or caller-supplied ULID/ID; **never encode mutable status in the key**). Supports `create_idempotent(task_id, task)` via `Expect::Absent` and CAS transitions via `Expect::Version`.
- `SessionRepo(Arc<Store>)`: ACP keys `acp:{id}` (enforces 12-turn rolling history cap on append), MCP keys `mcp:{id}`.
- `InboxRepo(Arc<Store>)`: stores pending/resolved review & `input-required` gate entries (`review:<id>`).
- `ReplayRepo(Arc<Store>)`:
  - `insert_ticket_hash(sha256_hex, meta, ttl_30s)` (`Expect::Absent` on `ticket:<sha256>`).
  - `take_ticket_hash(sha256_hex)` (`Store::take` on `ticket:<sha256>`).
  - `record_jti(jti, ttl)` (`Expect::Absent` on `jti:<id>` for mutating/high-risk ops).
  - `claim_github_delivery(delivery_id, ttl_24h)` / `mark_github_delivery(delivery_id, status)`.

---

## 4. Actionable Coding Tasks (In Order)
1. Implement `src/store/mod.rs` with traits/enum dispatch, `validate_key`, envelope serializer, and `900 KiB` bound checks.
2. Implement `src/store/redb_store.rs` with ACID write-txn CAS, `take`, lexicographic `list`, and `sweep_expired`.
3. Implement `src/store/firestore.rs` over `reqwest` + `AdcTokenProvider` (`GET`, `:commit` CAS, `take` precondition delete, `:runQuery` list & sweep, percent-encoded keys).
4. Implement `src/store/repos.rs` (`NodeRepo`, `TaskRepo`, `SessionRepo`, `InboxRepo`, `ReplayRepo`).
5. Create `tests/store_conformance.rs` parameterized over `Store` (running `RedbStore` always in CI, plus `FsStore` whenever `GRAND_TEST_FIRESTORE=1` or Firestore emulator URL is set—failing loudly, never silently skipping a case).

---

## 5. Verification Gate (`tests/store_conformance.rs`)
Every test runs identically against `RedbStore` and `FsStore`:
1. `put` + `get` round-trip preserves nested arrays, depth > 20 JSON, and returns valid `Version`.
2. `put_expecting(Expect::Absent)` succeeds once, second call returns `StoreError::Conflict`.
3. `put_expecting(Expect::Version(v))` succeeds with fresh `v`, fails with `Conflict` on stale `v`.
4. Concurrent `take` race (10 parallel tokio tasks on the same key) yields **1 `Some` and 9 `None`**.
5. Lexicographic `list` with `after` cursor paginates cleanly with no duplicates/skips and enforces `limit <= 1000`.
6. Expired record is hidden on `get`/`list` and purged by `sweep_expired`.
7. Keys exceeding 1500B or containing `/`, `.`, `..`, `__foo__` fail with `InvalidKey`; payload > `900 KiB` fails with `PayloadTooLarge`.
