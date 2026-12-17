# Slice 2 (Layer 2) — Identity, Auth & Secret Plane (`vault-oauth` Hardened)

**Architectural Layer:** Layer 2 — Identity, Auth & Secret Plane (`09-auth-matrix.md`, `04-security-secrets-iam.md`, `07-joint-blueprint.md §4`)  
**Depends On:** Slice 0 (`SecretBundle`, `RouterError`), Slice 1 (`ReplayRepo` / `Store::take`)  
**Unlocks:** Slice 3 (`Edge` router composition), Slice 5 (`v1`, `a2a`, `mcp`, `acp`, `webhooks`, `inbox`), Slice 6 (`/ws/worker`, `/transfer/*`)

---

## 1. Planned Modules
- `src/auth/mod.rs` — `AuthService`, router wiring (`/auth/token`, `/auth/ws-ticket`), route extractors.
- `src/auth/keyring.rs` — `Keyring` parsing `SIGNING_KEYS="v2:<secret>,v1:<prev>"`, primary mint `kid`, multi-key HMAC verify.
- `src/auth/tokens.rs` — `Audience`, `Scope`, `Claims`, `mint_token()`, `verify_token()`, bounded per-instance `jti` read cache.
- `src/auth/tickets.rs` — 30s single-use CSPRNG WS ticket minting, SHA-256 hashing, atomic `Store::take` redemption, `Origin` CSWSH policy.
- `src/auth/github.rs` — raw-body `X-Hub-Signature-256` HMAC verification + `gh:<delivery>` state machine (`processing | done | failed`, 24h TTL).
- `src/auth/middleware.rs` — `RequireVaultAuth`, `V1Auth` (rate-limited static fallback behind `strict_v1_auth`), `BootstrapAuth`.

---

## 2. Capabilities Provided
1. **Zero Unauthenticated Operational Surfaces:** Closes all legacy unauthenticated seams (`SREVAR`, `/ws/acp`, `/a2a`).
2. **Zero-Downtime Key Rotation:** Mandatory `kid` in `Claims` + keyring verification + `±60s` clock skew let Secret Manager rotations happen without dropping live workers.
3. **Multi-Instance Safe WS Upgrades:** `Sec-WebSocket-Protocol` single-use ticket (`ticket:<sha256>`) avoids URL token leaks and works across Cloud Run instances via `Store::take`.
4. **Retry-Safe GitHub Webhooks:** Verifies raw bytes with `swarm-webhook-hmac` and differentiates failed retries from `done` replays.

---

## 3. Exact Types, Contracts & Functions

### `src/auth/keyring.rs` & `src/auth/tokens.rs`
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Audience {
    V1,
    A2a,
    Mcp,
    Acp,
    Worker,
    Dispatch,
    Nodes,
    Inbox,
    Servant,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Claims {
    pub kid: String,          // MANDATORY (T3)
    pub sub: String,
    pub aud: Audience,
    pub scopes: Vec<String>,  // e.g. "llm:invoke", "nodes:register", "exec:session", "transfer:write"
    pub iat: u64,
    pub nbf: u64,
    pub exp: u64,             // HARD CAP: exp - iat <= 900 (15 minutes)
    pub jti: String,          // random UUIDv4
    pub session_id: Option<String>,
    pub node_id: Option<String>,
}
```
- **Signing & Verification:**
  - Wire format: `base64url(claims_json) + "." + base64url(HMAC_SHA256(key_for_kid, payload))`.
  - Verification uses `hmac::Hmac::<sha2::Sha256>::verify_slice` (constant-time) against the `kid` present in the keyring.
  - Enforces: `kid` present & known, `exp >= iat && exp - iat <= 900`, `now <= exp + 60`, `now + 60 >= nbf`, `now + 60 >= iat`, exact `aud` match, and required `scope` present.
- **Replay Defense Policy (Firestore Free-Tier Safe):**
  - **Mutating / High-Risk Operations** (`/dispatch`, `/auth/ws-ticket`, `/nodes/register`, `/nodes/{id}` delete, `/transfer/*`, `swarm-wake` triggers, `/api/inbox/{id}/resolve`): call `ReplayRepo::record_jti(jti, remaining_ttl + 60s)` via `Expect::Absent` (`Conflict` -> `401 Unauthorized: replayed jti`).
  - **High-QPS Read Routes** (`/v1/*`, `/nodes` GET, `tasks/get`): check & insert into a bounded in-memory TTL `DashMap` (`max_entries` + expiry sweep) to stay well within Firestore's 20k writes/day cap (explicitly documented per `08-store-trait.md`: per-instance cache narrows the replay window on multi-instance Cloud Run).

### `POST /auth/token`
- Accepts either:
  1. `Authorization: Bearer <swarm-srevar-token>` verified via `subtle::ConstantTimeEq`, **or**
  2. Cloud Run IAM OIDC identity token header (`X-Serverless-Authorization` / GCP IAM validation when enabled on `cloud` profile).
- Request JSON: `{ sub, aud, scopes, ttl_secs, session_id?, node_id? }` (clamped/validated `ttl_secs <= 900`).
- Supports minting machine servant tokens (`aud: Servant`, `scopes: ["exec:session"]`) and node registration tokens (`aud: Nodes`, `scopes: ["nodes:register"]`) so `swarm-srevar-token` / `SERVANT_ADMIN_TOKEN` never leaves the mint route.

### `src/auth/tickets.rs` (`POST /auth/ws-ticket` & `redeem_ws_ticket`)
- **`POST /auth/ws-ticket`:** Requires valid `vault-oauth` token with `aud = Acp` or `aud = Worker` (and appropriate scope). Mints a 32-byte CSPRNG ticket (`rand`), stores `ticket:<sha256_hex>` in `ReplayRepo` with `ttl = 30s` and `Expect::Absent`, and returns `{ ticket, expires_in: 30 }`.
- **Transport in WS Upgrade:** Clients pass the ticket via `Sec-WebSocket-Protocol: grandkeep.ticket.<ticket>` (or `Authorization: Bearer` for non-browser `tungstenite` workers; query string `?token=` is rejected to avoid URL log leaks).
- **`redeem_ws_ticket(headers, expected_aud, is_browser_path)`:**
  1. Extracts ticket, hashes with SHA-256, calls `ReplayRepo::take_ticket_hash(&sha256)` (`Store::take`). Missing/expired -> `401`.
  2. Verifies stored ticket `aud == expected_aud`.
  3. **`Origin` Policy (CSWSH defense):**
     - If `Origin` header is present: reject with `403 Forbidden` unless it matches `settings.allowed_ws_origins`.
     - If `Origin` header is absent: **reject** on browser-only paths if `require_browser_origin = true`, **allow** when absent on `/ws/worker` or configured native client paths (Rust `tokio-tungstenite` sends no `Origin` header).

### `src/auth/middleware.rs` (`/v1/*` Static Fallback)
- **`V1Auth`:**
  - First checks `vault-oauth` (`aud: V1`, `scope: "llm:invoke"`).
  - If `settings.strict_v1_auth == false` and static `swarm-v1-gateway-key` is configured: checks `Authorization: Bearer <key>` via constant-time `subtle::ConstantTimeEq` behind a per-IP/key token-bucket rate limiter (`governor`/atomic bucket).
  - When `strict_v1_auth == true`, static key is rejected (`401`).

### `src/auth/github.rs` (`POST /api/webhooks/github`)
- Reads raw request body bytes (prior to JSON parsing, capped at `2 MiB`).
- Computes HMAC-SHA256 over raw bytes using `swarm-webhook-hmac`, validates `X-Hub-Signature-256: sha256=<hex>` in constant time (`Mac::verify_slice`).
- Reads `X-GitHub-Delivery` UUID (`400` if missing):
  - Checks `ReplayRepo` key `gh:<delivery>` (24h TTL):
    - Absent -> `put_expecting(Expect::Absent, { status: "processing" })` -> proceed.
    - Existing `status == "done"` -> return `200 OK { "status": "duplicate_ignored" }` (drop replay without re-running review).
    - Existing `status == "processing"` or `"failed"` -> allow retry (`Expect::Version` CAS transition to `"processing"`).
  - Updates state to `"done"` or `"failed"` upon handler completion.

---

## 4. Actionable Coding Tasks (In Order)
1. Implement `src/auth/keyring.rs` (parse `SIGNING_KEYS`, constant-time sign/verify).
2. Implement `src/auth/tokens.rs` (`Audience`, `Claims`, strict `<=15m` TTL + `±60s` skew, `jti` TTL cache + `ReplayRepo` hook).
3. Implement `src/auth/tickets.rs` (`/auth/ws-ticket`, `Sec-WebSocket-Protocol` parser, atomic `Store::take`, `Origin` allowlist).
4. Implement `src/auth/github.rs` (raw-body `X-Hub-Signature-256` verifier + `gh:<delivery>` state machine).
5. Implement `src/auth/middleware.rs` (`POST /auth/token`, Axum `FromRequestParts` extractors per route audience/scope, `V1Auth` with rate-limited static fallback).
6. Build `tests/auth_matrix.rs` covering every Auth Matrix row against `RedbStore` (and `FsStore` when enabled).

---

## 5. Verification Gate (`tests/auth_matrix.rs`)
For every protected surface (`/v1/*`, `/auth/token`, `/auth/ws-ticket`, `/ws/acp`, `/ws/worker`, `/mcp`, `/a2a`, `/dispatch`, `/nodes/*`, `/api/inbox*`, `/transfer/*`, `/api/webhooks/github`):
1. Test all 6 token states: **valid**, **expired (> +60s)**, **wrong `aud`**, **wrong `scope`**, **replayed `jti`**, and **absent auth** (plus missing `kid` and `exp - iat > 900s`).
2. Test `SIGNING_KEYS` rotation (`v2` mints, `v1` tokens still verify during overlap; removed `v0` fails).
3. Test WS ticket single-use under concurrent upgrade race: first succeeds, second returns `401`; mismatched `Origin` returns `403`; absent `Origin` succeeds for native `tungstenite` worker path.
4. Test GitHub webhook: invalid HMAC rejected (`401`); `done` delivery replay dropped cleanly; `failed` delivery redelivery accepted.
5. Test `/v1/*` static key allowed when `strict_v1_auth = false`, rate-limited on burst, and rejected when `strict_v1_auth = true`.
