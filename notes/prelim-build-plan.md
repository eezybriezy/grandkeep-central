# Grandkeep Central — Preliminary Build Plan (`grandkeep-server`)

**Status:** Preliminary Build Plan — Ready for Desk-Agent (`gemini-local` / `subq`) & Owner Review  
**Date:** 2026-12-16  
**Target Binary:** `grandkeep-server` (Edition 2024 / Resolver 3, pinned `rustc 1.100.1`)  
**Target GCP Project:** `grandkeep-hosted` (`us-central1` — Cloud Run, Firestore `(default)` `FREE_TIER`, Secret Manager, Artifact Registry `swarm`, Pub/Sub `swarm-wake`)  
**Companion Slice Specs:** [slices/00-index.md](slices/00-index.md) (`slice-00` through `slice-08`), [architecture.md](architecture.md), [bifrost-comparison.md](bifrost-comparison.md)

---

## 1. Executive Summary & Hard Invariants

We are building **one static, 100% pure-Rust binary** (`grandkeep-server`) that unifies the active boundaries of five previously scattered repositories—`SREVAR`, `v1-gateway`, `vault-oauth`, `studio-a2a-hook`, and `a2a-relay`—guided by Go `bifrost`'s resilience patterns and `cherry-studio-relay-server`'s WS ticket, draining, and outbound rendezvous patterns.

The same compiled artifact runs in **three explicit boot profiles**:
- **`--profile cloud`** — Cloud Run hub (`us-central1`, HTTP/2, Firestore REST v1 + ADC, `--set-secrets`, `Executor::None`, Pub/Sub wake + ~15m idle-close `/ws/worker`, scales to `0` at `\$0/mo` idle).
- **`--profile local`** — Local PC / WSL hub or worker daemon (`127.0.0.1:8790`, embedded `redb`, `gcloud` RAM secret fetch, `Executor::RingSandbox` + `RustServant`, WSL `llama.cpp` w/ 1-token chat canary, `ComfyUI`, `WakeSleepDaemon`, `/transfer/*` disk streaming).
- **`--profile vm`** — Optional Always Free `e2-micro` GCE hub (`0.0.0.0:8080` behind Caddy/Tunnel, 1 GB RAM hub-only, `Executor::None`, 24/7 `/ws/worker` and stateful MCP SSE with no 60m Cloud Run cap).

### Hard Design Invariants (Never Violated)
1. **100% Pure Rust:** `rustls` + `redb` + Firestore REST v1 over `reqwest` — **zero** OpenSSL, `libsqlite3`, CGO, or `tonic`/`prost` gRPC bloat. Release binary stays `~15–25 MB`.
2. **Zero Public Exposure Pre-Gate:** `grandkeep-hosted` stays at **0 Cloud Run services, 0 GCE VMs, and 0 open home firewall ports** until the `Store` parity, Auth Matrix, `MockProvider`, and `SIGTERM` drain suites pass green.
3. **Fail-Loud Configuration:** `--profile` (`GRAND_PROFILE`), bind address, store backend, `model_table`, `tier_urls`, and `SIGNING_KEYS` are never silently defaulted. Unknown TOML keys abort startup; unknown `model` returns `404` + valid list (zero silent `router` fallback).
4. **Zero `.env` Drift:** Secrets live exclusively in zeroized memory (`SecretString` / `SecretBytes`, redacted `Debug`, non-serializable). `.env` is forbidden in `cloud`/`vm` and disabled in `local` unless both `--features dev-env-file` and `--allow-env-file` are explicitly passed.
5. **Strict v1 Out-of-Scope Boundaries:** `grandlink-bridge.exe` stays separate (local Windows `stdio` MCP + `redb` + OS PIDs); `cherry-studio-relay-server` stays standalone (Noise E2EE relay); `swarm-events*` Pub/Sub topics stay untouched; `STUDIO_COOKIE`, `a2a-relay/relay.mjs`, and `v1-gateway/secrets.env` are retired/scrubbed **only after** Cloud Run passes the 9-step WAN smoke gate.

---

## 2. Target Repository & Module Tree

```text
grandkeep-central/
├── Cargo.toml                         # Add tokio features: process, fs, io-util (Slice 0)
├── rust-toolchain.toml                # Pinned 1.100.1 + rustfmt, clippy, rust-src, rust-analyzer + gnu/musl
├── .cargo/config.toml                 # Linux x86_64 clang + mold linker
├── Dockerfile                         # Multi-stage pure-Rust static/distroless (~15-25 MB) (Slice 8)
├── .dockerignore
├── src/
│   ├── lib.rs                         # Crate exports for tests/*.rs conformance suites (Slice 0)
│   ├── main.rs                        # CLI boot, profile dispatch, serve() + WakeSleepDaemon (Slice 0)
│   ├── config.rs                      # Profile, CliArgs, FileConfig (deny_unknown_fields), Settings (Slice 0)
│   ├── secret.rs                      # SecretString/SecretBytes, SecretLoader, AdcTokenProvider (Slice 0)
│   ├── error.rs                       # AppError, RouterError -> HTTP / OpenAI / JSON-RPC 2.0 (Slice 0)
│   ├── telemetry.rs                   # Cloud Logging JSON tracing, BuildInfo (/version) (Slice 0)
│   ├── store/                         # Layer 7 — State, Persistence & Storage (Slice 1)
│   │   ├── mod.rs                     # Namespace, Version, StoredRecord, Expect, Page, validate_key, Store enum
│   │   ├── redb_store.rs              # Local <data_dir>/state.redb ACID backend
│   │   ├── firestore.rs               # Pure REST v1 + ADC backend (1-RPC CAS, precondition take)
│   │   └── repos.rs                   # NodeRepo, TaskRepo, SessionRepo, InboxRepo, ReplayRepo
│   ├── auth/                          # Layer 2 — Identity, Auth & Secret Plane (Slice 2)
│   │   ├── mod.rs                     # AuthService & /auth/* routes
│   │   ├── keyring.rs                 # SIGNING_KEYS="v2:...,v1:..." rotation + constant-time HMAC
│   │   ├── tokens.rs                  # Audience, Claims (mandatory kid, <=15m TTL, ±60s skew), jti cache
│   │   ├── tickets.rs                 # /auth/ws-ticket (30s CSPRNG), Sec-WebSocket-Protocol, Store::take, Origin
│   │   ├── github.rs                  # Raw-body X-Hub-Signature-256 + gh:<delivery> state machine
│   │   └── middleware.rs              # RequireVaultAuth, V1Auth (rate-limited static fallback), BootstrapAuth
│   ├── edge/                          # Layer 1 — Public Edge & Wire Transport (Slice 3)
│   │   ├── mod.rs                     # AppState, build_router(), HTTP/2 serve()
│   │   ├── probes.rs                  # GET /healthz, /readyz, /version
│   │   ├── limits.rs                  # Per-route 2 MiB / 10 MiB / streamed limits, x-request-id, CORS
│   │   ├── sse.rs                     # sse_response() w/ Cache-Control, X-Accel-Buffering, 15s : keepalive
│   │   └── shutdown.rs                # ShutdownCoordinator (503 readyz, long-poll cancel, Close(1001), 8s drain)
│   ├── providers/                     # Layer 4a — Provider & Tier Engine (Slice 4)
│   │   ├── mod.rs                     # ProviderCaps, ProviderBackend enum, ModelRegistry (explicit model 404)
│   │   ├── tier.rs                    # TierRouter, key failover, backoff, CircuitBreaker, StreamAccumulator
│   │   ├── gemini.rs                  # GeminiProvider (aiza-1/2 failover, :generateContent images, cachedContent)
│   │   ├── openai_compat.rs           # Dual client (60s chunk idle timeout), zero-remarshal SSE, 1-token canary
│   │   ├── mock.rs                    # Deterministic MockProvider for CI failover/canary tests
│   │   ├── vertex.rs                  # #[cfg(feature = "vertex")] Phase 2 ADC seam
│   │   └── comfy.rs                   # #[cfg(feature = "comfy")] Phase 2 local/tunnel seam
│   ├── dispatch/                      # Layer 4b — Non-Blocking Node Dispatch (Slice 4)
│   │   ├── mod.rs                     # Dispatcher::forward() (tokio::spawn, no GET body, RouterError)
│   │   └── registry.rs                # NodeRegistry (DashMap + NodeRepo + per-node Semaphore + NodeTransport)
│   ├── protocols/                     # Layer 3 — Front-Door Protocol Surfaces (Slice 5)
│   │   ├── mod.rs                     # Protocol sub-router composition
│   │   ├── v1.rs                      # /v1/models, /v1/chat/completions, /v1/embeddings, /v1/images/generations
│   │   ├── a2a.rs                     # /.well-known/agent-card.json (LAN IP stripped), /a2a full task lifecycle
│   │   ├── mcp.rs                     # /mcp (pinned 2025-03-26, stateless default + gated stateful SSE, 5 tools)
│   │   ├── acp.rs                     # /ws/acp (12-turn session/load, input-required permission gate)
│   │   ├── webhooks.rs                # /api/webhooks/github (loop guard, inbox intake, wake trigger)
│   │   └── inbox.rs                   # /api/inbox*, /nodes*, /dispatch handlers
│   ├── bridge/                        # Layer 5 — NAT Traversal & /transfer/* Streaming (Slice 6)
│   │   ├── mod.rs                     # BridgeState wiring PubSub, Tunnel, Transfer, LongPoll
│   │   ├── pubsub_wake.rs             # REST v1 swarm-wake publish/pull, fan-out filter, LRU dedupe, delayed ack
│   │   ├── frames.rs                  # Binary+control TunnelFrame mux codec & credit-based backpressure
│   │   ├── tunnel.rs                  # GET /ws/worker mux hub (~15m cloud idle-close, 24/7 vm keepalive)
│   │   ├── transfer.rs                # GET|PUT|POST /transfer/{node_id} & POST /transfer/fleet (64 KiB SHA-256)
│   │   └── longpoll.rs                # POST /worker/poll & /worker/respond/{stream_id} (SIGTERM-cancellable)
│   └── exec/                          # Layer 6 — Local Execution & Wake/Sleep Daemon (Slice 7)
│       ├── mod.rs                     # Executor enum (None on cloud/vm), RingLevel, AuthorityClass
│       ├── ring_sandbox.rs            # #[cfg(feature = "local-exec")] ring jail, worktrees, cargo allowlist
│       ├── servant.rs                 # ServantClient (:8788 / tunneled) with aud=servant session tokens
│       └── wake_daemon.rs             # WakeSleepDaemon, WakeIntentClassifier hook, root-jailed atomic transfer
├── tests/                             # Conformance Suites (Slices 1-8)
│   ├── store_conformance.rs           # Shared RedbStore + FsStore parity suite
│   ├── auth_matrix.rs                 # Full route x 6-token-state matrix + ticket race + GitHub retries
│   ├── edge_shutdown.rs               # SIGTERM 8s drain, 503 readyz, long-poll abort, Close(1001), body caps
│   ├── protocols_and_routing.rs       # MockProvider failover/canary, A2A/MCP/ACP wire fixtures
│   └── bridge_and_exec.rs             # /ws/worker mux, >12 MiB /transfer/* SHA-256, RingSandbox & daemon jail
└── scripts/
    ├── track-toolchain-usage.py       # Existing PostInvocation hook telemetry
    ├── verify-conformance.sh          # Repeatable CI + opt-in GRAND_LIVE_GCP_TEST=1 gate (Slice 8)
    └── wan-smoke-test.sh              # 9-step Remote Linux -> Cloud Run -> Local PC/WSL WAN gate (Slice 8)
```

---

## 3. Master Route, Auth, Body-Cap & Replay Matrix

Every route exposed by `grandkeep-server` is explicitly accounted for below:

| Route | Method(s) | Auth Mechanism | Required `aud` / `scope` | Body Limit | `JtiReplay` Policy | Owning Slice |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `/healthz` | `GET` | Public | None | — | None | Slice 3 |
| `/readyz` | `GET` | Public (`503` on drain) | None | — | None | Slice 3 |
| `/version` | `GET` | Public (`BuildInfo`) | None | — | None | Slice 3 |
| `/.well-known/agent-card.json` & `agent.json` | `GET` | Public (**strips private LAN IPs**) | None | — | None | Slice 5 |
| `/auth/token` | `POST` | Bootstrap `swarm-srevar-token` (const-time) or Cloud Run IAM OIDC | Mints scoped `<=15m` token (`kid`) | `2 MiB` | — | Slice 2 |
| `/auth/ws-ticket` | `POST` | `vault-oauth` | `aud=acp\|worker` | `2 MiB` | **Store write** (`ticket:<sha256>`, 30s) | Slice 2 |
| `/v1/models`, `/v1/chat/completions`, `/v1/embeddings`, `/v1/images/generations` | `GET`, `POST` | `vault-oauth` **or** rate-limited static `swarm-v1-gateway-key` (unless `strict_v1_auth`) | `aud=v1`, `scope=llm:invoke` | **`10 MiB`** | In-memory TTL cache (saves Firestore writes) | Slices 2, 5 |
| `/a2a` | `POST` | `vault-oauth` | `aud=a2a`, `scope=a2a:invoke` | `2 MiB` | Store write on mutating/wake; mem cache on `tasks/get` | Slice 5 |
| `/mcp` | `POST`, `GET` (gated) | `vault-oauth` | `aud=mcp`, `scope=mcp:invoke` | `2 MiB` | Store write on `dispatch`/`rust_exec` | Slice 5 |
| `/ws/acp` | `GET` (WS) | `Sec-WebSocket-Protocol` ticket + CSWSH `Origin` allowlist | `aud=acp` (`Store::take`) | WS frame cap | **Atomic `Store::take`** | Slices 2, 5 |
| `/ws/worker` | `GET` (WS) | `Sec-WebSocket-Protocol` / Bearer ticket (absent `Origin` allowed) | `aud=worker` (`Store::take`) | Mux credit window | **Atomic `Store::take`** | Slices 2, 6 |
| `/nodes` | `GET` | `vault-oauth` | `aud=nodes`, `scope=nodes:read` | `2 MiB` | In-memory TTL cache | Slice 5 |
| `/nodes/register` | `POST` | `vault-oauth` (machine scope) | `aud=nodes`, `scope=nodes:register` | `2 MiB` | **Store write** (`jti:<uuid>`) | Slice 5 |
| `/nodes/{id}` | `GET`, `DELETE` | `vault-oauth` | `aud=nodes`, `nodes:read\|write` | `2 MiB` | Store write on `DELETE` | Slice 5 |
| `/dispatch` | `POST` | `vault-oauth` | `aud=dispatch`, `scope=dispatch:invoke` | `2 MiB` | **Store write** (`jti:<uuid>`) | Slices 4, 5 |
| `/transfer/{node_id}` | `GET`, `PUT`, `POST` | `vault-oauth` | `aud=dispatch`, `transfer:read\|write` | **Streamed (no JSON cap)** | **Store write** (`jti:<uuid>`) | Slice 6 |
| `/transfer/fleet` | `POST` | `vault-oauth` | `aud=dispatch`, `transfer:write` | **Streamed (no JSON cap)** | **Store write** (`jti:<uuid>`) | Slice 6 |
| `/worker/poll`, `/worker/respond/{stream_id}` | `POST` | `vault-oauth` (fallback) | `aud=worker`, `scope=worker:connect` | `2 MiB` / streamed | In-memory TTL cache | Slice 6 |
| `/api/webhooks/github` | `POST` | Raw-body `X-Hub-Signature-256` (`swarm-webhook-hmac`) | GitHub HMAC | `2 MiB` | **Store state** (`gh:<delivery>`, 24h) | Slices 2, 5 |
| `/api/inbox`, `/api/inbox/{id}`, `/api/inbox/{id}/resolve` | `GET`, `POST` | `vault-oauth` | `aud=inbox`, `inbox:read\|write` | `2 MiB` | Store write on `resolve` | Slice 5 |

---

## 4. Exact Data Schemas & Wire Protocols

### 4.1 Unified `Store` Envelope (`redb` ↔ Firestore REST v1)
To guarantee lossless parity (avoiding Firestore's nested-array rejection and depth-20 limit while keeping `expires_at` auto-indexed):
- **Key validation (`validate_key`):** `1..=1500` UTF-8 bytes; forbid `/`, `.`, `..`, `__.*__`.
- **Payload cap:** Compact `payload_json.len() <= 900 * 1024` (`900 KiB`) on **both** backends.
- **Firestore REST document shape** (`projects/grandkeep-hosted/databases/(default)/documents/{collection}/{url_encoded_key}`):
  ```json
  {
    "fields": {
      "expires_at": { "integerValue": "1797500000" },
      "payload_json": { "stringValue": "{\"...\":\"...\"}" }
    }
  }
  ```
  - `Version(String)` maps directly to top-level Firestore `updateTime` (e.g. `"2026-12-17T03:00:00.123456Z"`).
  - `Expect::Absent` -> `:commit` write with `currentDocument: { "exists": false }`.
  - `Expect::Version(v)` -> 1-RPC `:commit` write with `currentDocument: { "updateTime": v }`.
  - **`FsStore::take`:** `GET` doc -> validate `expect` & expiry -> 1-RPC `:commit` `delete` with `currentDocument: { "updateTime": fetched.version }`. Losing concurrent racers get `FAILED_PRECONDITION` -> `Ok(None)`.
- **`redb` value shape:** Per-namespace table `&str -> &str` storing JSON `{"version": 42, "expires_at": 1797500000, "payload_json": "..."}`, with monotonic `u64` counter in table `"__meta_seq"`. `take` runs in one ACID write transaction.

### 4.2 `vault-oauth` Token & WS Ticket Wire Formats
- **Bearer token:** `base64url_nopad(claims_json) + "." + base64url_nopad(HMAC_SHA256(key[kid], payload_bytes))`
  - `Claims`: `{ kid, sub, aud, scopes, iat, nbf, exp, jti, session_id?, node_id? }`.
  - Invariants: `kid` mandatory, `exp - iat <= 900`, `±60s` skew, verified with `hmac::Mac::verify_slice`.
- **WS Ticket:** `POST /auth/ws-ticket` returns `{ "ticket": "<43-char base64url 256-bit CSPRNG>", "expires_in": 30 }`.
  - Stored in `ReplayRepo` as `ticket:<sha256_hex>` (`Expect::Absent`, `ttl = 30s`).
  - Presented by browser/native clients in `Sec-WebSocket-Protocol: grandkeep.ticket.<ticket>` (native `tungstenite` may also pass `Authorization: Bearer <ticket>`). **Query string `?token=` is never accepted.**

### 4.3 `/ws/worker` Multiplexed `TunnelFrame` Wire Format
- **Control frames (`Message::Text` JSON):** `OpenStream`, `ResponseHead`, `WindowUpdate { stream_id, credit_bytes }`, `TrailerSha256 { stream_id, sha256_hex, total_bytes }`, `CancelStream { stream_id, reason }`, `Ping`, `Pong`.
- **Data chunks (`Message::Binary` — zero base64 overhead):**
  ```text
  Bytes  0..8  : stream_id (u64 big-endian)
  Byte   8     : frame_type (0x01 = DataChunk)
  Bytes  9..17 : seq (u64 big-endian, monotonic per stream)
  Byte   17    : flags (bit 0 = EOF)
  Bytes 18..N  : raw payload bytes (<= 65536 / 64 KiB per chunk)
  ```
- **Credit Backpressure:** Every `OpenStream` starts with a `1 MiB` (`16 × 64 KiB`) send window. Sender deducts `payload.len()` per `DataChunk` and awaits `WindowUpdate` credits when exhausted; receiver emits `WindowUpdate` once `>= 256 KiB` has been flushed to disk or downstream HTTP body.

### 4.4 `swarm-wake` Pub/Sub Envelope
- Topic: `projects/grandkeep-hosted/topics/swarm-wake`
- Pull subscriptions: `swarm-wake-local` (Windows/WSL PCs), `swarm-wake-remote` (remote Unix boxes).
- Required attributes: `from` (`cloud-hub | remote-unix | local-pc`), `kind` (`ping | pong | wake | sleep | dispatch | transfer`), `target_node` (`<node_id> | *`).
- Semantics: filter fan-out on `from`/`kind`/`target_node`, LRU dedupe on `messageId`, extend `modifyAckDeadline` if processing nears 30s, **ack only after handling**.

---

## 5. Step-by-Step Build Execution Playbook (Slices 0 → 8)

Each slice is implemented, formatted, linted (`cargo clippy --all-targets -- -D warnings`), and verified by its automated gate before moving to the next slice.

### Slice 0 — Foundation Spine
- **Files:** Update `Cargo.toml` (`tokio` += `process`, `fs`, `io-util`); create `src/lib.rs`, `src/config.rs`, `src/secret.rs`, `src/error.rs`, `src/telemetry.rs`; update `src/main.rs`.
- **Execution Details:**
  1. Parse `Profile` (`cloud | local | vm`, required) and `CliArgs` (`clap`).
  2. Merge `flags > env > config.toml (deny_unknown_fields) > profile defaults`; warn on unknown `GRAND_*` env vars and profile-default overrides; error on missing required fields (`profile`, `bind`, `store`, `model_table`, `tier_urls`, `signing_keys`) or forbidden `.env` use.
  3. Implement `SecretString`/`SecretBytes` (`ZeroizeOnDrop`, `[REDACTED]` `Debug`), `AdcTokenProvider` (Metadata Server + `gcloud auth print-access-token` dev fallback), and `SecretLoader` (`--set-secrets` / `gcloud secrets versions access latest` into RAM / VM Secret Manager REST).
  4. Implement `AppError` & `RouterError` (typed HTTP, OpenAI JSON, and JSON-RPC 2.0 responses) and `init_telemetry(profile)` + `BuildInfo`.
- **Gate:** `cargo test --lib config::tests secret::tests && cargo clippy -- -D warnings`.

### Slice 1 — Layer 7: Unified `Store` & Typed Repos
- **Files:** `src/store/{mod,redb_store,firestore,repos}.rs`, `tests/store_conformance.rs`.
- **Execution Details:**
  1. Implement `Namespace`, `Version`, `StoredRecord`, `Expect`, `Page`, `StoreError`, `validate_key`, `900 KiB` flat envelope codec, and `enum Store` dispatch.
  2. Implement `RedbStore` (`spawn_blocking`, per-namespace tables, monotonic `u64` version, single-txn `take`, lexicographic range `list`, `sweep_expired`).
  3. Implement `FsStore` over `reqwest` + `AdcTokenProvider` (`percent_encoding` doc IDs, `GET`, 1-RPC `:commit` CAS, `GET`+precondition `:commit` `take`, `:runQuery` `list` & batched `sweep_expired`).
  4. Implement `NodeRepo`, `TaskRepo` (UUIDv7 primary key, `create_idempotent`), `SessionRepo` (`acp:<id>` 12-turn cap, `mcp:<id>`), `InboxRepo`, `ReplayRepo` (`ticket:<sha256>`, `jti:<id>`, `gh:<delivery>`).
- **Gate:** `cargo test --test store_conformance` (100% pass on `RedbStore`; optional `GRAND_TEST_FIRESTORE=1` live Firestore run with isolated prefix + cleanup; zero silent skips).

### Slice 2 — Layer 2: Identity, Auth & Secret Plane
- **Files:** `src/auth/{mod,keyring,tokens,tickets,github,middleware}.rs`, `tests/auth_matrix.rs`.
- **Execution Details:**
  1. Implement `Keyring` (`SIGNING_KEYS="v2:<secret>,v1:<prev>"`) and `Claims` (`kid` mandatory, `exp - iat <= 900`, `±60s` skew, `Mac::verify_slice`).
  2. Implement `POST /auth/token` (constant-time `swarm-srevar-token` or Cloud Run IAM OIDC -> scoped 5–15m tokens including `aud=servant, scope=exec:session` and `nodes:register`).
  3. Implement `POST /auth/ws-ticket` (30s CSPRNG, `ticket:<sha256>` via `Expect::Absent`) and `redeem_ws_ticket` (`Sec-WebSocket-Protocol`, atomic `Store::take`, CSWSH `Origin` allowlist allowing absent `Origin` on native worker paths).
  4. Implement `RequireVaultAuth` (per-instance TTL `jti` cache on reads; `ReplayRepo` write on mutating/high-risk ops), `V1Auth` (rate-limited static fallback disabled under `strict_v1_auth`), and `verify_github_webhook` (raw bytes `X-Hub-Signature-256` + `gh:<delivery>` `processing|done|failed` 24h state machine).
- **Gate:** `cargo test --test auth_matrix` (every route × 6 token states + `kid` rotation + 10-way concurrent WS ticket race + GitHub retry/replay).

### Slice 3 — Layer 1: Public Edge, Wire Transport & 10s `SIGTERM` Drain
- **Files:** `src/edge/{mod,probes,limits,sse,shutdown}.rs`, `tests/edge_shutdown.rs`.
- **Execution Details:**
  1. Build `ShutdownCoordinator` (`AtomicBool` ready flag, `CancellationToken` for long-polls, `broadcast::Sender` for WS `Close(1001)`, 8s HTTP drain timeout).
  2. Wire `/healthz`, `/readyz` (`503` on drain), `/version`.
  3. Build `sse_response()` (`Cache-Control: no-cache`, `X-Accel-Buffering: no`, 15s `: keepalive\n\n`).
  4. Apply per-route body limits (`2 MiB`, `10 MiB`, disabled/streamed `/transfer/*`), `x-request-id`, redacted `TraceLayer`, CORS, and HTTP/2 `axum::serve`.
- **Gate:** `cargo test --test edge_shutdown` (verifies `503 /readyz` `<50ms`, immediate long-poll abort, WS `Close(1001)`, `<8s` exit, `413` body limits, SSE keepalives).

### Slice 4 — Layer 4: Routing, Provider Engine & Non-Blocking Dispatch
- **Files:** `src/providers/{mod,tier,gemini,openai_compat,mock,vertex,comfy}.rs`, `src/dispatch/{mod,registry}.rs`.
- **Execution Details:**
  1. Implement 6-method `ProviderBackend` enum + `ProviderCaps` + `ModelRegistry` (**explicit `model` required**, `404` + valid list on unknown/missing).
  2. Implement `TierRouter` (key pool failover on 429/5xx, jittered backoff, passive `CircuitBreaker`, `StreamAccumulator` keyed by `request_id`).
  3. Implement `GeminiProvider` (`aiza-1/2` failover, SSE passthrough, native `:generateContent` images, `cachedContent`, zero-token `/v1beta/models` probe).
  4. Implement `OpenAiCompatProvider` (bounded sync client + **no-total-timeout streaming client** with `60s` per-chunk `tokio::time::timeout`, zero-remarshal SSE, **1-token local chat canary** quarantining embeddings-only endpoints like `:8081`).
  5. Implement `MockProvider` + feature-gated Phase 2 seams (`vertex`, `comfy`).
  6. Implement `NodeRegistry` (`DashMap` + `NodeRepo` + per-node `Semaphore` + `NodeTransport`) and `Dispatcher::forward()` (`tokio::spawn` outside any mailbox, no JSON body on `GET`/`HEAD`, strip hub auth, typed `RouterError`).
- **Gate:** Unit + integration tests proving explicit-model `404`, `:8081` canary quarantine, key-1 -> key-2 failover, 60s chunk stall timeout, and non-blocking parallel dispatch.

### Slice 5 — Layer 3: Front-Door Protocol Surfaces
- **Files:** `src/protocols/{mod,v1,a2a,mcp,acp,webhooks,inbox}.rs`, `tests/protocols_and_routing.rs`.
- **Execution Details:**
  1. `/v1/*`: `models`, `chat/completions` (sync + zero-remarshal SSE), `embeddings`, `images/generations`.
  2. `/a2a` & `/.well-known/agent-card.json` (+ `agent.json` alias, **stripping private LAN IPs**): `message/send` (`Expect::Absent` by client `messageId`), `message/stream` (SSE), `tasks/get|cancel|list`, **`tasks/resubscribe`**, `input-required` state, `metadata.grandkeep.*`.
  3. `/mcp`: pinned `2025-03-26` (reject unknown majors), stateless `POST` default (`202` on notifications), gated stateful `Mcp-Session-Id` + `GET` SSE, 5 scoped tools (`list_nodes`, `dispatch`, `mailbox_say`, `mailbox_read`, `rust_exec`).
  4. `/ws/acp`: ticket-authenticated, `SessionRepo` 12-turn cap (`session/new`, `session/load`, `session/list`, `session/prompt`, `session/update`), **never auto-grants `session/request_permission`** (routes to `InboxRepo` + A2A `input-required`).
  5. `/api/webhooks/github` (loop guard + wake trigger), `/api/inbox*` (`resolve` unlocks `input-required`), `/nodes*`, `/dispatch`.
- **Gate:** `cargo test --test protocols_and_routing` passing all wire fixtures.

### Slice 6 — Layer 5: NAT Traversal Bridge & `/transfer/*` File Streaming
- **Files:** `src/bridge/{mod,pubsub_wake,frames,tunnel,transfer,longpoll}.rs`, `tests/bridge_and_exec.rs`.
- **Execution Details:**
  1. Implement `PubSubWakeBus` (REST publish/pull on `swarm-wake`, fan-out filter, LRU `messageId` dedupe, `modifyAckDeadline`, ack-after-handle).
  2. Implement `TunnelFrame` codec (control JSON + binary `DataChunk` frames + `1 MiB` credit window backpressure).
  3. Implement `WorkerTunnelHub` (`GET /ws/worker`, `NodeTransport::OutboundWs` registration, **~15m Cloud Run idle-close**, 24/7 `vm` keepalive, `Close(1001)` drain).
  4. Implement `GET|PUT|POST /transfer/{node_id}` and `POST /transfer/fleet` (`64 KiB` chunked streaming over `/ws/worker`, streaming SHA-256 trailer, `wake_if_offline` + `503` GCS hint when offline).
  5. Implement `POST /worker/poll` & `POST /worker/respond/{stream_id}` long-poll fallback wired to `ShutdownCoordinator::long_poll_cancel`.
- **Gate:** `tests/bridge_and_exec.rs` proving concurrent mux + backpressure, `>12 MiB` `/transfer/*` SHA-256 integrity, 15m cloud idle-close vs `vm` persistence, and `<50ms` long-poll `SIGTERM` abort.

### Slice 7 — Layer 6: Local Execution & Fleet Wake/Sleep Daemon
- **Files:** `src/exec/{mod,ring_sandbox,servant,wake_daemon}.rs` + `tests/bridge_and_exec.rs` additions.
- **Execution Details:**
  1. Enforce `Executor::None` on `cloud`/`vm` (`403 Forbidden`).
  2. Implement `RingSandboxExecutor` (`--profile local`, `local-exec` feature): `aud=servant` token check, ring confinement (`operator|agent-admin|worker|swarm`), `CORE` vs `WORKING` bounds, isolated worktrees in `<data_dir>/worktrees`, Cargo/Rust binary allowlist, scrubbed env `tokio::process::Command`.
  3. Implement `ServantClient` (`:8788` / tunneled).
  4. Implement `WakeSleepDaemon` (`Sleeping -> Waking -> Active -> Draining -> Sleeping`): pulls `swarm-wake-local`, runs pluggable `WakeIntentClassifier` (deterministic rules + optional contained local mailbox model hook), dials `/ws/worker`, runs 1-token chat canary on local `llama.cpp`, serves root-jailed `/transfer/*` disk streaming (`canonicalize()` escape checks + atomic `.part.<uuid>` + SHA-256 verify + rename), and sleeps cleanly on idle or `kind=sleep`.
- **Gate:** `tests/bridge_and_exec.rs` passing cloud `Executor::None` guard, ring/path-traversal jail tests, corrupt-SHA256 `.part` cleanup, and full daemon wake -> transfer -> sleep loopback.

### Slice 8 — Conformance Gate, Containerization & Live WAN Cutover
- **Files:** `scripts/verify-conformance.sh`, `Dockerfile`, `.dockerignore`, `scripts/wan-smoke-test.sh`.
- **Execution Details:**
  1. Run `scripts/verify-conformance.sh`: `cargo fmt --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --all-features`.
  2. Run private GCP parity check (`GRAND_LIVE_GCP_TEST=1`): live `Firestore (default)` `store_conformance` (isolated prefix + cleanup) + `swarm-wake` `ping`/`pong` (`swarm-wake-remote` <-> `swarm-wake-local`).
  3. Build multi-stage `Dockerfile` natively on this remote Linux box (`rust:1.100.1-slim` -> `gcr.io/distroless/static-debian12:nonroot` via `x86_64-unknown-linux-musl`, ~15–25 MB) and push privately to `us-central1-docker.pkg.dev/grandkeep-hosted/swarm/unified-server:<sha>`.
  4. Rollout order:
     - **Stage 1:** `--profile local` on PC/WSL.
     - **Stage 2:** Deploy `--profile cloud` to Cloud Run (`us-central1`, `--use-http2`, `--max-instances=1`, `--min-instances=0`, `--set-secrets` for all 6 Secret Manager keys, least-privilege SA).
     - **Stage 3:** Run 9-step `scripts/wan-smoke-test.sh` (`Remote Linux Box -> Cloud Run -> Local PC/WSL`): `/healthz` -> `/version` -> `/auth/token` -> `/auth/ws-ticket` -> WS single-use upgrade (2nd attempt fails `401`) -> `/v1/models` & unknown-model `404` -> `/dispatch` + `/transfer/{node_id}` to local PC -> duplicate `done` GitHub webhook rejected -> `SIGTERM` `503 /readyz` + `Close(1001)`.
     - **Stage 4 (Post-Cutover Hygiene):** Scrub `v1-gateway/secrets.env`, verify direct webhook delivery, retire `a2a-relay/relay.mjs` + `STUDIO_COOKIE`, clean `gs://grandkeep-hosted-temp-junk/`.

---

## 6. Risk Register & Desk-Agent Sign-Off Checkpoints

| # | Item / Risk | Mitigation Baked Into Plan | Sign-Off Owner |
|---:|:---|:---|:---|
| 1 | `Cargo.toml` missing `tokio` `process`/`fs`/`io-util` + `lib.rs` split | Add in Slice 0 before writing async `gcloud`, `RingSandbox`, or `/transfer/*` | `gemini-local`, `subq` |
| 2 | Edition 2024 async without `async-trait` / `chrono` | Zero-cost enum dispatch (`Store`, `ProviderBackend`, `Executor`), `u64` epoch secs, `uuid` v7 | `subq` |
| 3 | Multi-instance WS ticket double-redemption on Firestore REST | `FsStore::take` uses `GET` (`updateTime`) + 1-RPC `:commit` `delete` w/ `currentDocument.updateTime` | `gemini-local`, `subq` |
| 4 | Cloud Run 730h/mo billing if `/ws/worker` stays open 24/7 | Default `swarm-wake` Pub/Sub + ~15m idle-close on `cloud`; `--profile vm` (`e2-micro`) for 24/7 | Owner, `gemini-local` |
| 5 | Firestore 20k writes/day Always Free limit | Scope `JtiReplay` Firestore writes to mutating/high-risk ops; use bounded in-memory TTL cache on reads | `gemini-local`, `subq` |
| 6 | `/transfer/*` binary wire layout & disk path jail | `64 KiB` binary `DataChunk` + `1 MiB` credit window + `TrailerSha256` + `canonicalize()` root allowlist + atomic `.part` rename | Owner, `subq` |
| 7 | `WakeSleepDaemon` local mailbox model boundary | Pluggable `WakeIntentClassifier` trait (deterministic default + optional `--no-tools` JSON-schema local model) | Owner, `gemini-local` |
