# Joint Blueprint — Unified Rust Server (`grandkeep-hosted`)

**Status:** Converged & Build-Ready (Cross-Reviewed between `gemini-local` and `subq`)  
**GCP Target:** `grandkeep-hosted` (`us-central1` — Cloud Run, Firestore `(default)` `FREE_TIER`, Secret Manager, Artifact Registry `swarm`, Pub/Sub, optional Always Free `e2-micro` VM)  
**Companion SubQ Design Specs:** [08-store-trait.md](file:///C:/Users/eezyb/.opencode/plan/server-unified-plan/08-store-trait.md), [09-auth-matrix.md](file:///C:/Users/eezyb/.opencode/plan/server-unified-plan/09-auth-matrix.md), [10-protocol-routing.md](file:///C:/Users/eezyb/.opencode/plan/server-unified-plan/10-protocol-routing.md), [11-boot-profiles.md](file:///C:/Users/eezyb/.opencode/plan/server-unified-plan/11-boot-profiles.md)

---

## 1. Architecture Summary

One single, static Rust binary (`axum` + `tokio` + `reqwest`) absorbing the live seams of `SREVAR`, `v1-gateway`, `vault-oauth`, `studio-a2a-hook`, and `a2a-relay` (guided by `bifrost` patterns and 3 `cherry-studio-relay-server` patterns), running under three explicit boot profiles:

```mermaid
flowchart LR
  Clients["Clients / GitHub / OpenAI SDKs / Browsers"] -->|HTTPS / HTTP2 / SSE / WS| Hub["Unified Rust Binary (--profile cloud or vm)"]
  Hub -->|REST v1 + ADC| FS["Firestore (default, us-central1, FREE_TIER)"]
  Hub -->|Paid API + Failover + Cache| Gem["Gemini API (grandkeep-aiza-1/2) / Vertex (Ph 2)"]
  Hub -->|Pub/Sub Wake or /ws/worker| Local["Local PC / WSL (--profile local)"]
  Local --> Redb["redb (state.redb)"]
  Local --> Llama["WSL llama.cpp (w/ chat canary) & ComfyUI"]
  Local --> Ring["Executor::RingSandbox / rust-servant"]
```

- **Out of Scope in v1:** `grandlink-bridge.exe` stays separate (local Windows stdio + `redb` + OS PIDs); `cherry-studio-relay-server` stays standalone (only its WS ticket, draining, and outbound rendezvous patterns are absorbed); `a2a-relay/relay.mjs` (`smee.io` + `STUDIO_COOKIE`) is retired once self-hosted on Cloud Run (verify before wiping local vault/env).

---

## 2. Boot Profile Matrix & Fail-Loud Config

`--profile` (`GRAND_PROFILE`) is **required** (never defaulted). Config uses one typed `Settings` struct with precedence `flags > env > config.toml > profile defaults`, `deny_unknown_fields` on TOML, zeroized `Secret` wrapper (never `Debug`-printed, never written to disk), and fail-loud validation on `profile`, `bind`, `store`, `model_table`, `tier_urls`, and `signing_keys`.

| Axis | `--profile cloud` (Cloud Run) | `--profile local` (PC / WSL) | `--profile vm` (Free `e2-micro` Hub) |
| :--- | :--- | :--- | :--- |
| **Bind** | `0.0.0.0:${PORT:-8080}`, HTTP/2 | `127.0.0.1:8790` (or LAN) | `0.0.0.0:8080` behind Caddy/Tunnel |
| **Store** | `Store::Firestore` (REST v1 + Metadata ADC) | `Store::Redb` (`<data_dir>/state.redb`) | `Store::Redb` or `Store::Firestore` |
| **Secrets** | `--set-secrets` only (`.env` forbidden) | Boot fetch from Secret Manager via `gcloud` into RAM (`--allow-env-file` dev opt-in) | Metadata ADC + Secret Manager |
| **Executors** | `Executor::None` (or tunneled `RustServant` — **no local shell**) | `Executor::RingSandbox`, local `cargo`, `ComfyUI`, WSL `llama.cpp` | `Executor::None` (1 GB RAM hub only) |
| **MCP Mode** | Stateless default (`2025-03-26`); stateful only if `max-instances=1` | Stateless + optional stateful SSE | Stateful SSE allowed (no 60m cap) |
| **Worker Link** | **Pub/Sub pull wake** (10 GB/mo free) + session-scoped `/ws/worker` (idle-close ~15m to avoid 730h/mo WS billing) | Outbound pull + `DirectHttp` / on-demand WS | Persistent 24/7 `/ws/worker` (\$0/mo Always Free VM) |
| **Shutdown** | 503 `/readyz`, cancel long-polls, WS `Close(1001)`, 8s HTTP drain (10s `SIGKILL`) | Graceful SIGTERM drain | Graceful drain + reconnect |

---

## 3. Unified `Store` Trait (Firestore ↔ `redb` Parity)

- **Dispatch:** `enum Store { Firestore(FsStore), Redb(RedbStore) }` wrapped by typed repos (`NodeRepo`, `TaskRepo`, `SessionRepo`, `InboxRepo`, `ReplayRepo`).
- **Namespaces:** `Nodes`, `A2aTasks`, `AcpSessions` (or `Sessions` w/ `acp:`/`mcp:` prefix), `ReviewInbox`, `JtiReplay` (typed keys: `ticket:<sha256>`, `jti:<id>`, `gh:<delivery>`).
- **Ops:** `get -> Option<StoredRecord { version, expires_at, payload }>`, `put`, `put_expecting(Expect::{Absent, Version(String), Any})`, `delete`, **`take(ns, key, expect) -> Option<StoredRecord>`** (atomic get+delete for single-use WS tickets), `list(after, limit)`, `sweep_expired(now)`.
- **Parity Rules:**
  - Store `{ expires_at (int64 top-level), payload_json (string/bytes) }` on **both** backends (avoids Firestore nested-array / depth-20 rejections while keeping `expires_at` auto-indexed).
  - Opaque `Version(String)`: Firestore maps native `currentDocument.updateTime` (1-RPC CAS); `redb` maps monotonic `u64.to_string()`.
  - Bounds: **900 KiB** payload cap, `validate_key()` (no `/`, `.`, `..`, `__.*__`, ≤1500B UTF-8), page ≤1000.
  - Use **Firestore REST v1 over `reqwest`** + Cloud Run Metadata ADC (no `tonic`/`prost` binary bloat).
  - Scope Firestore `JtiReplay` writes to mutating/sensitive ops (dispatch, session mint, WS ticket, wake, GitHub delivery) to stay inside the **20k writes + 20k deletes/day** Always Free tier.

---

## 4. Auth Matrix (`vault-oauth` Hardened + Secret Manager)

- **Token Contract:** Mandatory `kid` in `Claims`, `SIGNING_KEYS="v2:<secret>,v1:<prev>"` keyring rotation, hard TTL cap **`exp - iat <= 15m`**, ±60s `iat`/`nbf` skew, `Mac::verify_slice` constant-time verify, random UUID `jti`, `zeroize` secrets.
- **Routes:**
  - **Public:** `GET /healthz`, `/readyz`, `/version`, `/.well-known/agent-card.json` (+ `agent.json` alias — **strip private LAN node IPs**).
  - **`POST /auth/token`:** Exchanges `swarm-srevar-token` (or Cloud Run IAM OIDC) for short-lived scoped `vault-oauth` tokens, including per-session servant tokens (`aud=servant`, `scope=exec:session`).
  - **`POST /auth/ws-ticket`:** Authenticated via `vault-oauth` (`aud=acp|worker`); mints 30s single-use ticket stored hashed (`ticket:<sha256>`) in `Store(JtiReplay)`.
  - **`GET /ws/acp` & `/ws/worker`:** Atomic `Store::take` redemption (works across Cloud Run instances) + `Origin` check on browser paths (reject mismatch, allow absent for `tungstenite`).
  - **`/v1/*`:** `vault-oauth` (`aud=v1`, `scope=llm:invoke`) **or** constant-time rate-limited static `swarm-v1-gateway-key` (behind a strict-mode disable flag).
  - **`/mcp`, `/a2a`, `/dispatch`, `/nodes/*`, `/api/inbox*`:** `vault-oauth` with per-door `aud` and granular scopes (e.g., `nodes:register` machine scope for servants).
  - **`POST /api/webhooks/github`:** Constant-time `X-Hub-Signature-256` (`swarm-webhook-hmac`) over raw bytes + `gh:<delivery>` stored as `{status: processing|done|failed, ttl: 24h}` so GitHub retries succeed while `done` replays drop.
  - **ACP Permissions:** Never auto-grant; surface as A2A `input-required` for human approval.

---

## 5. Protocol, Provider & Dispatch Surface

- **A2A:** `message/send` (idempotent by client message ID via `Expect::Absent`), `message/stream` (real SSE), `tasks/get`, `tasks/cancel`, `tasks/resubscribe` (critical for scale-to-zero), `tasks/list`; states include `input-required`; canonical `metadata.grandkeep.*`.
- **MCP:** Pinned `2025-03-26` (reject unknown majors); stateless single-POST default (`202` for notifications); optional stateful `Mcp-Session-Id` + GET SSE only when requested and safe (`max-instances=1` or VM/local).
- **ACP:** Persisted `AcpSessions` (12-turn cap + TTL) with `session/load` and `session/list` so Cloud Run scale-to-zero / `Close(1001)` reconnects preserve context.
- **Providers (`Provider` trait):** `chat`, `chat_stream`, `embeddings`, `images`, `models`, `health` + capability flags; **require explicit `model`** (unknown = `404` + valid list, zero silent `router` fallback).
  - `OpenAiCompatProvider`: SSE passthrough without body re-marshal; separate streaming client with no total read timeout + `tokio::time::timeout` per-chunk idle timeout (60s); **1-token chat canary** on boot + periodic refresh to quarantine embeddings-only servers (the `8081` bug).
  - `GeminiProvider`: `grandkeep-aiza-key-1`/`2` failover on 429/5xx, zero-token `/v1beta/models` probe (no paid canary), native `generateContent` image gen, `cachedContent` Context Caching passthrough.
  - `VertexProvider` (Phase 2): ADC against `us-central1-aiplatform.googleapis.com`.
  - `MockProvider`: Zero-cost test upstream for failover/circuit-breaker CI.
- **Streaming & Limits:** `Cache-Control: no-cache`, `X-Accel-Buffering: no`, SSE `: keepalive\n\n` every 15–20s; Axum body limits `2 MiB` (webhooks/MCP/A2A) and `10 MiB` (`/v1` multimodal), plus **streamed `/transfer/{node_id}` & `/transfer/fleet`** (bypassing small JSON caps via chunked streaming down `/ws/worker`).
- **Dispatch, File Streaming & Local Wake/Sleep Daemon:** `DashMap<NodeId, Arc<NodeHandle>>` + per-node semaphore (spawn forwards outside actor mailbox), no JSON body on `GET`, typed `RouterError`, explicit tunnel framing (req id, headers, streamed chunks, cancel, backpressure, timeout) + HTTP long-poll fallback.
  - **Direct File Streaming (`/transfer/{node_id}` & `/transfer/fleet`):** Any seat (remote Linux AGY, local PC, etc.) can stream files directly to/from any online PC disk or fleet in real time over `/ws/worker` (port `443` outbound—no TUN/VPN/LocalSend multicast needed; reserve `gs://grandkeep-hosted-temp-junk` for offline/async drops).
  - **Local Fleet Wake/Sleep Daemon:** Local daemon (optionally backed by a contained local mailbox model) pulls `swarm-wake` / `/ws/worker` outbound to manage local PC/fleet wake/sleep cycles, allowing remote disk & toolchain management from anywhere.

---

## 6. Build, Conformance & Rollout Order

1. **Observability & Conformance Suites:** Structured logs with request IDs, `/version`, shared `Store` conformance suite (`redb` in CI + Firestore emulator/live), full Auth Matrix conformance suite, A2A/MCP/ACP wire fixtures, and `MockProvider` failover tests.
2. **Container & Artifact Registry:** Multi-stage `Dockerfile` (`rust:1-slim` → `distroless/cc-debian12` or musl Alpine, ~15–30 MB) built natively on the **remote Linux Antigravity** and pushed to `us-central1-docker.pkg.dev/grandkeep-hosted/swarm/unified-server`.
3. **Rollout Order:** `--profile local` first → `--profile cloud` (Cloud Run `us-central1`) second → `--profile vm` (`e2-micro` Always Free) only if 24/7 stateful WS/MCP is needed.
4. **Live WAN Smoke Test (Remote Linux Box → Cloud Run → Local PC/WSL):**
   `/healthz` → `/version` → `/auth/token` → `/auth/ws-ticket` → WS upgrade (assert second upgrade with same ticket fails) → `/v1/models` → `/dispatch` to local PC → duplicate `done` GitHub webhook rejected → `/readyz` returns `503` + WS `Close(1001)` on `SIGTERM`.
5. **Post-Cutover Hygiene:** Rotate/scrub real keys in `v1-gateway/secrets.env` and verify before removing `STUDIO_COOKIE` from `a2a-relay/relay.env` & local vault.
