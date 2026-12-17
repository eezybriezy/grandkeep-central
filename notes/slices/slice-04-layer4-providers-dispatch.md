# Slice 4 (Layer 4) — Routing, Provider Engine & Non-Blocking Dispatch

**Architectural Layer:** Layer 4 — Routing, Dispatch & Provider Engine (`10-protocol-routing.md §§4–7`, `03-gemini-vertex-ai.md`, `07-joint-blueprint.md §5`)  
**Depends On:** Slice 0 (`config`, `secret`, `error`), Slice 1 (`NodeRepo`), Slice 2 (`Auth`), Slice 3 (`Edge` SSE/timeouts)  
**Unlocks:** Slice 5 (`v1`, `a2a`, `mcp`, `acp`, `inbox`), Slice 6 (`bridge` tunnel forwarding)

---

## 1. Planned Modules & Cargo Features
- `src/providers/mod.rs` — `ProviderCaps`, `ProviderBackend` enum, `ModelRegistry` (explicit `model` lookup), `StreamChunk`.
- `src/providers/tier.rs` — `TierRouter`, key-pool failover, exponential backoff + jitter, passive `CircuitBreaker`, Bifrost-style `StreamAccumulator`.
- `src/providers/gemini.rs` — `GeminiProvider` (`grandkeep-aiza-key-1`/`2`, Context Cache passthrough, `:generateContent` image path, zero-token `/v1beta/models` probe).
- `src/providers/openai_compat.rs` — `OpenAiCompatProvider` (dual client, 60s per-chunk idle timeout, zero-remarshal SSE passthrough, **1-token local chat canary**).
- `src/providers/mock.rs` — `MockProvider` (deterministic test upstream for failover, circuit-breaker, and `:8081` poisoning CI).
- `src/providers/vertex.rs` (`#[cfg(feature = "vertex")]`) & `src/providers/comfy.rs` (`#[cfg(feature = "comfy")]`) — Phase 2 trait seams.
- `src/dispatch/mod.rs` & `src/dispatch/registry.rs` — `NodeRegistry` (`DashMap` + `NodeRepo`), `Dispatcher::forward()` (non-blocking `tokio::spawn` + per-node `Semaphore` + `RouterError`).

---

## 2. Capabilities Provided
1. **Explicit-Model Integrity (Zero Silent `router` Poisoning):** Unknown or omitted `model` returns `404` with the valid model list; local endpoints answering embeddings-only (the `:8081` bug) are auto-quarantined by the 1-token chat canary.
2. **Zero-Cost Paid Health Checks:** Paid Gemini endpoints use zero-token `/v1beta/models` probes + passive 429/5xx circuit breaking—never burning paid credits on synthetic prompts.
3. **Unbuffered Streaming & Metrics:** Raw SSE passthrough without body re-marshaling, 60s per-chunk idle timeout, and `StreamAccumulator` keyed by `request_id`.
4. **Head-of-Line-Free Node Dispatch:** Fixes SREVAR's actor bottleneck by executing HTTP/tunnel forwards outside any mailbox under per-node `Semaphore` limits.

---

## 3. Exact Types, Contracts & Functions

### `src/providers/mod.rs`
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderCaps {
    pub supports_chat: bool,
    pub supports_embeddings: bool,
    pub supports_images: bool,
    pub supports_tools: bool,
}
```
- **Sized 6-Method Interface (`enum ProviderBackend`):**
  - `chat(&self, req: &ChatRequest) -> Result<RawJsonResponse, RouterError>`
  - `chat_stream(&self, req: &ChatRequest, request_id: &str) -> Result<ByteStream, RouterError>`
  - `embeddings(&self, req: &EmbeddingsRequest) -> Result<RawJsonResponse, RouterError>`
  - `images(&self, req: &ImagesRequest) -> Result<RawJsonResponse, RouterError>`
  - `models(&self) -> Result<Vec<ModelDescriptor>, RouterError>`
  - `health(&self) -> HealthState`
  - `caps(&self) -> ProviderCaps`
- **`ModelRegistry::resolve(model: Option<&str>) -> Result<&TierEntry, RouterError>`:**
  - Missing or unknown `model` immediately returns `RouterError::ModelNotFound { requested, available }` -> HTTP `404` with valid list. **No default fallback to `router`.**

### `src/providers/tier.rs`
- **`TierRouter`:** Manages per-tier key pools, failover chains, retries, and health states (`Healthy | Degraded | Quarantined`).
  - **Idempotent Fallback Lesson (from Bifrost):** Pre/post steps inside a retry loop must be cheap and idempotent (`StreamAccumulator` resets per attempt and commits only on final chunk).
  - **`StreamAccumulator`:** Tracked in `DashMap<String, StreamStats>` keyed by `request_id` (records provider, model, key index, TTFT, chunk count, byte count, optional parsed `usage` from SSE `[DONE]`/final usage frame, and error status—without holding or re-marshaling full SSE payloads).
  - **`CircuitBreaker`:** Passive transition (`Closed` -> `Open` after N consecutive 429/5xx/timeouts -> `HalfOpen` probe after cooldown).

### `src/providers/gemini.rs` (`GeminiProvider`)
- Upstream: `https://generativelanguage.googleapis.com`.
- Key failover across `grandkeep-aiza-key-1` and `grandkeep-aiza-key-2` on `429` / `5xx` (passed via `x-goog-api-key`, never logged).
- Paths:
  - OpenAI-compat chat/embeddings passthrough (`/v1beta/openai/...`) with optional `cachedContent` Context Caching field passthrough.
  - Native image generation via `POST /v1beta/models/{model}:generateContent` (`responseModalities: ["TEXT", "IMAGE"]`).
- **Health Probe:** Zero-token `GET /v1beta/models` only (never runs paid chat canary).

### `src/providers/openai_compat.rs` (`OpenAiCompatProvider`)
- **Dual `reqwest::Client` Architecture:**
  - `sync_client`: bounded total timeout (e.g., 60s) for `models`, `embeddings`, non-streaming `chat`, `images`.
  - `stream_client`: **no total request timeout** (since `reqwest` lacks native idle timeouts and total timeouts kill long agent responses); instead wraps each `stream.next()` in **`tokio::time::timeout(Duration::from_secs(60), ...)`** per-chunk idle timeout.
- **SSE Passthrough:** Streams raw upstream bytes directly through `sse_response()` (Slice 3) without deserializing and re-serializing JSON chunks.
- **1-Token Local Chat Canary (`probe_local_chat_canary`):**
  - Runs on boot and periodic interval **only** for local/untrusted `OpenAiCompat` tiers (`127.0.0.1:8081`, tunneled WSL `llama.cpp`).
  - Probes `/health`, `/v1/models`, and a strict-timeout `max_tokens: 1` chat completion.
  - If a tier rejects chat or answers embeddings-only, transitions its health to `Quarantined` for chat routes (preventing poisoned junk responses) while retrying with backoff.
- Supports routing either over `DirectHttp` (`local`/Tailscale) or via `Dispatcher` / `WorkerTunnel` (`cloud`).

### `src/providers/mock.rs` (`MockProvider`)
- Configurable scripted responses: deterministic chunks, simulated `429`/`5xx`, chunk stall (>60s under paused tokio time), and embeddings-only canary failure simulation.

### `src/dispatch/registry.rs` & `src/dispatch/mod.rs`
```rust
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum NodeTransport {
    DirectHttp { base_url: String },
    OutboundWs { conn_id: String },
}
```
- **`NodeRegistry`:**
  - Holds `DashMap<String, Arc<NodeHandle>>` + `NodeRepo` (`Store`) for Cloud Run restart survival.
  - Each `NodeHandle` owns `NodeInfo`, `NodeTransport`, `Arc<tokio::sync::Semaphore>` (per-node concurrency cap, avoiding SREVAR's unbounded/blocking mutex), and `last_seen_at`.
  - Exposes sanitized `public_capabilities()` (never exposes `DirectHttp` private LAN `10.0.0.x` / `192.168.x` addresses).
- **`Dispatcher::forward(node_id, req: DispatchRequest) -> Result<DispatchResponse, RouterError>`:**
  - Looks up `Arc<NodeHandle>` directly in `DashMap` (no actor mailbox wait), acquires per-node `Semaphore` permit inside a spawned task (`tokio::spawn`), and executes via `DirectHttp` or Slice 6's `WorkerTunnelHub` (or HTTP long-poll fallback).
  - **Protocol Fixes:** Never attaches a JSON body to `GET`/`HEAD` forwards; strips caller hub `Authorization` headers before forwarding (substituting scoped downstream node/servant tokens); maps transport failures to typed `RouterError`.

---

## 4. Actionable Coding Tasks (In Order)
1. Implement `src/providers/mod.rs` (`ProviderCaps`, `ProviderBackend` enum, `ModelRegistry` with explicit-model `404`).
2. Implement `src/providers/tier.rs` (`TierRouter`, key-pool failover, `CircuitBreaker`, `StreamAccumulator`).
3. Implement `src/providers/gemini.rs` (dual-key failover, native `:generateContent` image gen, `cachedContent`, zero-token `/v1beta/models` probe).
4. Implement `src/providers/openai_compat.rs` (no-total-timeout stream client + 60s per-chunk idle timeout, zero-remarshal SSE, 1-token local chat canary).
5. Implement `src/providers/mock.rs` and feature-gated Phase 2 shells `src/providers/vertex.rs` (`vertex`) & `src/providers/comfy.rs` (`comfy`).
6. Implement `src/dispatch/registry.rs` (`DashMap` + `NodeRepo` + `Semaphore`) and `src/dispatch/mod.rs` (`tokio::spawn` forwarding, zero `GET` bodies, `RouterError`).

---

## 5. Verification Gate
- **Explicit Model & Canary Test:** Omitting `model` or passing `router` when unconfigured returns `404` + valid list; `MockProvider` failing 1-token chat canary transitions to `Quarantined` and stops receiving chat traffic.
- **Key Failover & Stream Timeout Test:** `MockProvider` returning `429` on key-1 transparently fails over to key-2 and updates `StreamAccumulator`; stalled chunk >60s (under `tokio::time::pause()`) returns `RouterError::UpstreamTimeout`.
- **Non-Blocking Dispatch Test:** Dispatching to a slow/hung `node-a` (10s delay) does not block concurrent dispatches to `node-b` (`< 50ms`); `GET` forward sends empty body.
