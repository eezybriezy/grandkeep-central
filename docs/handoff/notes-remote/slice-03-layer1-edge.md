# Slice 3 (Layer 1) — Public Edge, Wire Transport & 10s `SIGTERM` Drain

**Architectural Layer:** Layer 1 — Public Edge & Wire Transport (`brie-informative.md Layer 1`, `01-cloud-run.md`, `09-auth-matrix.md §4`)  
**Depends On:** Slice 0 (`config`, `telemetry`, `error`), Slice 2 (`auth` routes & middleware)  
**Unlocks:** Slice 4 (`Provider` streaming & `Dispatcher`), Slice 5 (`protocols`), Slice 6 (`/ws/worker`, `/transfer/*`, `/worker/poll`)

---

## 1. Planned Modules
- `src/edge/mod.rs` — `AppState`, top-level `build_router()`, `serve(settings, state, shutdown)` listener & HTTP/2 config.
- `src/edge/probes.rs` — `GET /healthz`, `GET /readyz`, `GET /version`.
- `src/edge/limits.rs` — Per-route `DefaultBodyLimit` / `RequestBodyLimitLayer`, `x-request-id`, tracing, CORS.
- `src/edge/sse.rs` — `sse_response()` wrapper injecting Cloud Run keepalive comments (`: keepalive\n\n`) and proxy headers.
- `src/edge/shutdown.rs` — `ShutdownCoordinator` (`AtomicBool` readiness, `CancellationToken` for long-polls, WS `Close(1001)` broadcast, 8s HTTP drain).

---

## 2. Capabilities Provided
1. **Profile-Aware HTTP/2 Ingress:** Binds `0.0.0.0:${PORT:-8080}` with end-to-end HTTP/2 on Cloud Run, `127.0.0.1:8790` locally, and `0.0.0.0:8080` on GCE VM.
2. **GFE/NAT-Safe Long Streams:** Prevents proxy buffering and silent idle drops during long Gemini thinking pauses via `15s` SSE `: keepalive` heartbeats.
3. **Bounded Payloads:** Enforces `2 MiB` on control/webhook/MCP/A2A routes and `10 MiB` on `/v1/*` multimodal routes while leaving `/transfer/*` unbuffered & stream-budgeted.
4. **Zero-Drop Cloud Run `SIGTERM` Exit:** Completes readiness flip, long-poll abort, WS `Close(1001)`, and in-flight HTTP drain inside 8s (before Cloud Run's 10s `SIGKILL`).

---

## 3. Exact Types, Contracts & Functions

### `src/edge/probes.rs`
- **`GET /healthz`:** Always `200 OK` (`{"status":"ok"}`) while the process is alive (public, unauthenticated).
- **`GET /readyz`:** Reads `ShutdownCoordinator::is_ready()` (`AtomicBool`):
  - Normal: `200 OK` (`{"status":"ready","profile":"..."}`).
  - After `SIGTERM`/`SIGINT`: immediately `503 Service Unavailable` (`{"status":"draining"}`).
- **`GET /version`:** Returns `BuildInfo` (`name`, `version`, `rust_version`, `profile`, `mcp_protocol: "2025-03-26"`, `git_sha`) — zero secrets.

### `src/edge/limits.rs`
- Route-scoped body size limits:
  - Control/Protocol group (`/auth/*`, `/a2a`, `/mcp`, `/api/webhooks/github`, `/api/inbox*`, `/nodes*`, `/dispatch`): **`2 * 1024 * 1024` (2 MiB)**.
  - LLM multimodal group (`/v1/*`): **`10 * 1024 * 1024` (10 MiB)**.
  - File streaming group (`/transfer/{node_id}`, `/transfer/fleet`): `DefaultBodyLimit::disable()` with explicit streaming frame/byte budget in Slice 6 (so large files never buffer in RAM or hit JSON caps).
- Middleware stack (`tower_http`):
  - `SetRequestIdLayer` / `PropagateRequestIdLayer` (`x-request-id`).
  - `TraceLayer` logging method, path, status, latency, and `request_id` (redacting `Authorization` and `Sec-WebSocket-Protocol`).
  - `CorsLayer` configured from `settings.allowed_origins` (for browser ACP workbench).

### `src/edge/sse.rs`
- `pub fn sse_response<S>(stream: S) -> axum::response::Response`:
  - Merges the caller's `S: Stream<Item = Result<axum::response::sse::Event, Infallible>> + Send + 'static` with a `tokio::time::interval(Duration::from_secs(15))` ticker emitting `Event::default().comment("keepalive")` (`: keepalive\n\n`).
  - Sets explicit response headers:
    - `Content-Type: text/event-stream; charset=utf-8`
    - `Cache-Control: no-cache`
    - `X-Accel-Buffering: no`
  - Terminates cleanly when `ShutdownCoordinator::shutdown_token()` cancels or the upstream stream ends.

### `src/edge/shutdown.rs`
```rust
#[derive(Clone)]
pub struct ShutdownCoordinator {
    ready: Arc<AtomicBool>,
    long_poll_cancel: CancellationToken,
    ws_close_tx: broadcast::Sender<WsShutdownNotice>,
    drain_budget: Duration, // 8s on Cloud Run (before 10s SIGKILL)
}
```
- **Signal Sequence on `SIGTERM` / `SIGINT`:**
  1. Store `ready = false` immediately (`/readyz` flips to `503`).
  2. Call `long_poll_cancel.cancel()` immediately so pending `/api/inbox` waits, `/mcp` GET SSE streams, and `/worker/poll` long-polls abort right away instead of burning the 8s drain budget (`T5b` in `09-auth-matrix.md`).
  3. Send `WsShutdownNotice::GoingAway` (`CloseFrame { code: 1001, reason: "server draining" }`) to every active `/ws/acp` and `/ws/worker` connection so clients reconnect to a warm Cloud Run revision.
  4. Trigger Axum `with_graceful_shutdown` wrapped in `tokio::time::timeout(Duration::from_secs(8), ...)` so in-flight HTTP requests complete within the Cloud Run 10s window.

---

## 4. Actionable Coding Tasks (In Order)
1. Implement `src/edge/shutdown.rs` (`ShutdownCoordinator`, `tokio::signal` UNIX `SIGTERM` + `SIGINT` listener, WS broadcast channel, long-poll `CancellationToken`).
2. Implement `src/edge/probes.rs` (`/healthz`, `/readyz`, `/version`).
3. Implement `src/edge/sse.rs` (15s `: keepalive` interleaving, `Cache-Control: no-cache`, `X-Accel-Buffering: no`).
4. Implement `src/edge/limits.rs` (per-route body limits, request ID propagation, redacted trace middleware).
5. Implement `src/edge/mod.rs` (`build_router`, TCP bind + HTTP/2 `axum::serve` with graceful shutdown).

---

## 5. Verification Gate
- **Drain test (`tests/edge_shutdown.rs`):**
  1. Boot router with an active mock long-poll handler subscribed to `long_poll_cancel` and an active WS client.
  2. Trigger `ShutdownCoordinator::trigger_shutdown()`.
  3. Assert `GET /readyz` returns `503` immediately (`< 50ms`), the long-poll handler aborts immediately, the WS client receives `Close(1001)`, and `serve()` finishes inside `< 8s`.
- **Body limit test:** Assert `2 MiB + 1B` payload to `/a2a` returns `413 Payload Too Large`, while `5 MiB` payload to `/v1/chat/completions` passes the edge layer.
- **SSE header test:** Assert `Cache-Control: no-cache`, `X-Accel-Buffering: no`, and `: keepalive` emission during a 16s silent test stream (using `tokio::time::pause()`).
