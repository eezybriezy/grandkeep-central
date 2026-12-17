# Slice 6 (Layer 5) — NAT Traversal Bridge & `/transfer/*` Direct File Streaming

**Architectural Layer:** Layer 5 — Cloud-to-Local NAT Traversal Bridge (`07-joint-blueprint.md §5`, `08-gcp-inclusion.md §1`, `brie-informative.md Layer 5`, `10-protocol-routing.md §6`)  
**Depends On:** Slice 2 (`Auth`), Slice 3 (`Edge` + `ShutdownCoordinator`), Slice 4 (`NodeRegistry` + `Dispatcher`), Slice 5 (`A2a`/`Mcp`/`Inbox` hooks)  
**Unlocks:** Slice 7 (`WakeSleepDaemon` & remote disk/toolchain control)

---

## 1. Planned Modules & Cargo Features
- `src/bridge/mod.rs` — `BridgeState` wiring `PubSubWakeBus`, `WorkerTunnelHub`, `TransferRouter`, and `LongPollBroker`.
- `src/bridge/pubsub_wake.rs` — Pure REST v1 GCP Pub/Sub client (`swarm-wake` publish + `swarm-wake-{local,remote}` pull, attribute filter, `messageId` LRU dedupe, `modifyAckDeadline`).
- `src/bridge/frames.rs` — Explicit multiplexed `TunnelFrame` binary/JSON codec (`OpenStream`, `ResponseHead`, `DataChunk`, `WindowUpdate`, `CancelStream`, `TrailerSha256`, `Ping/Pong`).
- `src/bridge/tunnel.rs` (`#[cfg(feature = "worker-tunnel")]`) — `GET /ws/worker` hub multiplexer, per-stream backpressure, **~15m Cloud Run idle-close**, 24/7 `vm` keepalive.
- `src/bridge/transfer.rs` — Direct seat-to-seat streaming routes `GET|PUT|POST /transfer/{node_id}` & `POST /transfer/fleet` (`64 KiB` chunked streams over `/ws/worker`).
- `src/bridge/longpoll.rs` — HTTP long-poll worker fallback (`POST /worker/poll`, `POST /worker/respond/{stream_id}`) wired to `ShutdownCoordinator::long_poll_cancel`.

---

## 2. Capabilities Provided
1. **Zero-Open-Port Home Connectivity:** Local PCs/WSL and remote Unix seats communicate outbound-only over HTTPS (`443`) via GCP Pub/Sub + `/ws/worker`.
2. **\$0-Idle Cloud Run Scaling:** Idle workers listen on `swarm-wake` Pub/Sub (10 GB/mo Always Free) with Cloud Run at 0 instances; active `/ws/worker` sockets on `--profile cloud` idle-close after ~15m to prevent 730h/mo WS billing.
3. **Real-Time Disk & Fleet File Streaming (`/transfer/*`):** Any seat (remote Linux AGY, local PC, etc.) streams files directly to/from online worker disks or fans out across a fleet over `/ws/worker`, bypassing `2 MiB`/`10 MiB` JSON body caps and eliminating TUN/VPN/LocalSend multicast (keeping `gs://grandkeep-hosted-temp-junk` strictly for offline/async drops).
4. **Resilient HTTP Fallback:** Workers behind WS-blocking proxies seamlessly fall back to long-polling without hanging Cloud Run `SIGTERM` drains.

---

## 3. Exact Types, Contracts & Functions

### `src/bridge/pubsub_wake.rs` (`PubSubWakeBus`)
- Uses `reqwest` + `AdcTokenProvider` against `https://pubsub.googleapis.com/v1`:
  - Topic: `projects/{project}/topics/swarm-wake`.
  - Subscriptions: `swarm-wake-local` (Windows/WSL PCs) and `swarm-wake-remote` (remote Unix seats).
- `publish_wake(from, kind, target_node, payload)`:
  - Attaches repeated attributes (`from`, `kind`, `target_node`) + base64 JSON message.
- `pull_and_filter(sub_name, my_role, max_messages, wait_timeout)`:
  - **Fan-out filtering (`08-gcp-inclusion.md` catch):** Because `swarm-wake` broadcasts to all subscriptions, filters on `attributes.from != my_role` and `target_node` match, dedupes `messageId` in a bounded LRU cache (at-least-once delivery), calls `modifyAckDeadline` if handler duration nears 30s, and calls `:acknowledge` **only after** handling completes.

### `src/bridge/frames.rs` (`TunnelFrame` Mux Codec)
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum StreamKind {
    HttpDispatch,
    LlmProxy,
    FileTransfer,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum TunnelFrame {
    OpenStream {
        stream_id: u64,
        kind: StreamKind,
        method: String,
        path: String,
        headers: Vec<(String, String)>,
        timeout_ms: u64,
        transfer_meta: Option<TransferMeta>,
    },
    ResponseHead {
        stream_id: u64,
        status: u16,
        headers: Vec<(String, String)>,
    },
    DataChunk {
        stream_id: u64,
        seq: u64,
        #[serde(with = "base64_or_bytes")] // binary WS frames preferred: [stream_id(8B)][kind(1B)][payload]
        data: bytes::Bytes,
        eof: bool,
    },
    WindowUpdate {
        stream_id: u64,
        credit_bytes: u32,
    },
    TrailerSha256 {
        stream_id: u64,
        sha256_hex: String,
        total_bytes: u64,
    },
    CancelStream {
        stream_id: u64,
        reason: String,
    },
    Ping { ts_ms: u64 },
    Pong { ts_ms: u64 },
}
```
- **Wire Optimization:** Encode control frames as JSON/compact binary tag and `DataChunk` payloads directly inside Tungstenite `Message::Binary` frames (`[u64 stream_id][u8 frame_type][u64 seq][u8 flags][raw bytes]`) so `64 KiB` file/SSE chunks avoid base64 inflation.
- **Backpressure:** Each stream starts with an explicit byte/frame credit window (e.g., `1 MiB` = 16 × `64 KiB` chunks); senders pause cleanly until `WindowUpdate` credits arrive, preventing slow consumers from OOMing the hub.

### `src/bridge/tunnel.rs` (`GET /ws/worker` Hub)
- Redeems single-use WS ticket (`Aud::Worker`, absent `Origin` permitted for Rust `tungstenite`).
- Registers `NodeTransport::OutboundWs { conn_id }` in `NodeRegistry` (`DashMap`) and persists node presence in `NodeRepo`.
- **Cloud Cost Guard (`ws_idle_close`):**
  - Tracks `last_stream_activity` on every tunnel connection.
  - On `--profile cloud`: if `active_streams == 0` for `settings.ws_idle_close` (default `900s` / ~15m), emits `Close(1000, "idle close — wake via Pub/Sub")` and deregisters `OutboundWs` so Cloud Run scales to 0.
  - On `--profile vm`: disables idle close and sends periodic `Ping` heartbeats.
- On `ShutdownCoordinator` `SIGTERM`, sends `Close(1001)` immediately so workers reconnect to a healthy revision.

### `src/bridge/transfer.rs` (`/transfer/{node_id}` & `/transfer/fleet`)
- Auth: `RequireVaultAuth` (`Aud::Dispatch`, scopes `"transfer:read"` or `"transfer:write"`).
- Routes:
  - `GET /transfer/{node_id}?path=<rel_path>`: opens `StreamKind::FileTransfer` down `/ws/worker` (or `DirectHttp` in LAN mode), streams `64 KiB` chunks straight into Axum HTTP streaming body, verifies `TrailerSha256`.
  - `PUT /transfer/{node_id}?path=<rel_path>` (or `POST`): reads Axum request `BodyDataStream` chunk-by-chunk (zero full-file RAM buffering, bypassing `2 MiB`/`10 MiB` JSON limits), computes streaming SHA-256 on the fly, forwards `DataChunk` frames with backpressure, and sends `TrailerSha256` at EOF.
  - `POST /transfer/fleet`: accepts a target list `node_ids` + target relative path, fans out streaming `FileTransfer` tasks across online workers in parallel (`tokio::spawn` per node with bounded concurrency), and returns a per-node NDJSON/JSON summary `{ node_id, status, bytes, sha256 }`.
- **Offline Fallback Rule:** If a target node is offline and `wake_if_offline = true`, triggers `PubSubWakeBus::publish_wake` and awaits bounded worker arrival; if still unreachable, returns typed `503` hinting `gs://grandkeep-hosted-temp-junk` for async handoff.

### `src/bridge/longpoll.rs` (HTTP Long-Poll Fallback)
- `POST /worker/poll` (`aud=worker`, `node_id`): waits up to `30s` (or until `ShutdownCoordinator::long_poll_cancel` fires) for pending `OpenStream` tasks queued for that node, returning JSON batch or `204 No Content`.
- `POST /worker/respond/{stream_id}`: streams worker response chunks back into the waiting `Dispatcher` channel.

---

## 4. Actionable Coding Tasks (In Order)
1. Implement `src/bridge/pubsub_wake.rs` (REST publish, filtered pull, LRU `messageId` dedupe, delayed ack + `modifyAckDeadline`).
2. Implement `src/bridge/frames.rs` (binary/control `TunnelFrame` codec + credit-based window tracking).
3. Implement `src/bridge/tunnel.rs` (`GET /ws/worker` mux hub, `NodeRegistry` registration, 15m cloud idle-close, `Close(1001)` drain).
4. Implement `src/bridge/transfer.rs` (`GET|PUT|POST /transfer/{node_id}` and `POST /transfer/fleet` chunked SHA-256 streaming).
5. Implement `src/bridge/longpoll.rs` (`POST /worker/poll`, `POST /worker/respond/{stream_id}` with `ShutdownCoordinator` cancel) and connect `OutboundWs` transport inside Slice 4's `Dispatcher`.

---

## 5. Verification Gate
- **Mux & Backpressure Test:** Two concurrent `HttpDispatch` streams + one `16 MiB` `FileTransfer` stream share one mock `/ws/worker` socket; slow reader throttles via `WindowUpdate` without dropping control/heartbeat frames; canceling one stream leaves others intact.
- **File Transfer Integrity Test:** `PUT /transfer/pc-1` + `GET /transfer/pc-1` streams `> 12 MiB` (exceeding the `10 MiB` JSON limit) across a loopback WS tunnel with exact byte and SHA-256 match.
- **Cloud Idle-Close Test:** Under `Profile::Cloud` + `tokio::time::pause()`, an idle `/ws/worker` closes cleanly after 15m; under `Profile::Vm`, it remains open.
- **Long-Poll Cancel Test:** Triggering `SIGTERM` aborts pending `/worker/poll` in `< 50ms`.
