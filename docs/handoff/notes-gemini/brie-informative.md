# Brie-Informative: Communication Layers of the Unified Rust Server

This guide breaks the unified Rust server (`grandkeep-hosted`) into its **7 communication layers**—from the public front door down to your local WSL GPUs, Rust toolchain, and storage—so you can clearly visualize and articulate how every piece talks to every other piece.

---

## Visual Overview (All 7 Communication Layers)

```mermaid
flowchart TD
  subgraph L1["Layer 1: Public Edge & Wire Transport"]
    Clients["Clients (OpenAI SDKs, Browsers, GitHub, Remote Linux Box)"]
    Edge["Axum + Tokio Ingress (HTTPS / HTTP2, SSE Keepalive, WS, 10s SIGTERM Drain)"]
    Clients --> Edge
  end

  subgraph L2["Layer 2: Identity, Auth & Secret Plane"]
    SM["GCP Secret Manager (swarm-* & grandkeep-aiza-1/2)"]
    Auth["vault-oauth Middleware (kid, <=15m TTL, Mac::verify_slice)"]
    WSTicket["One-Time WS Ticket (/auth/ws-ticket -> atomic Store::take)"]
    GHAuth["GitHub HMAC-SHA256 + Delivery State (processing/done/failed)"]
    SM --> Auth
    Edge --> Auth
    Edge --> WSTicket
    Edge --> GHAuth
  end

  subgraph L3["Layer 3: Front-Door Protocol Surfaces"]
    V1["/v1/* OpenAI API (chat, embeddings, images)"]
    A2A["/a2a & agent-card.json (send, stream, resubscribe, input-required)"]
    MCP["/mcp (2025-03-26 Stateless Default + Optional SSE)"]
    ACP["/ws/acp (Interactive Workbench + session/load Resume)"]
    Inbox["/api/webhooks/github & /api/inbox*"]
    Auth --> V1
    Auth --> A2A
    Auth --> MCP
    WSTicket --> ACP
    GHAuth --> Inbox
  end

  subgraph L4["Layer 4: Routing, Dispatch & Provider Engine"]
    Prov["Provider Trait (Explicit model required, Circuit Breaker)"]
    Gem["GeminiProvider (grandkeep-aiza-1/2, Failover, Context Cache)"]
    Vert["VertexProvider (Phase 2 via ADC: Imagen/Veo/Grounding)"]
    OAI["OpenAiCompatProvider (60s chunk timeout + Local Chat Canary)"]
    Disp["Non-Blocking Dispatch (DashMap + Per-Node Semaphore)"]
    V1 --> Prov
    A2A --> Prov
    ACP --> Prov
    Inbox --> Prov
    Prov --> Gem
    Prov --> Vert
    Prov --> OAI
    A2A --> Disp
    MCP --> Disp
  end

  subgraph L5["Layer 5: Cloud-to-Local NAT Traversal Bridge"]
    PubSub["GCP Pub/Sub swarm-wake (Outbound Pull, 10 GB/mo Free)"]
    Tunnel["/ws/worker Outbound Tunnel (Dispatch, /transfer/* File Streams, Long-Poll Fallback)"]
    LAN["DirectHttp (Local Profile / Tailscale Fast Path)"]
    Disp --> PubSub
    Disp --> Tunnel
    Disp --> LAN
    OAI --> Tunnel
    OAI --> LAN
  end

  subgraph L6["Layer 6: Execution & Local Compute (PC / WSL)"]
    WakeDaemon["Local Wake/Sleep Daemon (Fleet Lifecycle + Contained Mailbox Model)"]
    Ring["Executor::RingSandbox & rust-servant (Big Disk + Cargo Toolchain)"]
    Llama["WSL llama.cpp & ComfyUI (Local GPUs)"]
    GLink["grandlink-bridge.exe (Local Windows stdio MCP, Separate in v1)"]
    PubSub --> WakeDaemon
    WakeDaemon --> Ring
    WakeDaemon --> Llama
    Tunnel --> Ring
    LAN --> Ring
    Tunnel --> Llama
    LAN --> Llama
  end

  subgraph L7["Layer 7: State, Persistence & Storage"]
    Store["Store Enum (Firestore REST+ADC in Cloud / redb Locally)"]
    GCS["GCS gs://grandkeep-hosted-temp-junk (Ephemeral Machine Handoff)"]
    Drive["Shared Google Drive (Long-Term Human Keepers & Docs)"]
    Auth --> Store
    WSTicket --> Store
    GHAuth --> Store
    A2A --> Store
    ACP --> Store
    Inbox --> Store
    Disp --> Store
    GCS --> Drive
  end
```

---

## Layer-by-Layer Breakdown

### Layer 1 — Public Edge & Wire Transport (How Bytes Reach the Binary)
- **Role:** Single network entry point (`axum` + `tokio`) that normalizes connections for whichever boot profile you run:
  - `--profile cloud` (Cloud Run `us-central1`): `0.0.0.0:${PORT:-8080}` with **HTTP/2 end-to-end**.
  - `--profile local` (PC / WSL): `127.0.0.1:8790` (or LAN).
  - `--profile vm` (optional Always Free `e2-micro`): `0.0.0.0:8080` behind Caddy or Cloudflare Tunnel.
- **Wire Protections:**
  - **Streaming SSE:** Sets `Cache-Control: no-cache`, `X-Accel-Buffering: no`, and sends `: keepalive` every 15–20s so Google's frontend and NAT gateways never drop long Gemini thinking pauses.
  - **Body Caps:** `2 MiB` on webhooks/MCP/A2A; `10 MiB` on `/v1/*` multimodal requests.
  - **Probes & Graceful Shutdown:** Public `/healthz`, `/readyz`, and `/version`. On Cloud Run's `SIGTERM` (10s before `SIGKILL`), it flips `/readyz` to `503`, cancels pending long-polls, sends WebSocket `Close(1001 Going Away)` so clients reconnect cleanly, and drains HTTP within 8s.

---

### Layer 2 — Identity, Auth & Secret Plane (How Trust Works Without `.env` Drift)
- **Role:** Stops credential drift and closes every unauthenticated seam across all front doors.
- **Zero-`.env` Secrets:**
  - Cloud Run injects secrets via `--set-secrets` and calls GCP APIs (Firestore, Pub/Sub, Vertex) via **Metadata Server ADC** (no static GCP keys).
  - Local PCs/WSL fetch secrets directly into zeroized RAM (`Secret`) at boot via `gcloud secrets versions access latest`.
- **Four Clean Auth Paths:**
  1. **Token Exchange (`POST /auth/token`):** Only route that sees the bootstrap secret (`swarm-srevar-token` or Cloud Run IAM OIDC); mints short-lived (`<= 15m`), audience- and scope-bound `vault-oauth` HMAC tokens with mandatory `kid` (supports `SIGNING_KEYS` rotation) and ±60s clock skew.
  2. **API Front Doors (`/mcp`, `/a2a`, `/dispatch`, `/nodes/*`, `/api/inbox*`):** Validated via constant-time `Mac::verify_slice`, random UUID `jti`, and `Store(JtiReplay)` on mutating/sensitive ops.
  3. **WebSocket Upgrade (`POST /auth/ws-ticket` → `/ws/acp`, `/ws/worker`):** Mints a 30s single-use ticket (`ticket:<sha256>`), redeemed atomically with `Store::take` (works across Cloud Run instances and avoids putting static tokens in browser URLs or proxy logs), plus `Origin` checks on browser paths.
  4. **Special Cases:** `/v1/*` keeps an optional, rate-limited static `swarm-v1-gateway-key` fallback so stock OpenAI SDKs work drop-in; GitHub webhooks verify `X-Hub-Signature-256` (`swarm-webhook-hmac`) over raw bytes and track `X-GitHub-Delivery` as `processing | done | failed` so retries work while replays drop.

---

### Layer 3 — Front-Door Protocol Surfaces (What Languages Callers Speak)
- **Role:** Unifies 5 previously scattered repos into clean, spec-compliant endpoints on one server:
  - **OpenAI `/v1/*` (from `v1-gateway` + `bifrost`):** `models`, `chat/completions` (SSE passthrough without re-marshaling), `embeddings`, `images/generations`.
  - **A2A `/a2a` + `/.well-known/agent-card.json` (from `SREVAR` + `studio-a2a-hook`):** Full task lifecycle (`message/send`, `message/stream`, `tasks/get|cancel|resubscribe|list`), client-message-ID idempotency, `input-required` state for human approvals, and `metadata.grandkeep.*`. Public agent card strips private LAN IPs.
  - **MCP `/mcp` (from `SREVAR`):** Pinned to `2025-03-26`; stateless single-POST by default (`202` on notifications), optional stateful `Mcp-Session-Id` SSE when pinned to `max-instances=1` or VM/local.
  - **ACP `/ws/acp` (from `studio-a2a-hook`):** Authenticated interactive coding workbench with persisted `session/load` and `session/list` (12-turn cap) so reconnects survive Cloud Run scale-to-zero. Permission requests **never auto-grant**—they surface as A2A `input-required`.
  - **GitHub Webhooks & Inbox (`/api/webhooks/github`, `/api/inbox*`):** Replaces `a2a-relay/relay.mjs` (`smee.io` + `STUDIO_COOKIE`) with direct HTTPS intake and loop-guarded review passes.

---

### Layer 4 — Routing, Dispatch & Provider Engine (How Decisions Are Made)
- **Role:** Decides *which* model or worker node handles a request—fail-loud, non-blocking, and observable.
- **Model Routing (`Provider` Trait):**
  - **No silent default tier:** Every call must name an explicit `model` (unknown = `404` + valid list).
  - **`GeminiProvider`:** Routes to `generativelanguage.googleapis.com` using `grandkeep-aiza-key-1`/`2` with 429/5xx failover, zero-token `/v1beta/models` probing, native image gen, and `cachedContent` Context Caching passthrough.
  - **`VertexProvider` (Phase 2):** Same trait via Cloud Run ADC for Imagen, Veo, and Grounding.
  - **`OpenAiCompatProvider`:** Proxies to WSL `llama.cpp` or third-party endpoints with a dedicated streaming client (no total read timeout, 60s per-chunk idle timeout) and a **1-token local chat canary** that quarantines misconfigured embeddings-only ports (like the old `8081` bug).
  - **`MockProvider`:** Zero-cost deterministic upstream for testing failover and circuit breakers in CI.
- **Node Dispatch (`SREVAR` Spine, Fixed):**
  - Uses `DashMap<NodeId, Arc<NodeHandle>>` + per-node concurrency semaphores and spawns forwards outside the actor mailbox (eliminating head-of-line blocking), never attaches JSON bodies to `GET`, and maps errors via a typed `RouterError`.

---

### Layer 5 — Cloud-to-Local NAT Traversal Bridge (How Cloud Pokes & Streams to Your PCs)
- **Role:** Connects your hosted hub to your home PCs/WSL **with zero open home firewall ports**, **zero 24/7 Cloud Run WebSocket billing**, and **direct real-time file streaming** across seats.
- **Two-Stage Cloud Bridge:**
  1. **Wake Plane (`GCP Pub/Sub` `swarm-wake`):** Your PCs pull `swarm-wake-local` (and remote Unix pulls `swarm-wake-remote`) outbound over GCP IAM (10 GB/mo Always Free). Cloud Run scales cleanly to **0 instances** when idle.
  2. **Active Tunnel (`/ws/worker` + HTTP Long-Poll Fallback):** When awakened for active work (or 24/7 if using `--profile vm` on an Always Free `e2-micro`), your local PC dials outbound to `/ws/worker` with a one-time WS ticket. Framed multiplexing carries `/dispatch`, A2A, MCP, WSL `llama.cpp` requests, and **chunked `/transfer/{node_id}` / `/transfer/fleet` file streams** (manage local disks from any seat without GCS/Drive hops or TUN/LocalSend multicast) and idle-closes after ~15m on Cloud Run.
- **Local Fast Path:** Under `--profile local` (or Tailscale), `NodeInfo` uses `DirectHttp` directly on LAN.

---

### Layer 6 — Execution & Local Compute (Where Heavy Disk, GPUs, Wake/Sleep & Cargo Live)
- **Role:** Keeps dangerous or heavy compute off the small cloud hub and on your real hardware, while letting remote seats control your local disks and fleet lifecycle.
- **Local Fleet Wake/Sleep Daemon:** A lightweight local daemon (optionally hosting a contained local mailbox model) pulls `swarm-wake` / `/ws/worker` outbound to wake, coordinate, or sleep local fleet nodes and models on demand.
- **`Executor` Trait:**
  - `Executor::None` on `--profile cloud` and `--profile vm` (no local shell in the cloud hub!).
  - `Executor::RingSandbox` / `RustServant` on `--profile local` (WSL ring confinement `operator`/`agent-admin`/`worker`/`swarm`, isolated worktrees, per-session `aud=servant` tokens, full Rust toolchain on your big disk).
- **Local GPUs:** WSL `llama.cpp` and `ComfyUI` run locally and can be puppeteered over Layer 5.
- **Separate in v1:** `grandlink-bridge.exe` remains your local Windows stdio MCP bus until a future native rewrite.

---

### Layer 7 — State, Persistence & Storage (How Memory Survives Restarts)
- **Role:** Clean separation between operational state, temporary machine staging, and long-term human storage.
- **Operational State (`enum Store { Firestore, Redb }`):**
  - Identical API (`get`, `put`, `put_expecting`, `delete`, atomic `take`, `list`, `sweep_expired`) wrapped by typed repos (`NodeRepo`, `TaskRepo`, `SessionRepo`, `InboxRepo`, `ReplayRepo`).
  - Both backends store `{ expires_at (int64), payload_json (string) }` (900 KiB cap, strict key validation) with opaque `Version(String)` (Firestore native `updateTime` over REST v1 + ADC; `redb` monotonic `u64`).
- **Ephemeral Machine Handoff (`GCS`):** `gs://grandkeep-hosted-temp-junk` (`US-CENTRAL1`) for fast staging, junk triage, and remote-Unix ↔ Windows artifact passing, then wiped.
- **Long-Term Human Storage (`Shared Google Drive`):** Human-facing home for cleaned keepers, archives, and design docs.

---

## End-to-End Request & Wake Flow (Sequence View)

```mermaid
sequenceDiagram
  participant Caller as "Client / Remote Unix Box"
  participant Hub as "Unified Rust Hub (Cloud Run)"
  participant Store as "Firestore (default)"
  participant PubSub as "Pub/Sub (swarm-wake)"
  participant PC as "Local PC / WSL Worker"
  participant Gem as "Gemini API (grandkeep-aiza-1/2)"

  Caller->>Hub: POST /auth/token (bootstrap cred)
  Hub-->>Caller: Short-lived vault-oauth token (kid, aud, scope, <=15m)

  alt Cloud LLM Request (/v1/chat/completions or /a2a)
    Caller->>Hub: Authenticated Request (explicit model)
    Hub->>Store: Persist Task / Session (Expect::Absent)
    Hub->>Gem: Stream generateContent / OpenAI-compat (with Context Cache)
    Gem-->>Hub: Chunks (+ 15-20s SSE keepalives)
    Hub-->>Caller: SSE Stream
  else Local PC / WSL Dispatch (Cargo, Ring Sandbox, or WSL llama.cpp)
    Caller->>Hub: POST /dispatch (node_id=desktop-wsl)
    Hub->>PubSub: Publish wake event (swarm-wake)
    PubSub-->>PC: Outbound pull receives wake
    PC->>Hub: POST /auth/ws-ticket -> GET /ws/worker (atomic Store::take)
    Hub->>PC: Multiplexed framed request down /ws/worker
    PC-->>Hub: Streamed execution / llama.cpp output
    Hub-->>Caller: Streamed result (idle WS closes after ~15m)
  end
```
