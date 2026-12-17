# Compute Engine (`compute.googleapis.com`) & Local WSL / Windows

**Status on `grandkeep-hosted`:** Enabled (Free Trial defaults to `0` GPU quota)

## Relevance Criteria
Always-on stateful processes, single-owner WebSocket relays, `ractor`/`tokio` actor meshes, `stdio` MCP subprocesses, local Rust/Cargo execution, and local GPU (`llama.cpp` / `ComfyUI`) bridges.

## Compute Engine (GCE VM) Candidates

### 1. `cherry-studio-relay-server` (`c:\Users\eezyb\Documents\GitHub\cherry-studio-relay-server`)
- **Role:** WebSocket rendezvous + Noise-encrypted binary frame relay (`GET /v1/relay`, `/healthz`, `/readyz`) connecting Cherry Studio Desktop and Mobile.
- **Why GCE VM (or Cloudflare DO):** Single-owner in-memory `targets` / `sessions` / `tickets` (`ownerEpoch` must match on `listen`, `connect`, `attach`). Repo includes `deploy/docker/compose.yml` + Caddy/Cloudflare Tunnel.

### 2. `bifrost` (Optional All-in-One VM Mode)
- If you prefer **SQLite** over Cloud SQL Postgres, or need **`stdio` MCP child processes**, **A2A gRPC** on a second port, **WebRTC ICE/UDP**, or **timeout-free WebSockets**, running `bifrost` on an `e2-small`/`e2-medium` GCE VM with an attached disk avoids all Cloud Run constraints.

### 3. `SREVAR` (`c:\Users\eezyb\Documents\designal-days\SREVAR`)
- **Stack:** Rust (`ractor 0.16.6`, `axum 0.8.9`, `tokio 1.54.2`, `reqwest 0.13.5`) on `0.0.0.0:8790` (`SREVAR_ADDR`).
- **Role:** Actor-based control plane (`SwarmRouter`) exposing `/health`, `/nodes`, `/nodes/register`, `/nodes/{id}`, `/dispatch`, `/a2a` (`/.well-known/agent.json`), `/mcp` (Streamable HTTP: `list_nodes`, `dispatch`).
- **Fit:** Persistent **GCE VM** (over Tailscale/VPN to reach local nodes) or **local LAN** daemon.
- **Known Limitations to Fix in Unification:**
  - Zero authentication on all routes (`dispatch` forwards caller `Authorization`).
  - `SwarmRouter::handle` awaits `forward_request(...).await` (120s timeout) *inside* the actor mailbox, blocking all other messages during slow calls.
  - Purely in-memory `HashMap<String, NodeInfo>`.

## Strictly Local (WSL / Windows Workstation)
- **`grandlink` (`c:\Users\eezyb\Documents\GitHub\grandlink\grandlink-bridge.exe`):** Windows x64 stdio MCP binary (22 tools: pairing, worker pool, dispatch/locks, batch fanout) backed by local `redb` (`state/grandlink.redb`) + JSONL/TOML + OS PID liveness checks. Cannot run on Cloud Run.
- **`a2a-relay/rust-servant.mjs` (`0.0.0.0:8788`):** Spawns local `cargo`/`rustc`/`rustfmt`/`cargo-clippy` in copied/in-place worktrees and registers every 60s with `SREVAR`.
- **`a2a-relay/acp-bridge.mjs`:** Outbound `wss://` ACP client exposing local `fs/*` and `terminal/*`.
- **Local `llama.cpp` (`127.0.0.1:8081`) & `ComfyUI`:** Local GPU inference; connect to cloud via Tailscale/Cloudflare Tunnel or `SREVAR` bridge.
