# System Topology & Pre-Host Unification

## Chosen Target Architecture
```
[GitHub / Clients / Mobile]
   │
   ├──(HTTPS / SSE / WS)──▶ [Cloud Run (us-central1): Unified Rust Binary]
   │                         ├─ /v1/* (from v1-gateway + Bifrost shapes) -> Gemini (grandkeep-aiza-1/2), Vertex, etc.
   │                         ├─ /a2a & /.well-known/agent.json (from SREVAR + studio-a2a-hook)
   │                         ├─ /mcp (from SREVAR Streamable HTTP MCP)
   │                         ├─ /ws/acp (from studio-a2a-hook ACP WebSocket)
   │                         ├─ /api/webhooks/github + /api/inbox* (from studio-a2a-hook, HMAC via swarm-webhook-hmac)
   │                         ├─ /nodes/* & /dispatch (from SREVAR, non-blocking + vault-oauth auth)
   │                         └─ State: Firestore (default, us-central1, FREE_TIER) + Secret Manager
   │
   └──(Outbound WS / Tunnel)──▶ [Local PCs / WSL]
                                 ├─ WSL llama.cpp (puppeteered model inference)
                                 ├─ rust-servant (:8788, full Rust toolchain + big disk)
                                 └─ grandlink-bridge.exe (local Windows stdio MCP + redb)
```

## Pre-Host Rust Binary Unification Checklist
1. **Single Binary, Dual Profile (`--profile cloud` vs `--profile local`):**
   - Resolves the Cloud Run-first vs Local-first split from SubQ `comparison.md`: same Rust exe runs as the Cloud Run hub (`0.0.0.0:${PORT:-8080}`, Firestore, Secret Manager) **or** as the local PC/WSL node (`redb`, ring sandbox executor, outbound WS/tunnel to cloud hub).
   - Add unauthenticated `GET /healthz` and `GET /readyz` (`503 draining` on `SIGTERM`).
2. **Auth (`vault-oauth` + Secret Manager):**
   - Upgrade `vault-oauth` to constant-time signature verification + UUID `jti` + replay cache + `zeroize`.
   - Protect `/v1/*` (`swarm-v1-gateway-key`), `/nodes/*` & `/dispatch` (`swarm-srevar-token` / `vault-oauth` scoped tokens), `/ws/acp` & `/a2a` (currently unauthenticated!), `/api/webhooks/github` (`swarm-webhook-hmac`).
   - Drop `acp-bridge.mjs` permission auto-grant (require explicit policy or human approval).
3. **Actor / Dispatch Fixes (`SREVAR`):**
   - Move `forward_request` out of `SwarmRouter::handle` (`tokio::spawn`) so a slow node never blocks the actor mailbox; don't send JSON bodies on `GET` dispatches; replace stringly-typed JSON-RPC error mapping.
   - Back `nodes` registry with a `Store` trait (`Firestore` in cloud, `redb` locally).
4. **Model & Image Routing (`v1-gateway` + `bifrost` lessons):**
   - **Require explicit `model`** (drop silent `router` default—SubQ caught that `127.0.0.1:8081` was a poisoned 4B Qwen `--embeddings` server feeding junk into sessions!).
   - Add upstream timeouts (per-chunk idle timeout for streams, no full-body re-marshal on SSE), Bifrost-style streaming accumulator keyed by request ID, and fail-loud config schema.
   - Route `/v1/chat/completions`, `/v1/embeddings`, `/v1/images/generations` to `generativelanguage.googleapis.com` (`grandkeep-aiza-key-1`/`2`), Vertex AI, or tunneled WSL `llama.cpp` / `ComfyUI`.
5. **ACP + A2A + Wake-and-Review (`studio-a2a-hook`):**
   - Port `/ws/acp`, `/.well-known/agent-card.json` (plus legacy `agent.json` alias), streaming `/api/a2a` (`message/stream`), and `/api/webhooks/github` → `Store` trait (`a2a_tasks`, `acp_sessions`, `review_inbox`).
6. **Container & Deploy:**
   - Multi-stage `Dockerfile` → push to `us-central1-docker.pkg.dev/grandkeep-hosted/swarm/<app>` → `gcloud run deploy` in `us-central1` with `--set-secrets`.
7. **Patterns Borrowed from `cherry-studio-relay-server` (Optional Upgrades):**
   - Carry WS auth tokens via `Sec-WebSocket-Protocol` (avoids `?token=` URL log leaks on `/ws/acp`).
   - Outbound control WS + one-time `ticket` (`timingSafeEqual`) for NAT-traversing PC/WSL dispatch if not using Tailscale/Cloudflare Tunnel.
   - Separate `/healthz` + `/readyz` (`503 draining` on `SIGTERM`) and byte/frame backpressure budgets.

## Boot Profile Matrix (`--profile cloud | local | vm`)
| Axis | `--profile cloud` (Cloud Run) | `--profile local` (PC / WSL) | `--profile vm` (Optional Free `e2-micro`) |
| :--- | :--- | :--- | :--- |
| **Bind / Net** | `0.0.0.0:${PORT:-8080}`, HTTP/2 | `127.0.0.1:8790` (or LAN) | `0.0.0.0:8080` behind Caddy/Tunnel |
| **Store** | `Firestore` REST v1 (`us-central1`, ADC) | `Redb` (`<data_dir>/state.redb`) | `Redb` or `Firestore` |
| **Secrets** | Cloud Run `--set-secrets` | Boot fetch via `gcloud secrets` into RAM (no `.env` by default) | Metadata ADC + Secret Manager fetch |
| **MCP Mode** | Stateless default (stateful only if `max-instances=1`) | Stateless + stateful SSE | Stateless + stateful SSE |
| **Providers** | `Gemini` (`grandkeep-aiza-1/2`, zero-token `/models` probe), `Vertex` (Ph 2), tunneled `llama.cpp` | Local WSL `llama.cpp` (w/ 1-token chat canary!), `Comfy`, `Gemini` | `Gemini`, `Vertex`, tunneled `llama.cpp` |
| **Execution** | Dispatch to PC/WSL worker (or `play.rust-lang.org` fallback) | Ring sandbox / local Rust toolchain | Dispatch to PC/WSL worker |
| **Worker Link** | Pub/Sub pull wake or session-scoped `/ws/worker` (avoids 24/7 WS billing) | Outbound worker client (`Pub/Sub` pull + on-demand WS / `DirectHttp`) | Persistent 24/7 `/ws/worker` (\$0/mo Always Free VM) |
| **Shutdown** | 8s drain + `Close(1001)` + cancel long-polls (10s `SIGKILL`) | Graceful drain | Graceful drain |

## Build & Live Cross-Network Test Loop (Remote Linux Antigravity)
- **Remote Linux Builder/Tester:** A separate remote Unix-hosted Antigravity instance with `grandkeep-hosted` GCP links handles early Linux Rust builds, container pushes (`us-central1-docker.pkg.dev/grandkeep-hosted/swarm`), and Cloud Run deploys—eliminating Windows→Linux cross-compile friction.
- **Live WAN Round-Trip Verification:**
  - `Remote Linux Box` → `Cloud Run (us-central1)` → `Local PC / WSL (outbound worker / legacy ping target)` → `back to Remote Linux Box`.
  - Validates real WAN TLS, NAT traversal, Secret Manager boot injection, `vault-oauth` token verification, and Firestore persistence across cold starts before cutover.
