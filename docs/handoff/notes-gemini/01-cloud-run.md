# Cloud Run (`run.googleapis.com`)

**Status on `grandkeep-hosted`:** Enabled (0 services deployed)  
**Target Region:** `us-central1` (co-located with Firestore `(default)` and `grandkeep-hosted-temp-junk` for zero cross-region egress and Always Free alignment)  
**Artifact Registry Repos:** `swarm` and `agent-images` (both `DOCKER`)

## Unified Rust Binary — Cloud Run Requirements
1. **Bind & Port:** Read `PORT` env var (default `8080`), bind `0.0.0.0:${PORT}` (fixes `v1-gateway`'s `127.0.0.1:8090`).
2. **Container Image:** Multi-stage `Dockerfile` compiling a static/musl or slim Debian Rust binary (`~15–30 MB` image, easily fits in Artifact Registry's `0.5 GB` Always Free tier). Push to `us-central1-docker.pkg.dev/grandkeep-hosted/swarm/<image>` (or `agent-images`).
3. **Secrets Injection:** Mount Secret Manager secrets at deploy time via `--set-secrets` (no `.env` files in the image).
4. **Stateless Instances:** Persist `nodes`, `a2a_tasks`, `acp_sessions`, and `review_inbox` in **Firestore `(default)`** (`us-central1`, `FREE_TIER: True`) instead of in-memory `HashMap`s or `data/review-inbox.json`.
5. **WebSocket Timeout & Billing Catch (`/ws/acp` & `/ws/worker`):**
   - Cloud Run enforces a max 60m request timeout AND **10s `SIGTERM`→`SIGKILL` shutdown grace** (flip `/readyz` to `503`, cancel long-polls, send WS `Close(1001)`).
   - **Critical Cost Catch:** A 24/7 persistent outbound `/ws/worker` socket holds a Cloud Run instance active 730 hrs/mo, exceeding the 180k vCPU-s/mo Always Free tier (~50–200 hrs/mo). For \$0/mo post-trial: either **(a)** use **Pub/Sub pull** (10 GB/mo Always Free) on the PC/WSL worker + on-demand WS wake only during active sessions, or **(b)** run the always-on WS hub on an **Always Free `e2-micro` GCE VM** in `us-central1`.
6. **Streaming & Body Limits:**
   - Deploy Cloud Run with **HTTP/2 end-to-end**; emit `Cache-Control: no-cache`, `X-Accel-Buffering: no`, and SSE `: keepalive\n\n` every 15–20s (prevents GFE/NAT drops during Gemini thinking pauses).
   - Enforce per-route Axum body limits (2 MiB webhooks/MCP/A2A, 10 MiB `/v1` multimodal; persisted records capped at 900 KiB for Firestore).
7. **Always Free Headroom:** 2M requests + 180k vCPU-s + 360k GiB-s/month free; scale-to-zero Rust binary stays ~\$0/mo when idle workers don't pin an open WS 24/7.

## Superseded / Excluded from Cloud Run
- **`a2a-relay/relay.mjs`:** Superseded by direct Cloud Run `/api/webhooks/github`.
- **`cherry-studio-relay-server`:** Single-owner WS rendezvous (keep on GCE VM or CF DO if needed).
- **`grandlink`:** Local Windows stdio MCP + `redb` + OS PIDs.
- **`rust-servant` / `llama.cpp` / `ComfyUI`:** Stay on local PCs/WSL; connect outbound to Cloud Run.
