# Slice 8 — Conformance Gate, Containerization & Live WAN Cutover

**Architectural Layer:** Verification, Packaging & Rollout (`07-joint-blueprint.md §6`, `08-gcp-inclusion.md §4`, `01-cloud-run.md`, `11-boot-profiles.md`)  
**Depends On:** Slices 0–7 complete and passing unit/integration suites  
**Goal:** Zero public cloud exposure until every conformance suite passes; native Linux container build pushed privately to Artifact Registry; 9-step WAN round-trip gate before post-cutover cleanup.

---

## 1. Planned Deliverables
- `tests/store_conformance.rs` — Shared `Store` parity suite (`RedbStore` + `FsStore` emulator/live).
- `tests/auth_matrix.rs` — Complete Auth Matrix & concurrent `Store::take` race suite.
- `tests/protocols_and_routing.rs` — `MockProvider` failover/canary, A2A/MCP/ACP/webhook wire fixtures, `/ws/worker` + `/transfer/*`, and 8s `SIGTERM` drain tests.
- `scripts/verify-conformance.sh` — Single repeatable local + pre-deploy CI gate.
- `Dockerfile` & `.dockerignore` — Multi-stage pure-Rust static/distroless build (`~15–25 MB`, zero shell, non-root).
- `scripts/wan-smoke-test.sh` — 9-step end-to-end WAN smoke suite (`Remote Linux Box -> Cloud Run -> Local PC/WSL`).

---

## 2. Pre-Host Zero-Exposure Build & Conformance Gate

1. **Offline CI Gate (Zero GCP Exposure Required):**
   - `cargo fmt --check`
   - `cargo clippy --all-targets --all-features -- -D warnings`
   - `cargo test --all-features` (runs `RedbStore` parity, `AuthMatrix`, `MockProvider` failover & `:8081` canary quarantine, A2A/MCP/ACP fixtures, `/ws/worker` mux + `/transfer/*`, `RingSandbox` & `WakeSleepDaemon` loopback, and `SIGTERM` drain).
2. **Private GCP Parity Gate (`GRAND_LIVE_GCP_TEST=1`, still 0 Cloud Run services / 0 GCE VMs):**
   - Mints short-lived token (`TOKEN=$(gcloud auth print-access-token)`) in memory and fetches test config from Secret Manager in RAM.
   - Runs `tests/store_conformance.rs` against live `Firestore (default)` (`projects/grandkeep-hosted/databases/(default)`) using an isolated test key prefix, then deletes test docs (`sweep_expired`/cleanup) to stay well within the 20k/day Always Free quota.
   - Runs `swarm-wake` `ping`/`pong` round-trip (`swarm-wake-remote` <-> `swarm-wake-local`) filtering `attributes.from` and `attributes.kind`.

---

## 3. Native Linux Container Build & Private Artifact Registry Push

Built natively on this remote Ubuntu `x86_64` VM (`clang` + `mold` / `x86_64-unknown-linux-musl`) so there is zero Windows cross-compilation friction:
- **Multi-Stage `Dockerfile`:**
  - **Builder:** `rust:1.100.1-slim` (or Alpine `musl`), installing `clang`/`mold`/`musl-tools`, compiling `cargo build --release --locked` (producing a single ~15–25 MB static/distroless binary using `[profile.release]` `opt-level = "z"`, `lto = "thin"`, `codegen-units = 1`, `strip = "symbols"`, `panic = "abort"`).
  - **Runtime:** `gcr.io/distroless/static-debian12:nonroot` (for `musl`) or `gcr.io/distroless/cc-debian12:nonroot` — zero shell, zero `.env` files, pure `rustls` roots baked in.
  - **Entrypoint:** `["/usr/local/bin/grandkeep-server"]` (profile passed via `GRAND_PROFILE=cloud` or Cloud Run args).
- **Private Registry Target:**
  - `gcloud auth configure-docker us-central1-docker.pkg.dev --quiet`
  - Push to `us-central1-docker.pkg.dev/grandkeep-hosted/swarm/unified-server:<git-sha>` (fits inside Artifact Registry's `0.5 GB` Always Free tier).

---

## 4. Staged Rollout & 9-Step Live WAN Smoke Gate

### Rollout Sequence (`07-joint-blueprint.md §6`)
1. **Stage 1 (`--profile local`):** Boot locally on PC/WSL (`127.0.0.1:8790` + `RedbStore` + `WakeSleepDaemon` pulling `swarm-wake-local` + Secret Manager RAM fetch). Verify local `llama.cpp` 1-token canary and `RingSandbox` execution.
2. **Stage 2 (`--profile cloud` on Cloud Run `us-central1`):**
   - Deploy `unified-server` in `us-central1` with `--use-http2`, `--max-instances=1` (required while `/ws/worker` or stateful MCP SSE is active and preserves scale-to-zero), `--cpu-throttling`, `--min-instances=0`, and Secret Manager `--set-secrets` bindings:
     - `GRAND_V1_GATEWAY_KEY=swarm-v1-gateway-key:latest`
     - `GRAND_WEBHOOK_HMAC=swarm-webhook-hmac:latest`
     - `GRAND_SREVAR_TOKEN=swarm-srevar-token:latest`
     - `GRAND_CLOUD_RELAY_TOKEN=swarm-cloud-relay-token:latest`
     - `GRAND_GEMINI_KEYS=grandkeep-aiza-key-1:latest,...`
   - Run Cloud Run Service Account with least-privilege IAM (`datastore.user`, `pubsub.publisher`, `pubsub.subscriber` scoped to `swarm-wake-*`, `secretmanager.secretAccessor` per secret).
3. **Stage 3 (`--profile vm` on Always Free `e2-micro`, Optional):** Deploy *only* if 24/7 persistent `/ws/worker` or >60m stateful MCP SSE sessions become necessary (hub-only, 1 GB RAM, no `llama.cpp`/`ComfyUI`/`cargo`).

### 9-Step Live WAN Smoke Test (`Remote Linux Box -> Cloud Run -> Local PC/WSL`)
Execute sequentially via `scripts/wan-smoke-test.sh` (all 9 must pass):
1. `GET /healthz` -> `200 OK`.
2. `GET /version` -> `200 OK` (`profile == "cloud"`, `mcp_protocol == "2025-03-26"`).
3. `POST /auth/token` (using bootstrap cred in memory) -> receives `<=15m` `vault-oauth` token with `kid`.
4. `POST /auth/ws-ticket` -> receives 30s single-use ticket.
5. **WS Single-Use Assertion:** `GET /ws/worker` (or `/ws/acp`) upgrade succeeds once; **second upgrade attempt with the exact same ticket returns `401`**.
6. `GET /v1/models` -> returns valid explicit models (and `POST /v1/chat/completions` with unknown model returns `404` + valid list).
7. `POST /dispatch` (and `PUT`/`GET /transfer/{node_id}`) -> wakes local PC via `swarm-wake` if sleeping, executes via `/ws/worker` tunnel, verifies SHA-256 round-trip, and returns result to Remote Linux Box.
8. **GitHub Webhook Replay Guard:** Send valid signed webhook -> `200`; resend exact same `X-GitHub-Delivery` after `done` -> dropped as duplicate replay.
9. **Cloud Run Drain Verification:** Trigger revision swap / `SIGTERM` -> `/readyz` flips to `503` immediately, pending long-polls abort, active WS receives `Close(1001)`, and process drains cleanly `< 8s`.

---

## 5. Post-Cutover Hygiene (Only After Stage 2 + 9-Step WAN Smoke Pass)
1. Scrub/rotate real credentials currently sitting on disk in legacy `v1-gateway/secrets.env` (verify Secret Manager versions match first).
2. Verify direct Cloud Run `/api/webhooks/github` is handling deliveries, then retire `a2a-relay/relay.mjs` (`smee.io`) and remove `STUDIO_COOKIE` from `a2a-relay/relay.env` & local vault.
3. Clean temporary staging objects from `gs://grandkeep-hosted-temp-junk/` once keepers are archived.
