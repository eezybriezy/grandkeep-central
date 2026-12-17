# Grandkeep Central — Distilled Implementation Slices (Master Index)

**Target Artifact:** `grandkeep-server` (single static Rust binary, Edition 2024 / Resolver 3, pinned `rustc 1.100.1`)  
**Target GCP Project:** `grandkeep-hosted` (`us-central1` — Cloud Run, Firestore `(default)` `FREE_TIER`, Secret Manager, Artifact Registry `swarm`, Pub/Sub `swarm-wake`)  
**Source Authority:** Converged across `notes-gemini/` (`00-index.md` through `08-gcp-inclusion.md`, `brie-informative.md`) and `notes-subq/` (`08-store-trait.md` through `11-boot-profiles.md`, `comparison.md`).

---

## 1. Build Dependency DAG (Bottom-Up Build Order)

While `brie-informative.md` numbers the communication stack top-down (`Layer 1 Edge` -> `Layer 7 Storage`), implementation follows the clean dependency order below so each slice compiles and passes isolated tests before the next layer attaches:

```mermaid
flowchart TD
  S0["Slice 0: Foundation Spine (Config, Secret, Error, Telemetry)"] --> S1["Slice 1: Layer 7 — Unified Store & Typed Repos"]
  S1 --> S2["Slice 2: Layer 2 — Identity, Auth & Secret Plane"]
  S1 --> S3["Slice 3: Layer 1 — Public Edge, Wire Transport & SIGTERM Drain"]
  S2 --> S4["Slice 4: Layer 4 — Routing, Provider Engine & Dispatch"]
  S3 --> S4
  S2 --> S5["Slice 5: Layer 3 — Front-Door Protocol Surfaces"]
  S3 --> S5
  S4 --> S5
  S2 --> S6["Slice 6: Layer 5 — NAT Bridge, /ws/worker & /transfer/*"]
  S3 --> S6
  S4 --> S6
  S5 --> S7["Slice 7: Layer 6 — Local Execution & Wake/Sleep Daemon"]
  S6 --> S7
  S5 --> S8["Slice 8: Conformance Gate, Container & Live WAN Smoke"]
  S7 --> S8
```

---

## 2. Master Slice Matrix

| Build Slice | Architectural Layer (`brie-informative.md`) | Legacy / Reference Sources Absorbed | Planned Modules & Cargo Features | Primary Capability & Verification Gate |
| :--- | :--- | :--- | :--- | :--- |
| **[Slice 0](slice-00-foundation.md)** | Foundation Spine (`11-boot-profiles.md`) | `11-boot-profiles.md`, `04-security-secrets-iam.md`, `bifrost` fail-loud config | `src/{lib,main,config,secret,error,telemetry}.rs` (`dev-env-file`) | Mandatory `--profile cloud\|local\|vm`, `deny_unknown_fields` TOML, zeroized `Secret`, ADC & `gcloud` RAM secrets, `RouterError` |
| **[Slice 1](slice-01-layer7-store.md)** | Layer 7: State, Persistence & Storage | `08-store-trait.md`, `05-messaging-pubsub-storage.md` | `src/store/{mod,redb_store,firestore,repos}.rs` (`store-firestore`, `store-redb`) | 100%-parity `enum Store`, `Version` CAS, atomic `take`, 900 KiB & key guards, typed repos (`tests/store_conformance.rs`) |
| **[Slice 2](slice-02-layer2-auth.md)** | Layer 2: Identity, Auth & Secret Plane | `vault-oauth`, `09-auth-matrix.md`, `cherry-studio-relay-server` tickets | `src/auth/{mod,keyring,tokens,tickets,github,middleware}.rs` | `kid`-rotated HMAC tokens (`<=15m`), `/auth/token`, single-use `/auth/ws-ticket`, GitHub HMAC + retry state (`tests/auth_matrix.rs`) |
| **[Slice 3](slice-03-layer1-edge.md)** | Layer 1: Public Edge & Wire Transport | `01-cloud-run.md`, `cherry-studio-relay-server` drain & probes | `src/edge/{mod,probes,limits,sse,shutdown}.rs` | Profile HTTP/2 binds, `2 MiB`/`10 MiB` body caps, 15s SSE keepalive, `/healthz`, `/readyz`, `/version`, 8s `SIGTERM` drain |
| **[Slice 4](slice-04-layer4-providers-dispatch.md)** | Layer 4: Routing, Providers & Dispatch | `v1-gateway`, `SREVAR` router fixes, `bifrost` failover/metrics | `src/providers/{mod,tier,gemini,openai_compat,mock,vertex,comfy}.rs`, `src/dispatch/{mod,registry}.rs` (`vertex`, `comfy`) | Explicit-model `Provider` trait, key failover, `StreamAccumulator`, 1-token local `:8081` canary, non-blocking `DashMap`+`Semaphore` dispatch |
| **[Slice 5](slice-05-layer3-protocols.md)** | Layer 3: Front-Door Protocol Surfaces | `v1-gateway`, `SREVAR`, `studio-a2a-hook`, `a2a-relay` | `src/protocols/{mod,v1,a2a,mcp,acp,webhooks,inbox}.rs` | `/v1/*`, `/a2a` (+ sanitized `agent-card.json` & `tasks/resubscribe`), `/mcp` (`2025-03-26`), `/ws/acp` (12-turn `session/load`, human approval gate), webhooks & inbox |
| **[Slice 6](slice-06-layer5-bridge-transfer.md)** | Layer 5: NAT Traversal & `/transfer/*` | `07-joint-blueprint.md`, `08-gcp-inclusion.md`, `a2a-relay`, `cherry-studio-relay-server` | `src/bridge/{mod,pubsub_wake,frames,tunnel,transfer,longpoll}.rs` (`worker-tunnel`) | `swarm-wake` Pub/Sub pull/publish, `/ws/worker` mux (~15m cloud idle-close), `/transfer/{node_id}` & `/transfer/fleet` `64 KiB` streaming, long-poll fallback |
| **[Slice 7](slice-07-layer6-exec-wakedaemon.md)** | Layer 6: Execution & Wake/Sleep Daemon | `rust-servant`, `11-boot-profiles.md`, `brie-informative.md` | `src/exec/{mod,ring_sandbox,servant,wake_daemon}.rs` (`local-exec`) | `Executor::None` in cloud/vm; local `RingSandbox` & `RustServant`; outbound `WakeSleepDaemon` w/ contained mailbox classifier & disk `/transfer/*` handler |
| **[Slice 8](slice-08-conformance-deploy.md)** | Conformance, Packaging & WAN Cutover | `07-joint-blueprint.md §6`, `08-gcp-inclusion.md §4`, `comparison.md` | `tests/*`, `Dockerfile`, `scripts/{verify-conformance,wan-smoke-test}.sh` | Full conformance gates, ~15–25 MB `distroless`/`musl` image in Artifact Registry, 9-step WAN round-trip smoke test, post-cutover hygiene |

---

## 3. Explicit v1 Scope Boundaries

- **Included in `grandkeep-server` (one static binary, three `--profile` modes):** Absorbs the active boundaries of `SREVAR`, `v1-gateway`, `vault-oauth`, `studio-a2a-hook`, and `a2a-relay`, incorporating `bifrost` routing/resilience patterns and `cherry-studio-relay-server` ticket/drain/outbound patterns.
- **Strictly Out-of-Scope in v1:**
  - `grandlink-bridge.exe` remains a separate Windows `stdio` MCP binary with its own local `redb` (`state/grandlink.redb`), TOML/JSONL cursors, and OS PID state (`Pairings`/`Workers` namespaces deferred until any future native rewrite).
  - `cherry-studio-relay-server` remains standalone (Noise-encrypted single-owner WS rendezvous).
  - Pre-existing Pub/Sub resources (`swarm-events`, `swarm-events-dlq`, `swarm-events-sub`) remain untouched.
  - Legacy `STUDIO_COOKIE`, `a2a-relay/relay.mjs` (`smee.io`), and `v1-gateway/secrets.env` stay untouched until Cloud Run deployment passes the 9-step WAN smoke gate; verify before wiping or rotating.
- **Phase 2 Feature Seams (compiled cleanly behind Cargo features, non-blocking for v1):** `vertex` (`VertexProvider` via Cloud Run ADC), `comfy` (`ComfyProvider` via local/tunnel), and `ractor-supervision` (actor supervision tree if needed beyond `DashMap` + `tokio::spawn`).

---

## 4. Pre-Code Catches & Desk-Agent Cross-Review Checkpoints

Before editing `Cargo.toml` or writing `src/` code, desk agents (`gemini-local` and `subq`) should review and confirm these 4 items:

1. **`Cargo.toml` `tokio` Features & `lib.rs` Split (Slice 0):**
   - `Cargo.toml` currently lists `tokio = { version = "1.54.2", features = ["macros", "rt-multi-thread", "net", "sync", "time", "signal"] }`. Slice 0 will add `"process"`, `"fs"`, and `"io-util"` so `gcloud` RAM secret fetches, `RingSandbox` child `cargo` commands, and `/transfer/*` chunked file streams run asynchronously without blocking Tokio worker threads.
   - Split the crate into `src/lib.rs` + thin `src/main.rs` so `tests/*.rs` integration suites import `grandkeep_server::*` directly without duplicating targets.
2. **Edition 2024 Native Async Without `async-trait` or `chrono`:**
   - `08-store-trait.md` sketched `#[async_trait]`, while `Cargo.toml` omits both `async-trait` and `chrono` to stay lean.
   - All hot traits (`Store`, `Provider`, `Executor`) will use zero-cost enum dispatch (`enum Store`, `enum ProviderBackend`, `enum Executor`) or Edition 2024 `impl Future + Send`, with `u64` UNIX epoch seconds for timestamps (`expires_at`, `iat`, `exp`) and `uuid::Uuid::now_v7()` for time-ordered task IDs.
3. **Multi-Instance `FsStore::take` Atomicity over Firestore REST v1:**
   - Firestore REST `DELETE` does not return the deleted document payload. Therefore `FsStore::take` performs a `GET` (capturing `updateTime`) followed by a single `:commit` `delete` carrying `currentDocument: { updateTime }`.
   - Two racing Cloud Run instances attempting to redeem the same `ticket:<sha256>` produce exactly one winner (`Ok(Some(rec))`); the loser receives `FAILED_PRECONDITION`, which maps cleanly to `Ok(None)` (or `StoreError::Conflict` when `Expect::Version` mismatches).
4. **Open Wire & Hook Confirmations for Desk Agents:**
   - **(a) `/transfer/{node_id}` & `/transfer/fleet`:** Confirm the `64 KiB` chunked `TunnelFrame` binary stream + `TrailerSha256` verification contract over `/ws/worker` (Slice 6) and path-allowlisted root confinement on the worker disk (Slice 7).
   - **(b) `WakeSleepDaemon` Mailbox Classifier Hook:** Confirm exposing a `WakeIntentClassifier` trait (default deterministic rules + optional local contained mailbox model hook) inside `--profile local` (Slice 7).
   - **(c) `Sessions` Namespace Prefixing:** Confirm storing ACP and stateful MCP sessions in a single `Sessions` Firestore collection / `redb` table using typed key prefixes `acp:<id>` and `mcp:<id>` (Slice 1).
   - **(d) `/worker/poll` Long-Poll Fallback Routes:** Confirm `POST /worker/poll` and `POST /worker/respond/{stream_id}` as the HTTP long-poll fallback shape when `/ws/worker` is blocked (Slice 6).
