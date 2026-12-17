# Work Log

## Current Status
- **Phase:** Wave 3 implementation (Pre-Wave-3 hardening from `GKS-001-WAVE12-REVIEW` + Slices 6, 7 & 8)
- **Completed:** Wave 1 (Slices 0–3: `4e3117a`, `084416e`, `32fd52e`, `68faefa`) and Wave 2 (Slices 4–5: `798d6f0`, `248ef73`) pushed to `origin/chore/env-setup-and-handoff` (PR #1, 43/43 tests passing)
- **Active:** Folding in `GKS-001-WAVE12-REVIEW` checklist items (9-audience auth matrix, cloud feature-gate build, live Firestore check) and building Slices 6–8

## Next Steps
- [x] Receive toolchain TOML/list and system dependency requirements
- [x] Install `mold`, `musl-tools`, and Rust `1.100.1` with pinned components and targets
- [x] Set up `.agents/hooks.json` (`PostInvocation`) to track how often each part of the toolchain is used
- [x] Persist setup (`.agents/environment.json`) and open PR #1
- [x] Review `docs/handoff/notes-subq/comparison.md` and populate `notes/bifrost-comparison.md`
- [x] Distill 9-slice implementation plan (`notes/slices/00-index.md` + `slice-00..08`) and sync to shared handoff locations (`notes-remote/`)
- [x] Complete Wave 1 (Slices 0–3) and Wave 2 (Slices 4–5) with 43/43 passing tests
- [x] Review desk-agent feedback (`GKS-001-WAVE12-REVIEW` from SubQ & Gemini-local)
- [ ] Pre-Wave-3 hardening (9-audience auth matrix, cloud feature-gate verification, live Firestore conformance check)
- [ ] Complete Wave 3 (Slice 6 bridge/transfer, Slice 7 local exec & wake daemon, Slice 8 Dockerfile & conformance/WAN scripts)

---

## Log

### 2026-12-16
- Verified remote Ubuntu 24.04 environment with `rustc 1.100.0`, `cargo 1.100.0`, and `rustup 1.29.3` (`stable-x86_64-unknown-linux-gnu`).
- Initialized working folder structure (`docs/`, `notes/`, `scripts/`), `.gitignore`, and `AGENTS.md`.
- Created notes system (`work-log.md`, `architecture.md`, `bifrost-comparison.md`, `toolchain.md`).
- Reviewed user's local `master-deduped.md` inventory (3,722 `Cargo.toml`s / 1,705 master groups / 428 project crates) to understand build scale, cargo tooling (`cargo-nextest`, `cargo-deny`, `cargo-llvm-cov`, `cargo-udeps`, `cargo-vet`, `cargo-binstall`, `cbindgen`), nightly/wasm usage, and native C/crypto deps (`cmake`, `aws-lc-sys`).
- Pulled handoff package from `gs://grandkeep-hosted-temp-junk/handoff/` into `~/grandkeep-handoff/` and integrated `rust-toolchain.toml`, `Cargo.toml`, `.cargo/config.toml`, `src/main.rs` stub, and `docs/handoff/`.
- Installed `mold` (`2.30.0`), `musl-tools`, and Rust `1.100.1` (`rustfmt`, `clippy`, `rust-src`, `rust-analyzer`, `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`).
- Configured `.agents/hooks.json` (`PostInvocation`) + `scripts/track-toolchain-usage.py` for toolchain usage tracking.
- Added `.agents/environment.json` (verified idempotent) and opened PR #1 (`chore/env-setup-and-handoff`).
- Synced updated `07-joint-blueprint.md` and `brie-informative.md` from `gs://grandkeep-hosted-temp-junk/handoff/` (added `/transfer/{node_id}` & `/transfer/fleet` chunked file streaming over `/ws/worker` and Local Fleet Wake/Sleep Daemon).
- Populated `notes/bifrost-comparison.md` (14-area matrix) and updated `notes/architecture.md` with the 9-slice build layout and pre-code inspection ADRs (`tokio` `process`/`fs`/`io-util` + `lib.rs` split, Edition 2024 enum dispatch without `async-trait`/`chrono`, `FsStore::take` `updateTime` `:commit` precondition).
- Distilled the complete 9-slice plan (`notes/slices/00-index.md` and `slice-00-foundation.md` through `slice-08-conformance-deploy.md`) and mirrored `notes-remote/` to `docs/handoff/notes-remote/`, `~/grandkeep-handoff/notes-remote/`, and `gs://grandkeep-hosted-temp-junk/handoff/notes-remote/` for desk-agent review.
- Authored comprehensive Preliminary Build Plan (`notes/prelim-build-plan.md`) with complete module tree, master route/auth/body-cap matrix, exact wire schemas (`Store`, `vault-oauth`, binary `TunnelFrame`, `swarm-wake`), slice-by-slice execution playbook, and risk/sign-off table; mirrored to `notes-remote/` and `gs://grandkeep-hosted-temp-junk/handoff/notes-remote/`.

### Wave 1 Implementation Milestones (Slices 0–3)
- **Planning & Mirroring (`dfe66e6`)**: Created `notes/prelim-build-plan.md`, `notes/slices/00-index.md`, `slice-00..08.md`, `notes/architecture.md`, and `notes/bifrost-comparison.md`; mirrored to `docs/handoff/notes-remote/`, `~/grandkeep-handoff/notes-remote/`, and `gs://grandkeep-hosted-temp-junk/handoff/notes-remote/`.
- **Slice 0 — Foundation & Config (`4e3117a`)**: Added `src/{lib,main,util,error,secret,config,telemetry}.rs` (strict TOML `deny_unknown_fields`, profile precedence `flags > env > toml > defaults`, Cloud vs Local env separation, `SecretString` redaction, `BuildInfo`). Verified `cargo test --lib` (10 passed).
- **Slice 1 — Persistence Layer (`084416e`)**: Added `src/store/{mod,redb_store,firestore,repos}.rs` + `tests/store_conformance.rs` (pure Rust `redb` + Firestore REST v1 CAS, `NodeRepo`, `TaskRepo`, `SessionRepo`, `InboxRepo`, `ReplayRepo`). Verified `cargo test --test store_conformance` (3 passed: `redb` + Firestore REST mock + live-gated test).
- **Slice 2 — Identity & Auth Boundaries (`32fd52e`)**: Added `src/auth/{mod,keyring,tokens,tickets,github,middleware}.rs` + `tests/auth_matrix.rs` (HMAC-SHA256 vault keyring + `/auth/token`, single-use WS ticket & Origin CSWSH guard, `/v1/*` dual auth + sliding-window rate limiter, GitHub raw-body HMAC + delivery claim/finish). Verified `cargo test --test auth_matrix` (5 passed).
- **Slice 3 — Edge, Probes, SSE & Drain (`68faefa`, Wave 1 Complete)**: Added `src/edge/{mod,shutdown,probes,sse,limits}.rs`, wired `edge::serve` in `src/main.rs`, and added `tests/edge_shutdown.rs` (`/healthz`, `/readyz`, `/version`, 15s SSE keepalive w/ proxy anti-buffering headers, per-surface body caps 2 MiB / 10 MiB / transfer uncapped, request ID & origin CORS, SIGTERM/ctrl-c shutdown drain). Verified `cargo fmt --check && cargo clippy --all-targets --all-features -- -D warnings && cargo test --all-features` (32 passed: 22 unit + 5 auth + 2 edge + 3 store).

### Wave 2 Implementation Milestones (Slices 4–5)
- **Slice 4 — Providers & Dispatch (`798d6f0`)**: Exported `src/providers/{mod,tier,gemini,openai_compat,mock,vertex,comfy}.rs` and `src/dispatch/{mod,registry}.rs`, added `tests/providers_and_dispatch.rs`. Verified explicit `model` `404 ModelNotFound`, multi-key failover + `StreamAccumulator`, `:8081` local chat canary quarantine vs Gemini zero-token `/v1beta/models` probe, raw SSE passthrough + per-chunk idle timeout, and non-blocking `DashMap` + per-node `Semaphore` dispatch (38 total tests passing).
- **Slice 5 — Front-Door Protocol Surfaces (`248ef73`, Wave 2 Complete)**: Implemented `src/protocols/{mod,v1,a2a,mcp,acp,webhooks,inbox}.rs` (`TaskEventHub`, `ApprovalHub`, `WakePublisher`/`RustExecRunner` seams), wired `build_full_router` into `src/main.rs`, and added `tests/protocols_and_routing.rs` (`/v1/*` + SSE, sanitized `agent-card.json` + idempotent `message/send` + `tasks/resubscribe`, MCP `2025-03-26` + `202` + gated SSE + 5 tools, ACP 12-turn `session/load` across reload + `input-required` permission gate + `Close(1001)`, GitHub webhook HMAC/replay/self-loop guard, `/api/inbox*`, `/nodes*`, `/dispatch`). Verified 43 total tests passing (`cargo fmt --check && cargo clippy --all-targets --all-features -- -D warnings && cargo test --all-features`).
