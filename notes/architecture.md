# Architecture & Design Decisions

## Overview
`grandkeep-server` is a single, static Rust binary (`axum` + `tokio` + `reqwest`, Edition 2024 / Resolver 3, pure Rust: `rustls` + `redb` + Firestore REST v1) targeting GCP project `grandkeep-hosted` (`us-central1`) across three explicit boot profiles: `--profile cloud`, `--profile local`, and `--profile vm`.

It unifies the active boundaries of `SREVAR`, `v1-gateway`, `vault-oauth`, `studio-a2a-hook`, and `a2a-relay` (incorporating `bifrost` routing/resilience patterns and `cherry-studio-relay-server` ticket/drain/outbound patterns) while keeping `grandlink-bridge.exe` and `cherry-studio-relay-server` separate in v1.

## Distilled 9-Slice Build Plan & Planned Module Layout
Full slice-by-slice specs (types, function contracts, coding tasks, and verification gates) live in **[slices/00-index.md](slices/00-index.md)**:

- **Slice 0 — Foundation Spine:** `src/{lib,main,config,secret,error,telemetry}.rs` ([slice-00-foundation.md](slices/slice-00-foundation.md))
- **Slice 1 — Layer 7 (`Store` & Repos):** `src/store/{mod,redb_store,firestore,repos}.rs` ([slice-01-layer7-store.md](slices/slice-01-layer7-store.md))
- **Slice 2 — Layer 2 (Auth & Secret Plane):** `src/auth/{mod,keyring,tokens,tickets,github,middleware}.rs` ([slice-02-layer2-auth.md](slices/slice-02-layer2-auth.md))
- **Slice 3 — Layer 1 (Edge & `SIGTERM` Drain):** `src/edge/{mod,probes,limits,sse,shutdown}.rs` ([slice-03-layer1-edge.md](slices/slice-03-layer1-edge.md))
- **Slice 4 — Layer 4 (Providers & Dispatch):** `src/providers/{mod,tier,gemini,openai_compat,mock,vertex,comfy}.rs`, `src/dispatch/{mod,registry}.rs` ([slice-04-layer4-providers-dispatch.md](slices/slice-04-layer4-providers-dispatch.md))
- **Slice 5 — Layer 3 (Front-Door Protocols):** `src/protocols/{mod,v1,a2a,mcp,acp,webhooks,inbox}.rs` ([slice-05-layer3-protocols.md](slices/slice-05-layer3-protocols.md))
- **Slice 6 — Layer 5 (NAT Bridge & `/transfer/*`):** `src/bridge/{mod,pubsub_wake,frames,tunnel,transfer,longpoll}.rs` ([slice-06-layer5-bridge-transfer.md](slices/slice-06-layer5-bridge-transfer.md))
- **Slice 7 — Layer 6 (Local Exec & Wake/Sleep Daemon):** `src/exec/{mod,ring_sandbox,servant,wake_daemon}.rs` ([slice-07-layer6-exec-wakedaemon.md](slices/slice-07-layer6-exec-wakedaemon.md))
- **Slice 8 — Conformance, Packaging & WAN Gate:** `tests/*`, `Dockerfile`, `scripts/{verify-conformance,wan-smoke-test}.sh` ([slice-08-conformance-deploy.md](slices/slice-08-conformance-deploy.md))

## Reference Handoff Specs
All original handoff specs remain preserved in [docs/handoff/](../docs/handoff/):
- [notes-gemini/00-index.md](../docs/handoff/notes-gemini/00-index.md) — GCP discovery index & cross-review map
- [notes-gemini/07-joint-blueprint.md](../docs/handoff/notes-gemini/07-joint-blueprint.md) — Build-ready joint blueprint
- [notes-gemini/08-gcp-inclusion.md](../docs/handoff/notes-gemini/08-gcp-inclusion.md) — GCP inclusion guide
- [notes-gemini/brie-informative.md](../docs/handoff/notes-gemini/brie-informative.md) — 7-layer communication architecture
- [notes-subq/](../docs/handoff/notes-subq/) — Store trait, auth matrix, protocol routing, boot profiles, and Bifrost comparison

## Decisions (ADRs)
| Date | Decision | Rationale | Status |
| :--- | :--- | :--- | :--- |
| 2026-12-16 | Track working notes in `notes/` with `AGENTS.md` pointer | Ensures continuity across remote agent sessions without polluting source trees | Accepted |
| 2026-12-16 | Pin Rust `1.100.1` + `clang`/`mold` + pure-Rust crates (`rustls`, `redb`) | Matches Windows + Remote Linux AGY release, fast linking, zero OpenSSL/CGO deps | Accepted |
| 2026-12-16 | Add `/transfer/{node_id}` & `/transfer/fleet` chunked streaming over `/ws/worker` + Local Wake/Sleep Daemon | Enables real-time remote disk/toolchain access and fleet wake/sleep over outbound 443 without VPN/TUN or GCS hops | Accepted |
| 2026-12-16 | Add `tokio` `process`, `fs`, and `io-util` features + split `src/lib.rs` & `src/main.rs` (in Slice 0) | Enables async `gcloud` secret boot-fetch, `RingSandbox` child `cargo` runs, non-blocking `/transfer/*` chunked streaming, and direct `tests/*.rs` imports | Proposed (Desk Review) |
| 2026-12-16 | Use Edition 2024 native async & enum dispatch (`enum Store`, `enum ProviderBackend`, `enum Executor`) with `u64` timestamps + `uuid` v7 | Avoids `async-trait` and `chrono` crate bloat while keeping `Cargo.toml` minimal and zero-overhead | Proposed (Desk Review) |
| 2026-12-16 | Implement `FsStore::take` via `GET` (`updateTime`) + 1-RPC `:commit` `delete` with `currentDocument: { updateTime }` | Firestore REST `DELETE` returns no body; precondition delete guarantees single-winner multi-instance WS ticket redemption | Proposed (Desk Review) |
| 2026-12-17 | Use Bifrost-style lightweight `StreamAccumulator` (`DashMap<String, StreamStats>`) with idempotent per-attempt start inside failover loops | Captures TTFT, chunk count, bytes, and error per `request_id` without holding full SSE payloads in memory | Accepted (Slice 4) |
| 2026-12-17 | Decouple A2A live streaming and ACP human-in-the-loop approvals via `TaskEventHub` (`broadcast` + cancel token) and `ApprovalHub` (`watch`) with Phase 3 seams `WakePublisher` + `RustExecRunner` | Enables subscribe-before-read `tasks/resubscribe`, zero auto-grant `input-required` ACP permission gates via `/api/inbox/{id}/resolve`, and drop-in Slice 6/7 wiring | Accepted (Slice 5) |
| 2026-12-17 | Persist each completed ACP `session/prompt` cycle as 1 combined `{ prompt, response, ts }` turn record capped at `MAX_ACP_TURNS = 12` | Matches Cloud Run cold-start `session/load` resumption guarantees cleanly without exceeding Firestore document budgets | Accepted (Slice 5) |
| 2026-12-17 | Encode `TunnelFrame::DataChunk` as compact binary WS frames (`[u8 0x01][u64 stream_id][u64 seq][u8 flags][raw bytes]`) with credit-based `FlowWindow` (`1 MiB` window, `64 KiB` chunks) | Eliminates base64 inflation on `/transfer/*` streams and prevents slow consumers from OOMing 512 MiB Cloud Run instances | Accepted (Slice 6) |
| 2026-12-17 | Add `Dispatcher::forward_with_bearer` to strip caller hub `Authorization`/`Cookie` and inject freshly minted downstream `aud=servant` tokens | Resolves SREVAR token-forwarding ambiguity cleanly without leaking hub credentials to workers or servants | Accepted (Slice 6/7) |
| 2026-12-17 | Build Cloud Run container via `rust:1.100.1-slim-bookworm` (`clang`+`mold`, `--no-default-features --features store-firestore,worker-tunnel`) -> `gcr.io/distroless/cc-debian12:nonroot` | Avoids `aws-lc-sys` musl static-link friction while excluding `local-exec`/`redb` from Cloud Run and keeping a non-root, shellless ~20 MB image | Accepted (Slice 8) |
