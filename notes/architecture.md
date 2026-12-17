# Architecture & Design Decisions

## Overview
`grandkeep-server` is a single-binary Rust hub/worker (Edition 2024 / Resolver 3, pure Rust: `rustls` + `redb` + Firestore REST v1) targeting GCP project `grandkeep-hosted` (`us-central1`).

Reference handoff specs are stored in [docs/handoff/](../docs/handoff/):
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
