# Work Log

## Current Status
- **Phase:** Toolchain setup & verification
- **Active:** Verifying `grandkeep-server` build with Rust `1.100.1` + `mold` and choosing persistence scope

## Next Steps
- [x] Receive toolchain TOML/list and system dependency requirements
- [x] Install `mold`, `musl-tools`, and Rust `1.100.1` with pinned components and targets
- [x] Set up `.agents/hooks.json` (`PostInvocation`) to track how often each part of the toolchain is used
- [x] Persist setup (`.agents/environment.json`) and open PR
- [ ] Review `docs/handoff/notes-subq/comparison.md` and populate `notes/bifrost-comparison.md`
- [ ] Implement `grandkeep-server` modules per `07-joint-blueprint.md`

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
