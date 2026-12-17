# Toolchain & Environment Checklist

## Verified Configuration (2026-12-16)
- **OS:** Ubuntu 24.04 (`x86_64-unknown-linux-gnu`)
- **Rust:** `1.100.1` (`20ddd0171 2026-11-25`, `minimal` profile) pinned in [rust-toolchain.toml](../rust-toolchain.toml)
  - **Components:** `rustfmt`, `clippy`, `rust-src`, `rust-analyzer`
  - **Targets:** `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`
- **Linker & Native Tools:** `clang`, `mold` (`2.30.0`), `musl-tools` (`musl-gcc`) configured in [.cargo/config.toml](../.cargo/config.toml)
- **Design Invariant:** 100% pure Rust (`rustls` + `redb` + Firestore REST v1) — zero OpenSSL / `libsqlite3` / CGO.

## Usage Telemetry Hook
- Configured in [.agents/hooks.json](../.agents/hooks.json) → `PostInvocation` → [scripts/track-toolchain-usage.py](../scripts/track-toolchain-usage.py)
- Tallies invocation counts per toolchain component (`cargo:*`, `rustc`, `rustup`, `rustfmt`, `rust-analyzer`, targets, linkers, `gcloud`) into `.agents/toolchain-usage.json` (gitignored) and returns `{}` without altering execution.

## Persistence
- Configured via repo-scoped [.agents/environment.json](../.agents/environment.json) (`mold`, `musl-tools`, and Rust `1.100.1` with pinned components/targets).
