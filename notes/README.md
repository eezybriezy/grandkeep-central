# Project Notes

This directory tracks ongoing development, design decisions, toolchain requirements, distilled implementation slices, and feature comparisons for **grandkeep-central**.

## Files
- [prelim-build-plan.md](prelim-build-plan.md) — **Preliminary Build Plan** (end-to-end execution playbook, module tree, master route/auth matrix, wire schemas, conformance gates, and rollout plan)
- [slices/00-index.md](slices/00-index.md) — **Distilled 9-slice implementation plan** (`Slice 0`..`Slice 8`), dependency DAG, module layout, and desk-agent review checkpoints
- [work-log.md](work-log.md) — Chronological session log, current status, and next steps
- [architecture.md](architecture.md) — System architecture, crate/module layout, and ADRs
- [bifrost-comparison.md](bifrost-comparison.md) — 14-area feature comparison matrix and parity/divergence notes against Bifrost
- [toolchain.md](toolchain.md) — Rust toolchains, targets, system libraries, and environment setup checklist

## Conventions
- Keep entries concise and dated (`YYYY-MM-DD`).
- Record *why* a decision was made, not just *what* changed.
- Never store secrets, tokens, or credentials in `notes/`.
