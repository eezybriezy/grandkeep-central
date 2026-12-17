# Slice 7 (Layer 6) — Local Execution (`Executor`) & Fleet Wake/Sleep Daemon

**Architectural Layer:** Layer 6 — Execution & Local Compute (`11-boot-profiles.md`, `brie-informative.md Layer 6`, `02-compute-engine.md`, `07-joint-blueprint.md §5`)  
**Depends On:** Slice 0 (`config`, `secret`), Slice 2 (`aud=servant` / `aud=worker` tokens), Slice 4 (`OpenAiCompat` canary), Slice 6 (`PubSubWakeBus`, `/ws/worker`, `TunnelFrame` transfer)  
**Unlocks:** Slice 8 (end-to-end WAN test from Remote Linux AGY -> Cloud Run -> Local PC/WSL)

---

## 1. Planned Modules & Cargo Features
- `src/exec/mod.rs` — `enum Executor { None, #[cfg(feature = "local-exec")] RingSandbox(RingSandboxExecutor), RustServant(ServantClient) }`, `ExecRequest`, `ExecResult`, ring privilege levels.
- `src/exec/ring_sandbox.rs` (`#[cfg(feature = "local-exec")]`) — Local WSL ring confinement (`operator | agent-admin | worker | swarm`), `CORE` vs `WORKING` path authority enforcement, worktree isolation, binary allowlist.
- `src/exec/servant.rs` — Client/proxy adapter to `rust-servant` (`0.0.0.0:8788`) with per-session `aud=servant, scope=exec:session` token minting/verification.
- `src/exec/wake_daemon.rs` — `WakeSleepDaemon` (`--profile local` worker agent) pulling `swarm-wake-local`, running the optional contained local mailbox classifier hook, dialing `/ws/worker`, executing dispatched tasks, serving `/transfer/*` disk streaming, and sleeping/parking local resources cleanly.

---

## 2. Capabilities Provided
1. **Strict Cloud Isolation:** `--profile cloud` and `--profile vm` compile/boot with `Executor::None`—zero local shell or filesystem execution inside the cloud hub.
2. **Ring-Confined Local Builds & Tests:** Local PCs/WSL run heavy `cargo` / `rustc` / `clippy` / `nextest` workloads inside isolated git worktrees governed by ring permissions and `CORE` vs `WORKING` boundaries.
3. **Autonomous Local Wake/Sleep Fleet Lifecycle:** Local machines sleep idle with 0 open ports, wake automatically on `swarm-wake-local` events, verify local GPUs (`llama.cpp` 1-token chat canary / `ComfyUI`), stream files via `/transfer/*`, and sleep back down after work completes.
4. **Separate `grandlink` Boundary:** Leaves `grandlink-bridge.exe` untouched as a separate Windows `stdio` MCP binary in v1.

---

## 3. Exact Types, Contracts & Functions

### `src/exec/mod.rs` & `src/exec/ring_sandbox.rs`
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RingLevel {
    Operator,
    AgentAdmin,
    Worker,
    Swarm,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorityClass {
    Core,    // repository source / manifests
    Working, // notes / scratch / isolated worktrees
}
```
- **`Executor::None`:** Every call returns `RouterError::Forbidden("local execution disabled on this profile")` (used on `--profile cloud` and `--profile vm`).
- **`RingSandboxExecutor` (`--profile local` only):**
  - Verifies per-session token (`aud=servant, scope=exec:session`) on incoming execution requests (`SERVANT_ADMIN_TOKEN` never leaves `/auth/token`).
  - Validates requested `RingLevel` against command allowlist (`cargo`, `rustc`, `rustfmt`, `rust-analyzer`, `git` read/worktree ops—no arbitrary unguarded shell).
  - Enforces `CORE` vs `WORKING` authority bounds: `RingLevel::Worker` and `RingLevel::Swarm` write only inside isolated worktrees under `<data_dir>/worktrees/<session_id>`, never directly mutating the user's local working copy unless explicitly escalated with `Operator` approval.
  - Spawns processes via `tokio::process::Command` with scrubbed env (`env_clear()` + explicit allowlisted `PATH`, `RUSTUP_HOME`, `CARGO_HOME`), hard wall-clock timeout, and bounded stdout/stderr streaming.

### `src/exec/servant.rs` (`ServantClient`)
- Connects to local/LAN `rust-servant` (`:8788`) or tunnels via `Dispatcher` (`OutboundWs`), exchanging bootstrap credentials for short-lived `aud=servant` session tokens via Slice 2 `/auth/token`.

### `src/exec/wake_daemon.rs` (`WakeSleepDaemon`)
- Runs when `--profile local --worker-daemon` (or worker mode) is enabled:
  - **Lifecycle State Machine:** `Sleeping -> Waking -> Active -> Draining -> Sleeping`.
  - **Contained Mailbox Model Hook (`WakeIntentClassifier`):**
    ```rust
    pub trait WakeIntentClassifier: Send + Sync {
        fn classify(&self, msg: &WakeMessage) -> impl Future<Output = WakeDecision> + Send;
    }
    ```
    - Default implementation uses deterministic attribute rules (`kind = ping | wake | sleep | dispatch | transfer`).
    - Optional configured local model hook routes ambiguous mailbox/wake payloads to a strictly contained local `llama.cpp` endpoint (`--no-tools`, JSON-schema output only) to classify wake/triage actions without cloud token burn.
  - **Outbound Tunnel Session Loop:**
    1. Pulls `swarm-wake-local` via `PubSubWakeBus` (filtering `from` and `target_node`).
    2. On `ping` -> publishes `pong` back to `swarm-wake`.
    3. On `wake` / `dispatch` / `transfer` -> calls `POST /auth/token` -> `POST /auth/ws-ticket` -> dials `GET /ws/worker` (`tokio-tungstenite`), registering node capabilities (`rust-exec`, `llama-chat`, `comfy`, `transfer`).
    4. Runs **1-token chat canary** against configured local `llama.cpp` (e.g., `:8081`) before advertising local chat capability—quarantining embeddings-only instances automatically.
    5. Multiplexes incoming `TunnelFrame` streams:
       - `HttpDispatch` -> dispatches to local `RingSandboxExecutor` or verified local `llama.cpp` / `ComfyUI`.
       - `FileTransfer` -> enforces strict **root allowlist confinement** (`canonicalize()` check verifying target stays inside `settings.transfer_roots`, rejecting `..`, null bytes, and symlink escapes). Reads files in `64 KiB` chunks with SHA-256 trailer; writes atomically to `<target>.part.<uuid>`, verifies SHA-256 against `TrailerSha256`, and atomically renames into place (deleting `.part` on checksum mismatch or cancel).
    6. On `kind=sleep` or local idle timeout -> drains active streams, notifies local sleep hook (optional model unload / park command), closes `/ws/worker`, and returns to `Sleeping`.

---

## 4. Actionable Coding Tasks (In Order)
1. Implement `src/exec/mod.rs` (`enum Executor`, `RingLevel`, `AuthorityClass`, strict `cloud`/`vm` `Executor::None` guard).
2. Implement `src/exec/ring_sandbox.rs` (scoped token check, command allowlist, worktree isolation, scrubbed-env `tokio::process::Command`).
3. Implement `src/exec/servant.rs` (`ServantClient` + periodic/on-demand registration).
4. Implement `src/exec/wake_daemon.rs` (`WakeSleepDaemon` state machine, `WakeIntentClassifier` trait + deterministic/local-model impl, `/ws/worker` client mux, local canary verification, and root-jailed atomic `/transfer/*` disk handler).

---

## 5. Verification Gate
- **Profile Guard Test:** Calling `Executor::None` under `--profile cloud` or `--profile vm` always returns `403 Forbidden`.
- **Path & Ring Jail Test:**
  - Worker ring command attempting `rm`, shell injection, or writing outside its worktree is rejected before spawn.
  - Worker `/transfer/*` request containing `../../etc/passwd` or a symlink pointing outside `transfer_roots` is rejected with `403 Forbidden`.
  - Corrupted `TrailerSha256` on `PUT /transfer/*` leaves target file untouched and cleans up `.part` temp file.
- **Daemon Loopback Test:** Simulated `swarm-wake` event wakes `WakeSleepDaemon` -> opens `/ws/worker` -> runs local mock dispatch + file transfer -> receives `sleep` event -> drains cleanly back to `Sleeping`.
