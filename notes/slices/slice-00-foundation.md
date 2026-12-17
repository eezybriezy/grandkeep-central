# Slice 0 — Foundation Spine (Boot Profiles, Fail-Loud Config, `Secret` & Telemetry)

**Architectural Layer:** Cross-cutting foundation (`11-boot-profiles.md`, `04-security-secrets-iam.md`, `07-joint-blueprint.md §2`)  
**Depends On:** None (first slice to implement)  
**Unlocks:** Slice 1 (`Store`), Slice 2 (`Auth`), Slice 3 (`Edge`), and integration test harnesses (`src/lib.rs`)

---

## 1. Planned Crate & Module Layout
- `Cargo.toml` (manifest delta): add `"process"`, `"fs"`, `"io-util"` to `tokio` features (`1.54.2`).
- `src/lib.rs` — re-exports `config`, `secret`, `error`, `telemetry`, and subsequent layer modules for `tests/*.rs`.
- `src/main.rs` — CLI entrypoint, profile boot sequence, panic/exit reporting.
- `src/config.rs` — `Profile`, `CliArgs`, `FileConfig`, `Settings`, validation, and mismatch warnings.
- `src/secret.rs` — `SecretString`, `SecretBytes`, `SecretBundle`, `SecretLoader`, and `AdcTokenProvider`.
- `src/error.rs` — `AppError`, `RouterError`, OpenAI & JSON-RPC 2.0 HTTP response mapping.
- `src/telemetry.rs` — `init_telemetry(profile)`, `/version` build metadata (`BuildInfo`), request-ID tracing layer.

---

## 2. Capabilities Provided
1. **Explicit Boot Profiles:** One binary runs in `--profile cloud` (Cloud Run hub), `--profile local` (PC/WSL hub or worker), or `--profile vm` (Always Free `e2-micro` hub).
2. **Zero Silent Drift:** Required config fields fail loudly at boot; TOML unknown keys abort startup; overriding a profile default (e.g., `local` + `Firestore`) logs an explicit warning.
3. **Zero-`.env` Secret Custody:** Secrets live exclusively in zeroized memory (`SecretString`/`SecretBytes`)—never `Debug`-logged, serialized, or written to disk.
4. **Correlated Observability & Typed Errors:** Structured JSON logs for Cloud Logging (`cloud`/`vm`) and typed `RouterError` mappings across REST, OpenAI, and JSON-RPC surfaces.

---

## 3. Exact Types, Contracts & Functions

### `src/config.rs`
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    Cloud,
    Local,
    Vm,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StoreBackendKind {
    Firestore,
    Redb,
}
```
- **`CliArgs` (`clap::Parser`):**
  - `--profile <cloud|local|vm>` (`env = "GRAND_PROFILE"`, **required** — missing value exits non-zero before binding sockets).
  - `--config <PathBuf>` (`env = "GRAND_CONFIG"`, optional TOML path).
  - `--bind <SocketAddr>` (`env = "GRAND_BIND"`), `--store <firestore|redb>` (`env = "GRAND_STORE"`).
  - `--allow-env-file` (bool; rejected outside `--profile local` or when `dev-env-file` feature is off).
- **`FileConfig` (`#[serde(deny_unknown_fields)]`):**
  - Strict TOML deserialization: unknown keys inside `config.toml` return a hard `AppError::Config`.
  - Unknown `GRAND_*` environment variables emit a `tracing::warn!` (never silent, never fatal).
- **Precedence & Profile Defaults (`Settings::load(cli: CliArgs) -> Result<Settings, AppError>`):**
  - Merge order: **`flags > env > config.toml > profile defaults`**.
  - **Profile defaults:**
    - `Cloud`: `bind = 0.0.0.0:${PORT:-8080}`, `store = Firestore`, `exec = None`, `mcp_stateful = false`, `ws_idle_close = Some(900s)`, `http2_only = true`.
    - `Local`: `bind = 127.0.0.1:8790`, `store = Redb(<data_dir>/state.redb)`, `exec = RingSandbox`, `mcp_stateful = true`, `ws_idle_close = None`.
    - `Vm`: `bind = 0.0.0.0:8080`, `store = Redb` (or `Firestore` override), `exec = None`, `mcp_stateful = true`, `ws_idle_close = None`.
  - **Fail-Loud Invariant List (never defaulted):** `profile`, `bind`, `store`, `model_table` (non-empty map), `tier_urls`, and `signing_keys` (`SIGNING_KEYS`).
  - **Override Guardrails:** Explicit flag overriding a profile default (such as `--profile local --store firestore`) succeeds with an explicit `WARN` log; attempting `--profile cloud` with `--allow-env-file` or local shell execution fails immediately.

### `src/secret.rs`
```rust
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct SecretString(String);

#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct SecretBytes(Vec<u8>);
```
- Implement manual `fmt::Debug` and `fmt::Display` outputting `"[REDACTED]"` (never implement `serde::Serialize`).
- **`SecretBundle`:** Holds `signing_keys: Vec<(String, SecretBytes)>` (parsed from `SIGNING_KEYS="v2:<secret>,v1:<prev>"`), `srevar_bootstrap: SecretString` (`swarm-srevar-token`), `v1_gateway_key: Option<SecretString>` (`swarm-v1-gateway-key`), `webhook_hmac: Option<SecretBytes>` (`swarm-webhook-hmac`), `cloud_relay_token: Option<SecretString>` (`swarm-cloud-relay-token`), and `gemini_keys: Vec<SecretString>` (`grandkeep-aiza-key-1`, `grandkeep-aiza-key-2`).
- **`SecretLoader::load(profile, &settings)`:**
  - `Cloud`: reads secrets injected by `--set-secrets` env vars; asserts `.env` loading is disabled.
  - `Local`: unless `dev-env-file` opt-in is explicitly enabled and requested, spawns `tokio::process::Command::new("gcloud")` (`secrets versions access latest --secret=<name> --project=grandkeep-hosted`) directly into `SecretString` RAM (never echoed, never written to disk).
  - `Vm`: uses `AdcTokenProvider` against Secret Manager REST v1 (`secretmanager.googleapis.com`) into RAM.
- **`AdcTokenProvider`:**
  - `MetadataServer`: `GET http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token` (`Metadata-Flavor: Google`), cached in `Arc<RwLock<CachedToken>>`, refreshed 120s before expiry.
  - `GcloudCli` (`local` / CI fallback when `Firestore` is tested locally): executes `gcloud auth print-access-token` and caches short-lived token in zeroized memory.

### `src/error.rs`
- **`AppError`:** Top-level startup/runtime errors (`Config`, `Secret`, `Store`, `Bind`, `Io`).
- **`RouterError` (`thiserror::Error`):** Replaces SREVAR's string-prefix JSON-RPC errors with typed variants:
  - `BadRequest(String)` -> `400` / JSON-RPC `-32602`
  - `Unauthorized(String)` -> `401`
  - `Forbidden(String)` -> `403`
  - `ModelNotFound { requested: String, available: Vec<String> }` -> `404`
  - `NotFound(String)` -> `404`
  - `Conflict(String)` -> `409`
  - `PayloadTooLarge { max_bytes: usize }` -> `413`
  - `RateLimited` -> `429`
  - `UpstreamTimeout` / `UpstreamUnavailable(String)` -> `504` / `502` / `503`
  - `Internal(String)` -> `500` (sanitized message to caller; detailed cause to `tracing`).
- Provide helpers `into_openai_response(self)` and `into_jsonrpc_response(self, id)`.

### `src/telemetry.rs`
- `BuildInfo` (`pkg_version`, `git_sha`, `rust_version`, `profile`, `protocol_pins`) exposed by `/version`.
- `init_telemetry(profile)` using `tracing_subscriber` (`json()` format with GCP severity mapping on `cloud`/`vm`, compact human format or JSON via `RUST_LOG` on `local`).

---

## 4. Actionable Coding Tasks (In Order)
1. Update `Cargo.toml` (`tokio` features `process`, `fs`, `io-util`) and create `src/lib.rs` declaring `pub mod config; pub mod error; pub mod secret; pub mod telemetry;`.
2. Implement `src/error.rs` (`AppError`, `RouterError`, OpenAI/JSON-RPC response mappers).
3. Implement `src/secret.rs` (`SecretString`, `SecretBytes`, `KeyringEntry` parsing, `AdcTokenProvider`, `SecretLoader`).
4. Implement `src/config.rs` (`Profile`, `CliArgs`, `FileConfig` with `deny_unknown_fields`, `Settings::load`, fail-loud validators, mismatch warning logs).
5. Implement `src/telemetry.rs` (`init_telemetry`, `BuildInfo`).
6. Wire `src/main.rs` to parse CLI, init telemetry, load `Settings` + `SecretBundle`, log active profile/store/warnings cleanly (zero secret values), and exit cleanly on validation errors.

---

## 5. Verification Gate
- `cargo test --lib config::tests` verifies:
  - Missing `--profile` / `GRAND_PROFILE` fails loudly.
  - Precedence `flags > env > config.toml > profile defaults`.
  - Unknown field in `config.toml` fails deserialization; unknown `GRAND_*` env var warns; `--profile local --store firestore` succeeds with warning; `--profile cloud --allow-env-file` fails.
  - Missing required `model_table` or `signing_keys` fails loudly.
- `cargo test --lib secret::tests` verifies `format!("{:?}", secret) == "[REDACTED]"` and zeroization on drop.
- `cargo clippy -- -D warnings` exits `0`.
