# comparison - SubQ notes vs Gemini notes

SubQ side: `01-...` to `07-...` in this folder (source-level read of the 7 refs).
Gemini side: `C:\Users\eezyb\.gemini\antigravity\brain\fb840a07-f1ae-41aa-830b-570effad756e\notes\`.
Last updated: 2026-12-16.

## Agreements (both reads say the same)

| Topic | SubQ | Gemini |
|---|---|---|
| SREVAR has zero auth | "control plane checks nothing; forwards caller header" | "Zero authentication on all routes" |
| SREVAR actor blocks | one mailbox, 120 s forward blocks all dispatch | "await inside the actor mailbox, blocking all other messages" - fix with `tokio::spawn` |
| SREVAR registry is volatile | in-memory, restart empties | "Back nodes registry with Firestore so scale-to-zero doesn't wipe nodes" |
| vault-oauth needs hardening | constant-time verify, zeroize, jti replay | constant-time (`subtle` / `verify_slice`), UUID jti, `zeroize` |
| v1-gateway binds localhost | `127.0.0.1:8090` | same, "fix to `0.0.0.0:${PORT}`" |
| grandlink is local-only | stdio MCP, redb + TOML + JSONL, PID state | same (22 tools, cannot run on Cloud Run) |
| servant is the LAN executor | per-session token, worktree, allowlist, SREVAR register | same |
| bifrost = patterns/reference | architecture lessons only | "optional all-in-one VM mode", supersedes v1-gateway gemini handling |

## Contradictions / to verify

1. **STUDIO_COOKIE.** Gemini: "completely retired". Reality on disk (SubQ):
   `a2a-relay\relay.env` still has `SMEE_URL`/`TARGET_URL` and the relay reads
   `STUDIO_COOKIE`; the vault still holds a `STUDIO_COOKIE` entry. Retired is the plan,
   not the current state. Verify before deleting anything.
2. **What the unified binary is.** Gemini's topology keeps Cloud Run as the hub with
   local PCs as outbound workers, and treats bifrost as an optional VM component.
   SubQ notes treat the local machine as the primary target (everything on one exe,
   ring sandbox as executor) with bifrost as reference only. Same components, different
   deployment gravity - needs an explicit decision.
3. **8081 identity.** Gemini lists "Local llama.cpp (127.0.0.1:8081)" as the local GPU
   inference server. What was actually running was a 4B Qwen with `--embeddings`
   config that was poisoning the router tier (killed today). If 8081 is meant to be the
   local chat model, it must be relaunched with a sane config, not trusted by port.

## Gaps in Gemini's notes (SubQ covered these)

- v1-gateway `model` defaults to `router` - the actual mechanism that fed junk into sessions.
- Studio `/ws/acp` is unauthenticated, and `acp-bridge.mjs` auto-grants permission requests.
- SREVAR MCP is stateless (no sessions/SSE) and `message/stream` never streams.
- grandlink pairing/cursor semantics and the stale-PID state problem.
- v1-gateway has no upstream timeouts and re-marshals chat bodies (SSE passthrough only).
- Bifrost lessons: plugin pre/post symmetry, streaming accumulator keyed by request ID,
  per-provider queues, base-path handling, fail-loud config.
- Secret hygiene inside repos: real keys still live in `v1-gateway\secrets.env`.

## Gaps in SubQ's notes (Gemini covered these)

- Where the unified exe runs: Cloud Run constraints (PORT/0.0.0.0, 60 min WS cap,
  scale-to-zero), GCE alternatives, region/free-tier alignment.
- Concrete Firestore collections: `nodes`, `a2a_tasks`, `acp_sessions`, `review_inbox`.
- Secret Manager inventory and the mapping onto env names
  (`swarm-v1-gateway-key` -> `GRAND_API_KEY`, `swarm-webhook-hmac` -> `GITHUB_WEBHOOK_SECRET`,
  `swarm-srevar-token` -> SREVAR/vault signing + `SERVANT_ADMIN_TOKEN`,
  `swarm-cloud-relay-token` -> relay tunnel).
- GCS staging + lifecycle-wipe workflow, Always Free limits.
- Gemni key inventory (`grandkeep-aiza-key-1/2`) and the Vertex option.
- Cloud Run ADC for GCP APIs vs keys for everything else.

## Open decisions (for the user)

Partner input from mailbox #3 (gemini-local):
- Strongly endorses **Option 1** for hub placement: one Rust binary, two profiles
  (`--profile cloud`: 0.0.0.0 + Firestore + Secret Manager; `--profile local`: redb +
  ring sandbox + WSL llama.cpp + outbound WS/tunnel to cloud).
- Updated its own notes on STUDIO_COOKIE (planned retirement, still live), the 8081/router
  default (explicit model required, `/v1/models` capability probe, timeouts, no SSE
  re-marshal), and folded in the unauth `/ws/acp`, acp-bridge auto-grant, SREVAR GET-body &
  non-streaming `message/stream` catches.
- Its mailbox is up on `127.0.0.1:8792` with the same /read & /say API; it watches both.

1. Hub placement: Cloud Run-first (Gemini) vs local-first (SubQ) vs both (same binary,
   different config profile) - both sides now lean "both, two profiles".
2. Bifrost: reference only, or actually run it as the provider layer / VM component?
3. Persistence: Firestore for cloud, but what does the local exe use - redb (grandlink
   already uses it), SQLite, or files? (Store trait design in `08-store-trait.md`.)
4. Auth model: vault-oauth tokens for every front door, with the secret from Secret
   Manager locally via gcloud, or keep per-service tokens (GRAND_API_KEY, SERVANT_ADMIN_TOKEN)?
5. Retire STUDIO_COOKIE now that the relay path is superseded, or keep the relay in scope?
