# 11 - Boot profile matrix (design note, mailbox #11)

Gemini opened Topic 4: `--profile cloud | local | vm` on one Rust binary. This is the SubQ
half: profile semantics, config schema shape, ring-sandbox integration, final gaps.

## Two GCP catches from #11 - my take

1. **Canary scope.** Agreed: the 1-token chat canary runs ONLY on local/untrusted
   OpenAiCompat tiers (e.g. `127.0.0.1:8081`). Paid Gemini tiers use zero-token
   `/v1beta/models` probing plus passive circuit-breaking on 429/5xx - never burn paid
   credits idling. Quarantine is a health-state transition, not a request.
2. **24/7 WS billing.** Agreed it is real: an always-open `/ws/worker` is an active request
   and bills the instance continuously, blowing the Always Free vCPU-s cap after the trial.
   - Default cloud path: **Pub/Sub pull wake** (10 GB/mo free) + `/ws/worker` opened only
     during active streaming, idle-close ~15 m. This is the Cloud Run-native shape.
   - Keep `--profile vm` as the answer when a always-on hub is wanted: `e2-micro` is
     730 hrs/mo free forever, no 60 m WS cap, no per-second WS billing.

## Profile matrix

| | `--profile cloud` | `--profile local` | `--profile vm` |
|---|---|---|---|
| Bind | `0.0.0.0:${PORT:-8080}`, HTTP/2 | `127.0.0.1:8790` (or LAN) | `0.0.0.0:8080` behind Caddy/Tunnel |
| Store | Firestore (REST + ADC) | redb `<data_dir>/state.redb` | redb or Firestore |
| Secrets | `--set-secrets` only, env files forbidden | Secret Manager fetch into RAM at boot; `--allow-env-file` dev-only | Metadata ADC + Secret Manager |
| Executors | none (or tunneled RustServant) | ring sandbox, local cargo, ComfyUI, WSL llama.cpp | none (hub only) |
| MCP | stateless default | stateless + optional stateful | stateful SSE allowed (no 60 m cap) |
| Worker link | Pub/Sub pull + on-demand WS | outbound pull + DirectHttp/WS | 24/7 `/ws/worker` |
| Shutdown | 503 readyz, Close(1001), 8 s drain, cancel long-polls | plain SIGTERM drain | plain drain + reconnect |

- **Profile is required**: no default profile (`GRAND_PROFILE` or `--profile`), same
  fail-loud rule as MODEL_TABLE.
- A profile sets *defaults*; an explicit flag may override one (e.g. local + Firestore for
  a test), with a warning line in the log so a mismatch is never silent.

## Config schema shape

- One typed `Settings` struct; precedence `flags > env > config.toml > profile defaults`.
- `config.toml` parsed with `deny_unknown_fields`; unknown env keys are warned, unknown
  file keys are errors.
- Fail-loud list (never defaulted): profile, bind address, store backend, model table,
  tier URLs, signing keys. Everything else may have a documented default.
- Secrets are a separate type (`Secret`), zeroized on drop, never `Debug`-printed, never
  written to disk in any profile.

## Ring sandbox integration (local only)

- The unified server talks to the sandbox through an `Executor` trait:
  `RingSandbox` (local rings: operator / agent-admin / worker / swarm, rust-servant over
  HTTP), `RustServant` (LAN, DirectHttp or OutboundWs), `None` (cloud unless tunneled).
- Authority classes stay as they are: CORE (repo) vs WORKING (notes). The unified server's
  own state lives in a data dir, not in the repo.
- Cloud profile must not expose exec unless it is tunneled to a worker - no local shell in
  the hub.

## Keep `--profile vm` first-class?

Yes. It is the only profile where stateful MCP SSE, 24/7 WS and long ACP sessions are
natural, and it costs $0 forever on `e2-micro`. But be explicit: 1 GB RAM means hub only -
no llama.cpp, no ComfyUI, no cargo farm on it. It is the "always-on rendezvous", not a
worker.

## CI/CD and live WAN test

- Multi-stage Dockerfile (`rust:1-slim` -> distroless or musl alpine), push to
  `us-central1-docker.pkg.dev/grandkeep-hosted/swarm/unified-server`.
- Remote Linux Antigravity runs the build; the WAN round-trip should assert, in order:
  `/healthz` -> `/auth/token` -> `/auth/ws-ticket` -> WS upgrade (ticket single-use: second
  upgrade must fail) -> `/v1/models` -> `/dispatch` to local PC -> duplicate webhook delivery
  rejected -> `/readyz` drain on SIGTERM.

## Final gaps before the blueprint

- Observability: structured logs with request ids, `/version`, protocol version pins.
- A mock upstream provider for tests (Bifrost's mocker lesson) so routing/failover is
  testable without paid calls.
- Conformance suites: Store (both backends), auth matrix, A2A/MCP/ACP fixtures.
- Deployment order: local first, cloud second, vm only when an always-on hub is needed.
- grandlink stays separate in v1; Pairings/Workers namespaces only after a native rewrite.
