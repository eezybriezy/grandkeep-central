# Security, Secrets & IAM

**Status on `grandkeep-hosted`:** `secretmanager.googleapis.com`, `apikeys.googleapis.com`, `iam.googleapis.com` enabled.

## Secret Manager Inventory (`grandkeep-hosted`)
| Secret Name | Mapped Role / Usage |
| :--- | :--- |
| `grandkeep-aiza-key-1` | Paid Gemini API (`generativelanguage.googleapis.com`) |
| `grandkeep-aiza-key-2` | Paid Gemini API (`generativelanguage.googleapis.com`) |
| `swarm-v1-gateway-key` | Gateway Bearer / Virtual Key (`GRAND_API_KEY`) |
| `swarm-webhook-hmac` | GitHub webhook HMAC-SHA256 (`GITHUB_WEBHOOK_SECRET`) |
| `swarm-cloud-relay-token` | Cloud relay / outbound worker tunnel auth |
| `swarm-srevar-token` | SREVAR / `vault-oauth` master HMAC signing key / `SERVANT_ADMIN_TOKEN` |

## Anti-Drift Credential Architecture & Unified Auth Matrix (LOCKED w/ SubQ `09-auth-matrix.md`)

### Secret Sourcing & Rotation
1. **Cloud Run → GCP APIs (Firestore, Secret Manager, GCS, Vertex AI):** Cloud Run Service Account (ADC via Metadata Server)—zero static GCP keys.
2. **Cloud Run Secrets:** Injected via `--set-secrets` at deploy time; zero `.env` files in containers.
3. **PC / WSL Boot:** Fetch secrets into memory at boot via `gcloud secrets versions access latest` (never write `.env` to disk).
4. **Keyring Rotation (`kid`):** `SIGNING_KEYS="v2:<secret>,v1:<prev>"` (mint with primary, verify with any). **`kid` is mandatory** in `Claims`, hard TTL cap **`exp - iat <= 15m`**, and ±60s `iat`/`nbf` clock-skew tolerance.

### Front-Door Auth Matrix
| Route | Auth Mechanism | Notes |
| :--- | :--- | :--- |
| `GET /healthz`, `/readyz`, `/.well-known/agent-card.json` | Public (+ legacy `agent.json` alias) | **Strip private LAN `nodes` IPs** from public agent card (fixes SREVAR leak). |
| `/v1/*` (`models`, `chat/completions`, `embeddings`, `images`) | `vault-oauth` (`aud=v1`, `scope=llm:invoke`) **or** static `swarm-v1-gateway-key` | Static fallback is constant-time, rate-limited, and behind a strict-mode disable flag. |
| `POST /auth/token` | `swarm-srevar-token` or Cloud Run IAM OIDC | Mints 5–15m scoped `vault-oauth` tokens incl. per-session servant tokens (`aud=servant`, `scope=exec:session`). |
| `POST /auth/ws-ticket` | `vault-oauth` (`aud=acp\|worker`) | Mints 30s single-use ticket; stores `ticket:<sha256>` in `Store(JtiReplay)` (`Expect::Absent`). |
| `GET /ws/acp`, `GET /ws/worker` | Atomic `Store::take` on `ticket:<sha256>` + `Origin` check | Reject mismatched `Origin`, allow absent (for Rust `tungstenite`), enforce on browser paths only. |
| `/mcp`, `/a2a`, `/dispatch`, `/nodes/*`, `/api/inbox*` | `vault-oauth` (`aud` per door + route `scope`) | Machine scope `nodes:register` for servants; `Mac::verify_slice`, `zeroize`, UUID `jti:<id>`, `JtiReplay` on mutating/wake ops. |
| `POST /api/webhooks/github` | `X-Hub-Signature-256` (`swarm-webhook-hmac`) | Constant-time HMAC over raw body + `gh:<delivery>` stored as `{status: processing\|done\|failed, ttl: 24h}` so retries work while blocking `done` replays. |

### Operational & Security Guardrails
- **ACP Permissions:** Never auto-grant `session/request_permission` (closes `acp-bridge.mjs` hole); require human approval or explicit policy.
- **Cloud Run `SIGTERM` Drain:** Cloud Run enforces a strict **10s** grace window before `SIGKILL` (60m is max request timeout, not shutdown grace). On `SIGTERM`: flip `/readyz` to `503`, **cancel pending long-polls**, send WS `Close(1001 Going Away)` so clients cleanly reconnect, and drain HTTP in-flight within ~8s.
- **Remote Linux Builder:** Use ADC / scoped IAM on `grandkeep-hosted` (`run.developer`, `artifactregistry.writer`, `secretmanager.secretAccessor`, `datastore.user`) instead of `.env` copies.
- **Cutover Cleanup:** `STUDIO_COOKIE` is *planned* retirement (still live in `a2a-relay/relay.env` & local vault—verify before wiping); rotate/scrub real keys currently in `v1-gateway/secrets.env`.
