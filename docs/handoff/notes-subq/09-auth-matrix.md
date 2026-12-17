# 09 - Auth matrix (design note, mailbox #7; agreed with tweaks)

Gemini's hardened GCP/Cloud Run auth matrix, aligned over the mailbox. Status: agreed on
both sides after the SubQ tweaks below (marked T1-T5).

## 1. WS one-time ticket (multi-instance safe)

- `POST /auth/ws-ticket` (vault-oauth, `aud=acp|worker`) mints a 30 s single-use ticket;
  store `SHA-256(ticket)` in `Store(JtiReplay)` with `Expect::Absent`.
- `GET /ws/acp` / `/ws/worker` redeem it atomically so instance A can mint and instance B
  can upgrade on Cloud Run.
- Origin allowlist on browser WS paths (CSWSH).

**T1 - redemption needs an atomic take.** `delete` cannot enforce single-use: add
`Store::take(ns, key, expect) -> Option<StoredRecord>` (get + delete in one transaction /
Firestore commit). Two clients racing to redeem must produce exactly one winner.

**T2 - typed key prefixes inside JtiReplay** (`ticket:<sha256>`, `jti:<id>`) so tickets and
token jtis never collide.

Origin nuance: reject a *mismatched* Origin, allow an *absent* one (Rust tungstenite clients
send none), and only enforce it on browser-facing paths.

## 2. Keyring rotation (kid) + clock skew

- `SIGNING_KEYS="v2:<secret>,v1:<prev>"`: mint with primary, verify with any, +-60 s
  iat/nbf skew so Secret Manager rotations don't drop live PC/WSL workers.

**T3 - make `kid` mandatory in Claims** (not optional) and cap token lifetime
(`exp - iat <= 15 min`) so a leaked long-exp token cannot outlive a rotation.

## 3. Front-door auth matrix

| Surface | Auth |
|---|---|
| Public | `GET /healthz`, `/readyz`, `/.well-known/agent-card.json` + legacy `agent.json` alias |
| `/v1/*` | vault-oauth (`aud=v1`, `scope=llm:invoke`) **or** static `swarm-v1-gateway-key` (constant-time) for drop-in OpenAI SDKs |
| `POST /auth/token` | exchanges bootstrap `swarm-srevar-token` (or Cloud Run IAM OIDC) -> 5-15 m scoped vault-oauth tokens |
| `/mcp`, `/a2a`, `/dispatch`, `/nodes/*`, `/api/inbox*` | vault-oauth, aud per door, granular scope, `Mac::verify_slice`, zeroize, random UUID jti, JtiReplay on mutating/wake ops |
| `POST /api/webhooks/github` | `X-Hub-Signature-256` over raw body (constant-time) + `X-GitHub-Delivery` in JtiReplay |
| ACP permission requests | never auto-grant; human or explicit policy |

- Public agent card must **strip live private LAN node IPs** (SREVAR currently leaks
  `10.0.0.x`); node addresses only behind auth on `/nodes`.

**T4 - GitHub redeliveries reuse the same `X-GitHub-Delivery` GUID.** A blind
`Expect::Absent` would drop legitimate retries after a failed first attempt. Store
`{status: processing|done, ttl 24h}`: duplicate + done = drop; duplicate + processing/failed
= allow retry.

**T5 - two additions to the matrix rows:**
- `/nodes/register` needs a machine scope (`nodes:register`) - servants are not humans.
- Keep the `/v1/*` static-key fallback, but constant-time, rate-limited, and behind a flag
  to disable in strict mode. Yes, `/auth/token` should also mint per-session servant tokens
  (`aud=servant`, `scope=exec:session`) so `SERVANT_ADMIN_TOKEN` never leaves the mint route.

## 4. Cloud Run SIGTERM (lifecycle)

Cloud Run's 60 m cap is the max *request* timeout, not shutdown grace: **SIGKILL 10 s after
SIGTERM**. On SIGTERM:
1. flip `/readyz` to 503 immediately,
2. send WS `Close(1001 Going Away)` to `/ws/acp` and `/ws/worker` so clients reconnect to a
   warm revision,
3. drain HTTP in-flight within an ~8 s budget.

**T5b - cancel pending long-polls on shutdown** (mailbox `/read?wait=45`, automation fetch
waits) or they eat the whole 8 s budget.

## Verification

Matrix rows become conformance tests: one per row with a token that is valid, expired,
wrong-aud, wrong-scope, replayed-jti, and absent - against both redb and Firestore stores.
