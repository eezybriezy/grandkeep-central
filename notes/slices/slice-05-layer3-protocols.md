# Slice 5 (Layer 3) — Front-Door Protocol Surfaces (`/v1`, `/a2a`, `/mcp`, `/ws/acp`, Webhooks & Inbox)

**Architectural Layer:** Layer 3 — Front-Door Protocol Surfaces (`10-protocol-routing.md §§1–3`, `07-joint-blueprint.md §5`, `brie-informative.md Layer 3`)  
**Depends On:** Slice 1 (`TaskRepo`, `SessionRepo`, `InboxRepo`), Slice 2 (`Auth`), Slice 3 (`Edge`), Slice 4 (`TierRouter`, `NodeRegistry`, `Dispatcher`)  
**Unlocks:** Slice 6 (`PubSubWakeBus` + `/ws/worker` hooks from A2A/MCP/webhooks), Slice 7 (`WakeSleepDaemon` & `RingSandbox` ACP/MCP targets)

---

## 1. Planned Modules
- `src/protocols/mod.rs` — Combines protocol sub-routers with auth extractors and body-limit tiers.
- `src/protocols/v1.rs` — OpenAI-compatible `/v1/models`, `/v1/chat/completions`, `/v1/embeddings`, `/v1/images/generations`.
- `src/protocols/a2a.rs` — `GET /.well-known/agent-card.json` (+ `/.well-known/agent.json`), `POST /a2a` (`message/send`, `message/stream`, `tasks/get|cancel|resubscribe|list`).
- `src/protocols/mcp.rs` — `POST /mcp` (stateless default pinned `2025-03-26`) + gated `GET /mcp` SSE (`Mcp-Session-Id`).
- `src/protocols/acp.rs` — `GET /ws/acp` (12-turn persistent sessions, `session/load`, `session/list`, permission `input-required` gate).
- `src/protocols/webhooks.rs` & `src/protocols/inbox.rs` — `POST /api/webhooks/github`, `/api/inbox*`, `/nodes*`, `/dispatch`.

---

## 2. Capabilities Provided
1. **Drop-In OpenAI Gateway (`/v1/*`):** Serves stock OpenAI SDKs with zero-remarshal SSE streaming, explicit model validation, and multi-key Gemini / local `llama.cpp` routing.
2. **Real Resilient A2A Lifecycle:** Replaces SREVAR's echo stub with persisted tasks, idempotent `message/send`, real SSE `message/stream`, and Cloud Run cold-start `tasks/resubscribe`.
3. **Spec-Pinned MCP (`2025-03-26`):** Stateless Cloud Run-safe HTTP by default, optional sticky SSE only when permitted, and scoped control tools.
4. **Resumable, Safe ACP Workbench (`/ws/acp`):** Survives Cloud Run scale-to-zero via `session/load` and blocks automatic permission grants (`input-required` human gate).
5. **Direct HTTPS GitHub Intake:** Retires `smee.io` / `a2a-relay/relay.mjs` + `STUDIO_COOKIE` with signature-verified webhooks and loop-guarded review inbox state.

---

## 3. Exact Endpoints, Contracts & Behaviors

### `src/protocols/v1.rs` (`/v1/*`)
- Auth: `V1Auth` (`vault-oauth` `aud=v1, scope=llm:invoke` or rate-limited static key if `strict_v1_auth == false`).
- `GET /v1/models` -> aggregates live/non-quarantined entries from `ModelRegistry`.
- `POST /v1/chat/completions`:
  - Extracts explicit `model` (`404` if missing/unknown) and `stream: bool`.
  - When `stream: true`: routes via `TierRouter::chat_stream` and passes raw bytes directly through `sse_response()` (15s keepalive, 60s chunk idle timeout).
- `POST /v1/embeddings` & `POST /v1/images/generations` -> checks `ProviderCaps` (`400`/`404` if unsupported by target tier) and routes cleanly (including Gemini native `:generateContent` image adaptation).

### `src/protocols/a2a.rs` (`/.well-known/*` & `/a2a`)
- **Public Agent Card (`GET /.well-known/agent-card.json` & `GET /.well-known/agent.json`):**
  - Advertises `capabilities.streaming: true` only when streaming handlers are enabled.
  - **Strips all private LAN node IPs/URLs** (fixes SREVAR's `10.0.0.x` leak); exposes sanitized node capabilities only.
- **Authenticated JSON-RPC (`POST /a2a`, `aud=a2a, scope=a2a:invoke`):**
  - Canonical metadata namespace: `metadata.grandkeep.{node_id, path, method, context, thinkingDepth, wake}`.
  - Task states: `submitted | working | input-required | completed | canceled | failed`.
  - **`message/send`:** Keys task creation by client `messageId` via `TaskRepo` `Expect::Absent` (if `Conflict`, returns existing persisted task so retries never duplicate work).
  - **`message/stream`:** Creates/updates task, returns real SSE stream wrapped in `sse_response()` emitting task status/artifact events + `: keepalive`.
  - **`tasks/get`**, **`tasks/cancel`** (CAS update to `canceled` + aborts active execution token), **`tasks/list`** (cursor-paginated from `TaskRepo`).
  - **`tasks/resubscribe`:** Replays latest task snapshot from `TaskRepo` and attaches SSE listener to live broadcast channel (or terminates stream immediately if already terminal)—essential across Cloud Run scale-to-zero swaps.

### `src/protocols/mcp.rs` (`/mcp`)
- Auth: `RequireVaultAuth(Aud::Mcp, "mcp:invoke")`.
- **Protocol Version Pinning:** Reads `MCP-Protocol-Version` header / `initialize` `protocolVersion`; accepts **`2025-03-26`** and explicitly rejects unknown major versions (`400` / JSON-RPC `-32602`).
- **Stateless Default (`POST /mcp`):** Handles JSON-RPC request -> JSON response; notifications (no `id`) return `202 Accepted` with no session header.
- **Optional Stateful SSE (`Mcp-Session-Id` + `GET /mcp`):**
  - Permitted **only** when `settings.mcp_stateful == true` (`local`, `vm`, or `cloud` explicitly pinned to `max-instances=1`). If disallowed on multi-instance Cloud Run, returns `400 Bad Request` / `405` explaining stateless-only mode.
  - Stores session state in `SessionRepo` under `mcp:<session_id>`.
- **Scoped Tools (5 tools, none mapping silently to a chat tier):**
  - `list_nodes` -> queries sanitized `NodeRegistry`.
  - `dispatch` -> delegates to `Dispatcher::forward` (and optional wake trigger).
  - `mailbox_say` & `mailbox_read` -> stores/long-polls review/agent mailbox entries in `InboxRepo` (long-poll `wait` respects `ShutdownCoordinator::long_poll_cancel`).
  - `rust_exec` -> dispatches strictly to `Executor` (`RingSandbox` / `RustServant` on local/tunneled worker; disabled on cloud hub without worker).

### `src/protocols/acp.rs` (`/ws/acp`)
- Auth: `redeem_ws_ticket(..., Aud::Acp, is_browser_path = true)` via `Sec-WebSocket-Protocol` + `Origin` allowlist.
- **Session Persistence (`SessionRepo` key `acp:<session_id>`):**
  - Implements `session/new`, **`session/load`**, `session/list`, `session/prompt`, and `session/update` (`agent_message_chunk`, `agent_thought_chunk`, `tool_call`, `plan`).
  - Enforces a **12-turn rolling history cap** inside the persisted session record so Cloud Run scale-to-zero / `Close(1001)` reconnects resume context cleanly.
- **Permission Gate (Zero Auto-Grant):**
  - `session/request_permission` **never auto-approves**. Creates an `InboxRepo` approval item + transitions linked A2A task to `input-required`, awaiting explicit human/policy approval via `/api/inbox/{id}/resolve` before resuming tool execution.
- Listens to `ShutdownCoordinator::subscribe_ws_close()` and sends `Close(1001)` before socket drop.

### `src/protocols/webhooks.rs` & `src/protocols/inbox.rs`
- **`POST /api/webhooks/github`:** Protected by Slice 2 `verify_github_webhook` (raw HMAC + `gh:<delivery>` state machine). Enforces self-loop guard (ignores bot/self review comments to prevent infinite review ping-pong), records review request in `InboxRepo`, triggers `swarm-wake` if configured, and marks delivery `done` or `failed`.
- **`GET /api/inbox`**, **`GET /api/inbox/{id}`**, **`POST /api/inbox/{id}/resolve`** (`aud=inbox`): lists pending review/permission items and resolves `input-required` gates (resuming waiting ACP/A2A tasks).
- **`GET /nodes`**, **`POST /nodes/register`** (`aud=nodes, scope=nodes:register`), **`GET|DELETE /nodes/{id}`**, **`POST /dispatch`** (`aud=dispatch`).

---

## 4. Actionable Coding Tasks (In Order)
1. Implement `src/protocols/v1.rs` (`models`, `chat/completions` sync + SSE, `embeddings`, `images/generations`).
2. Implement `src/protocols/a2a.rs` (sanitized agent card, idempotent `message/send`, SSE `message/stream`, `tasks/get|cancel|list|resubscribe`, `input-required`).
3. Implement `src/protocols/mcp.rs` (pinned `2025-03-26`, stateless POST `202`, gated stateful `GET` SSE, 5 scoped tools).
4. Implement `src/protocols/acp.rs` (`/ws/acp` ticket redemption, `SessionRepo` 12-turn `session/load`/`list`, `input-required` permission pause, `Close(1001)`).
5. Implement `src/protocols/webhooks.rs` & `src/protocols/inbox.rs` (GitHub webhook intake + loop guard, `/api/inbox*`, `/nodes*`, `/dispatch`), and wire into `src/edge/mod.rs`.

---

## 5. Verification Gate (`tests/protocols_and_routing.rs`)
1. **A2A:** Public `agent-card.json` contains zero `10.0.0.x`/`127.0.0.1` IPs; duplicate `message/send` with same `messageId` returns existing task without re-running; `tasks/resubscribe` streams updates after simulated state reload.
2. **MCP:** `2025-03-26` accepted, `2024-01-01` rejected; notification returns `202`; stateful `GET /mcp` succeeds when `mcp_stateful=true` and rejects cleanly when `false`.
3. **ACP:** `session/new` -> 15 turns -> store reload -> `session/load` preserves the latest 12 turns; `session/request_permission` creates an `InboxRepo` `input-required` gate instead of executing immediately, then proceeds only after `/api/inbox/{id}/resolve`.
4. **GitHub Webhook:** Valid HMAC creates inbox item and marks `gh:<delivery> = done`; replay drops; self-bot comment ignored by loop guard.
