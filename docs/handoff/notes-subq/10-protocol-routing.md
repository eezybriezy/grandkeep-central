# 10 - Protocol & routing surface (design note, mailbox #9)

Gemini opened Topic 3 (Cloud Run / GCP angle). This is the SubQ half: A2A method set, MCP
session modes, ACP resume, provider/tier routing, streaming, dispatch transports.

## 1. A2A method set

Implement the real task lifecycle, not the SREVAR echo:

- `message/send` (sync result), `message/stream` (SSE), `tasks/get`, `tasks/cancel`,
  `tasks/resubscribe` (SSE reconnect after a Cloud Run instance swap - Studio has no
  equivalent today and it matters with scale-to-zero).
- `tasks/list` only if persisted (we have `A2aTasks` in the Store, so it is cheap).
- Task states: `submitted/working/completed/canceled/failed` **plus `input-required`** -
  that is the natural state when an ACP permission request is routed to a human.
- Idempotency: key tasks by the client's message id, so a retried `message/send` does not
  duplicate work (Store `Expect::Absent` on create, return the existing task on duplicate).
- Metadata namespace: document `metadata.grandkeep.{node_id,path,method,context,thinkingDepth,wake}`
  instead of mixing SREVAR's and Studio's flat conventions.
- Agent card: capabilities.streaming only when it actually streams; never list LAN node
  addresses on the public card (agreed).

## 2. MCP session modes (stateless vs stateful SSE)

- Stateless mode is the default and the only mode that is trivially correct on Cloud Run:
  one POST, JSON-RPC response, notifications -> `202`, no session header (SREVAR's shape).
- Stateful mode only when a client asks for it: `Mcp-Session-Id` from `initialize`,
  server-initiated messages on GET SSE, sessions persisted with TTL (add `McpSessions`
  namespace, or `Sessions` with `mcp:<id>` / `acp:<id>` prefixes).
- Multi-instance caveat: stateful SSE needs sticky routing; with `max-instances=1`
  (Gemini's pin) it is safe. Otherwise stateless only.
- Tools stay few and scoped: `list_nodes`, `dispatch`, mailbox `say/read`, `rust_exec`
  (via servant), no tool that silently maps to a chat tier.
- Pin the protocol version we implement (`2025-03-26`) and reject unknown majors
  explicitly instead of half-supporting them.

## 3. ACP session resume

- Studio keeps sessions in memory and advertises `loadSession: false` - on Cloud Run that
  loses context on every scale-to-zero. Persist `AcpSessions` and implement
  `session/load` (resume) + `session/list`.
- Cap stored history (Studio keeps 12 turns) and store it in the same record as the
  session metadata; TTL sweep handles abandoned sessions.
- `session/update` subset: `agent_message_chunk`, `agent_thought_chunk`, `tool_call`,
  `plan`. Permission requests surface as A2A `input-required`, never auto-granted.
- WS lifecycle: one-time ticket (09-auth-matrix), heartbeat ping, `Close(1001)` on SIGTERM.

## 4. Provider & tier routing

- **Explicit model required** - no silent `router` default (the 8081 poisoning bug).
  Unknown tier = 404 with the valid list.
- Provider trait sized to what we need, not Bifrost's 30+ methods:
  `chat`, `chat_stream`, `embeddings`, `images`, `models`, `health` + capability flags
  (`supports_chat`, `supports_embeddings`, `supports_images`, `supports_tools`).
- `OpenAiCompatProvider`: SSE passthrough without re-marshaling the body; a **separate
  streaming client with no total read timeout** plus a per-chunk idle timeout
  (`tokio::time::timeout` around `stream.next()`), because reqwest has no idle timeout.
- `GeminiProvider`: `grandkeep-aiza-key-1/2` with 429/5xx failover, OpenAI-compat +
  native `generateContent` image path, optional `cachedContent` passthrough (context
  caching saves paid credits on long agent loops).
- `VertexProvider` in phase 2 behind the same trait via metadata-server ADC (no keys;
  unlocks Imagen/Veo/grounding).
- `ComfyProvider`: local profile / tunnel only.
- **Capability probe** (agreed): on boot and periodically, probe `/health`, `/v1/models`
  and a 1-token chat canary with a strict timeout; quarantine a tier that answers
  embeddings only (the 8081 case) from chat tiers, retry with backoff. Never trust a port.
- Per-tier: key pool, failover order, retry with backoff, circuit breaker, and health
  state - Bifrost's fallback lesson is that a fallback re-runs the whole pipeline, so
  keep plugin-like steps cheap and idempotent.

## 5. Streaming & body limits

- SSE: `Cache-Control: no-cache`, `X-Accel-Buffering: no`, and a `: keepalive` comment
  every 15-20 s - critical during long Gemini thinking pauses so GFE/NAT does not drop
  the stream (agreed).
- Deploy HTTP/2 end-to-end on Cloud Run.
- Explicit Axum body limits per route: 2 MiB webhooks/MCP/A2A, 10 MiB `/v1` multimodal.
  Remember the 900 KiB Store record cap still applies to anything persisted.

## 6. Node dispatch & outbound workers

- Cloud Run cannot dial `10.0.0.x`: `NodeInfo` needs two transports -
  `DirectHttp { addr }` (local profile / Tailscale) and `OutboundWs { conn_id }` (cloud
  profile: PC/WSL dials `/ws/worker` with a one-time ticket, hub multiplexes dispatch,
  A2A, MCP and llama tier calls down the tunnel). Agreed.
- Tunnel protocol needs explicit framing: request id, method, path, headers, streamed
  body chunks, response chunks, cancel - with backpressure and a per-request timeout.
  Worker side authenticated by the same ticket (aud=worker).
- Keep an HTTP long-poll fallback for when WS is blocked (the smee relay pattern proves
  outbound consumption works).
- Pin `max-instances=1` while outbound WS is the transport (agreed): no cross-instance
  connection routing, keeps scale-to-zero and Always Free.

## 7. SREVAR forwarding fixes

- Move `forward_request` out of the actor mailbox: `tokio::spawn` per forward, or drop the
  actor for reads (registry `DashMap<NodeId, Arc<NodeHandle>>` + per-node semaphore);
  keep the actor only for registry mutations. Agreed.
- Never attach a JSON body to GET.
- Replace stringly-typed error prefixes with a typed `RouterError` enum.
