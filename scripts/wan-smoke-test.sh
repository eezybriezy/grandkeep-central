#!/usr/bin/env bash
# 9-Step Live WAN Smoke Gate: Remote Linux Seat -> Cloud Run Hub -> Local PC/WSL Worker
# Usage:
#   HUB_URL="https://<cloud-run-url>" \
#   GRAND_SREVAR_TOKEN="..." \
#   GRAND_WEBHOOK_HMAC="..." \
#   TARGET_NODE="pc-1" \
#   ./scripts/wan-smoke-test.sh
set -euo pipefail

: "${HUB_URL:?Set HUB_URL (e.g. https://unified-server-xxxx.a.run.app)}"
: "${GRAND_SREVAR_TOKEN:?Set GRAND_SREVAR_TOKEN in memory (never commit)}"
TARGET_NODE="${TARGET_NODE:-pc-1}"
BASE="${HUB_URL%/}"

echo "==> [1/9] GET /healthz"
curl -fsS "${BASE}/healthz" | jq -e '.status == "ok"' >/dev/null

echo "==> [2/9] GET /version"
curl -fsS "${BASE}/version" | jq -e '.mcp_protocol == "2025-03-26"' >/dev/null

echo "==> [3/9] POST /auth/token (vault-oauth <=15m)"
V1_TOK="$(curl -fsS -X POST "${BASE}/auth/token" \
  -H "Authorization: Bearer ${GRAND_SREVAR_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"aud":"v1","scopes":["llm:invoke"],"ttl_secs":300}' | jq -r '.token')"
test -n "${V1_TOK}" && test "${V1_TOK}" != "null"

WORKER_TOK="$(curl -fsS -X POST "${BASE}/auth/token" \
  -H "Authorization: Bearer ${GRAND_SREVAR_TOKEN}" \
  -H "Content-Type: application/json" \
  -d "{\"aud\":\"worker\",\"scopes\":[\"worker:connect\"],\"node_id\":\"${TARGET_NODE}\",\"ttl_secs\":300}" | jq -r '.token')"

echo "==> [4/9] POST /auth/ws-ticket (single-use 30s)"
WS_TICKET="$(curl -fsS -X POST "${BASE}/auth/ws-ticket" \
  -H "Authorization: Bearer ${WORKER_TOK}" \
  -H "Content-Type: application/json" \
  -d "{\"aud\":\"worker\",\"scopes\":[\"worker:connect\"],\"node_id\":\"${TARGET_NODE}\"}" | jq -r '.ticket')"
test -n "${WS_TICKET}" && test "${WS_TICKET}" != "null"

echo "==> [5/9] Verify /ws/worker ticket rejection on missing/invalid ticket (401)"
BAD_WS_STATUS="$(curl -s -o /dev/null -w '%{http_code}' "${BASE}/ws/worker")"
test "${BAD_WS_STATUS}" -eq 401

echo "==> [6/9] GET /v1/models & explicit unknown model 404"
curl -fsS "${BASE}/v1/models" -H "Authorization: Bearer ${V1_TOK}" | jq -e '.object == "list"' >/dev/null

V1_TOK_404="$(curl -fsS -X POST "${BASE}/auth/token" \
  -H "Authorization: Bearer ${GRAND_SREVAR_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"aud":"v1","scopes":["llm:invoke"],"ttl_secs":300}' | jq -r '.token')"
MODEL_404="$(curl -s -o /dev/null -w '%{http_code}' -X POST "${BASE}/v1/chat/completions" \
  -H "Authorization: Bearer ${V1_TOK_404}" \
  -H "Content-Type: application/json" \
  -d '{"model":"router-nonexistent","messages":[]}')"
test "${MODEL_404}" -eq 404

echo "==> [7/9] GET /.well-known/agent-card.json (verify zero private LAN IP leaks)"
CARD="$(curl -fsS "${BASE}/.well-known/agent-card.json")"
echo "${CARD}" | jq -e '.capabilities.streaming == true' >/dev/null
if echo "${CARD}" | grep -Eq '10\.0\.0\.|192\.168\.|127\.0\.0\.1'; then
  echo "FAIL: private LAN IP leaked in agent-card.json" >&2
  exit 1
fi

echo "==> [8/9] POST /api/webhooks/github HMAC + replay drop (optional if GRAND_WEBHOOK_HMAC set)"
if [[ -n "${GRAND_WEBHOOK_HMAC:-}" ]]; then
  BODY='{"action":"opened","sender":{"login":"wan-smoke-user"}}'
  SIG="sha256=$(printf '%s' "${BODY}" | openssl dgst -sha256 -hmac "${GRAND_WEBHOOK_HMAC}" -hex | awk '{print $2}')"
  DELIV="wan-smoke-$(date +%s)"
  curl -fsS -X POST "${BASE}/api/webhooks/github" \
    -H "Content-Type: application/json" \
    -H "X-Hub-Signature-256: ${SIG}" \
    -H "X-GitHub-Delivery: ${DELIV}" \
    -H "X-GitHub-Event: ping" \
    -d "${BODY}" >/dev/null
  DUP_STATUS="$(curl -fsS -X POST "${BASE}/api/webhooks/github" \
    -H "Content-Type: application/json" \
    -H "X-Hub-Signature-256: ${SIG}" \
    -H "X-GitHub-Delivery: ${DELIV}" \
    -H "X-GitHub-Event: ping" \
    -d "${BODY}" | jq -r '.status')"
  test "${DUP_STATUS}" = "duplicate_ignored"
else
  echo "    (skipped: GRAND_WEBHOOK_HMAC not set)"
fi

echo "==> [9/9] GET /readyz"
curl -fsS "${BASE}/readyz" | jq -e '.ready == true' >/dev/null

echo "==> 9-step WAN smoke gate passed against ${BASE}."
