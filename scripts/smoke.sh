#!/usr/bin/env bash
# End-to-end smoke test against a running gateway.
#   ./scripts/smoke.sh <base-url> <api-key> [model]
set -euo pipefail
BASE=${1:-http://localhost:8080}
KEY=${2:?api key required}
MODEL=${3:-fast}
AUTH=(-H "Authorization: Bearer $KEY" -H "Content-Type: application/json")

pass() { echo "  ok  $1"; }
fail() { echo "  FAIL $1"; exit 1; }

echo "smoke: $BASE model=$MODEL"

curl -fsS "$BASE/readyz" >/dev/null && pass "readyz"

code=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/v1/models" -H "Authorization: Bearer wrong")
[[ $code == 401 ]] && pass "rejects bad key" || fail "bad key returned $code"

curl -fsS "$BASE/v1/models" "${AUTH[@]}" | grep -q "\"$MODEL\"" && pass "lists $MODEL"

body="{\"model\":\"$MODEL\",\"temperature\":0,\"messages\":[{\"role\":\"user\",\"content\":\"smoke $RANDOM$RANDOM\"}]}"
out=$(curl -fsS -D /tmp/h1 "$BASE/v1/chat/completions" "${AUTH[@]}" -d "$body")
echo "$out" | grep -q '"content"' && pass "chat completion"
grep -qi '^x-cache: MISS' /tmp/h1 && pass "first call is a cache miss"

curl -fsS -D /tmp/h2 -o /dev/null "$BASE/v1/chat/completions" "${AUTH[@]}" -d "$body"
grep -qi '^x-cache: HIT' /tmp/h2 && pass "repeat call is a cache hit" || fail "expected cache hit"

stream=$(curl -fsSN "$BASE/v1/chat/completions" "${AUTH[@]}" \
  -d "{\"model\":\"$MODEL\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"stream test\"}]}")
echo "$stream" | grep -q 'data: \[DONE\]' && pass "streaming (SSE) completes" || fail "stream did not finish"

echo "smoke: all checks passed"
