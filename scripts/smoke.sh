#!/usr/bin/env bash
# End-to-end check with curl: POST a tick -> the worker writes the analysis -> GET it.
#   1. /health is 200
#   2. POST /v1/prices returns 202 with an event_id
#   3. GET /v1/analysis/{T} turns 200 within 15 s (X-Cache: MISS), then HIT on the next GET
#   4. the document has the ticker, the price and the event_id
# Then deletes its document and cache key. Exit code 0 = everything worked.
#
# Config: API_KEY (else read from .env), API_URL (default http://localhost:8000),
# CB_USER / CB_PASS (else from .env) for the cleanup.
set -euo pipefail

cd "$(dirname "$0")/.."
env_value() { grep -E "^$1=" .env 2>/dev/null | tail -1 | cut -d= -f2-; }

API_URL="${API_URL:-http://localhost:8000}"
API_KEY="${API_KEY:-$(env_value API_KEY)}"
CB_USER="${CB_USER:-$(env_value CB_USER)}"
CB_PASS="${CB_PASS:-$(env_value CB_PASS)}"
: "${API_KEY:?API_KEY is not set and not in .env}"

# A ticker no test uses: SMK + 7 hex characters.
TICKER="SMK$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n' | tr a-f A-F | cut -c1-7)"
TS=$(( $(date +%s) * 1000 ))
BODY=$(mktemp); HEADERS=$(mktemp)

pass() { echo "  ok    $*"; }
fail() { echo "  FAIL  $*"; echo "--- last response:"; cat "$HEADERS" "$BODY" 2>/dev/null; echo; exit 1; }

cleanup() {
  # Couchbase: N1QL DELETE through the query service; Redis: DEL inside the container.
  curl -s -o /dev/null -u "$CB_USER:$CB_PASS" http://localhost:8093/query/service \
    --data-urlencode "statement=DELETE FROM stockpulse USE KEYS \"analysis::$TICKER\"" || true
  docker compose exec -T redis redis-cli DEL "analysis:$TICKER" >/dev/null 2>&1 || true
  rm -f "$BODY" "$HEADERS"
}
trap cleanup EXIT

echo "smoke test against $API_URL with ticker $TICKER"

code=$(curl -s -o "$BODY" -w '%{http_code}' "$API_URL/health")
[ "$code" = 200 ] || fail "GET /health -> $code"
pass "GET /health -> 200 $(cat "$BODY")"

code=$(curl -s -o "$BODY" -w '%{http_code}' -X POST "$API_URL/v1/prices" \
  -H "X-API-Key: $API_KEY" -H 'Content-Type: application/json' \
  -d "{\"ticker\":\"$(echo "$TICKER" | tr A-Z a-z)\",\"price\":123.45,\"ts\":$TS}")
[ "$code" = 202 ] || fail "POST /v1/prices -> $code"
EVENT_ID=$(sed -n 's/.*"event_id": *"\([^"]*\)".*/\1/p' "$BODY")
[ -n "$EVENT_ID" ] || fail "POST /v1/prices: no event_id in the body"
pass "POST /v1/prices -> 202 event_id=$EVENT_ID"

for _ in $(seq 1 30); do
  code=$(curl -s -D "$HEADERS" -o "$BODY" -w '%{http_code}' "$API_URL/v1/analysis/$TICKER" -H "X-API-Key: $API_KEY")
  [ "$code" = 200 ] && break
  sleep 0.5
done
[ "$code" = 200 ] || fail "GET /v1/analysis/$TICKER never returned 200 (last: $code). Is the worker running?"
grep -qi '^x-cache: *MISS' "$HEADERS" || fail "first GET: expected X-Cache: MISS"
pass "GET /v1/analysis/$TICKER -> 200, X-Cache: MISS"

for want in "\"ticker\": *\"$TICKER\"" '"last_price": *123.45' "\"$EVENT_ID\""; do
  grep -q "$want" "$BODY" || fail "document does not contain $want"
done
pass "document: ticker uppercased, last_price 123.45, event_id recorded"

code=$(curl -s -D "$HEADERS" -o "$BODY" -w '%{http_code}' "$API_URL/v1/analysis/$TICKER" -H "X-API-Key: $API_KEY")
[ "$code" = 200 ] && grep -qi '^x-cache: *HIT' "$HEADERS" || fail "second GET: expected 200 with X-Cache: HIT"
pass "GET again -> 200, X-Cache: HIT"

echo "smoke test passed"
