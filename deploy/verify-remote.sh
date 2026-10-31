#!/usr/bin/env bash
# verify-remote.sh — run FROM BOX after deploy/cutover.
# Usage: KEY=<service key> bash verify-remote.sh   (ROUTER overridable)
set -uo pipefail
ROUTER=${ROUTER:-http://<ROUTER_HOST>:8080}
KEY=${KEY:?set KEY=<service key>}
pass=0 fail=0
check() { local name=$1 want=$2 got=$3
  if [ "$got" = "$want" ]; then echo "PASS $name"; pass=$((pass+1))
  else echo "FAIL $name (want $want, got ${got:0:80})"; fail=$((fail+1)); fi
}

check "T2 no-key 401"      401 "$(curl -s -o /dev/null -w '%{http_code}' $ROUTER/v1/models)"
check "T1 models 200"      200 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KEY" $ROUTER/v1/models)"
check "health 200"         200 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KEY" $ROUTER/health)"
check "metrics series"     yes "$([ "$(curl -s -H "Authorization: Bearer $KEY" $ROUTER/metrics | grep -c '^vllm:')" -gt 50 ] && echo yes)"
check "billing 401 nokey"  401 "$(curl -s -o /dev/null -w '%{http_code}' $ROUTER/v1/billing/usage)"
check "billing 200 key"    200 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KEY" $ROUTER/v1/billing/usage)"
check "disallowed 404"     404 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KEY" $ROUTER/v1/completions)"

echo "--- stream (T3: usage in final chunk + [DONE]) ---"
curl -sN -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' \
  -d '{"model":"qwen3.8-27b","messages":[{"role":"user","content":"Say hi"}],"max_tokens":48,"stream":true,"stream_options":{"include_usage":true}}' \
  $ROUTER/v1/chat/completions > /tmp/verify-stream.txt
check "T3 usage"   yes "$(grep -q '"prompt_tokens"' /tmp/verify-stream.txt && echo yes)"
check "T3 DONE"    yes "$(grep -q 'data: \[DONE\]' /tmp/verify-stream.txt && echo yes)"
check "served name" yes "$(grep -q '"model":"qwen3.8-27b"' /tmp/verify-stream.txt && echo yes)"

# ── S1: dual-key admin (optional — ADMINKEY provisioned at S3 deploy) ───────
if [ -n "${ADMINKEY:-}" ]; then
  AUTHA="Authorization: Bearer $ADMINKEY"
  check "S1 state 200 admin key"   200 "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHA" $ROUTER/admin/state)"
  check "S1 state 401 service key" 401 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer ***" $ROUTER/admin/state)"
  check "S1 models 200 admin key"  200 "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHA" $ROUTER/v1/models)"
else
  echo "      (ADMINKEY not set — S1 dual-key checks skipped)"
fi

echo "=== $pass pass, $fail fail ==="
[ $fail -eq 0 ]
