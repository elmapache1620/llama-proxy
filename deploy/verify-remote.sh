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
  check "S1 state 401 service key" 401 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KEY" $ROUTER/admin/state)"
  check "S1 models 200 admin key"  200 "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHA" $ROUTER/v1/models)"
  check "S1 state version label"   v2.5-singlegpu "$(curl -s -H "$AUTHA" $ROUTER/admin/state | python3 -c 'import json,sys; print(json.load(sys.stdin)["version"])' 2>/dev/null)"
  # ── S4: in-flight table ───────────────────────────────────────────────────
  check "S4 inflight 200 admin key"  200 "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHA" $ROUTER/admin/inflight)"
  check "S4 inflight 401 service key" 401 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KEY" $ROUTER/admin/inflight)"
  EVIF="$(timeout 2 curl -s -N --user a:"$ADMINKEY" $ROUTER/admin/events | head -c 4000)"
  check "S4 events inflight frame"   yes "$(echo "$EVIF" | grep -q 'event: inflight' && echo yes)"

  # S5: state carries the runtime TTL block (config default: off)
  # NB: bash pattern match, not `echo | grep -q` — pipefail + grep -q early
  # exit SIGPIPEs the writer on payloads > pipe capacity (16384 B)
  STATEJSON="$(curl -s -H "$AUTHA" $ROUTER/admin/state)"
  check "S5 ttl block in state"        yes "$( [[ $STATEJSON == *'"ttl":{'* ]] && echo yes)"
  # ── S6: activity table + real token counts ────────────────────────────────
  check "S6 activity 200 admin key"   200 "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHA" $ROUTER/admin/activity)"
  check "S6 activity 401 service key" 401 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KEY" $ROUTER/admin/activity)"
  # small live chat (max_tokens 8) → the newest activity row carries REAL
  # tokens (the live vLLM always sends a usage block on non-stream 2xx)
  curl -s -o /dev/null -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' \
    -d '{"model":"qwen3.8-27b","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' \
    $ROUTER/v1/chat/completions
  S6ROW="$(sleep 1; curl -s -H "$AUTHA" "$ROUTER/admin/activity?limit=1&sort=id&order=desc" | python3 -c 'import json,sys
d=json.load(sys.stdin)
r=d["rows"][0] if d["rows"] else {}
print("%s %s %s %s" % (r.get("model","?"), r.get("status","?"), r.get("src","?"), r.get("out_tok",0)))' 2>/dev/null)"
  check "S6 newest row is the live chat"  "qwen3.8-27b 200 usage" "$(echo "$S6ROW" | awk '{print $1, $2, $3}')"
  check "S6 live row has real out tokens" "yes" "$(echo "$S6ROW" | awk '{exit !($4 ~ /^[1-9][0-9]*$/)}' && echo yes)"
  # ── S7: playground (UI-only — verify the embedded surface + its wire shape)
  PGHTML="$(curl -s --user admin:"$ADMINKEY" $ROUTER/admin/)"
  check "S7 panel has playground page"  yes "$( [[ $PGHTML == *'id="page-playground"'* ]] && echo yes)"
  check "S7 panel has Stop button"      yes "$( [[ $PGHTML == *'id="pg-stop"'* ]] && echo yes)"
  check "S7 UI always sends include_usage" yes "$( [[ $PGHTML == *include_usage* ]] && echo yes)"
  # small STREAMED chat = the playground's exact payload (stream + include_usage)
  curl -sN -o /tmp/verify-pg-stream.txt -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' \
    -d '{"model":"qwen3.8-27b","messages":[{"role":"user","content":"Say hi"}],"max_tokens":24,"stream":true,"stream_options":{"include_usage":true}}' \
    $ROUTER/v1/chat/completions
  check "S7 stream usage chunk" yes "$(grep -q '"prompt_tokens"' /tmp/verify-pg-stream.txt && echo yes)"
  check "S7 stream DONE"        yes "$(grep -q 'data: \[DONE\]' /tmp/verify-pg-stream.txt && echo yes)"
  S7ROW="$(sleep 1; curl -s -H "$AUTHA" "$ROUTER/admin/activity?limit=1&sort=id&order=desc" | python3 -c 'import json,sys
d=json.load(sys.stdin)
r=d["rows"][0] if d["rows"] else {}
print("%s %s" % (r.get("src","?"), r.get("out_tok",0)))' 2>/dev/null)"
  check "S7 newest row is real (usage)" "usage" "$(echo "$S7ROW" | awk '{print $1}')"
  check "S7 playground row real out tokens" "yes" "$(echo "$S7ROW" | awk '{exit !($2 ~ /^[1-9][0-9]*$/)}' && echo yes)"
  # ── S3: panel UI + controls (Basic auth: password = admin key) ─────────
  check "S3 panel 401 no creds"    401 "$(curl -s -o /dev/null -w '%{http_code}' $ROUTER/admin/)"
  check "S3 panel 200 Basic key"   200 "$(curl -s -o /dev/null -w '%{http_code}' --user admin:"$ADMINKEY" $ROUTER/admin/)"
  check "S3 panel HTML"            llama-proxy "$(curl -s --user admin:"$ADMINKEY" $ROUTER/admin/ | grep -c llama-proxy >/dev/null && echo llama-proxy)"
  check "S3 state via Basic"       models "$(curl -s --user a:"$ADMINKEY" $ROUTER/admin/state | grep -c '"models"' >/dev/null && echo models)"
  EV="$(timeout 2 curl -s -N --user a:"$ADMINKEY" $ROUTER/admin/events | head -c 2000)"
  check "S3 events SSE frame"      yes "$(echo "$EV" | grep -q 'event: state' && echo yes)"
  check "S3 gpu 200"               200 "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHA" $ROUTER/admin/gpu)"
  # dcgm should be live on inferencehost (router-side loopback scrape, D3):
  check "S3 gpu available (dcgm up)" true "$(curl -s -H "$AUTHA" $ROUTER/admin/gpu | python3 -c 'import json,sys; print(str(json.load(sys.stdin)["available"]).lower())' 2>/dev/null)"
  # ── v2.3-keys: named user keys + Basic-on-inference (playground fix) ────
  # K4/K5 always (admin key is required for this section anyway).
  # K1-K3 need USERKEY=<a key from inferencehost's user-keys file>.
  check "K4 admin Basic → models 200 (playground fix)" 200 "$(curl -s -o /dev/null -w '%{http_code}' --user owner:"$ADMINKEY" $ROUTER/v1/models)"
  check "K5 no-key 401 exact message" "missing or malformed Authorization header — service or admin key required" "$(curl -s $ROUTER/v1/models | python3 -c 'import json,sys; print(json.load(sys.stdin)["error"]["message"])' 2>/dev/null)"
  if [ -n "${USERKEY:-}" ]; then
    AUTHU="Authorization: Bearer"
    AUTHU="$AUTHU $USERKEY"
    check "K1 user key Bearer → models 200" 200 "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHU" $ROUTER/v1/models)"
    check "K2 user key Basic → models 200"  200 "$(curl -s -o /dev/null -w '%{http_code}' --user u:"$USERKEY" $ROUTER/v1/models)"
    check "K3 user key → /admin 401"        401 "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHU" $ROUTER/admin/state)"
  else
    echo "      (USERKEY not set — K1-K3 user-key checks skipped)"
  fi
else
  echo "      (ADMINKEY not set — S1/S3 panel checks skipped)"
fi

echo "=== $pass pass, $fail fail ==="
[ $fail -eq 0 ]
