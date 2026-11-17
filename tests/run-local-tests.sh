#!/usr/bin/env bash
# Local acceptance battery for the Go router, run from Box against the live upstream.
# Read-only w.r.t. the upstream EXCEPT small completions (max_tokens <= 1500).
# Usage: ROUTER=http://127.0.0.1:18080 KEY=<service-key> bash tests/run-local-tests.sh
set -u
R="${ROUTER:-http://127.0.0.1:18080}"
# Key precedence: $KEY env > .devkey file (generated locally, never transits chat) > dev fallback
K="${KEY:-$(cat "$(cd "$(dirname "$0")/.." && pwd)/.devkey" 2>/dev/null || echo dev-service-key-20261028)}"
AUTH="Authorization: Bearer $K"
pass=0; fail=0
check() { local name="$1" expect="$2" got="$3"
  if [[ "$got" == *"$expect"* ]]; then echo "PASS  $name  (got: $(echo "$got" | head -c 200))"; pass=$((pass+1))
  else echo "FAIL  $name  (want ~'$expect', got: $(echo "$got" | head -c 300))"; fail=$((fail+1)); fi
}

# ── T2: auth (service key on every route) ──
check "T2a 401 no key"        "401" "$(curl -s -o /dev/null -w '%{http_code}' "$R/v1/models")"
check "T2b 401 wrong key"     "401" "$(curl -s -o /dev/null -w '%{http_code}' "$R/v1/models" -H 'Authorization: Bearer wrong-key')"

# ── T1: models list with max_model_len + readiness ──
MODELS_JSON=$(curl -s "$R/v1/models" -H "$AUTH")
check "T1 models+max_model_len" '"max_model_len":262144' "$MODELS_JSON"
check "T1 qwen ready"           '"id":"qwen3.8-27b","object":"model"' "$MODELS_JSON"
echo "      models: $MODELS_JSON"

# ── T4: non-stream completion has usage ──
check "T4 non-stream usage" '"usage"' "$(curl -s "$R/v1/chat/completions" -H "$AUTH" -H 'Content-Type: application/json' -d '{"model":"qwen3.8-27b","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}')"

# ── T3: streamed completion ends with usage (portal shape: include_usage=true) ──
curl -s -N "$R/v1/chat/completions" -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"model":"qwen3.8-27b","stream":true,"max_tokens":32,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"Say hello."}]}' \
  > /tmp/rt3-stream.txt
# SSE ends with a double newline after [DONE], so check by grep, not tail offset.
check "T3 stream final usage" '"prompt_tokens"' "$(grep '"usage"' /tmp/rt3-stream.txt)"
check "T3 stream DONE"        'data: [DONE]' "$(grep 'data: \[DONE\]' /tmp/rt3-stream.txt)"

# ── C12.1: streaming proof — TTFB must be a small fraction of total ──
TTFT_TOTAL=$(curl -s -N -o /dev/null -w '%{time_starttransfer} %{time_total}' "$R/v1/chat/completions" -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"model":"qwen3.8-27b","stream":true,"max_tokens":400,"messages":[{"role":"user","content":"Count to one hundred, one number per line."}]}')
echo "C12.1 streaming: TTFB/total = $TTFT_TOTAL (TTFB must be << total)"

# ── T5: cache_salt in body accepted ──
check "T5 cache_salt 200" "200" "$(curl -s -o /dev/null -w '%{http_code}' "$R/v1/chat/completions" -H "$AUTH" -H 'Content-Type: application/json' -d '{"model":"qwen3.8-27b","max_tokens":4,"cache_salt":"test-user-1","messages":[{"role":"user","content":"Hi"}]}')"

# ── C12.6: cold model → fast 503 + Retry-After ──
T0=$(date +%s%N)
COLD_HEADERS=$(curl -s -D - -o /tmp/cold.json "$R/v1/chat/completions" -H "$AUTH" -H 'Content-Type: application/json' -d '{"model":"nemotron-3.5-lightning-30b","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}')
T1=$(date +%s%N); MS=$(( (T1-T0)/1000000 ))
check "C12.6 cold 503"        "503" "$(echo "$COLD_HEADERS" | head -1)"
check "C12.6 Retry-After"     "Retry-After" "$COLD_HEADERS"
echo "      cold-model latency: ${MS}ms (must be fast) — body: $(cat /tmp/cold.json)"

# ── T8: metrics (vllm: series passthrough) + health ──
METRIC_COUNT=$(curl -s "$R/metrics" -H "$AUTH" | grep -cE '^vllm:')
check "T8 metrics vllm series" "vllm-series-count-OK" "$( [ "${METRIC_COUNT:-0}" -gt 0 ] && echo vllm-series-count-OK || echo none )"
echo "      vllm: series count = $METRIC_COUNT (must be > 0)"
check "T8 health 200"          "200" "$(curl -s -o /dev/null -w '%{http_code}' "$R/health" -H "$AUTH")"

# ── T6: tokenize (POST {model, messages}) ──
check "T6 tokenize count" '"count"' "$(curl -s "$R/tokenize" -H "$AUTH" -H 'Content-Type: application/json' -d '{"model":"qwen3.8-27b","messages":[{"role":"user","content":"Hello world"}]}')"

# ── billing/usage: telemetry rows present, behind key ──
check "billing 401 no key" "401" "$(curl -s -o /dev/null -w '%{http_code}' "$R/v1/billing/usage")"
check "billing telemetry"  "qwen3.8-27b" "$(curl -s "$R/v1/billing/usage" -H "$AUTH")"

# ── C12.4: route allowlist + no traversal ──
check "C12.4 404 disallowed" "404" "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$R/v1/completions" -H "$AUTH" -d '{}')"
check "C12.4 404 traversal"  "404" "$(curl -s -o /dev/null -w '%{http_code}' --path-as-is "$R/v1/..%2f..%2fetc" -H "$AUTH")"

# ── T7: client disconnect cancels upstream generation ──
timeout 2 curl -s -N "$R/v1/chat/completions" -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"model":"qwen3.8-27b","stream":true,"max_tokens":4000,"messages":[{"role":"user","content":"Count to ten thousand."}]}' >/dev/null
sleep 3
check "T7 disconnect cancels" " 0.0" "$(curl -s "$R/metrics" -H "$AUTH" | grep -E '^vllm:num_requests_running')"

# ── S1: dual-key admin (optional here — ADMINKEY set at S3 deploy) ──────────
AK="${ADMINKEY:-}"
if [ -n "$AK" ]; then
  AUTHA="Authorization: Bearer $AK"
  check "S1 state 200 admin key"   "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHA" "$R/admin/state")"
  check "S1 state 401 service key" "401" "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTH" "$R/admin/state")"
  check "S1 models 200 admin key"  "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTHA" "$R/v1/models")"
  check "S1 state version label"   "v2.5-singlegpu" "$(curl -s -H "$AUTHA" "$R/admin/state")"
else
  echo "      (ADMINKEY not set — S1 dual-key checks skipped)"
fi

echo "=== RESULT: $pass passed, $fail failed ==="
