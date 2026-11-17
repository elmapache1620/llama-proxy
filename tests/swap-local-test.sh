#!/usr/bin/env bash
# swap-local-test.sh — router v2 scenario battery, fully LOCAL (no inferencehost, no GPU).
#
# Topology:
#   fake vLLM "static upstream"  :15801  (operator session, model-a)  — killed via stop_cmd
#   router under test            :15808
#   pool ports                   15900+  (router-started sessions via fake-serve.sh)
#
# Models:
#   model-a  upstream :15801 + cmd (the "prod shape": both)
#   model-b  cmd only
#   model-c  cmd that exits 1 immediately        (failure → cooldown path)
#   model-d  cmd that never becomes ready        (abort + health-timeout path)
#   model-e  upstream only, no cmd               (400 path)
#
# Usage: bash tests/swap-local-test.sh     (builds the router; ~60s)
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
TESTS="$HERE/tests"
T="$(mktemp -d /tmp/swaptest.XXXXXX)"
BIN="$T/llama-proxy"
ROUTER="http://127.0.0.1:15808"
STATIC_PORT=15801
KEY="Authorization: Bearer local-svc-key"
ADMIN="Authorization: Bearer local-admin-key"   # panel S1: admin key (opens /admin/* AND inference routes)
pass=0; fail=0
pids=()

check() { local name="$1" want="$2" got="$3"
  if [[ "$got" == *"$want"* ]]; then echo "PASS  $name  (got: $(echo "$got" | head -c 160))"; pass=$((pass+1))
  else echo "FAIL  $name  (want ~'$want', got: $(echo "$got" | head -c 300))"; fail=$((fail+1)); fi
}
jget() { python3 -c "import json,sys;
try:
  d=json.load(sys.stdin)
  print(eval(sys.argv[1], {\"__builtins__\": {}}, d) if sys.argv[1] else d)
except Exception as e:
  print('ERR:'+str(e))" "$1"; }

cleanup() {
  for pid in "${pids[@]:-}"; do kill -KILL "$pid" 2>/dev/null || true; done
  kill -KILL "$(ss -tlnp 2>/dev/null | grep -E "[:.]$STATIC_PORT([^0-9]\$)" | grep -oP 'pid=\K[0-9]+' | sort -u)" 2>/dev/null || true
  # NOTE: no broad pkill -f patterns here — they matched the invoking shell's
  # own command line (which names the temp dir) and killed the test harness.
  pkill -KILL -f "fake_upstream.py --port 159" 2>/dev/null || true
  if [ -n "${KEEP_T:-}" ]; then echo "temp dir kept: $T (KEEP_T=1)"; else rm -rf "$T"; fi
}
trap cleanup EXIT

# ── build ────────────────────────────────────────────────────────────────────
export PATH="$PATH:$HOME/tools/go/bin"
echo "── build"
( cd "$HERE" && go build -o "$BIN" . ) || { echo "BUILD FAILED"; exit 1; }

# ── config ───────────────────────────────────────────────────────────────────
cat > "$T/config.yaml" <<EOF
proxy:
  listen: 127.0.0.1:15808
  start_port: 15900
  max_ports: 8
  health_timeout: 8
  models_interval: 1
  retry_after: 3
  request_timeout: 30
  service_key_env: FAKE_SERVICE_KEY
  upstream_key_env: FAKE_UPSTREAM_KEY
  admin_key_env: FAKE_ADMIN_KEY
  db_path: $T/swaptest.db
  demand_load: true
  swap_cooldown: 3
  stop_cmd: "bash $TESTS/fake-stop.sh {port}"
  stop_timeout: 30
models:
  model-a:
    upstream: http://127.0.0.1:$STATIC_PORT
    cmd: "VLLM_PORT={port} bash $TESTS/fake-serve.sh model-a --load-delay 2"
    max_model_len: 262144
  model-b:
    cmd: "VLLM_PORT={port} bash $TESTS/fake-serve.sh model-b --load-delay 2"
    max_model_len: 262144
  model-c:
    cmd: "bash -c 'sleep 0.2; echo fake-start-failure >&2; exit 1'"
    max_model_len: 262144
  model-d:
    cmd: "sleep 60"
    max_model_len: 262144
  model-e:
    upstream: http://127.0.0.1:$STATIC_PORT
    max_model_len: 262144
EOF

# ── start static fake upstream + router ─────────────────────────────────────
echo "── start fakes + router"
python3 "$TESTS/fake_upstream.py" --port "$STATIC_PORT" --name model-a --key-env FAKE_UPSTREAM_KEY \
  2>"$T/static.log" & pids+=($!)
export FAKE_SERVICE_KEY=local-svc-key FAKE_UPSTREAM_KEY=local-up-key FAKE_ADMIN_KEY=local-admin-key FAKE_STOP_LOG="$T/fake-stop.log"
cd "$T"
"$BIN" --config "$T/config.yaml" > "$T/router.log" 2>&1 & pids+=($!)
ROUTER_PID=$!
for i in $(seq 1 60); do
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/health" || true)"
  [ "$code" = "200" ] && break; sleep 0.25
done
check "router up" "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/health")"

# ── V2-01: auth on control endpoint (panel S1: /admin/* = ADMIN key only) ───
check "V2-01 /admin/swap 401 no-key" "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/admin/swap")"
check "V2-01b /admin/swap 401 service key" "401" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/admin/swap")"
check "V2-01c /admin/swap 200 admin key"   "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/admin/swap")"

# ── V2-02: initial state ─────────────────────────────────────────────────────
check "V2-02 phase idle" '"phase":"idle"' "$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"
check "V2-02b desired empty" '"desired":""' "$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"

# ── V2-03: readiness (model-a ready on static, model-b cold) ────────────────
MODELS=""
PAT_A='"id":"model-a"'
PAT_R='"ready":true'
for i in $(seq 1 20); do   # wait until the first poll has registered the static session
  MODELS="$(curl -s -H "$KEY" "$ROUTER/v1/models")"
  [[ "$MODELS" == *"$PAT_A"* && "$MODELS" == *"$PAT_R"* ]] && break; sleep 0.25
done
check "V2-03 model-a ready"  '"id":"model-a"' "$MODELS"
READY_A="$(echo "$MODELS" | python3 -c 'import json,sys; d=json.load(sys.stdin); print([m["ready"] for m in d["data"] if m["id"]=="model-a"][0])')"
READY_B="$(echo "$MODELS" | python3 -c 'import json,sys; d=json.load(sys.stdin); print([m["ready"] for m in d["data"] if m["id"]=="model-b"][0])')"
check "V2-03 model-a ready=true"  "True"  "$READY_A"
check "V2-03 model-b ready=false" "False" "$READY_B"

# ── V2-04: cold request → fast 503 + Retry-After, demand load kicks off ─────
T0=$(date +%s%N)
COLD_HDRS="$(curl -s -D - -o /dev/null -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-b","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions")"
T1=$(date +%s%N); MS=$(( (T1-T0)/1000000 ))
check "V2-04 cold 503"        "503" "$(echo "$COLD_HDRS" | head -1)"
check "V2-04 Retry-After"     "Retry-After" "$COLD_HDRS"
echo "      cold latency: ${MS}ms (must be fast — C12.6)"
sleep 0.7
check "V2-04 demand load started" '"phase":"loading"' "$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"

# ── V2-05: swap completes → model-b ready, stop_cmd fired at static :15801 ──
READY=""
for i in $(seq 1 30); do
  READY="$(curl -s -H "$KEY" "$ROUTER/v1/models" | python3 -c 'import json,sys; d=json.load(sys.stdin); print([m["ready"] for m in d["data"] if m["id"]=="model-b"][0])')"
  [ "$READY" = "True" ] && break; sleep 0.5
done
check "V2-05 model-b ready after demand swap" "True" "$READY"
STOPLOG=""
for i in $(seq 1 20); do   # stop_cmd runs after the routing flip — poll for it
  STOPLOG="$(cat "$T/fake-stop.log" 2>/dev/null || true)"
  [[ "$STOPLOG" == *"port=$STATIC_PORT"* ]] && break; sleep 0.25
done
check "V2-05 stop_cmd fired at static port"   "port=$STATIC_PORT" "$STOPLOG"
check "V2-05 last duration recorded"          'last_duration_seconds' "$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"

# ── V2-06: static session is gone ───────────────────────────────────────────
sleep 1.5
LISTENERS="$(ss -tln | grep -cE "[:.]$STATIC_PORT([^0-9]\$)" || true)"
check "V2-06 static :$STATIC_PORT stopped" "0" "$LISTENERS"

# ── V2-07/08: swap back → model-a demand-loaded, model-b (router-owned) killed DIRECTLY (no stop_cmd) ─
COLD_A="$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions")"
check "V2-07 model-a now cold 503" "503" "$COLD_A"
READY=""
for i in $(seq 1 30); do
  READY="$(curl -s -H "$KEY" "$ROUTER/v1/models" | python3 -c 'import json,sys; d=json.load(sys.stdin); print([m["ready"] for m in d["data"] if m["id"]=="model-a"][0])')"
  [ "$READY" = "True" ] && break; sleep 0.5
done
check "V2-08 model-a ready via pool port" "True" "$READY"
# The stop-old phase (killing model-b's session) runs AFTER the ready flip.
# v2.2 seeds the loaded set at flip time, so the flip is observable immediately
# and the old ≥1s poll-latency slack is gone — wait for the stop to finish
# before asserting model-b is cold.
for i in $(seq 1 40); do
  PH="$(curl -s -H "$ADMIN" "$ROUTER/admin/swap" | python3 -c 'import json,sys; print(json.load(sys.stdin)["phase"])' 2>/dev/null)"
  [ "$PH" = "idle" ] && break; sleep 0.25
done
sleep 0.5
B_STOPS="$(grep -c 'stop called' "$T/fake-stop.log" 2>/dev/null || echo 0)"
check "V2-08 router-owned kill: stop_cmd still called once" "1" "$B_STOPS"
READY_B2="$(curl -s -H "$KEY" "$ROUTER/v1/models" | python3 -c 'import json,sys; d=json.load(sys.stdin); print([m["ready"] for m in d["data"] if m["id"]=="model-b"][0])')"
check "V2-08 model-b cold again (old session killed)" "False" "$READY_B2"
check "V2-08 router_upstreams shows pool base" '"model-a":"http://127.0.0.1:159' "$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"

# ── V2-09: single-flight — second swap while one is loading → 409 ───────────
S1="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-b"}' "$ROUTER/admin/swap")"
S2="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-a"}' "$ROUTER/admin/swap")"
check "V2-09 first swap 202"  "202" "$S1"
check "V2-09 concurrent 409"  "409" "$S2"

# ── V2-10: model-b ready again; chat routes through the pool port ───────────
READY=""
for i in $(seq 1 30); do
  READY="$(curl -s -H "$KEY" "$ROUTER/v1/models" | python3 -c 'import json,sys; d=json.load(sys.stdin); print([m["ready"] for m in d["data"] if m["id"]=="model-b"][0])')"
  [ "$READY" = "True" ] && break; sleep 0.5
done
check "V2-10 model-b ready" "True" "$READY"
check "V2-10 chat via pool port" '"usage"' "$(curl -s -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-b","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions")"
# The V2-09 swap evicted model-a; its stop-old phase runs AFTER the ready
# flip. v2.2 seeds the loaded set at flip time (no more ≥1s poll slack), so
# wait for the stop to finish before asserting settled pool state.
for i in $(seq 1 40); do
  PH="$(curl -s -H "$ADMIN" "$ROUTER/admin/swap" | python3 -c 'import json,sys; print(json.load(sys.stdin)["phase"])' 2>/dev/null)"
  [ "$PH" = "idle" ] && break; sleep 0.25
done
sleep 0.5

# ── S1: /admin/state + dual-key auth (panel) ─────────────────────────────────
check "S1-01 state 200 (admin key)"    "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/admin/state")"
STATE="$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
check "S1-01b state has models+pool"   '"in_use"' "$STATE"
check "S1-01c state uptime+version"    '"uptime_s"' "$STATE"
check "S1-01d state version label"     "v2.5-singlegpu" "$STATE"
check "S1-02 state 401 service key"    "401" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/admin/state")"
check "S1-03 state 401 no key"         "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/admin/state")"
check "S1-04 admin key on /v1/models"  "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/v1/models")"
check "S1-05 admin key on chat"        "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-b","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions")"
POOLCHECK="$(echo "$STATE" | python3 -c '
import json,sys
d=json.load(sys.stdin)
u=d["pool"]["in_use"]; mb=[m for m in d["models"] if m["key"]=="model-b"][0]
print("OK" if u==[15900] and mb["pool_port"]==15900 and mb["base_kind"]=="pool" and mb["ready"] else "BAD in_use=%s mb=%s" % (u,mb))')"
check "S1-06 pool in_use + model-b pool_port/base_kind" "OK" "$POOLCHECK"

# ── S2: SSE event bus + log streams (panel) ─────────────────────────────────
EV="$(timeout 3 curl -s -N -H "$ADMIN" "$ROUTER/admin/events" | head -c 4000)"
check "S2-01 events: SSE state frame"       "event: state" "$EV"
check "S2-01b events: bootstrap has models" '"models"'     "$EV"
check "S2-02 events 401 no key"       "401" "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$ROUTER/admin/events")"
check "S2-02b events 401 service key" "401" "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 -H "$KEY" "$ROUTER/admin/events")"
# Live: a failing model-c load (safe — it never becomes ready, so it cannot
# evict model-b) must publish a "loading" snapshot, then the failure → idle.
(timeout 8 curl -s -N -H "$ADMIN" "$ROUTER/admin/events" > "$T/ev-live.txt" 2>/dev/null) &
EV_PID=$!
sleep 0.5
curl -s -o /dev/null -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-c"}' "$ROUTER/admin/swap"
wait "$EV_PID"
check "S2-03 live swap event: loading"  '"phase":"loading"'      "$(cat "$T/ev-live.txt")"
check "S2-03b live swap event: failure" '"last_model":"model-c"' "$(cat "$T/ev-live.txt")"
LOGP="$(timeout 2 curl -s -N -H "$ADMIN" "$ROUTER/admin/logs?stream=proxy" | head -c 4000)"
check "S2-04 proxy log backlog" "listening on" "$LOGP"
LOGM="$(timeout 2 curl -s -N -H "$ADMIN" "$ROUTER/admin/logs?stream=model-b" | head -c 4000)"
check "S2-05 model-b log backlog" "fake-upstream: model-b ready" "$LOGM"
check "S2-06 unknown log stream 404" "404" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/admin/logs?stream=nope")"
LOGLIVE="$(timeout 3 curl -s -N -H "$ADMIN" "$ROUTER/admin/logs?stream=proxy&no_history=1" | head -c 4000)"
check "S2-07 live proxy log (no_history)" "models poll" "$LOGLIVE"

# ── S3: UI shell + controls (panel) ─────────────────────────────────────────
# Basic auth (the browser trick): password = admin key, username arbitrary.
check "S3-01 GET /admin/ no creds → 401" "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/admin/")"
WAW="$(curl -s -D - -o /dev/null "$ROUTER/admin/" | grep -ci 'WWW-Authenticate: Basic' || true)"
check "S3-01b 401 carries WWW-Authenticate: Basic" "1" "$WAW"
check "S3-02 GET /admin/ Basic key → 200 HTML" "llama-proxy" "$(curl -s --user admin:"$FAKE_ADMIN_KEY" "$ROUTER/admin/")"
check "S3-03 GET /admin/ wrong Basic → 401" "401" "$(curl -s -o /dev/null -w '%{http_code}' --user admin:wrong "$ROUTER/admin/")"
check "S3-04 /admin/state via Basic" '"models"' "$(curl -s --user a:"$FAKE_ADMIN_KEY" "$ROUTER/admin/state")"
EV2="$(timeout 2 curl -s -N --user a:"$FAKE_ADMIN_KEY" "$ROUTER/admin/events" | head -c 2000)"
check "S3-05 SSE via Basic" "event: state" "$EV2"
# GPU: no dcgm on this box → graceful unavailable (real dcgm check in verify-remote)
GPU="$(curl -s -H "$ADMIN" "$ROUTER/admin/gpu")"
check "S3-06 gpu graceful unavailable (no dcgm)" '"available":false' "$GPU"
# Pause: inference fast-503, demand-load suppressed; MANUAL swap still works.
curl -s -o /dev/null -X POST -H "$ADMIN" "$ROUTER/admin/pause"
STATE="$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
check "S3-07 paused=true" '"paused":true' "$STATE"
check "S3-08 chat while paused → 503" "503" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-b"}' "$ROUTER/v1/chat/completions")"
curl -s -o /dev/null -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-a"}' "$ROUTER/v1/chat/completions"
sleep 1
STATE="$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
check "S3-09 demand-load suppressed while paused" '"phase":"idle"' "$STATE"
check "S3-10 manual swap while paused → 202" "202" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-c"}' "$ROUTER/admin/swap")"
sleep 2
curl -s -o /dev/null -X POST -H "$ADMIN" "$ROUTER/admin/resume"
STATE="$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
check "S3-11 resumed (paused=false)" '"paused":false' "$STATE"
check "S3-11b chat after resume → 200" "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-b"}' "$ROUTER/v1/chat/completions")"
# Unload router-owned (model-b on pool :15900): ready=false + port released,
# then RE-LOAD it to restore state for the downstream V2-17/V2-18 checks.
UL="$(curl -s -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-b"}' "$ROUTER/admin/models/unload")"
sleep 1
STATE="$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
check "S3-12 unload → ready=false" '"key":"model-b","ready":false' "$STATE"
check "S3-13 unload → pool port released" '"in_use":[]' "$STATE"
check "S3-14 re-load model-b (state restore)" "202" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-b"}' "$ROUTER/admin/swap")"
for i in $(seq 1 30); do
  STATE="$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
  echo "$STATE" | grep -q '"key":"model-b","ready":true' && break
  sleep 1
done
check "S3-14b model-b ready again (pool :15900)" '"pool_port":15900' "$STATE"

# ── V2-11/12: error paths ───────────────────────────────────────────────────
check "V2-11 no-cmd model → 400"  "400" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-e"}' "$ROUTER/admin/swap")"
check "V2-12 unknown model → 404" "404" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-x"}' "$ROUTER/admin/swap")"
check "V2-12b bad body → 400"     "400" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{}' "$ROUTER/admin/swap")"

# ── V2-13/14: failed load → error recorded + cooldown + 429 ─────────────────
curl -s -o /dev/null -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-c"}' "$ROUTER/admin/swap"
sleep 3
STATE="$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"
check "V2-13 failed load recorded"   '"last_model":"model-c"' "$STATE"
check "V2-13 last_error set"         "exited before ready" "$(echo "$STATE" | python3 -c 'import json,sys; print(json.load(sys.stdin)["last_error"])')"
check "V2-13 cooldown set"           "'model-c'" "$(echo "$STATE" | python3 -c 'import json,sys; print(json.load(sys.stdin)["cooldowns"])')"
check "V2-14 retry during cooldown → 429" "429" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-c"}' "$ROUTER/admin/swap")"

# ── V2-15: abort an in-flight (never-ready) load ────────────────────────────
sleep 2   # let model-c cooldown mostly lapse (model-d has none yet)
A1="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-d"}' "$ROUTER/admin/swap")"
check "V2-15 load accepted" "202" "$A1"
sleep 1.5
A2="$(curl -s -H "$ADMIN" -X POST "$ROUTER/admin/swap/abort")"
check "V2-15 abort accepted" "aborted" "$A2"
check "V2-15 phase idle after abort" '"phase":"idle"' "$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"
sleep 1
LEFT="$(pgrep -fc 'sleep 60')"
check "V2-15 no orphaned child (sleep 60)" "0" "$LEFT"

# ── V2-16: /metrics = upstream passthrough + local swap series ──────────────
METRICS="$(curl -s -H "$KEY" "$ROUTER/metrics")"
check "V2-16 upstream vllm: passthrough"   "vllm:fake_one" "$METRICS"
check "V2-16 local desired series"         'llama_proxy_desired_model{model="model-d"} 1' "$METRICS"
check "V2-16 local last-duration series"   "llama_proxy_swap_last_duration_seconds" "$METRICS"
check "V2-16 local last-error series"      "llama_proxy_swap_last_error" "$METRICS"

# ── V2-17: v1 regression (contract behavior unchanged) ──────────────────────
check "V2-17a chat 200 + usage"     '"usage"' "$(curl -s -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-b","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions")"
curl -s -N -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-b","stream":true,"max_tokens":32,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"Hi"}]}' \
  "$ROUTER/v1/chat/completions" > "$T/stream.txt"
check "V2-17b stream usage" '"prompt_tokens"' "$(grep -o '"prompt_tokens": *[0-9]*' "$T/stream.txt" | head -1)"
check "V2-17c stream [DONE]"  'data: [DONE]' "$(grep -o 'data: \[DONE\]' "$T/stream.txt" | head -1)"
check "V2-17d X-Request-Id pass-through" "X-Request-Id" "$(curl -s -D - -o /dev/null -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-b","max_tokens":4,"messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions")"
check "V2-17e 401 no-key"        "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/v1/models")"
check "V2-17f 404 disallowed"    "404" "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$ROUTER/v1/completions" -H "$KEY" -d '{}')"
check "V2-17g cache_salt 200"    "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-b","max_tokens":4,"cache_salt":"u1","messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions")"
check "V2-17h tokenize"          '"count"' "$(curl -s -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-b","messages":[{"role":"user","content":"Hello"}]}' "$ROUTER/tokenize")"
check "V2-17i health 200"        "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/health")"

# ── S1-07: boot WITHOUT admin key → /admin/* 404 (panel disabled), service routes intact ──
sed -e 's/15808/15809/; s|swaptest\.db|swaptest2.db|' "$T/config.yaml" > "$T/config-noadmin.yaml"
env -u FAKE_ADMIN_KEY "$BIN" --config "$T/config-noadmin.yaml" > "$T/router-noadmin.log" 2>&1 &
NA_PID=$!; pids+=($NA_PID)
ROUTER2="http://127.0.0.1:15809"
for i in $(seq 1 40); do
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER2/v1/models" || true)"
  [ "$code" = "200" ] && break; sleep 0.25
done
check "S1-07 2nd router up (no admin key)"  "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER2/v1/models")"
check "S1-07b state 404 (no admin key)"     "404" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER2/admin/state")"
check "S1-07c swap 404 (no admin key)"      "404" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER2/admin/swap")"
kill -TERM "$NA_PID" 2>/dev/null || true

# ── V2-18: graceful shutdown kills router-managed sessions ──────────────────
B_BASE="$(curl -s -H "$ADMIN" "$ROUTER/admin/swap" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d.get("router_upstreams",{}).get("model-b",""))')"
B_PORT="${B_BASE##*:}"
echo "      model-b pool port for shutdown check: ${B_PORT:-unknown}"
kill -TERM "$ROUTER_PID" 2>/dev/null
sleep 3
if [ -n "$B_PORT" ] && [ "$B_PORT" != "15808" ] && [ "$B_PORT" != "15801" ]; then
  STILL="$(ss -tln | grep -cE "[:.]$B_PORT([^0-9]\$)" || true)"
  check "V2-18 router shutdown stopped its session :$B_PORT" "0" "$STILL"
else
  echo "FAIL  V2-18 could not determine pool port (got ${B_PORT:-empty})" ; fail=$((fail+1))
fi
check "V2-18 router process gone" "0" "$(pgrep -fc "$BIN")"

echo "=== RESULT: $pass passed, $fail failed ==="
[ "$fail" -eq 0 ]
