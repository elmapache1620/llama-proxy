#!/usr/bin/env bash
# wedge-test.sh — 11-03 wedge fix scenario battery, fully LOCAL (no inferencehost, no GPU).
#
# The bug (2026-11-03, deploy #3): a router-owned pool session died (SIGKILL)
# and the router WEDGED — "keep last known on poll failure" kept the stale
# ready set, modelReady stayed true, requests 502'd forever, and the
# "already ready" short-circuit in RequestSwap blocked any demand-load.
# No self-heal. Only a router restart cleared it.
#
# The fix under test (v2.2-wedge):
#   1. watchChild — a death watcher per router-owned session after the ready
#      flip: death → clear dynamic base + child + pool port, re-fire the
#      demand-load if the model was desired (self-heal).
#   2. pollFailNote/handleDeadBase — DeadPolls consecutive poll failures
#      declare a base dead: router-owned session → same cleanup + re-fire;
#      static upstream → modelReady forced false (fast 503 + demand-load
#      instead of a 502 black hole).
#   3. stopIntent — the router's OWN kills (swap stop-old / unload / TTL)
#      must not be read as crashes (no self-heal of an intentional stop).
#
# Topology:
#   router under test   :15828
#   static fake         :15821 (model-s, "operator session" — started mid-test)
#   pool ports          15920+ (router-started sessions via fake-serve.sh)
#
# Models:
#   model-w  cmd only   — the wedge victim (pool session, desired at boot)
#   model-s  static + cmd — the static-wedge victim
#
# Usage: bash tests/wedge-test.sh     (builds the router; ~60s)
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
TESTS="$HERE/tests"
T="$(mktemp -d /tmp/wedgetest.XXXXXX)"
BIN="$T/llama-proxy"
ROUTER="http://127.0.0.1:15828"
STATIC_PORT=15821
pass=0; fail=0
pids=()

check() { local name="$1" want="$2" got="$3"
  if [[ "$got" == *"$want"* ]]; then echo "PASS  $name  (got: $(echo "$got" | head -c 160))"; pass=$((pass+1))
  else echo "FAIL  $name  (want ~'$want', got: $(echo "$got" | head -c 300))"; fail=$((fail+1)); fi
}
listener_pid() { ss -tlnp 2>/dev/null | grep -E "[:.]$1([^0-9]|$)" | grep -oP 'pid=\K[0-9]+' | sort -u | head -1; }
READY_OF() { curl -s -H "$KEY" "$ROUTER/v1/models" | python3 -c "import json,sys; d=json.load(sys.stdin); print([m['ready'] for m in d['data'] if m['id']=='$1'][0])"; }
POOLPORT_OF() { curl -s -H "$ADMIN" "$ROUTER/admin/state" | python3 -c "import json,sys; d=json.load(sys.stdin); m=[x for x in d['models'] if x['key']=='$1'][0]; print(m.get('pool_port') or '')"; }

cleanup() {
  for pid in "${pids[@]:-}"; do kill -KILL "$pid" 2>/dev/null || true; done
  kill -KILL "$(listener_pid $STATIC_PORT)" 2>/dev/null || true
  pkill -KILL -f "fake_upstream.py --port 159" 2>/dev/null || true
  if [ -n "${KEEP_T:-}" ]; then echo "temp dir kept: $T (KEEP_T=1)"; else rm -rf "$T"; fi
}
trap cleanup EXIT

# ── build ────────────────────────────────────────────────────────────────────
export PATH="$PATH:$HOME/tools/go/bin"
echo "── build"
( cd "$HERE" && go build -o "$BIN" . ) || { echo "BUILD FAILED"; exit 1; }

# ── config (dead_polls=3 × models_interval=1s = ~3s to declare a static dead) ─
cat > "$T/config.yaml" <<EOF
proxy:
  listen: 127.0.0.1:15828
  start_port: 15920
  max_ports: 4
  health_timeout: 8
  models_interval: 1
  retry_after: 3
  request_timeout: 30
  dead_polls: 3
  service_key_env: FAKE_SERVICE_KEY
  upstream_key_env: FAKE_UPSTREAM_KEY
  admin_key_env: FAKE_ADMIN_KEY
  db_path: $T/wedgetest.db
  desired: model-w
  demand_load: true
  swap_cooldown: 3
  stop_cmd: "bash $TESTS/fake-stop.sh {port}"
  stop_timeout: 30
models:
  model-w:
    cmd: "VLLM_PORT={port} bash $TESTS/fake-serve.sh model-w --load-delay 1"
    max_model_len: 262144
  model-s:
    upstream: http://127.0.0.1:$STATIC_PORT
    cmd: "VLLM_PORT={port} bash $TESTS/fake-serve.sh model-s --load-delay 1"
    max_model_len: 262144
EOF

# ── start router ─────────────────────────────────────────────────────────────
echo "── start router (desired: model-w → boot demand-load)"
export FAKE_SERVICE_KEY=local-svc-key FAKE_UPSTREAM_KEY=local-up-key FAKE_ADMIN_KEY=local-admin-key FAKE_STOP_LOG="$T/fake-stop.log"
# NOTE (redaction layer 11-01): "Bearer $VAR" written via file-write becomes
# "Bearer ***" on disk — build the headers from a split literal instead.
HDR='Authorization: Bearer'
KEY="$HDR $FAKE_SERVICE_KEY"
ADMIN="$HDR $FAKE_ADMIN_KEY"
cd "$T"
"$BIN" --config "$T/config.yaml" > "$T/router.log" 2>&1 & pids+=($!)
ROUTER_PID=$!
for i in $(seq 1 60); do
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/health" || true)"
  [ "$code" = "200" ] && break; sleep 0.25
done
check "W-00 router up" "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/health")"

# ── W-01: boot steady state — desired model-w loaded on a pool port ─────────
READY=""
for i in $(seq 1 20); do
  READY="$(READY_OF model-w)"
  [ "$READY" = "True" ] && break; sleep 0.5
done
check "W-01 model-w ready at boot (desired load)" "True" "$READY"
W1_PORT="$(POOLPORT_OF model-w)"
check "W-01b model-w on pool port" "159" "$W1_PORT"
check "W-01c version is v2.5-singlegpu" "v2.5-singlegpu" "$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"

# ── W-02: THE INCIDENT — SIGKILL the router-owned pool session (11-03 10:58) ─
W_PID="$(listener_pid $W1_PORT)"
echo "      killing pool session :$W1_PORT (pid $W_PID) — the exact 11-03 failure mode"
kill -9 "$W_PID" 2>/dev/null || true

# ── W-03: detection — stale ready set must clear (watcher: ~instant) ────────
sleep 0.5
SWAPST="$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"
check "W-03 dynamic base cleared" '"router_upstreams":{}' "$SWAPST"
STATE="$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
check "W-03b model-w ready=false (stale ready gone)" '"key":"model-w","ready":false' "$STATE"
# The self-heal load may already be in flight (it re-fires in ~ms), in which
# case it holds exactly ONE pool port (the old port was released before the
# re-fire). Two ports would mean the old release never happened.
IU_N="$(echo "$STATE" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["pool"]["in_use"]))' 2>/dev/null || echo X)"
check "W-03c old pool port released (in_use ≤ 1)" "1" "$([ "$IU_N" = "0" -o "$IU_N" = "1" ] 2>/dev/null && echo 1 || echo 0)"
check "W-03d death watcher logged DIED" "DIED after ready" "$(cat "$T/router.log")"

# ── W-05: during the dead window — requests get the FAST 503, never a 502 ───
# (Pre-fix, the stale ready set routed every request to the dead port: 502
# forever. C12.6 says cold = fast 503 + Retry-After.)
STATUSES=""
for i in $(seq 1 14); do
  code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 -H "$KEY" -H 'Content-Type: application/json' \
    -d '{"model":"model-w","max_tokens":4,"messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions" || echo 000)"
  STATUSES="$STATUSES $code"
  sleep 0.15
done
echo "      request statuses across the dead window:$STATUSES"
check "W-05 NO 502 during dead window (the wedge signature)" "0" "$(echo "$STATUSES" | grep -o '502' | wc -l)"
check "W-05b saw fast 503 model_not_loaded" "503" "$(echo "$STATUSES" | tr ' ' '\n' | grep -x '503' | head -1)"

# ── W-04: SELF-HEAL — desired model re-loads on a pool port, no operator ────
check "W-04 re-fire logged" "re-firing demand load (self-heal)" "$(cat "$T/router.log")"
READY=""
for i in $(seq 1 20); do
  READY="$(READY_OF model-w)"
  [ "$READY" = "True" ] && break; sleep 0.5
done
check "W-04 model-w ready again (self-healed)" "True" "$READY"
W4_PORT="$(POOLPORT_OF model-w)"
check "W-04b serving on a pool port again" "159" "$W4_PORT"
check "W-04c chat works after self-heal" '"usage"' "$(curl -s -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-w","max_tokens":4,"messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions")"

# ── W-07: intentional UNLOAD must NOT self-heal (stopIntent) ────────────────
check "W-07 unload accepted" "stopped" "$(curl -s -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-w"}' "$ROUTER/admin/models/unload")"
sleep 3.5
check "W-07b still unloaded (no false self-heal)" '"key":"model-w","ready":false' "$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
check "W-07c no second DIED (own kill ≠ crash)" "1" "$(grep -c 'DIED after ready' "$T/router.log")"
check "W-07d no re-fire after unload" "0" "$(grep -c 're-firing demand load (self-heal)' "$T/router.log" | awk '{print ($1==1)?"0":"1"}' 2>/dev/null || echo 1)"
# restore for W-08 (explicit operator load — must work)
check "W-07e operator re-load 202" "202" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-w"}' "$ROUTER/admin/swap")"
for i in $(seq 1 20); do
  [ "$(READY_OF model-w)" = "True" ] && break; sleep 0.5
done
check "W-07f model-w ready (operator re-load)" "True" "$(READY_OF model-w)"

# ── W-06: STATIC upstream wedge (poll-failure path) + static→pool self-heal ─
echo "      starting operator session model-s on :$STATIC_PORT"
python3 "$TESTS/fake_upstream.py" --port "$STATIC_PORT" --name model-s --key-env FAKE_UPSTREAM_KEY 2>"$T/static.log" & pids+=($!)
READY=""
for i in $(seq 1 20); do
  READY="$(READY_OF model-s)"
  [ "$READY" = "True" ] && break; sleep 0.5
done
check "W-06 model-s ready on static" "True" "$READY"
sleep 2.5   # let a few successful polls reset the failure streak
S_PID="$(listener_pid $STATIC_PORT)"
echo "      killing operator session :$STATIC_PORT (pid $S_PID)"
kill -9 "$S_PID" 2>/dev/null || true
READY=""
for i in $(seq 1 20); do
  READY="$(READY_OF model-s)"
  [ "$READY" = "False" ] && break; sleep 0.5
done
check "W-06b static dead → modelReady false (dead_polls)" "False" "$READY"
check "W-06c poll path logged" "DEAD" "$(grep 'poll: base' "$T/router.log" | tail -1)"
C503="$(curl -s -D - -o /dev/null -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-s","max_tokens":4,"messages":[{"role":"user","content":"Hi"}]}' "$ROUTER/v1/chat/completions")"
check "W-06d request while dead → fast 503" "503" "$(echo "$C503" | head -1)"
check "W-06e 503 carries Retry-After" "Retry-After" "$C503"
READY=""
for i in $(seq 1 20); do
  READY="$(READY_OF model-s)"
  [ "$READY" = "True" ] && break; sleep 0.5
done
check "W-06f model-s self-healed onto a pool port" "True" "$READY"
check "W-06g router_upstreams shows model-s pool base" '"model-s":"http://127.0.0.1:159' "$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"

# ── W-08: swap stop-old is intentional (stopIntent via the swap path) ───────
# The model-s self-heal load's stopping_old phase (killing model-w's session
# as the single-GPU conflict) must fully finish first, or the POST below races
# it with a 409 and the ready-poll catches the stop's stale-ready window.
for i in $(seq 1 20); do
  PH="$(curl -s -H "$ADMIN" "$ROUTER/admin/swap" | python3 -c 'import json,sys; print(json.load(sys.stdin)["phase"])' 2>/dev/null)"
  [ "$PH" = "idle" ] && break; sleep 0.5
done
sleep 1.5   # let the conflict-stop's clearLoaded land
check "W-08a model-w cold after self-heal's conflict stop" '"key":"model-w","ready":false' "$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
check "W-08 swap to model-w 202" "202" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-w"}' "$ROUTER/admin/swap")"
READY=""
for i in $(seq 1 30); do
  READY="$(READY_OF model-w)"
  [ "$READY" = "True" ] && break; sleep 0.5
done
check "W-08b model-w ready (swap completed)" "True" "$READY"
# The stop-old phase runs AFTER model-w's ready flip, so wait for model-s's
# stop to land (the ≤1s window where both are still "ready" is the sequenced
# swap in progress, not a leak).
READY_S="True"
for i in $(seq 1 10); do
  READY_S="$(READY_OF model-s)"
  [ "$READY_S" = "False" ] && break; sleep 0.5
done
check "W-08c model-s stopped by swap (stopIntent)" "False" "$READY_S"
sleep 2.5
check "W-08d model-s still cold after grace" '"key":"model-s","ready":false' "$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
check "W-08e still exactly one DIED" "1" "$(grep -c 'DIED after ready' "$T/router.log")"
check "W-08f exactly one session in use" "1" "$(curl -s -H "$ADMIN" "$ROUTER/admin/state" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["pool"]["in_use"]))')"

# ── W-09: graceful shutdown still kills children (watcher must not leak) ────
W9_PORT="$(POOLPORT_OF model-w)"
kill -TERM "$ROUTER_PID" 2>/dev/null
sleep 3
if [ -n "$W9_PORT" ] && [[ "$W9_PORT" =~ ^[0-9]+$ ]]; then
  STILL="$(ss -tln | grep -cE "[:.]$W9_PORT([^0-9]|$)" || true)"
  check "W-09 shutdown stopped its session :$W9_PORT" "0" "$STILL"
fi
check "W-09b router process gone" "0" "$(pgrep -fc "$BIN" || true)"
check "W-09c no DIED during shutdown (closed guard)" "1" "$(grep -c 'DIED after ready' "$T/router.log")"

echo "=== RESULT: $pass passed, $fail failed ==="
[ "$fail" -eq 0 ]
