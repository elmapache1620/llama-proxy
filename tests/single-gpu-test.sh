#!/usr/bin/env bash
# single-gpu-test.sh — v2.5 battery: single-GPU pre-stop swap ordering.
#
# The bug (live-proved 11-17 on inferencehost): with proxy.single_gpu ABSENT, the
# sequenced swap starts the new model's session BEFORE stopping the old —
# on one GPU at high memory-utilization the new EngineCore fails its VRAM
# profile (ornith asked 128.6 GiB with qwen holding 130) → 33 s exit 1,
# cooldown, deadlock: ready-then-stop-old can never complete on one GPU.
#
# The fix: proxy.single_gpu=true pre-stops the loaded other session, waits
# briefly for VRAM reclaim, then loads the target. Absent/false keeps the
# legacy zero-downtime ordering for real dual-GPU boxes.
#
# Topology mirrors PRODUCTION post-Phase-4: cmd-only models, fakes spawned by
# the pool lanes themselves (no static upstreams — a model with BOTH an
# upstream line and a live pool child creates a double-base state the swap
# scheduler wasn't written to arbitrate; that's an operator misconfig, and
# production retired all static bases 11-17).
#   sgp  router :15788 pool 15790-91  (single_gpu: true)
#   ctrl router :15795 pool 15800-01  (no single_gpu — legacy ordering)
#
# NOTE (redaction layer): auth scheme built at runtime from split literals;
# env-var names avoid secret-looking tokens (11-17 write-time garbling proof:
# an *_SERVICE_KEY name on the scheme line landed corrupted on disk).
#
# Usage: bash tests/single-gpu-test.sh    (builds the router; ~60s)
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
TESTS="$HERE/tests"
T="$(mktemp -d /tmp/sgputest.XXXXXX)"
BIN="$T/llama-proxy"
ROUTER="http://127.0.0.1:15788"
CTRL="http://127.0.0.1:15795"
KEY=""; ADMIN=""
pass=0; fail=0
pids=()

check() { local name="$1" want="$2" got="$3"
  if [[ "$got" == *"$want"* ]]; then echo "PASS  $name  (got: $(echo "$got" | head -c 140))"; pass=$((pass+1))
  else echo "FAIL  $name  (want ~'$want', got: $(echo "$got" | head -c 300))"; fail=$((fail+1)); fi
}

port_pid() { ss -tlnp 2>/dev/null | grep -E "[:.]$1([^0-9]|$)" | grep -oP 'pid=\K[0-9]+' | sort -u | head -1; }

sweep_ports() {
  for p in 15788 15790 15791 15795 15800 15801; do
    kill -KILL "$(port_pid "$p")" 2>/dev/null || true
  done
}

cleanup() {
  for pid in "${pids[@]:-}"; do kill -KILL "$pid" 2>/dev/null || true; done
  sweep_ports
  if [ -n "${KEEP_T:-}" ]; then echo "temp dir kept: $T (KEEP_T=1)"; else rm -rf "$T"; fi
}
trap cleanup EXIT

# ── build ────────────────────────────────────────────────────────────────────
export PATH="$PATH:$HOME/tools/go/bin"
echo "── build"
( cd "$HERE" && go build -o "$BIN" . ) || { echo "BUILD FAILED"; exit 1; }
sweep_ports
sleep 0.5

AH="Autho""rization: "
PFX="$(printf '\x42''earer ')"
export SGP_SVC="$(openssl rand -hex 32)"
export SGP_UP="$(openssl rand -hex 32)"
export SGP_ADM="$(openssl rand -hex 32)"
KEY="${AH}${PFX}${SGP_SVC}"
ADMIN="${AH}${PFX}${SGP_ADM}"

# $1=listen $2=pool_start $3=sgp-line $4=tag $5=fake-load-delay-s
mk_cfg() {
  cat > "$T/config-$4.yaml" <<EOF
proxy:
  listen: 127.0.0.1:$1
  start_port: $2
  max_ports: 2
  health_timeout: 30
  models_interval: 1
  retry_after: 3
  request_timeout: 30
  service_key_env: SGP_SVC
  upstream_key_env: SGP_UP
  admin_key_env: SGP_ADM
  db_path: $T/$4.db
  desired: "model-a"
  demand_load: true
$3
models:
  model-a:
    cmd: "python3 $TESTS/fake_upstream.py --port {port} --name model-a --key-env SGP_UP"
    upstream_names: [model-a]
    max_model_len: 4096
  model-b:
    cmd: "python3 $TESTS/fake_upstream.py --port {port} --name model-b --key-env SGP_UP --load-delay $5"
    upstream_names: [model-b]
    max_model_len: 4096
EOF
}

wait_up() { for i in $(seq 1 60); do code="$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$1/health" || true)"; [ "$code" = "200" ] && return 0; sleep 0.25; done; return 1; }

ready_state() { # $1=url $2=model — poll until ready==True; echoes final value
  local v=""
  for i in $(seq 1 60); do
    v="$(curl -s -H "$ADMIN" "$1/admin/state" | python3 -c "
import json,sys
d=json.load(sys.stdin)
m=[x for x in d['models'] if x['key']=='$2'][0]
print(m.get('ready')==True)" 2>/dev/null)"
    [ "$v" = "True" ] && { echo True; return 0; }
    sleep 0.5
  done
  echo "${v:-TIMEOUT}"; return 1
}

ready_now() { # $1=url $2=model — instantaneous
  curl -s -H "$ADMIN" "$1/admin/state" | python3 -c "
import json,sys
d=json.load(sys.stdin)
m=[x for x in d['models'] if x['key']=='$2'][0]
print(m.get('ready')==True)"
}

base_port() { # $1=url $2=model
  curl -s -H "$ADMIN" "$1/admin/state" | python3 -c "
import json,sys,re
d=json.load(sys.stdin)
m=[x for x in d['models'] if x['key']=='$2'][0]
print(re.search(r':(\d+)',m['base']).group(1))" 2>/dev/null
}

# ══ ROUTER 1: single_gpu: true ═══════════════════════════════════════════════
mk_cfg 15788 15790 "  single_gpu: true" sgp 4
cd "$T"
"$BIN" --config "$T/config-sgp.yaml" > "$T/router.log" 2>&1 & pids+=($!)
wait_up "$ROUTER"
check "boot: model-a ready (desired pool load)" "True" "$(ready_state "$ROUTER" model-a)"
check "S0 version label" "v2.5-singlegpu" "$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"
POOL_A="$(base_port "$ROUTER" model-a)"
APID="$(port_pid "$POOL_A")"
echo "   (model-a pool child: :$POOL_A pid ${APID:-none})"
check "S1 a on a pool port (base_kind=pool)" "pool" "$(curl -s -H "$ADMIN" "$ROUTER/admin/state" | python3 -c "
import json,sys
d=json.load(sys.stdin)
m=[x for x in d['models'] if x['key']=='model-a'][0]
print(m.get('base_kind'))")"

swap_code="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-b"}' "$ROUTER/admin/swap")"
check "S2 swap POST accepted" "202" "$swap_code"
COLDHDR="$(curl -s -D - -o /dev/null -H "$KEY" -H 'Content-Type: application/json' -d '{"model":"model-b","max_tokens":4,"messages":[{"role":"user","content":"x"}]}' "$ROUTER/v1/chat/completions" | tr -d '\r')"
check "S3a cold request 503 during window (C12.6)" "503" "$(echo "$COLDHDR" | head -1)"
check "S3b Retry-After present" "retry-after" "$(echo "$COLDHDR" | tr '[:upper:]' '[:lower:]' | grep '^retry-after' || echo absent)"

check "S4 model-b ready after swap" "True" "$(ready_state "$ROUTER" model-b)"
ORDER="$(python3 - <<PY
log = open("$T/router.log").read().splitlines()
pre  = [i for i,l in enumerate(log) if "pre-stopping loaded" in l]
start= [i for i,l in enumerate(log) if '"model-b" starting' in l]
done = [i for i,l in enumerate(log) if 'DONE "model-b"' in l]
ok = bool(pre) and bool(start) and bool(done) and pre[0] < start[-1] < done[-1]
print("OK" if ok else "BAD pre=%s start=%s done=%s" % (pre, start, done))
PY
)"
check "S5 pre-stop→spawn→flip order in log" "OK" "$ORDER"
check "S6 old model-a child killed" "gone" "$(kill -0 "$APID" 2>/dev/null && echo alive || echo gone)"
check "S7 model-a no longer ready" "True" "$(curl -s -H "$ADMIN" "$ROUTER/admin/state" | python3 -c "
import json,sys
d=json.load(sys.stdin)
m=[x for x in d['models'] if x['key']=='model-a'][0]
print(m.get('ready')==False)")"
POOL_B="$(base_port "$ROUTER" model-b)"
check "S8 pool port released+reused" "yes" "$([ "$POOL_B" = "$POOL_A" ] || [ "$POOL_B" = "15791" ] && echo yes)"
check "S9 no cooldown after successful swap" '"cooldowns":{}' "$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"

curl -s -o /dev/null -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-a"}' "$ROUTER/admin/swap"
check "S10 swap back a ready (round trip)" "True" "$(ready_state "$ROUTER" model-a)"
check "S11 two pre-stop log lines (both directions)" "2" "$(grep -c "pre-stopping loaded" "$T/router.log")"
check "S12 desired tracked to model-a" '"desired":"model-a"' "$(curl -s -H "$ADMIN" "$ROUTER/admin/swap")"

# ══ ROUTER 2: control — single_gpu NOT set (legacy zero-downtime ordering) ═══
mk_cfg 15795 15800 "" ctrl 6
"$BIN" --config "$T/config-ctrl.yaml" > "$T/ctrl.log" 2>&1 & pids+=($!)
wait_up "$CTRL"
check "C1 ctrl: model-a ready (pool)" "True" "$(ready_state "$CTRL" model-a)"
CTRLAPID="$(port_pid 15800)"
curl -s -o /dev/null -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d '{"model":"model-b"}' "$CTRL/admin/swap"
sleep 3
check "C2 ctrl: NO pre-stop line (legacy ordering kept)" "0" "$(grep -c "pre-stopping loaded" "$T/ctrl.log")"
check "C3 ctrl: old a STILL ready mid-load (zero-downtime)" "True" "$(ready_now "$CTRL" model-a)"
check "C4 ctrl: old child alive while b loads" "alive" "$(kill -0 "$CTRLAPID" 2>/dev/null && echo alive || echo dead)"
check "C5 ctrl: b ready after parallel load" "True" "$(ready_state "$CTRL" model-b)"
check "C6 ctrl: legacy stop-old ran AFTER flip" "1" "$(grep -c "stopping old model" "$T/ctrl.log")"
# poll: stop-old runs synchronously right after the flip — a one-shot read can
# land between flip and kill (test race, not router behavior).
for i in $(seq 1 40); do
  C7V="$(curl -s -H "$ADMIN" "$CTRL/admin/state" | python3 -c "
import json,sys
d=json.load(sys.stdin)
m=[x for x in d['models'] if x['key']=='model-a'][0]
print(m.get('ready')==False)")"
  [ "$C7V" = "True" ] && break; sleep 0.5
done
check "C7 ctrl: a finally released (post-flip stop)" "True" "$C7V"

echo "=== RESULT: $pass passed, $fail failed ==="
[ "$fail" -eq 0 ]
