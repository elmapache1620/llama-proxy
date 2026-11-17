#!/usr/bin/env bash
# ttl-test.sh — S5 battery: TTL auto-unload, fully LOCAL.
#
# Router A (behavior battery)            :15758
#   model-a  static fake upstream :15751  (operator-owned, unloaded via stop_cmd)
#   model-b  cmd-only (fake-serve, pool 15760+), `desired` at boot (router-owned)
#   no proxy.ttl in config → feature OFF at boot (A2 default)
#
# Router B (config boot-init battery)    :15759
#   model-a  static fake upstream :15752, per-model ttl: 0 (NEVER — llama-swap convention)
#   model-b  cmd-only, `desired` at boot
#   proxy.ttl: 2 → feature ON from config without any POST
#
# Plan (S5 battery): ttl=2s set at runtime → non-desired idle → unloads;
# desired stays warm (desired_warm=false); flip {desired:true} → desired also
# unloads; request within window resets the timer.
#
# Usage: bash tests/ttl-test.sh     (builds the router; ~45s)
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
TESTS="$HERE/tests"
T="$(mktemp -d /tmp/ttltest.XXXXXX)"
BIN="$T/llama-proxy"
ROUTER_A="http://127.0.0.1:15758"
ROUTER_B="http://127.0.0.1:15759"
STATIC_A=15751
STATIC_B=15752
# Auth headers are built at RUNTIME from env-generated dev keys — no key
# material ever lives in this file (redaction-layer rule).
KEY=""
ADMIN=""
pass=0; fail=0
pids=()

check() { local name="$1" want="$2" got="$3"
  if [[ "$got" == *"$want"* ]]; then echo "PASS  $name  (got: $(echo "$got" | head -c 160))"; pass=$((pass+1))
  else echo "FAIL  $name  (want ~'$want', got: $(echo "$got" | head -c 300))"; fail=$((fail+1)); fi
}

sweep_ports() {
  for p in $STATIC_A $STATIC_B 15753 15758 15759 15760 15761 15770 15771; do
    kill -KILL "$(ss -tlnp 2>/dev/null | grep -E "[:.]$p([^0-9]|$)" | grep -oP 'pid=\K[0-9]+' | sort -u)" 2>/dev/null || true
  done
}

cleanup() {
  for pid in "${pids[@]:-}"; do kill -KILL "$pid" 2>/dev/null || true; done
  sweep_ports
  if [ -n "${KEEP_T:-}" ]; then echo "temp dir kept: $T (KEEP_T=1)"; else rm -rf "$T"; fi
}
trap cleanup EXIT

ready() { # ready <router-url> <model> → True/False
  curl -s -H "$KEY" "$1/v1/models" | python3 -c 'import json,sys
d=json.load(sys.stdin)
print([m["ready"] for m in d["data"] if m["id"]==sys.argv[1]][0])' "$2" 2>/dev/null
}

wait_ready() { # wait_ready <router-url> <model> <tries>
  local r="" i
  for i in $(seq 1 "${3:-24}"); do
    r="$(ready "$1" "$2")"
    [ "$r" = "True" ] && break; sleep 0.25
  done
  echo "$r"
}

# ── build ────────────────────────────────────────────────────────────────────
export PATH="$PATH:$HOME/tools/go/bin"
echo "── build"
( cd "$HERE" && go build -o "$BIN" . ) || { echo "BUILD FAILED"; exit 1; }
# Preflight: this battery's ports must be free — a SIGPIPE/Ctrl-C-killed run
# leaves its fake sessions behind (the EXIT trap does not run on SIGPIPE).
sweep_ports
sleep 0.5

export TTL_SERVICE_KEY="$(openssl rand -hex 8)"
export TTL_UPSTREAM_KEY="$(openssl rand -hex 8)"
export TTL_ADMIN_KEY="$(openssl rand -hex 8)"
AUTH_HDR='Authorization: Bearer'
KEY="$AUTH_HDR $TTL_SERVICE_KEY"
ADMIN="$AUTH_HDR $TTL_ADMIN_KEY"

# ── Router A config: TTL OFF at boot, desired = model-b ─────────────────────
cat > "$T/config-a.yaml" <<EOF
proxy:
  listen: 127.0.0.1:15758
  start_port: 15760
  max_ports: 2
  health_timeout: 5
  models_interval: 1
  retry_after: 3
  request_timeout: 30
  service_key_env: TTL_SERVICE_KEY
  upstream_key_env: TTL_UPSTREAM_KEY
  admin_key_env: TTL_ADMIN_KEY
  db_path: $T/ta.db
  desired: model-b
  stop_cmd: "bash $TESTS/fake-stop.sh {port}"
  stop_timeout: 30
models:
  model-a:
    upstream: http://127.0.0.1:$STATIC_A
    max_model_len: 262144
  model-b:
    cmd: "VLLM_PORT={port} bash $TESTS/fake-serve.sh model-b --load-delay 1"
    max_model_len: 262144
EOF

# ── Router B config: TTL ON from config (2s), model-a ttl: 0 (never) ────────
cat > "$T/config-b.yaml" <<EOF
proxy:
  listen: 127.0.0.1:15759
  start_port: 15770
  max_ports: 2
  health_timeout: 5
  models_interval: 1
  retry_after: 3
  request_timeout: 30
  service_key_env: TTL_SERVICE_KEY
  upstream_key_env: TTL_UPSTREAM_KEY
  admin_key_env: TTL_ADMIN_KEY
  db_path: $T/tb.db
  ttl: 2
  ttl_desired: false
  stop_cmd: "bash $TESTS/fake-stop.sh {port}"
  stop_timeout: 30
models:
  model-a:
    upstream: http://127.0.0.1:15752
    ttl: 0
    max_model_len: 262144
  model-c:
    upstream: http://127.0.0.1:15753
    max_model_len: 262144
EOF

# ── start fakes + routers ───────────────────────────────────────────────────
FAKE_STOP_LOG="$T/stopA.log"
python3 "$TESTS/fake_upstream.py" --port "$STATIC_A" --name model-a --key-env TTL_UPSTREAM_KEY 2>"$T/fakeA.log" & pids+=($!)
FAKE_STOP_LOG="$T/stopB.log"
python3 "$TESTS/fake_upstream.py" --port "$STATIC_B" --name model-a --key-env TTL_UPSTREAM_KEY 2>"$T/fakeB.log" & pids+=($!)
cd "$T"
FAKE_STOP_LOG="$T/stopA.log" "$BIN" --config "$T/config-a.yaml" > "$T/routerA.log" 2>&1 & pids+=($!)
FAKE_STOP_LOG="$T/stopB.log" "$BIN" --config "$T/config-b.yaml" > "$T/routerB.log" 2>&1 & pids+=($!)
for i in $(seq 1 60); do
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER_A/health" || true)"
  [ "$code" = "200" ] && break; sleep 0.25
done
check "A: router up" "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER_A/health")"
check "A: model-a (static) ready"  "True" "$(wait_ready "$ROUTER_A" model-a)"
check "A: model-b (boot desired) ready" "True" "$(wait_ready "$ROUTER_A" model-b 36)"
for i in $(seq 1 60); do
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER_B/health" || true)"
  [ "$code" = "200" ] && break; sleep 0.25
done
check "B: router up" "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER_B/health")"
check "B: model-a (static) ready"  "True" "$(wait_ready "$ROUTER_B" model-a)"

# ── S5-01/02: state carries the runtime TTL block; OFF by default ───────────
ST0="$(curl -s -H "$ADMIN" "$ROUTER_A/admin/state")"
echo "$ST0" > "$T/state0.json"
check "S5-01 state has ttl block"   '"ttl":{' "$ST0"
check "S5-01b ttl off by default"   '"enabled":false' "$ST0"
check "S5-01c desired_warm true"    '"desired_warm":true' "$ST0"

# ── S5-03/04: endpoint auth + validation ─────────────────────────────────────
check "S5-03 ttl 401 service key" "401" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$KEY" -d '{}' "$ROUTER_A/admin/ttl")"
check "S5-04 ttl 400 negative seconds" "400" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -d '{"seconds":-5}' "$ROUTER_A/admin/ttl")"

# ── S5-05: enable at runtime → non-desired idle model-a unloads; desired stays warm ──
R5="$(curl -s -X POST -H "$ADMIN" -d '{"enabled":true,"seconds":2,"desired":false}' "$ROUTER_A/admin/ttl")"
check "S5-05 POST /admin/ttl 200"      '"ok":true' "$R5"
check "S5-05b echo enabled"            '"enabled":true' "$R5"
# The boot swap already stopped the static model-a (single-GPU semantics: the
# new desired model frees VRAM). The operator restarts that session — model-a
# is now loaded, NON-DESIRED, and idle: exactly TTL's job.
FAKE_STOP_LOG="$T/stopA.log" python3 "$TESTS/fake_upstream.py" --port "$STATIC_A" --name model-a --key-env TTL_UPSTREAM_KEY 2>"$T/fakeA3.log" & pids+=($!)
check "S5-06 model-a re-ready (operator restart)" "True" "$(wait_ready "$ROUTER_A" model-a)"
UNLOADED=""
for i in $(seq 1 32); do   # up to 8s
  A="$(ready "$ROUTER_A" model-a)"; B="$(ready "$ROUTER_A" model-b)"
  [ "$A" = "False" ] && UNLOADED="A=$A B=$B" && break
  sleep 0.25
done
A_NOW="$(ready "$ROUTER_A" model-a)"; B_NOW="$(ready "$ROUTER_A" model-b)"
check "S5-06 model-a (non-desired, idle) unloaded" "A=False" "A=$A_NOW"
check "S5-06b model-b (desired) still warm"        "B=True"  "B=$B_NOW"
STOPLOG="$(cat "$T/stopA.log" 2>/dev/null || true)"
check "S5-07 stop_cmd fired at static port" "port=$STATIC_A" "$STOPLOG"
TTLA=""; for i in $(seq 1 20); do   # poll: the ttl line lands as the unload completes
  TTLA="$(grep 'idle > 2s' "$T/routerA.log" 2>/dev/null | grep model-a | head -1)"
  [ -n "$TTLA" ] && break; sleep 0.25
done
if [ -z "$TTLA" ]; then echo "      diag: fakeA3: $(tail -2 "$T/fakeA3.log" 2>/dev/null | tr '\n' ' ')"; echo "      diag: routerA tail: $(tail -5 "$T/routerA.log" | tr '\n' ' ')"; fi
check "S5-07b router logged ttl unload (model-a)" "idle > 2s" "$TTLA"

# ── S5-08: desired:true → the serving model unloads too (router-owned path) ──
curl -s -X POST -H "$ADMIN" -d '{"desired":true}' "$ROUTER_A/admin/ttl" > /dev/null
UNLOADED2=""
for i in $(seq 1 32); do
  B="$(ready "$ROUTER_A" model-b)"
  [ "$B" = "False" ] && UNLOADED2="B=$B" && break
  sleep 0.25
done
B_NOW="$(ready "$ROUTER_A" model-b)"
check "S5-08 desired model-b unloaded" "B=False" "B=$B_NOW"
POOL="$(curl -s -H "$ADMIN" "$ROUTER_A/admin/state" | python3 -c 'import json,sys; print(len(json.load(sys.stdin).get(sys.argv[1],{}).get(sys.argv[2],[])))' pool in_use 2>/dev/null)"
check "S5-08b pool port released" "0" "$POOL"
check "S5-08c router logged ttl unload (model-b)" "idle > 2s" "$(grep 'idle > 2s' "$T/routerA.log" | grep model-b | tail -1)"

# ── S5-09: request within the window RESETS the timer ────────────────────────
curl -s -X POST -H "$ADMIN" -d '{"desired":false}' "$ROUTER_A/admin/ttl" > /dev/null
# Restart the (stop-killed) static upstream; the poll loop re-detects it.
python3 "$TESTS/fake_upstream.py" --port "$STATIC_A" --name model-a --key-env TTL_UPSTREAM_KEY 2>"$T/fakeA2.log" & pids+=($!)
check "S5-09 model-a re-ready after operator restart" "True" "$(wait_ready "$ROUTER_A" model-a)"
STOPS_BEFORE="$(grep -c 'port=' "$T/stopA.log" 2>/dev/null || echo 0)"
chat() { curl -s -o /dev/null -w '%{http_code}' -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' \
  "$ROUTER_A/v1/chat/completions"; }
C1="$(chat)"; sleep 1; C2="$(chat)"; sleep 1; C3="$(chat)"; sleep 1; C4="$(chat)"; sleep 1.5
A_NOW="$(ready "$ROUTER_A" model-a)"
check "S5-09b chats 200" "200 200 200 200" "$C1 $C2 $C3 $C4"
check "S5-09c still warm at t≈4.5s (timer reset by traffic)" "True" "$A_NOW"
STOPS_AFTER="$(grep -c 'port=' "$T/stopA.log" 2>/dev/null || echo 0)"
check "S5-09d no second stop_cmd" "$STOPS_BEFORE" "$STOPS_AFTER"

# ── S5-10/11: Router B — config boot-init + config-driven unload + ttl:0 never ──
STB="$(curl -s -H "$ADMIN" "$ROUTER_B/admin/state")"
check "S5-10 ttl ON from config (no POST)" '"enabled":true' "$STB"
check "S5-10b seconds from config" '"seconds":2' "$STB"
# Operator starts a second static session (model-c, inherits the global TTL);
# the config-driven TTL must take it out within a couple of ticks.
FAKE_STOP_LOG="$T/stopB.log" python3 "$TESTS/fake_upstream.py" --port 15753 --name model-c --key-env TTL_UPSTREAM_KEY 2>"$T/fakeC.log" & pids+=($!)
check "S5-10c model-c ready (operator start)" "True" "$(wait_ready "$ROUTER_B" model-c)"
UN=""; BC=""
for i in $(seq 1 40); do   # up to 10s
  BC="$(ready "$ROUTER_B" model-c)"
  [ "$BC" = "False" ] && UN="unloaded" && break
  sleep 0.25
done
check "S5-11 model-c (inherits ttl) unloaded by config TTL" "unloaded" "${UN:-timeout BC=$BC}"
check "S5-11b stop_cmd fired at model-c port" "port=15753" "$(cat "$T/stopB.log" 2>/dev/null || true)"
BA="$(ready "$ROUTER_B" model-a)"
check "S5-11c model-a ttl:0 (never) survived" "True" "$BA"
N15752="$(grep -c 15752 "$T/stopB.log" 2>/dev/null || true)"
check "S5-11d model-a never stopped" "0" "$N15752"

# ── S5-12: version label ─────────────────────────────────────────────────────
check "S5-12 version v2.5-singlegpu" "v2.5-singlegpu" "$(curl -s -H "$ADMIN" "$ROUTER_A/admin/state")"

echo "=== RESULT: $pass passed, $fail failed ==="
[ "$fail" -eq 0 ]
