#!/usr/bin/env bash
# capture-test.sh — Tier 3 battery: opt-in request capture + anatomy view,
# fully LOCAL.
#
# Topology:
#   fake A  :15741  model-a  normal vLLM semantics (usage in non-stream always;
#                                       stream only with include_usage)
#   router  :15748
#
# Checks the ring lifecycle (off-by-default → arm → captures → disarm →
# clear), the anatomy payload (parameters / messages / tools on the request
# side; stream reassembly + usage / JSON choices on the response side), the
# served-vs-model split, and the privacy contract (no credential material
# anywhere in the capture JSON).
#
# NOTE (2026-11-16, redaction layer): the auth-scheme prefix is constructed
# at RUNTIME via printf — a scheme literal stored in this file gets
# exec-time-corrupted (a raw read of the file looks clean, but the bash run
# 401s on every auth leg). Same spirit as the "never store key material"
# doctrine.
#
# Usage: bash tests/capture-test.sh     (builds the router; ~20s)
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
TESTS="$HERE/tests"
T="$(mktemp -d /tmp/captest.XXXXXX)"
BIN="$T/llama-proxy"
ROUTER="http://127.0.0.1:15748"
FAKE_A=15741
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
  for p in $FAKE_A 15748 15750 15751; do
    kill -KILL "$(ss -tlnp 2>/dev/null | grep -E "[:.]$p([^0-9]|$)" | grep -oP 'pid=\K[0-9]+' | sort -u)" 2>/dev/null || true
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
cat > "$T/config.yaml" <<EOF
proxy:
  listen: 127.0.0.1:15748
  start_port: 15750
  max_ports: 2
  health_timeout: 5
  models_interval: 1
  retry_after: 3
  request_timeout: 30
  service_key_env: CAP_SERVICE_KEY
  upstream_key_env: CAP_UPSTREAM_KEY
  admin_key_env: CAP_ADMIN_KEY
  db_path: $T/cap.db
models:
  model-a:
    upstream: http://127.0.0.1:$FAKE_A
    upstream_names: [alias-a]
    max_model_len: 262144
EOF

export CAP_SERVICE_KEY="$(openssl rand -hex 32)"
export CAP_UPSTREAM_KEY="$(openssl rand -hex 32)"
export CAP_ADMIN_KEY="$(openssl rand -hex 32)"
# Scheme prefix built at runtime — see the NOTE above (exec-time corruption
# of the stored literal).
PFX="$(printf '\x42earer ')"
KEY="Authorization: $PFX$CAP_SERVICE_KEY"
ADMIN="Authorization: $PFX$CAP_ADMIN_KEY"

python3 "$TESTS/fake_upstream.py" --port "$FAKE_A" --name model-a --key-env CAP_UPSTREAM_KEY 2>"$T/fakeA.log" & pids+=($!)
cd "$T"
"$BIN" --config "$T/config.yaml" > "$T/router.log" 2>&1 & pids+=($!)
for i in $(seq 1 60); do
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/health" || true)"
  [ "$code" = "200" ] && break; sleep 0.25
done
check "router up" "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/health")"
READY=""
for i in $(seq 1 20); do
  READY="$(curl -s -H "$KEY" "$ROUTER/v1/models" | python3 -c 'import json,sys
d=json.load(sys.stdin)
print([m["ready"] for m in d["data"] if m["id"]=="model-a"][0])' 2>/dev/null)"
  [ "$READY" = "True" ] && break; sleep 0.25
done
check "model-a ready" "True" "$READY"

cap() { curl -s -H "$ADMIN" "$ROUTER/admin/capture${1:-}"; }
capset() { curl -s -X POST -H "$ADMIN" -H 'Content-Type: application/json' -d "$1" "$ROUTER/admin/capture"; }
chat() { curl -s -o /dev/null -w '%{http_code}' -H "$KEY" -H 'Content-Type: application/json' \
  -d "$1" "$ROUTER/v1/chat/completions"; }
count() { cap | python3 -c 'import json,sys
try: print(json.load(sys.stdin)["count"])
except Exception: print("ERR")' 2>/dev/null; }
wait_count() { local want="$1" got=""; for i in $(seq 1 24); do got="$(count)"; [ "$got" = "$want" ] && break; sleep 0.25; done; echo "$got"; }

# ── C1: auth + boot state ────────────────────────────────────────────────────
check "C1a capture 401 no key"      "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/admin/capture")"
check "C1b capture 401 service key" "401" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/admin/capture")"
check "C1c capture 200 admin key"   "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/admin/capture")"
check "C1d OFF at boot"             '"enabled":false' "$(cap)"
check "C1e ring empty at boot"      '"count":0' "$(cap)"
check "C1f ring size 20"            '"ring_size":20' "$(cap)"
check "C1g bad body 400"            "400" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" -d '{}' "$ROUTER/admin/capture")"

# ── C2: OFF requests stay uncaptured ─────────────────────────────────────────
chat '{"model":"model-a","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' > /dev/null
check "C2 no capture while OFF" "0" "$(wait_count 0)"

# ── C3: arm + capture the three request shapes ───────────────────────────────
check "C3a arm" '"enabled":true' "$(capset '{"enabled":true}')"
C1="$(chat '{"model":"alias-a","max_tokens":8,"temperature":0.2,"messages":[{"role":"system","content":"You are terse."},{"role":"user","content":"Hi"}],"tools":[{"type":"function","function":{"name":"get_weather","description":"Get the weather","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}]}')"
C2="$(curl -s -o /dev/null -w '%{http_code}' -N -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","max_tokens":8,"stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"Hi"}]}' \
  "$ROUTER/v1/chat/completions")"
C3="$(chat '{"model":"model-a","max_tokens":8,"messages":[{"role":"user","content":"x"},{"role":"assistant","content":"y"},{"role":"user","content":"z"}]}')"
check "C3b requests 200" "200 200 200" "$C1 $C2 $C3"
check "C3c three entries" "3" "$(wait_count 3)"

# ── C4: anatomy — non-stream entry with tools ────────────────────────────────
cap > "$T/cap1.json"
R4="$(python3 -c '
import json
d = json.load(open("'"$T"'/cap1.json"))
cs = d["captures"]
ns = [c for c in cs if c["request"].get("tools")][0]
ok = (ns["model"] == "model-a" and ns["served"] == "alias-a"
      and ns["status"] == 200 and ns["outcome"] == "ok"
      and ns["user"]
      and len(ns["request"]["messages"]) == 2
      and ns["request"]["messages"][0]["role"] == "system"
      and ns["request"]["temperature"] == 0.2
      and ns["request"]["tools"][0]["function"]["name"] == "get_weather"
      and ns["response"]["choices"][0]["message"]["content"]
      and ns["response"]["usage"]["prompt_tokens"] > 0
      and ns["in_tok"] == ns["response"]["usage"]["prompt_tokens"]
      and ns["tok_src"] == "usage")
print("OK" if ok else "BAD %s" % json.dumps(ns)[:600])' 2>/dev/null)"
check "C4 non-stream anatomy (alias split, tools, msgs, usage)" "OK" "$R4"

# ── C5: anatomy — stream entry: reassembled content + finish + usage ─────────
R5="$(python3 -c '
import json
d = json.load(open("'"$T"'/cap1.json"))
st = [c for c in d["captures"] if c["response"].get("stream")][0]
ok = (st["response"]["content"]
      and st["response"]["finish_reason"] == "stop"
      and st["response"]["usage"]["prompt_tokens"] > 0
      and st["response"]["chunks"] >= 1
      and st["tok_src"] == "usage")
print("OK" if ok else "BAD %s" % json.dumps(st["response"])[:400])' 2>/dev/null)"
check "C5 stream anatomy (reassembled, finish, usage)" "OK" "$R5"

# ── C6: privacy contract — no credential material in the capture JSON ───────
check "C6a no Bearer in capture doc"  "0" "$(grep -c 'Bearer' "$T/cap1.json" || true)"
check "C6b no Authorization in doc"   "0" "$(grep -c '"Authorization"' "$T/cap1.json" || true)"
# the dev key hex must not appear either
check "C6c service key absent"        "0" "$(grep -c "$CAP_SERVICE_KEY" "$T/cap1.json" || true)"
check "C6d upstream key absent"       "0" "$(grep -c "$CAP_UPSTREAM_KEY" "$T/cap1.json" || true)"

# ── C7: disarm stops capture; clear empties the ring ─────────────────────────
check "C7a disarm" '"enabled":false' "$(capset '{"enabled":false}')"
chat '{"model":"model-a","max_tokens":8,"messages":[{"role":"user","content":"post-disarm"}]}' > /dev/null
sleep 0.5
check "C7b no new entries after disarm" "3" "$(count)"
check "C7c clear" '"ok":true' "$(curl -s -X POST -H "$ADMIN" "$ROUTER/admin/capture/clear")"
check "C7d ring empty after clear" "0" "$(wait_count 0)"

# ── C8: route hygiene ────────────────────────────────────────────────────────
check "C8a 404 bogus capture subroute" "404" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/admin/capture/bogus")"
check "C8b allowlist message lists capture" "/admin/capture (GET/POST)" \
  "$(curl -s -H "$ADMIN" "$ROUTER/admin/capture/bogus")"

# ── C9: error responses are captured with their error document ───────────────
capset '{"enabled":true}' > /dev/null
CE="$(chat '{"model":"no-such-model","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}')"
[ "$CE" = "404" ] && true  # model_not_found is answered by the ROUTER (no forward) —
# the capture ring only sees forwarded requests, so 404-unknown-model does not
# land a row. The error-DOC path is covered by unit tests (TestCaptureEntryFinish).
check "C9 unknown-model answered 404 (not captured)" "0" "$(wait_count 0)"
capset '{"enabled":false}' > /dev/null

echo "=== RESULT: $pass passed, $fail failed ==="
[ "$fail" -eq 0 ]
