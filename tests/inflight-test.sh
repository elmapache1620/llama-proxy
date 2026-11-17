#!/usr/bin/env bash
# inflight-test.sh — S4 battery: in-flight table + operator cancel, fully LOCAL.
#
# Topology:
#   fake vLLM (chat-delay 5s)  :15701   (simulates a stuck generation)
#   router under test          :15708
#
# Plan (S4): fake upstream with artificial latency → row appears → cancel →
# fake logs the aborted request.
#
# Usage: bash tests/inflight-test.sh     (builds the router; ~30s)
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
TESTS="$HERE/tests"
T="$(mktemp -d /tmp/inflighttest.XXXXXX)"
BIN="$T/llama-proxy"
ROUTER="http://127.0.0.1:15708"
FAKE_PORT=15701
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

cleanup() {
  for pid in "${pids[@]:-}"; do kill -KILL "$pid" 2>/dev/null || true; done
  kill -KILL "$(ss -tlnp 2>/dev/null | grep -E "[:.]$FAKE_PORT([^0-9]\$)" | grep -oP 'pid=\K[0-9]+' | sort -u)" 2>/dev/null || true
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
  listen: 127.0.0.1:15708
  start_port: 15800
  max_ports: 4
  health_timeout: 5
  models_interval: 1
  retry_after: 3
  request_timeout: 30
  service_key_env: IF_SERVICE_KEY
  upstream_key_env: IF_UPSTREAM_KEY
  admin_key_env: IF_ADMIN_KEY
  db_path: $T/if.db
models:
  model-a:
    upstream: http://127.0.0.1:$FAKE_PORT
    max_model_len: 262144
EOF

# ── start fake + router ──────────────────────────────────────────────────────
# Dev keys generated out-of-band at runtime (never in this file, never in
# chat). Fake starts AFTER the export so it enforces the same upstream key.
export IF_SERVICE_KEY="$(openssl rand -hex 8)"
export IF_UPSTREAM_KEY="$(openssl rand -hex 8)"
export IF_ADMIN_KEY="$(openssl rand -hex 8)"
KEY="Authorization: Bearer $IF_SERVICE_KEY"
ADMIN="Authorization: Bearer $IF_ADMIN_KEY"
python3 "$TESTS/fake_upstream.py" --port "$FAKE_PORT" --name model-a --key-env IF_UPSTREAM_KEY --chat-delay 5 \
  2>"$T/fake.log" & pids+=($!)
cd "$T"
"$BIN" --config "$T/config.yaml" > "$T/router.log" 2>&1 & pids+=($!)
ROUTER_PID=$!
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

# ── S4-01..04: auth + snapshot shape ─────────────────────────────────────────
check "S4-01 inflight 401 no key"      "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/admin/inflight")"
check "S4-02 inflight 401 service key" "401" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/admin/inflight")"
check "S4-03 inflight 200 admin key"   "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/admin/inflight")"
IF0="$(curl -s -H "$ADMIN" "$ROUTER/admin/inflight")"
check "S4-04 snapshot shape (inflight list)" '"inflight":[]' "$IF0"
check "S4-04b snapshot shape (recent list)"  '"recent":' "$IF0"

# ── S4-05: slow request → row appears in the in-flight table ────────────────
(timeout 8 curl -s -N -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' \
  "$ROUTER/v1/chat/completions" > "$T/slow.txt" 2>&1) &
SLOW_PID=$!
# SSE capture (bootstrap + live frames) over the whole window
(timeout 4 curl -s -N -H "$ADMIN" "$ROUTER/admin/events" > "$T/ev.txt" 2>/dev/null) &
EV_PID=$!
sleep 0.7
IFJSON=""
for i in $(seq 1 20); do
  IFJSON="$(curl -s -H "$ADMIN" "$ROUTER/admin/inflight")"
  [[ "$IFJSON" == *'"path":"/v1/chat/completions"'* && "$IFJSON" == *'"model":"model-a"'* ]] && break
  sleep 0.25
done
check "S4-05 row live: path"   '"path":"/v1/chat/completions"' "$IFJSON"
check "S4-05 row live: model"  '"model":"model-a"' "$IFJSON"
check "S4-05 row live: method" '"method":"POST"' "$IFJSON"
check "S4-05 row live: remote" '"remote":"127.0.0.1"' "$IFJSON"
ID1="$(echo "$IFJSON" | python3 -c 'import json,sys
d=json.load(sys.stdin)
rows=[r for r in d["inflight"] if r["path"]=="/v1/chat/completions" and r.get("model")=="model-a"]
print(rows[0]["id"] if rows else "")' 2>/dev/null)"
[ -n "$ID1" ] || { echo "FAIL  S4-05 row id (could not parse)"; fail=$((fail+1)); }
echo "      in-flight row id: $ID1"

# ── S4-06: SSE carries a live inflight frame with the row ───────────────────
wait "$EV_PID" 2>/dev/null
check "S4-06 SSE bootstrap frame"    "event: inflight" "$(cat "$T/ev.txt")"
check "S4-06b SSE live frame w/ row" "\"id\":\"$ID1\"" "$(cat "$T/ev.txt")"

# ── S4-07..09: cancel endpoint ───────────────────────────────────────────────
check "S4-07 cancel 200 admin key"      "200" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" "$ROUTER/admin/inflight/$ID1/cancel")"
check "S4-08 cancel 401 service key"    "401" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$KEY" "$ROUTER/admin/inflight/$ID1/cancel")"
check "S4-09 cancel 404 unknown id"     "404" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" "$ROUTER/admin/inflight/99999/cancel")"

# ── S4-10..12: row completes as canceled; upstream saw the abort ────────────
wait "$SLOW_PID" 2>/dev/null
IFJSON=""
for i in $(seq 1 20); do
  IFJSON="$(curl -s -H "$ADMIN" "$ROUTER/admin/inflight")"
  [[ "$IFJSON" == *'"outcome":"canceled"'* ]] && break
  sleep 0.25
done
CANCHECK="$(echo "$IFJSON" | python3 -c 'import json,sys
d=json.load(sys.stdin)
live=[r for r in d["inflight"] if r["id"]=="'"$ID1"'"]
rec=[r for r in d["recent"] if r["id"]=="'"$ID1"'"]
print("OK" if not live and rec and rec[0]["outcome"]=="canceled" else "BAD live=%s rec=%s" % (live, rec))' 2>/dev/null)"
check "S4-10 row moved to recent as canceled" "OK" "$CANCHECK"
# The fake logs the abort when its own 5s sleep ends (~5s after the request
# started), so poll for it — a single immediate grep raced the sleep.
ABORTLINE=""
for i in $(seq 1 20); do
  ABORTLINE="$(grep 'ABORTED' "$T/fake.log" 2>/dev/null | head -1)"
  [ -n "$ABORTLINE" ] && break; sleep 0.25
done
check "S4-11 fake upstream logged abort" "ABORTED /v1/chat/completions" "$ABORTLINE"
check "S4-12 router logged operator cancel" "canceled by operator" "$(grep 'canceled by operator' "$T/router.log" | head -1)"

# ── S4-13: normal completion → recent row ok + bytes/4 token estimates ──────
curl -s -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' \
  "$ROUTER/v1/chat/completions" > "$T/ok.txt"
IFJSON="$(curl -s -H "$ADMIN" "$ROUTER/admin/inflight")"
echo "$IFJSON" > "$T/if13.json"
OKCHECK="$(echo "$IFJSON" | python3 -c 'import json,sys
d=json.load(sys.stdin)
rows=[r for r in d["recent"] if r.get("model")=="model-a" and r["outcome"]=="ok" and r["status"]==200]
r=rows[0] if rows else None
print("OK" if r and r["in_tok"]>0 and r["out_tok"]>0 and r["duration_ms"]>0 else "BAD %s" % r)' 2>/dev/null)"
check "S4-13 recent ok row (200 + token estimates)" "OK" "$OKCHECK"

# ── S4-14: fresh SSE connection gets the full picture (bootstrap + history) ─
EV2="$(timeout 2 curl -s -N -H "$ADMIN" "$ROUTER/admin/events" | head -c 8000)"
check "S4-14 fresh SSE inflight bootstrap" "event: inflight" "$EV2"
check "S4-14b fresh SSE recent history"    '"outcome":"canceled"' "$EV2"

# ── S4-15: version label ─────────────────────────────────────────────────────
check "S4-15 version v2.5-singlegpu" "v2.5-singlegpu" "$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"

echo "=== RESULT: $pass passed, $fail failed ==="
[ "$fail" -eq 0 ]
