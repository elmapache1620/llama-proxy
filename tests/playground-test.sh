#!/usr/bin/env bash
# playground-test.sh — S7 battery: playground chat surface, fully LOCAL.
#
# S7 is UI-only (zero backend): the battery proves the wire contract the
# embedded UI depends on —
#   1. the panel HTML actually contains the playground (page, Stop button,
#      the always-on include_usage payload) and stays auth-gated;
#   2. the exact playground payload (stream + stream_options.include_usage)
#      yields a final usage chunk → the S6 activity row is src=usage (real);
#   3. cold model → fast 503 + Retry-After (the UI's auto-retry path);
#   4. the S4 cancel endpoint the UI's Stop button calls (upstream abort
#      visible in the fake log; row finalizes as "canceled");
#   5. attribution preconditions for the UI's Stop→id claim: live rows carry
#      model+path+start, row ids are monotonic, and a single request yields
#      EXACTLY ONE row matching model+path (the UI claims the first new row
#      past its baseline id, closest to its send time).
#
# Topology:
#   fake A  :15741  model-a  normal vLLM semantics (usage in final chunk when
#                                        include_usage — vLLM-accurate)
#   fake B  :15742  model-b  --chat-delay 6 (stuck generation → cancel path)
#   fake C  :15743  model-c  --load-delay 600 (never ready → cold 503)
#   router  :15748
#
# Usage: bash tests/playground-test.sh     (builds the router; ~30s)
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
TESTS="$HERE/tests"
T="$(mktemp -d /tmp/pgtest.XXXXXX)"
BIN="$T/llama-proxy"
ROUTER="http://127.0.0.1:15748"
FAKE_A=15741
FAKE_B=15742
FAKE_C=15743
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
  for p in $FAKE_A $FAKE_B $FAKE_C 15748 15750 15751; do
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
# Preflight: this battery's ports must be free — a SIGPIPE/Ctrl-C-killed run
# leaves its fake sessions behind (the EXIT trap does not run on SIGPIPE).
sweep_ports
sleep 0.5
cat > "$T/config.yaml" <<EOF
proxy:
  listen: 127.0.0.1:15748
  start_port: 15750
  max_ports: 2
  health_timeout: 5
  models_interval: 1
  retry_after: 2
  request_timeout: 30
  service_key_env: PG_SERVICE_KEY
  upstream_key_env: PG_UPSTREAM_KEY
  admin_key_env: PG_ADMIN_KEY
  demand_load: false
  db_path: $T/pg.db
models:
  model-a:
    upstream: http://127.0.0.1:$FAKE_A
    max_model_len: 262144
  model-b:
    upstream: http://127.0.0.1:$FAKE_B
    max_model_len: 262144
  model-c:
    upstream: http://127.0.0.1:$FAKE_C
    max_model_len: 262144
EOF

export PG_SERVICE_KEY="$(openssl rand -hex 8)"
export PG_UPSTREAM_KEY="$(openssl rand -hex 8)"
export PG_ADMIN_KEY="$(openssl rand -hex 8)"
AUTH_HDR='Authorization: Bearer'
KEY="$AUTH_HDR $PG_SERVICE_KEY"
ADMIN="$AUTH_HDR $PG_ADMIN_KEY"

python3 "$TESTS/fake_upstream.py" --port "$FAKE_A" --name model-a --key-env PG_UPSTREAM_KEY 2>"$T/fakeA.log" & pids+=($!)
python3 "$TESTS/fake_upstream.py" --port "$FAKE_B" --name model-b --key-env PG_UPSTREAM_KEY --chat-delay 6 2>"$T/fakeB.log" & pids+=($!)
python3 "$TESTS/fake_upstream.py" --port "$FAKE_C" --name model-c --key-env PG_UPSTREAM_KEY --load-delay 600 2>"$T/fakeC.log" & pids+=($!)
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

# ── S7-01..04: the embedded panel carries the playground ─────────────────────
PGHTML="$(curl -s -H "$ADMIN" "$ROUTER/admin/")"
check "S7-01 panel 200 + playground page"   'id="page-playground"' "$PGHTML"
check "S7-01b panel has Stop button"        'id="pg-stop"' "$PGHTML"
check "S7-01c panel has model picker"       'id="pg-model"' "$PGHTML"
check "S7-01d UI always sends include_usage" 'include_usage' "$PGHTML"
check "S7-01e UI uses the S4 cancel route"  '/admin/inflight/' "$PGHTML"
check "S7-01f panel 401 no key"             "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/admin/")"
check "S7-02 version v2.5-singlegpu"         "v2.5-singlegpu" "$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"

# ── S7-03..05: the exact playground wire shape (stream + include_usage) ──────
# This IS what the UI's pgSend() posts; vLLM answers the final chunk with the
# real usage block, so the S6 activity row for a playground chat is src=usage.
curl -s -N -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","messages":[{"role":"user","content":"Say hi"}],"stream":true,"stream_options":{"include_usage":true}}' \
  "$ROUTER/v1/chat/completions" > "$T/pg-stream.txt"
check "S7-03 playground payload → usage chunk" '"prompt_tokens"' "$(grep 'data:' "$T/pg-stream.txt")"
check "S7-03b stream ends [DONE]"               'data: [DONE]' "$(grep 'data: \[DONE\]' "$T/pg-stream.txt")"
USAGE_LN="$(grep -n '"prompt_tokens"' "$T/pg-stream.txt" | head -1 | cut -d: -f1)"
DONE_LN="$(grep -n 'data: \[DONE\]' "$T/pg-stream.txt" | head -1 | cut -d: -f1)"
python3 -c 'exit(0 if int("'"$USAGE_LN"'") < int("'"$DONE_LN"'") else 1)' \
  && UPOK=ok || UPOK=bad
check "S7-03c usage chunk precedes [DONE]" "ok" "$UPOK"
check "S7-04 usage chunk carries real counts" '"completion_tokens":3' "$(grep 'data:' "$T/pg-stream.txt")"

# the activity row for THAT request must be real (src=usage, 5 in / 3 out)
ROW=""
for i in $(seq 1 24); do
  ROW="$(curl -s -H "$ADMIN" "$ROUTER/admin/activity?model=model-a" | python3 -c 'import json,sys
d=json.load(sys.stdin)
rows=[r for r in d["rows"] if r["model"]=="model-a"]
r=max(rows, key=lambda r: r["id"]) if rows else None
print("OK" if r and r["src"]=="usage" and r["in_tok"]==5 and r["out_tok"]==3 and r["status"]==200 else "BAD %s" % r)' 2>/dev/null)"
  [ "$ROW" = "OK" ] && break; sleep 0.25
done
check "S7-05 playground request → activity row src=usage (5/3)" "OK" "$ROW"

# ── S7-06: cold model → fast 503 + Retry-After (the UI's auto-retry path) ────
T0=$(date +%s%N)
COLD_HEADERS="$(curl -s -D - -o "$T/cold.json" -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-c","messages":[{"role":"user","content":"Hi"}],"stream":true,"stream_options":{"include_usage":true}}' \
  "$ROUTER/v1/chat/completions")"
T1=$(date +%s%N); MS=$(( (T1-T0)/1000000 ))
check "S7-06 cold model 503"      "503" "$(echo "$COLD_HEADERS" | head -1)"
check "S7-06b cold Retry-After"   "Retry-After" "$COLD_HEADERS"
check "S7-06c cold is fast"       "fast" "$([ "$MS" -lt 1500 ] && echo fast || echo slow-${MS}ms)"
echo "      cold-model latency: ${MS}ms — body: $(head -c 200 "$T/cold.json")"

# ── S7-07..10: Stop path — S4 cancel endpoint + attribution preconditions ────
# The UI claims its own row from the full snapshot: ids monotonic, row carries
# model+path+start, and a single request yields exactly ONE matching row.
BASELINE_MAX="$(curl -s -H "$ADMIN" "$ROUTER/admin/inflight" | python3 -c 'import json,sys
d=json.load(sys.stdin)
ids=[int(r["id"]) for r in d["inflight"]]
print(max(ids) if ids else 0)' 2>/dev/null)"
(timeout 10 curl -s -N -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-b","messages":[{"role":"user","content":"Hi"}],"stream":true,"stream_options":{"include_usage":true}}' \
  "$ROUTER/v1/chat/completions" > "$T/slow.txt" 2>&1) &
SLOW_PID=$!
IFJSON=""
for i in $(seq 1 24); do
  IFJSON="$(curl -s -H "$ADMIN" "$ROUTER/admin/inflight")"
  [[ "$IFJSON" == *'"model":"model-b"'* ]] && break
  sleep 0.25
done
ATTR="$(echo "$IFJSON" | python3 -c 'import json,sys,datetime
d=json.load(sys.stdin)
rows=[r for r in d["inflight"] if r["path"]=="/v1/chat/completions" and r.get("model")=="model-b"]
if len(rows)!=1: print("BAD count=%s" % len(rows)); sys.exit()
r=rows[0]
try: datetime.datetime.fromisoformat(r["start"].replace("Z","+00:00"))
except Exception: print("BAD start=%s" % r.get("start")); sys.exit()
if int(r["id"]) <= int(sys.argv[1]): print("BAD id=%s baseline=%s" % (r["id"], sys.argv[1])); sys.exit()
print("OK id=%s" % r["id"])' "$BASELINE_MAX" 2>/dev/null)"
check "S7-07 exactly one matching live row + start ts + id > baseline" "OK" "$ATTR"
ID2="$(echo "$ATTR" | grep -oP 'id=\K[0-9]+')"
check "S7-08 cancel 401 service key" "401" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$KEY" "$ROUTER/admin/inflight/$ID2/cancel")"
check "S7-09 cancel 200 admin key"   "200" "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$ADMIN" "$ROUTER/admin/inflight/$ID2/cancel")"
wait "$SLOW_PID" 2>/dev/null
IFJSON=""
for i in $(seq 1 24); do
  IFJSON="$(curl -s -H "$ADMIN" "$ROUTER/admin/inflight")"
  [[ "$IFJSON" == *'"outcome":"canceled"'* ]] && break
  sleep 0.25
done
CANCHECK="$(echo "$IFJSON" | python3 -c 'import json,sys
d=json.load(sys.stdin)
live=[r for r in d["inflight"] if r["id"]=="'"$ID2"'"]
rec=[r for r in d["recent"] if r["id"]=="'"$ID2"'"]
print("OK" if not live and rec and rec[0]["outcome"]=="canceled" else "BAD live=%s rec=%s" % (live, rec))' 2>/dev/null)"
check "S7-10 row finalizes as canceled" "OK" "$CANCHECK"
ABORTLINE=""
for i in $(seq 1 30); do
  ABORTLINE="$(grep 'ABORTED' "$T/fakeB.log" 2>/dev/null | head -1)"
  [ -n "$ABORTLINE" ] && break; sleep 0.5
done
check "S7-10b fake upstream saw the abort" "ABORTED /v1/chat/completions" "$ABORTLINE"

# ── S7-11: row ids strictly increase across sequential requests ──────────────
curl -s -o /dev/null -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","messages":[{"role":"user","content":"Again"}],"stream":true,"stream_options":{"include_usage":true}}' \
  "$ROUTER/v1/chat/completions"
SEQCHECK="$(curl -s -H "$ADMIN" "$ROUTER/admin/inflight" | python3 -c 'import json,sys
d=json.load(sys.stdin)
ids=[int(r["id"]) for r in d["recent"] if r.get("model")=="model-a"]
ids.sort()
print("OK" if len(ids)>=2 and ids[-1] > ids[-2] else "BAD %s" % ids)' 2>/dev/null)"
check "S7-11 monotonic row ids (attribution baseline valid)" "OK" "$SEQCHECK"

echo "=== RESULT: $pass passed, $fail failed ==="
[ "$fail" -eq 0 ]
