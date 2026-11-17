#!/usr/bin/env bash
# activity-test.sh — S6 battery: activity table + real token counts, fully LOCAL.
#
# Topology:
#   fake A  :15721  model-a  normal vLLM semantics (usage in non-stream always;
#                                        stream only with include_usage)
#   fake B  :15722  model-b  --no-usage (estimate path)
#   fake C  :15723  model-c  --chat-error 400 (error-row path)
#   router  :15728
#
# Seeded rows (6): a non-stream(usage), a stream+include_usage(usage),
# a stream(no include_usage → estimate), b non-stream(estimate),
# a tokenize(estimate), c chat(status 400, estimate).
#
# Usage: bash tests/activity-test.sh     (builds the router; ~20s)
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
TESTS="$HERE/tests"
T="$(mktemp -d /tmp/acttest.XXXXXX)"
BIN="$T/llama-proxy"
ROUTER="http://127.0.0.1:15728"
FAKE_A=15721
FAKE_B=15722
FAKE_C=15723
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
  for p in $FAKE_A $FAKE_B $FAKE_C 15728 15730 15731; do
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
  listen: 127.0.0.1:15728
  start_port: 15730
  max_ports: 2
  health_timeout: 5
  models_interval: 1
  retry_after: 3
  request_timeout: 30
  service_key_env: ACT_SERVICE_KEY
  upstream_key_env: ACT_UPSTREAM_KEY
  admin_key_env: ACT_ADMIN_KEY
  db_path: $T/act.db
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

export ACT_SERVICE_KEY="$(openssl rand -hex 8)"
export ACT_UPSTREAM_KEY="$(openssl rand -hex 8)"
export ACT_ADMIN_KEY="$(openssl rand -hex 8)"
AUTH_HDR='Authorization: Bearer'
KEY="$AUTH_HDR $ACT_SERVICE_KEY"
ADMIN="$AUTH_HDR $ACT_ADMIN_KEY"

python3 "$TESTS/fake_upstream.py" --port "$FAKE_A" --name model-a --key-env ACT_UPSTREAM_KEY 2>"$T/fakeA.log" & pids+=($!)
python3 "$TESTS/fake_upstream.py" --port "$FAKE_B" --name model-b --key-env ACT_UPSTREAM_KEY --no-usage 2>"$T/fakeB.log" & pids+=($!)
python3 "$TESTS/fake_upstream.py" --port "$FAKE_C" --name model-c --key-env ACT_UPSTREAM_KEY --chat-error 400 2>"$T/fakeC.log" & pids+=($!)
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

act() { local q="${1:-}"; curl -s -H "$ADMIN" "$ROUTER/admin/activity$q"; }
# wait_total <want> [query] — poll until the filtered row count settles (the
# insert runs in the handler's deferred completion; a non-stream client can
# finish reading a hair before the insert commits).
wait_total() {
  local want="$1" q="${2:-}" got=""
  for i in $(seq 1 24); do
    got="$(act "$q" | python3 -c 'import json,sys
try: print(json.load(sys.stdin)["total"])
except Exception: print("ERR")' 2>/dev/null)"
    [ "$got" = "$want" ] && break; sleep 0.25
  done
  echo "$got"
}

# ── S6-01..04: auth + shape ──────────────────────────────────────────────────
check "S6-01 activity 401 no key"      "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/admin/activity")"
check "S6-02 activity 401 service key" "401" "$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" "$ROUTER/admin/activity")"
check "S6-03 activity 200 admin key"   "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/admin/activity")"
A0="$(act)"
check "S6-04 shape rows list"    '"rows":[]' "$A0"
check "S6-04b shape totals"      '"totals":{' "$A0"
check "S6-04c total 0 at start"  '"total":0' "$A0"

# ── seed: six requests (see header) ──────────────────────────────────────────
chat() { curl -s -o /dev/null -w '%{http_code}' -H "$KEY" -H 'Content-Type: application/json' \
  -d "$1" "$ROUTER/v1/chat/completions"; }
C1="$(chat '{"model":"model-a","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}')"
C2="$(curl -s -o /dev/null -w '%{http_code}' -N -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","max_tokens":8,"stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"Hi"}]}' \
  "$ROUTER/v1/chat/completions")"
C3="$(curl -s -o /dev/null -w '%{http_code}' -N -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","max_tokens":8,"stream":true,"messages":[{"role":"user","content":"Hi"}]}' \
  "$ROUTER/v1/chat/completions")"
C4="$(chat '{"model":"model-b","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}')"
C5="$(curl -s -o /dev/null -w '%{http_code}' -H "$KEY" -H 'Content-Type: application/json' \
  -d '{"model":"model-a","messages":[{"role":"user","content":"Hello world"}]}' "$ROUTER/tokenize")"
C6="$(chat '{"model":"model-c","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}')"
check "seed: 200s where expected" "200 200 200 200 200 400" "$C1 $C2 $C3 $C4 $C5 $C6"
check "seed: 6 activity rows" "6" "$(wait_total 6)"

# ── S6-05: non-stream → REAL tokens from the usage block ────────────────────
# (The stream+include_usage seed also yields a usage row — S6-06 counts them
# both; here we check the FIRST seeded row, the non-stream chat.)
act "" > "$T/a1.json"
R5="$(python3 -c '
import json
d=json.load(open("'"$T"'/a1.json"))
rows=[r for r in d["rows"] if r["model"]=="model-a" and r["status"]==200 and r["src"]=="usage"]
first=min(rows, key=lambda r: r["id"]) if rows else None
print("OK" if first and first["in_tok"]==5 and first["out_tok"]==3 and first["latency_ms"]>=0 else "BAD %s" % rows)' 2>/dev/null)"
check "S6-05 non-stream row real tokens (5/3, src=usage)" "OK" "$R5"

# ── S6-06: stream WITH include_usage → real tokens ───────────────────────────
R6="$(python3 -c '
import json
d=json.load(open("'"$T"'/a1.json"))
rows=[r for r in d["rows"] if r["model"]=="model-a" and r["src"]=="usage"]
print("OK" if len(rows)==2 and all(r["in_tok"]==5 and r["out_tok"]==3 for r in rows) else "BAD %s" % rows)' 2>/dev/null)"
check "S6-06 stream include_usage row real tokens (2 usage rows total)" "OK" "$R6"

# ── S6-07: stream WITHOUT include_usage → estimate (no usage chunk upstream) ─
R7="$(python3 -c '
import json
d=json.load(open("'"$T"'/a1.json"))
rows=[r for r in d["rows"] if r["model"]=="model-a" and r["src"]=="estimate" and r["status"]==200]
print("OK" if len(rows)==2 and all(r["out_tok"]>0 for r in rows) else "BAD %s" % rows)' 2>/dev/null)"
check "S6-07 stream-no-usage + tokenize rows are estimates (2 rows)" "OK" "$R7"

# ── S6-08: no-usage upstream (model-b) → estimate ────────────────────────────
R8="$(python3 -c '
import json
d=json.load(open("'"$T"'/a1.json"))
rows=[r for r in d["rows"] if r["model"]=="model-b"]
print("OK" if len(rows)==1 and rows[0]["src"]=="estimate" and rows[0]["status"]==200 else "BAD %s" % rows)' 2>/dev/null)"
check "S6-08 no-usage upstream → estimate row" "OK" "$R8"

# ── S6-09: upstream 400 → status carried, estimate tokens ────────────────────
R9="$(python3 -c '
import json
d=json.load(open("'"$T"'/a1.json"))
rows=[r for r in d["rows"] if r["model"]=="model-c"]
print("OK" if len(rows)==1 and rows[0]["status"]==400 and rows[0]["src"]=="estimate" else "BAD %s" % rows)' 2>/dev/null)"
check "S6-09 400 row (status carried, estimate)" "OK" "$R9"

# ── S6-10: model filter ──────────────────────────────────────────────────────
AMB="$(act "?model=model-b")"
check "S6-10 model filter total"      '"total":1' "$AMB"
check "S6-10b model filter rows"      '"model":"model-b"' "$AMB"
R10="$(echo "$AMB" | python3 -c 'import json,sys
d=json.load(sys.stdin)
print("OK" if d["rows"] and all(r["model"]=="model-b" for r in d["rows"]) else "BAD")' 2>/dev/null)"
check "S6-10c model filter purity"    "OK" "$R10"

# ── S6-11: status filter + validation ────────────────────────────────────────
ASC="$(act "?status=400")"
check "S6-11 status filter total"     '"total":1' "$ASC"
check "S6-11b status filter rows"     '"status":400' "$ASC"
check "S6-11c bad status → 400"       "400" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/admin/activity?status=abc")"

# ── S6-12: sort whitelist (no raw SQL from the client) ───────────────────────
SASC="$(act "?sort=latency_ms&order=asc")"
R12="$(echo "$SASC" | python3 -c 'import json,sys
d=json.load(sys.stdin)
l=[r["latency_ms"] for r in d["rows"]]
print("OK" if l==sorted(l) and len(l)==6 else "BAD %s" % l)' 2>/dev/null)"
check "S6-12 sort latency_ms asc"     "OK" "$R12"
SDSC="$(act "?sort=in_tok&order=desc")"
R12b="$(echo "$SDSC" | python3 -c 'import json,sys
d=json.load(sys.stdin)
l=[r["in_tok"] for r in d["rows"]]
print("OK" if l==sorted(l, reverse=True) else "BAD %s" % l)' 2>/dev/null)"
check "S6-12b sort in_tok desc"       "OK" "$R12b"
# injection attempt: unknown sort column falls back to id, never errors
check "S6-12c sort injection → 200"   "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$ADMIN" "$ROUTER/admin/activity?sort=ts%3BDROP")"

# ── S6-13: pagination ────────────────────────────────────────────────────────
P1="$(act "?limit=2&page=1&sort=id&order=desc")"
P2="$(act "?limit=2&page=2&sort=id&order=desc")"
echo "$P1" > "$T/p1.json"; echo "$P2" > "$T/p2.json"
python3 -c '
import json
p1=json.load(open("'"$T"'/p1.json")); p2=json.load(open("'"$T"'/p2.json"))
ok = (len(p1["rows"])==2 and p1["total"]==6 and len(p2["rows"])==2
      and max(r["id"] for r in p2["rows"]) < min(r["id"] for r in p1["rows"]))
print("OK" if ok else "BAD")' 2>/dev/null > "$T/p13.txt"
check "S6-13 pagination (2 pages of 2, ids descending)" "OK" "$(cat "$T/p13.txt")"
check "S6-13b page beyond range"     '"rows":[]' "$(act "?limit=2&page=99")"

# ── S6-14: usage table untouched (portal contract — 2xx-only, 5 rows) ────────
UCOUNT="$(python3 -c "import sqlite3; print(sqlite3.connect('$T/act.db').execute('select count(*) from usage').fetchone()[0])" 2>/dev/null)"
check "S6-14 usage table still 5 rows (2xx model requests only)" "5" "$UCOUNT"
check "S6-14b billing route intact"  "model-a" "$(curl -s -H "$KEY" "$ROUTER/v1/billing/usage")"

# ── S6-15: req_id links to the S4 in-flight/recent ring ──────────────────────
curl -s -H "$ADMIN" "$ROUTER/admin/inflight" > "$T/inflight.json"
python3 -c '
import json
a=json.load(open("'"$T"'/a1.json"))
i=json.load(open("'"$T"'/inflight.json"))
reqids={r["req_id"] for r in a["rows"]}
recent=[r for r in i.get("recent",[]) if r.get("id")]
print("OK" if recent and recent[0]["id"] in reqids else "BAD req=%s ring=%s" % (reqids, [r["id"] for r in recent]))' 2>/dev/null > "$T/r15.txt"
check "S6-15 newest recent-ring id present in activity req_ids" "OK" "$(cat "$T/r15.txt")"

# ── S6-16: C12.4 allowlist message lists the new route ───────────────────────
check "S6-16 404 allowlist lists /admin/activity (GET)" "/admin/activity (GET)" \
  "$(curl -s -H "$ADMIN" "$ROUTER/admin/bogus")"

# ── S6-17: version label ─────────────────────────────────────────────────────
check "S6-17 version v2.5-singlegpu" "v2.5-singlegpu" "$(curl -s -H "$ADMIN" "$ROUTER/admin/state")"

echo "=== RESULT: $pass passed, $fail failed ==="
[ "$fail" -eq 0 ]
