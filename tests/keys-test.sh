#!/usr/bin/env bash
# keys-test.sh — v2.3-keys battery: named user keys + Basic-on-inference
# (playground fix), fully LOCAL.
#
# Topology:
#   fake vLLM            :15761
#   router under test    :15768
#
# Plan (v2.3-keys):
#   1. service / admin / user keys each open inference routes, in BOTH
#      credential shapes (Bearer = C12 portal shape; Basic = browser panel
#      shape — the 11-03 playground 401 fix)
#   2. user/service keys do NOT open /admin/* (panel stays admin-only, A2)
#   3. missing/garbage headers → exact 401s (C12.14 fail-fast preserved)
#   4. telemetry: usage.user = "<class|name>-<sha4>" per key
#   5. boot fail-fast: configured-but-missing file, malformed line, bad key
#      hex, duplicate key value, reserved name; empty file + comments valid
#
# Usage: bash tests/keys-test.sh     (builds the router; ~25s)
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
TESTS="$HERE/tests"
T="$(mktemp -d /tmp/keystest.XXXXXX)"
BIN="$T/llama-proxy"
ROUTER="http://127.0.0.1:15768"
FAKE_PORT=15761
# Auth headers built at RUNTIME from generated dev keys — no key material
# ever lives in this file (redaction-layer rule).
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

# ── keys + user-keys file (runtime-generated, never in this file) ────────────
export KS_SERVICE_KEY="$(openssl rand -hex 16)"
export KS_UPSTREAM_KEY="$(openssl rand -hex 16)"
export KS_ADMIN_KEY="$(openssl rand -hex 16)"
USERB_KEY="$(openssl rand -hex 16)"
USERA_KEY="$(openssl rand -hex 16)"
USERD_KEY="$(openssl rand -hex 16)"
{
  echo "# user keys — direct inference access (v2.3-keys). Format: name:hexkey"
  echo ""
  echo "user-b:$USERB_KEY"
  echo "user-a:$USERA_KEY"
  echo "user-d:$USERD_KEY"
} > "$T/user-keys"
chmod 600 "$T/user-keys"

# ── config ───────────────────────────────────────────────────────────────────
cat > "$T/config.yaml" <<EOF
proxy:
  listen: 127.0.0.1:15768
  start_port: 15861
  max_ports: 4
  health_timeout: 5
  models_interval: 1
  retry_after: 3
  request_timeout: 30
  service_key_env: KS_SERVICE_KEY
  upstream_key_env: KS_UPSTREAM_KEY
  admin_key_env: KS_ADMIN_KEY
  user_keys_file: $T/user-keys
  db_path: $T/ks.db
models:
  model-a:
    upstream: http://127.0.0.1:$FAKE_PORT
    max_model_len: 262144
EOF

# ── start fake + router ──────────────────────────────────────────────────────
python3 "$TESTS/fake_upstream.py" --port "$FAKE_PORT" --name model-a --key-env KS_UPSTREAM_KEY \
  2>"$T/fake.log" & pids+=($!)
cd "$T"
"$BIN" --config "$T/config.yaml" > "$T/router.log" 2>&1 & pids+=($!)
ROUTER_PID=$!

# wait for the router to answer (admin auth gate up)
for i in $(seq 1 50); do
  CODE=$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/admin/state")
  [ "$CODE" = "401" ] && break
  sleep 0.2
done
if [ "$CODE" != "401" ]; then echo "ROUTER FAILED TO BOOT:"; cat "$T/router.log"; exit 1; fi

# wait until model-a is READY (fake loaded + first successful poll) — the
# telemetry checks below need real 2xx forwards, and the boot wait above only
# proves the auth gate is up.
AB="Authorization: Bearer"
AB="$AB $KS_ADMIN_KEY"
for i in $(seq 1 100); do
  curl -s -H "$AB" "$ROUTER/admin/state" | grep -q '"ready":true' && break
  sleep 0.2
done
curl -s -H "$AB" "$ROUTER/admin/state" | grep -q '"ready":true' || { echo "model-a never became ready:"; cat "$T/router.log" "$T/fake.log"; exit 1; }

# Redaction-layer pattern (documented 11-01): never write "Bearer <token>"
# as one string in a file — the write-time filter rewrites the token to a
# literal ***. Store the prefix (no trailing space) and append at runtime.
SB="Authorization: Bearer"
SB="$SB $KS_SERVICE_KEY"
AB="Authorization: Bearer"
AB="$AB $KS_ADMIN_KEY"
UB="Authorization: Bearer"
UB="$UB $USERB_KEY"
WBR="Authorization: Bearer"
WBR="$WBR deadbeefdeadbeefdeadbeefdeadbeef"

# ── 1. credential shapes × key classes on inference routes ──────────────────
check "K01 version label v2.5-singlegpu"      "v2.5-singlegpu" "$(curl -s -H "$AB" "$ROUTER/admin/state")"
check "K02 service Bearer → models 200"  "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$SB" "$ROUTER/v1/models")"
check "K03 admin Bearer → models 200"    "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$AB" "$ROUTER/v1/models")"
check "K04 user Bearer → models 200"     "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$UB" "$ROUTER/v1/models")"
check "K05 admin Basic → models 200"     "200" "$(curl -s -o /dev/null -w '%{http_code}' -u "owner:$KS_ADMIN_KEY" "$ROUTER/v1/models")"
check "K06 user Basic → models 200"      "200" "$(curl -s -o /dev/null -w '%{http_code}' -u "user-b:$USERB_KEY" "$ROUTER/v1/models")"
check "K07 service Basic → models 200"   "200" "$(curl -s -o /dev/null -w '%{http_code}' -u "portal:$KS_SERVICE_KEY" "$ROUTER/v1/models")"
check "K08 user-a+user-d keys valid (200)"   "200 200" "$(curl -s -o /dev/null -w '%{http_code} ' -u "user-a:$USERA_KEY" "$ROUTER/v1/models")$(curl -s -o /dev/null -w '%{http_code}' -u "user-d:$USERD_KEY" "$ROUTER/v1/models")"

# ── 2. /admin/* stays admin-key-only ─────────────────────────────────────────
check "K09 user Bearer → /admin 401"     "401" "$(curl -s -o /dev/null -w '%{http_code}' -H "$UB" "$ROUTER/admin/state")"
check "K10 service Bearer → /admin 401"  "401" "$(curl -s -o /dev/null -w '%{http_code}' -H "$SB" "$ROUTER/admin/state")"
check "K11 user Basic → /admin 401"      "401" "$(curl -s -o /dev/null -w '%{http_code}' -u "user-b:$USERB_KEY" "$ROUTER/admin/state")"
check "K12 admin Bearer → /admin 200"    "200" "$(curl -s -o /dev/null -w '%{http_code}' -H "$AB" "$ROUTER/admin/state")"
check "K13 admin Basic → /admin 200"     "200" "$(curl -s -o /dev/null -w '%{http_code}' -u "owner:$KS_ADMIN_KEY" "$ROUTER/admin/state")"

# ── 3. fail-fast 401s (C12.14 preserved) ─────────────────────────────────────
NOMSG=$(curl -s "$ROUTER/v1/models")
check "K14 no header → 401"              "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ROUTER/v1/models")"
check "K15 no header exact message"      "missing or malformed Authorization header" "$NOMSG"
check "K16 garbage shape → 401"          "401" "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Token ***" "$ROUTER/v1/models")"
check "K17 wrong Bearer → invalid key"   "invalid key" "$(curl -s -H "$WBR" "$ROUTER/v1/models")"
check "K18 wrong Basic → invalid key"    "invalid key" "$(curl -s -u "user-b:deadbeefdeadbeefdeadbeefdeadbeef" "$ROUTER/v1/models")"

# ── 4. telemetry labels (usage.user) ─────────────────────────────────────────
chat() { # $1 = curl auth args...
  curl -s "$ROUTER/v1/chat/completions" -H 'Content-Type: application/json' \
    -d '{"model":"model-a","max_tokens":8,"messages":[{"role":"user","content":"Hi"}]}' "$@" > /dev/null
}
chat -H "$UB"; chat -H "$SB"; chat -H "$AB"
sleep 1
USERS=$(python3 - "$T/ks.db" <<'EOF'
import sqlite3, sys
db = sqlite3.connect(sys.argv[1])
rows = [r[0] for r in db.execute("SELECT user FROM usage ORDER BY id")]
print(" ".join(rows[-3:]))
EOF
)
LABELS=($USERS)
check "K19a usage label (user key)"   "user-b-"    "${LABELS[0]:-none}"
check "K19b usage label (service key)" "portal-" "${LABELS[1]:-none}"
check "K19c usage label (admin key)"   "admin-"  "${LABELS[2]:-none}"

# ── 5. boot fail-fast matrix ─────────────────────────────────────────────────
# The main router holds :15768; fatal boots die BEFORE listen, so they are
# safe to run concurrently. bad_config: copy with user_keys_file pointed at $1.
bad_config() { sed "s|user_keys_file: .*|user_keys_file: $1|" "$T/config.yaml" > "$T/bad.yaml"; }

boot_fail() { # $1 = name, $2 = want-fragment in log
  "$BIN" --config "$T/bad.yaml" > "$T/bad.log" 2>&1
  local rc=$?
  check "$1 fatal exit" "0" "$([ $rc -ne 0 ] && echo 0 || echo $rc)"
  check "$1 log message" "$2" "$(cat "$T/bad.log")"
}

bad_config "$T/does-not-exist";            boot_fail "K20 missing file"   "user keys: read"
printf 'USERB:%s\n' "$USERB_KEY" > "$T/uk";    bad_config "$T/uk";            boot_fail "K21 bad name"       "malformed line"
printf 'user-b:zzz\n' > "$T/uk";              bad_config "$T/uk";            boot_fail "K22 bad key hex"    "lowercase hex"
printf 'user-b:%s\nkyle:%s\n' "$USERB_KEY" "$USERB_KEY" > "$T/uk"
                                           bad_config "$T/uk";            boot_fail "K23 duplicate key"  "duplicate key"
printf 'portal:%s\n' "$USERB_KEY" > "$T/uk"; bad_config "$T/uk";            boot_fail "K24 reserved name"  "reserved"

# positive controls: empty file boots (0 keys); comments+blank+1 key boots and works
: > "$T/uk-empty"
sed -e "s|user_keys_file: .*|user_keys_file: $T/uk-empty|" -e "s|15768|15769|g" -e "s|ks\.db|ks-empty.db|" "$T/config.yaml" > "$T/empty.yaml"
"$BIN" --config "$T/empty.yaml" > "$T/empty.log" 2>&1 & pids+=($!)
sleep 1
check "K25 empty file boots, 0 keys" "0 named key(s)" "$(cat "$T/empty.log")"
printf '# comment\n\navi:%s\n' "$USERB_KEY" > "$T/uk"
sed -e "s|user_keys_file: .*|user_keys_file: $T/uk|" -e "s|15769|15770|" -e "s|ks-empty\.db|ks-cmt.db|" "$T/empty.yaml" > "$T/cmt.yaml"
"$BIN" --config "$T/cmt.yaml" > "$T/cmt.log" 2>&1 & pids+=($!)
sleep 1
check "K26 comments+blank skip, 1 key" "1 named key(s)" "$(cat "$T/cmt.log")"
check "K27 surviving key still works"  "200" "$(curl -s -o /dev/null -w '%{http_code}' -u "user-b:$USERB_KEY" http://127.0.0.1:15770/v1/models)"

echo "=== RESULT: $pass passed, $fail failed ==="
[ "$fail" -eq 0 ]
