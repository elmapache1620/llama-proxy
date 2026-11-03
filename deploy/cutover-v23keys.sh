#!/usr/bin/env bash
# cutover-v23keys-20261104.sh — run ON INFERENCEHOST (svc-operator, sudo).
#
# v2.2-wedge → v2.3-keys in ONE window:
#   1. rollback snapshot (binary + keys + config)
#   2. rotate ALL keys on-box (service / vLLM / admin) + provision the four
#      named user keys (user-b, user-c, user-a, user-d) + a grace entry for the
#      pre-rotation portal service key
#   3. add user_keys_file to the live config
#   4. swap in the staged v2.3-keys binary
#   5. restart router → boot-time desired load re-creates the pool session
#      INHERITING THE NEW VLLM KEY from the router env (no separate vLLM
#      re-fire)
#   6. wedge-guarded readiness gate (ready:true AND live listener on the
#      pool port the state itself reports — the 11-03 cutover pattern)
#   7. post-gate verification (user key in/out of panel, grace key, Basic
#      admin on inference = playground fix, small chat = new upstream key)
#   8. on any gate failure: full rollback + restart
#
# Downtime ≈ 2–3 min (model reload). Key VALUES are never printed — the
# operator reads them in this terminal afterwards (sudo cat, 0600 files).
set -uo pipefail

DIR=/opt/llama-proxy
STAGE=/tmp/llama-proxy-v23keys.staged
SHA_WANT=a2f1148e177f57d770edd89848ceaf34891008627189ab0721943871e0dbff05
RB="$DIR/llama-proxy.rollback-20261104-v23"

fail() { echo "CUTOVER FAILED: $*"; rollback_if_armed "$@"; }
ARMED=0
rollback_if_armed() {
  if [ "$ARMED" = "1" ] && [ -d "$RB" ]; then
    echo "=== ROLLING BACK to v2.2-wedge ($*) ==="
    cp -p "$RB/llama-proxy.v22" "$DIR/llama-proxy"
    cp -p "$RB/keys" "$DIR/env.d/keys"
    cp -p "$RB/config.yaml" "$DIR/config.yaml"
    rm -f "$DIR/env.d/user-keys"
    systemctl restart llama-proxy || true
    echo "rollback complete — v2.2-wedge + pre-rotation keys restored"
  fi
  exit 1
}
# 11-03 incident: the window was aborted during the silent 300s gate and the
# auto-rollback never ran — new keys + new binary were left installed under a
# router that could not boot. An operator abort (Ctrl-C / dropped ssh) is still
# a failed window and MUST roll back like any other failure. HUP too: a dropped
# ssh session is the most likely way this window dies, and the default action
# would kill the shell with no rollback at all (what actually happened 11-03).
trap 'rollback_if_armed "aborted (SIGHUP/SIGINT/SIGTERM) — window must not stay half-applied"' HUP INT TERM

# ── 0. preflight (read-only) ───────────────────────────────────────────────
[ -x "$STAGE" ] || fail "staged binary missing at $STAGE"
[ "$(sha256sum "$STAGE" | cut -d' ' -f1)" = "$SHA_WANT" ] || fail "staged binary sha mismatch"
systemctl is-active -q llama-proxy || fail "router not active pre-cutover"
[ "$(grep -c '=' "$DIR/env.d/keys")" = "3" ] || fail "env.d/keys does not have exactly 3 entries"
grep -q '^LLAMA_PROXY_SERVICE_KEY=' "$DIR/env.d/keys" || fail "line 1 is not LLAMA_PROXY_SERVICE_KEY"
grep -q '^VLLM_API_KEY=' "$DIR/env.d/keys" || fail "line 2 is not VLLM_API_KEY"
grep -q '^LLAMA_PROXY_ADMIN_KEY=' "$DIR/env.d/keys" || fail "line 3 is not LLAMA_PROXY_ADMIN_KEY"
grep -q 'user_keys_file' "$DIR/config.yaml" && fail "config already has user_keys_file — not a first run"
curl -s -m 5 -o /dev/null -w '%{http_code}' http://127.0.0.1:8080/admin/state | grep -q 401 \
  || fail "router auth gate not answering 401 pre-cutover"
echo "preflight OK — current version: $(/opt/llama-proxy/llama-proxy --config /dev/null 2>/dev/null | head -1; systemctl show -p ExecMainStartTimestamp llama-proxy | cut -d= -f2)"

# ── 1. rollback snapshot ───────────────────────────────────────────────────
mkdir -p "$RB" || fail "cannot create rollback dir"
cp -p "$DIR/llama-proxy" "$RB/llama-proxy.v22"
cp -p "$DIR/env.d/keys" "$RB/keys"
[ -f "$DIR/env.d/user-keys" ] && cp -p "$DIR/env.d/user-keys" "$RB/user-keys"
cp -p "$DIR/config.yaml" "$RB/config.yaml"
echo "rollback snapshot: $RB"

# ── 2. keys: rotate all, provision user keys (on-box, never printed) ───────
OLD_SVC=$(sed -n 1p "$DIR/env.d/keys" | cut -d= -f2-)
OLD_SVC_SHA=$(printf '%s' "$OLD_SVC" | sha256sum | cut -c1-8)
NEW_SVC=$(openssl rand -hex 32)
NEW_VLLM=$(openssl rand -hex 32)
NEW_ADMIN=$(openssl rand -hex 32)
USERB=$(openssl rand -hex 32)
USERC=$(openssl rand -hex 32)
USERA=$(openssl rand -hex 32)
USERD=$(openssl rand -hex 32)
ARMED=1   # from here on, any failure rolls back

{
  printf 'LLAMA_PROXY_SERVICE_KEY=%s\n' "$NEW_SVC"
  printf 'VLLM_API_KEY=%s\n' "$NEW_VLLM"
  printf 'LLAMA_PROXY_ADMIN_KEY=%s\n' "$NEW_ADMIN"
} > "$DIR/env.d/keys.new" && mv "$DIR/env.d/keys.new" "$DIR/env.d/keys" \
  && chmod 600 "$DIR/env.d/keys" || fail "keys file rewrite"

{
  echo "# llama-proxy named user keys (v2.3-keys) — name:hexkey; inference routes ONLY"
  echo "# read this file in the inferencehost terminal to distribute — never paste through chat"
  echo "user-b:$USERB"
  echo "user-c:$USERC"
  echo "user-a:$USERA"
  echo "user-d:$USERD"
  echo "# grace: pre-rotation portal service key — valid until the portal is re-pointed"
  echo "# (delete this line + restart the router to retire it)"
  echo "retired-svc-${OLD_SVC_SHA}:$OLD_SVC"
} > "$DIR/env.d/user-keys" || fail "user-keys file write"
# ACCESS (11-03 root cause): env.d/keys is read by systemd's EnvironmentFile —
# PID 1, root — so its owner never mattered. user-keys is read BY THE ROUTER
# PROCESS after it drops to User=<svc>: a root-owned 0600 file there is a fatal
# EACCES at boot and Restart=always turns it into a 2 Hz crash loop that never
# self-heals (the whole serving path down for hours). Group, never world.
SVC_USER=$(systemctl show llama-proxy -p User --value 2>/dev/null || true)
[ -n "${SVC_USER:-}" ] || SVC_USER=svc-operator
SVC_GROUP=$(id -gn "$SVC_USER" 2>/dev/null || echo "$SVC_USER")
chown "root:$SVC_GROUP" "$DIR/env.d/user-keys" && chmod 640 "$DIR/env.d/user-keys" \
  || fail "user-keys ownership (want root:$SVC_GROUP 0640 so '$SVC_USER' can read it)"
echo "keys: rotated (3) + user-keys provisioned (user-b, user-c, user-a, user-d + retired-svc grace), mode root:$SVC_GROUP 0640"

# ── 3. config: add user_keys_file (idempotency pre-checked in preflight) ───
sed -i '/^  upstream_key_env: VLLM_API_KEY/a\  user_keys_file: /opt/llama-proxy/env.d/user-keys   # v2.3-keys: named user keys (inference routes only)' "$DIR/config.yaml" \
  || fail "config update"
grep -q 'user_keys_file: /opt/llama-proxy/env.d/user-keys' "$DIR/config.yaml" || fail "config update not verified"

# ── 4. binary swap (live process untouched until restart) ─────────────────
install -m 755 "$STAGE" "$DIR/llama-proxy" || fail "binary install"
[ "$(sha256sum "$DIR/llama-proxy" | cut -d' ' -f1)" = "$SHA_WANT" ] || fail "installed binary sha mismatch"

# ── 5+6. restart + wedge-guarded readiness gate ────────────────────────────
echo "restarting router (window start: $(date -u +%H:%M:%S))"
systemctl restart llama-proxy || fail "restart"
# BOOT GUARD (11-03): a fatal-at-boot boot (unreadable user-keys, malformed
# line) is otherwise invisible — systemd just crash-loops at 2 Hz while the
# readiness gate below burns its full 300s in silence. Fail within ~10s so the
# rollback still fires. A healthy router has a :8080 listener by then; it does
# NOT wait for the model load (that is the gate's job).
BOOT_OK=""
for i in 1 2 3 4 5; do
  if systemctl is-active -q llama-proxy && ss -tln | grep -q ':8080 '; then BOOT_OK=1; break; fi
  sleep 2
done
if [ -z "$BOOT_OK" ]; then
  echo "router did not come up after restart — boot reason:"
  journalctl -u llama-proxy --no-pager -n 40 | grep -vE 'models poll' | tail -12
  fail "router fatal at boot (crash-looping — rolled back before the gate could time out)"
fi
NEW_ADMIN_VAL=$(sed -n 3p "$DIR/env.d/keys" | cut -d= -f2-)
ok=""
for i in $(seq 1 150); do
  STATE=$(curl -s -m 3 -H "Authorization: Bearer $NEW_ADMIN_VAL" http://127.0.0.1:8080/admin/state 2>/dev/null || true)
  if [[ "$STATE" == *'"version":"v2.3-keys"'* ]] && [[ "$STATE" == *'"ready":true'* ]]; then
    PPORT=$(printf '%s' "$STATE" | python3 -c 'import json,sys
d=json.load(sys.stdin)
print(max([m.get("pool_port",0) for m in d.get("models",[]) if m.get("ready")], default=0))' 2>/dev/null || echo 0)
    if [ "${PPORT:-0}" != "0" ] && ss -tln | grep -q ":$PPORT "; then ok=1; break; fi
  fi
  sleep 2
done
if [ -z "$ok" ]; then
  echo "readiness gate FAILED — last state:"; printf '%s\n' "$STATE" | head -c 600
  journalctl -u llama-proxy --no-pager -n 25
  fail "readiness gate (version/ready/listener) not green in 300s"
fi
echo "readiness OK: v2.3-keys, qwen3.8-27b ready, listener on pool port $PPORT (window end: $(date -u +%H:%M:%S))"

# ── 7. post-gate verification (loopback; values never printed) ─────────────
USERA_VAL=$(grep '^user-a:' "$DIR/env.d/user-keys" | cut -d: -f2-)
chk() { local name="$1" want="$2" got="$3"; [ "$got" = "$want" ] && echo "PASS  $name" || { echo "FAIL  $name (want $want, got $got)"; RC=1; }; }
RC=0
chk "user key Bearer → /v1/models"      200 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $USERA_VAL" http://127.0.0.1:8080/v1/models)"
chk "user key → /admin/state (closed)"  401 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $USERA_VAL" http://127.0.0.1:8080/admin/state)"
chk "grace key (old svc) → /v1/models"  200 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $OLD_SVC" http://127.0.0.1:8080/v1/models)"
chk "admin Basic → /v1/models (fix)"    200 "$(curl -s -o /dev/null -w '%{http_code}' --user owner:"$NEW_ADMIN_VAL" http://127.0.0.1:8080/v1/models)"
NEW_SVC_VAL=$(sed -n 1p "$DIR/env.d/keys" | cut -d= -f2-)
chk "small chat via new upstream key"   200 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $NEW_SVC_VAL" -H 'Content-Type: application/json' -d '{"model":"qwen3.8-27b","max_tokens":4,"messages":[{"role":"user","content":"Hi"}]}' http://127.0.0.1:8080/v1/chat/completions)"
[ "$RC" = "0" ] || fail "post-gate verification"

# ── 8. done ────────────────────────────────────────────────────────────────
echo "=============================================================="
echo "CUTOVER v2.3 COMPLETE"
echo "  binary  : v2.3-keys (sha ${SHA_WANT:0:16}…) — rollback at $RB"
echo "  read the NEW keys in this terminal (values were never printed):"
echo "    sudo cat $DIR/env.d/keys        # 1=service (relay to User A)  2=VLLM  3=admin (panel)"
echo "    sudo cat $DIR/env.d/user-keys   # user-b / user-c / user-a / user-d + retired-svc grace"
echo "  portal  : still works on the OLD service key (grace entry). After User A"
echo "            re-points the portal: delete the retired-svc line + restart."
echo "=============================================================="
[ "$RC" = "0" ]
