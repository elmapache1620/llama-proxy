#!/usr/bin/env bash
# install-router.sh — run ON INFERENCEHOST. Zero-downtime: vLLM keeps running untouched.
# Expects (scp'd next to this script, or pass as $1): the llama-proxy binary.
set -euo pipefail

BIN_SRC="${1:-llama-proxy}"
DIR=/opt/llama-proxy

[ -x "$BIN_SRC" ] || { echo "ERROR: binary not found at '$BIN_SRC' (scp it here first)"; exit 1; }

mkdir -p "$DIR/ops" "$DIR/env.d"
install -m 755 "$BIN_SRC" "$DIR/llama-proxy"
# config: this script ships alongside the RESOLVED config (symlink already dereferenced on Box)
[ -f config.yaml ] || { echo "ERROR: config.yaml not next to this script"; exit 1; }
install -m 644 config.yaml "$DIR/config.yaml"
# vLLM session scripts from the sibling repo (must be scp'd into ops/ too)
for f in serve-qwen38-27b.sh serve-nemotron35-30b.sh serve-nemotron35-super.sh serve-ornith15-122b.sh switch-model.sh stop-vllm.sh; do
  [ -f "ops/$f" ] && install -m 755 "ops/$f" "$DIR/ops/$f"
done

# keys — generated on the box, never in transit. Printed ONCE to this terminal.
if [ ! -f "$DIR/env.d/keys" ]; then
  {
    printf 'LLAMA_PROXY_SERVICE_KEY=%s\n' "$(openssl rand -hex 32)"
    printf 'VLLM_API_KEY=%s\n'            "$(openssl rand -hex 32)"
  } > "$DIR/env.d/keys"
  chmod 600 "$DIR/env.d/keys"
  echo "=== NEW KEYS GENERATED — copy the service key to the portal/Hermes config now; it is not shown again ==="
  grep LLAMA_PROXY_SERVICE_KEY "$DIR/env.d/keys"
fi
# v2.3-keys: user-keys file (named direct-inference keys, name:hexkey per line).
# Never regenerated here — provisioning is a deliberate, named operation.
# If the config references it but the file is gone, the router fatals at boot
# (fail-fast); this guard prevents that on a fresh env.d with an EMPTY file
# (0 user keys) and tells the operator what to re-provision.
if [ ! -f "$DIR/env.d/user-keys" ]; then
  : > "$DIR/env.d/user-keys"
  echo "WARN: $DIR/env.d/user-keys was missing — created EMPTY (0 user keys). Re-provision the named user keys (user-b/user-c/user-a/user-d + any retired grace entries) and restart the router."
fi
# ACCESS (11-03 cutover incident): env.d/keys is read by systemd's EnvironmentFile
# — PID 1, root — so its owner never mattered. user-keys is read BY THE ROUTER
# PROCESS after it drops to User=<svc>: a root-owned 0600 file there is a fatal
# EACCES at boot, and Restart=always turns that into a 2 Hz crash loop that never
# self-heals (2900+ restarts, no listener, whole serving path down). Own the
# group, never the world; verify against the unit's actual User=, not a guess.
SVC_USER=$(sed -n 's/^User=//p' llama-proxy.service 2>/dev/null | head -1 || true)
[ -n "${SVC_USER:-}" ] || SVC_USER=$(systemctl show llama-proxy -p User --value 2>/dev/null || true)
[ -n "${SVC_USER:-}" ] || SVC_USER=svc-operator
SVC_GROUP=$(id -gn "$SVC_USER" 2>/dev/null || echo "$SVC_USER")
chown "root:$SVC_GROUP" "$DIR/env.d/user-keys" || { echo "ERROR: cannot set group on user-keys"; exit 1; }
chmod 640 "$DIR/env.d/user-keys"
chown "root:$SVC_GROUP" "$DIR/env.d/keys" 2>/dev/null || true
chmod 600 "$DIR/env.d/keys"
echo "key files: user-keys root:$SVC_GROUP 0640 (read by '$SVC_USER' at boot), keys 0600"

install -m 644 llama-proxy.service /etc/systemd/system/
systemctl daemon-reload
# NOTE: `enable --now` is a no-op on an already-active unit (the 10-29 v2 deploy
# found the old binary still running after install) — restart explicitly so
# upgrades actually take effect.
systemctl enable llama-proxy
if systemctl is-active -q llama-proxy; then
  systemctl restart llama-proxy
else
  systemctl start llama-proxy
fi
sleep 1
systemctl --no-pager --full status llama-proxy | head -12
echo "=== boot guard ==="
# A fatal-at-boot config (unreadable user-keys, malformed line) otherwise shows
# up only as a silent 2 Hz systemd crash loop. Catch it HERE, loudly, so the
# operator's rollback path can still fire. Bash pattern match, not `| grep -q`:
# with pipefail an early-exit grep SIGPIPEs journalctl and the match is lost
# (the same race verify-remote hit on >16KB pages, 11-01).
KEY=$(cut -d= -f2- "$DIR/env.d/keys" | head -1)
AUTH="Authorization: Bearer"
BOOT_OK=
for i in 1 2 3 4 5 6; do
  if curl -fsS -m 2 -H "$AUTH $KEY" http://127.0.0.1:8080/v1/models >/dev/null 2>&1; then BOOT_OK=1; break; fi
  BOOTLOG=$(journalctl -u llama-proxy --no-pager -n 40 2>/dev/null || true)
  if [[ "$BOOTLOG" == *"permission denied"* || "$BOOTLOG" == *"user keys:"* && "$BOOTLOG" == *"fatal"* ]]; then
    echo "ERROR: router is fatal-looping at boot — last reason:"
    printf '%s\n' "$BOOTLOG" | grep -E 'permission denied|fatal' | tail -6
    exit 1
  fi
  sleep 2
done
[ -n "$BOOT_OK" ] || { echo "ERROR: router did not answer /v1/models within ~15s"; systemctl --no-pager --full status llama-proxy | head -12; exit 1; }
echo "=== smoke test ==="
curl -fsS -H "$AUTH $KEY" http://127.0.0.1:8080/v1/models && echo && echo "ROUTER UP — vLLM untouched"
