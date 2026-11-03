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
for f in serve-qwen38-27b.sh serve-nemotron35-30b.sh serve-nemotron35-super.sh switch-model.sh stop-vllm.sh; do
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
  chmod 600 "$DIR/env.d/user-keys"
  echo "WARN: $DIR/env.d/user-keys was missing — created EMPTY (0 user keys). Re-provision the named user keys (user-b/user-c/user-a/user-d + any retired grace entries) and restart the router."
fi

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
echo "=== smoke test ==="
KEY=$(cut -d= -f2- "$DIR/env.d/keys" | head -1)
curl -fsS -H "Authorization: Bearer $KEY" http://127.0.0.1:8080/v1/models && echo && echo "ROUTER UP — vLLM untouched"
