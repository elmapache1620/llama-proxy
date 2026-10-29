#!/usr/bin/env bash
# ufw-lockdown.sh — enforce the documented locked state (C2.1 / T9, REV-4 bundle).
# Run ON INFERENCEHOST when the portal host IP is known:
#   sudo bash ufw-lockdown.sh <portal-host-ip>
# Effect:
#   - ufw enabled, default DENY incoming / allow outgoing
#   - SSH allowed (current baseline: terminal host, Box, laptop)
#   - router :8080 + DCGM :9400 reachable ONLY from the portal host IP
#   - vLLM :8000 stays loopback-only (VLLM_HOST=127.0.0.1) — nothing to allow
# T9 proof after firing: from any OTHER LAN host, :8080 must time out / refuse —
#   it must NOT return a 401. Verify with:
#   curl -m 4 http://<ROUTER_HOST>:8080/v1/models   # expect timeout, not 401
set -euo pipefail

PORTAL_IP="${1:?usage: sudo bash ufw-lockdown.sh <portal-host-ip>}"
case "$PORTAL_IP" in
  *.*.*.*) ;;
  *) echo "ERROR: '$PORTAL_IP' is not a dotted-quad IP"; exit 1 ;;
esac

# idempotency: drop any prior portal rule first (re-run with a new IP is safe)
while read -r line; do
  old=$(echo "$line" | awk '{print $4}')
  [ -n "$old" ] && ufw delete allow from "$old" to any port 8080 proto tcp >/dev/null 2>&1 || true
  [ -n "$old" ] && ufw delete allow from "$old" to any port 9400 proto tcp >/dev/null 2>&1 || true
done < <(ufw status | grep -E "8080|9400" || true)

ufw default deny incoming
ufw default allow outgoing
ufw allow OpenSSH
ufw allow from "$PORTAL_IP" to any port 8080 proto tcp
ufw allow from "$PORTAL_IP" to any port 9400 proto tcp
ufw --force enable

echo "=== resulting rules ==="
ufw status verbose
