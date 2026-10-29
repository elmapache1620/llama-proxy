#!/usr/bin/env bash
# fake-stop.sh — stand-in for ops/stop-vllm.sh in router v2 local tests
# (the router's stop_cmd target). Records the call, then stops the listener
# on the given port (TERM → 1s → KILL), the way the real hardened kill works.
# Usage: fake-stop.sh <port>
set -uo pipefail
PORT="$1"
LOG="${FAKE_STOP_LOG:-./fake-stop.log}"
echo "stop called: port=$PORT at=$(date -u +%FT%TZ)" >> "$LOG"

listener_pids() {
  ss -tlnp 2>/dev/null | grep -E "[:.]${PORT}([^0-9]|$)" | grep -oP 'pid=\K[0-9]+' | sort -u
}
for p in $(listener_pids); do kill -TERM "$p" 2>/dev/null || true; done
sleep 1
for p in $(listener_pids); do kill -KILL "$p" 2>/dev/null || true; done
echo "stop done:   port=$PORT remaining=$(listener_pids | tr '\n' ' ')" >> "$LOG"
exit 0
