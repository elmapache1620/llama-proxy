#!/usr/bin/env bash
# cutover-vllm.sh — run ON INFERENCEHOST at the agreed moment. THE ONLY DOWNTIME WINDOW.
# Kills the flagless :8000 session, starts the contract-flagged one (api-key,
# served name, include-usage, request-id headers, docs off, pinned revision).
# The router on :8080 keeps serving 503+Retry-After during the ~2-5 min model load.
# Any session riding the old :8000 DIES at step 1 — that is the known interruption.
set -euo pipefail

DIR=/opt/llama-proxy
LOG=$DIR/vllm-qwen.log
source "$DIR/env.d/keys"

echo "[1/3] stopping current vLLM on :8000 (downtime starts now)"
pkill -f 'vllm serve' || true
for i in $(seq 1 30); do
  ss -ltn 2>/dev/null | grep -q ':8000 ' || break
  sleep 1
done
ss -ltn 2>/dev/null | grep -q ':8000 ' && { echo "WARN: :8000 still held after 30s"; exit 1; }

echo "[2/3] starting contract-flagged Qwen3.8-27B session"
nohup "$DIR/ops/serve-qwen38-27b.sh" >>"$LOG" 2>&1 &
echo $! > "$DIR/vllm.pid"

echo "[3/3] waiting for readiness (max 600s)"
for i in $(seq 1 600); do
  if curl -fsS -H "Authorization: Bearer $VLLM_API_KEY" \
       http://127.0.0.1:8000/v1/models >/dev/null 2>&1; then
    echo "CUTOVER DONE — vLLM ready after ${i}s"
    curl -fsS -H "Authorization: Bearer $VLLM_API_KEY" http://127.0.0.1:8000/v1/models
    exit 0
  fi
  sleep 1
done
echo "TIMEOUT — vLLM not ready after 600s. Check $LOG"; tail -20 "$LOG"; exit 1
