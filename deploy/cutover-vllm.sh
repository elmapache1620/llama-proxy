#!/usr/bin/env bash
# cutover-vllm.sh — run ON INFERENCEHOST at the agreed moment. THE ONLY DOWNTIME WINDOW.
# Stops whatever vLLM session is on :8000 (flagless or flagged), starts the
# contract-flagged Qwen3.8-27B one (api-key, served name, include-usage,
# request-id headers, docs off, pinned revision).
# The router on :8080 keeps serving 503+Retry-After during the ~2-5 min model load.
# Any session riding the old :8000 DIES at step 1 — that is the known interruption.
#
# Kill logic (10-28 hardening — the re-fire cutover left a stopped flagless
# zombie because of two gaps this version closes):
#   - Target the ACTUAL :8000 listener (ss) plus vLLM main processes matched by
#     BINARY PATH (vLLMBuild/.../vllm serve) — never free text: `pkill -f 'vllm
#     serve'` can hit ssh/editor processes whose command line merely mentions it.
#   - SIGTERM with a 60s grace, then SIGKILL the survivors: a STOPPED process
#     (e.g. Ctrl+Z'd in a terminal) never processes SIGTERM and only dies on KILL.
#   - Hard gates before step 2: port free, no vllm serve process, no vLLM GPU
#     worker resident. We never start a second session onto a busy port.
set -euo pipefail

DIR=/opt/llama-proxy
LOG=$DIR/vllm-qwen.log
PORT=8000
SERVED_NAME=qwen3.8-27b
GRACE=60

# Export keys: the serve script runs in a child shell and hard-fails under
# set -u if VLLM_API_KEY is not in its environment (10-28 cutover bug).
set -a
source "$DIR/env.d/keys"
set +a

# ── process discovery (read-only) ────────────────────────────────────────────
listener_pids() { # whoever actually holds :$PORT
  ss -tlnp 2>/dev/null | grep -E "[:.]${PORT}([^0-9]|$)" | grep -oP 'pid=\K[0-9]+' | sort -u || true
}
serve_pids() {    # vLLM main processes, matched by venv binary path (no free-text false hits;
                  # the serve script execs $VLLMBuild/.venv/bin/vllm, argv shows ".venv/bin/vllm serve")
  pgrep -f '\.venv/bin/vllm serve' 2>/dev/null | sort -u || true
}
all_targets() {   # mains + descendants (up to 5 levels, deduped, sorted)
  local -a frontier=() next=() all=()
  local -A seen=()
  local p c lvl
  for p in $(listener_pids) $(serve_pids); do
    [ -n "${seen[$p]:-}" ] || { seen[$p]=1; all+=("$p"); frontier+=("$p"); }
  done
  for lvl in 1 2 3 4 5; do
    next=()
    for p in ${frontier[@]+"${frontier[@]}"}; do
      for c in $(pgrep -P "$p" 2>/dev/null || true); do
        [ -n "${seen[$c]:-}" ] || { seen[$c]=1; all+=("$c"); next+=("$c"); }
      done
    done
    [ ${#next[@]} -eq 0 ] && break
    frontier=(${next[@]+"${next[@]}"})
  done
  printf '%s\n' ${all[@]+"${all[@]}"} | grep -v '^$' | sort -un || true
}
gpu_pids() {      # anything with a live CUDA context
  nvidia-smi --query-compute-apps=pid --format=csv,noheader 2>/dev/null | tr -d ' ' | grep -v '^$' || true
}

echo "[1/3] stopping current vLLM on :${PORT} (downtime starts now)"
mapfile -t TARGETS < <(all_targets)
if [ ${#TARGETS[@]} -eq 0 ]; then
  echo "  no vLLM on :${PORT} — nothing to stop"
else
  for p in "${TARGETS[@]}"; do
    echo "  TERM pid $p: $(tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null | cut -c1-110)"
  done
  for p in "${TARGETS[@]}"; do kill -TERM "$p" 2>/dev/null || true; done

  for i in $(seq 1 "$GRACE"); do
    if [ -z "$(listener_pids)" ] && [ -z "$(serve_pids)" ] && [ -z "$(gpu_pids)" ]; then
      echo "  fully released after ${i}s (port, processes, GPU memory)"
      break
    fi
    if [ "$i" -eq "$GRACE" ]; then
      echo "  ${GRACE}s grace expired — SIGKILL survivors (a STOPPED process can't process TERM)"
      mapfile -t SURVIVORS < <(all_targets; gpu_pids)
      for p in ${SURVIVORS[@]+"${SURVIVORS[@]}"}; do kill -KILL "$p" 2>/dev/null || true; done
      sleep 2
    fi
    sleep 1
  done
fi

# ── hard gates: never start onto a busy port / busy GPU ─────────────────────
if [ -n "$(listener_pids)" ]; then echo "FATAL: :${PORT} still held — aborting (see above)"; exit 1; fi
if [ -n "$(serve_pids)" ]; then echo "FATAL: vllm serve process survived — aborting"; exit 1; fi
for p in $(gpu_pids); do
  if tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null | grep -q 'vLLMBuild'; then
    echo "FATAL: vLLM GPU worker pid $p still resident — aborting"; exit 1
  fi
done
[ -n "$(gpu_pids)" ] && echo "  note: other GPU apps resident (not ours): $(gpu_pids | tr '\n' ' ')"

echo "[2/3] starting contract-flagged Qwen3.8-27B session"
nohup "$DIR/ops/serve-qwen38-27b.sh" >>"$LOG" 2>&1 &
echo $! > "$DIR/vllm.pid"   # informational only — discovery above no longer relies on it

echo "[3/3] waiting for readiness (max 600s)"
for i in $(seq 1 600); do
  if curl -fsS -H "Authorization: Bearer $VLLM_API_KEY" \
       http://127.0.0.1:8000/v1/models 2>/dev/null | grep -q "\"$SERVED_NAME\""; then
    echo "CUTOVER DONE — vLLM ready after ${i}s (served name $SERVED_NAME confirmed)"
    curl -fsS -H "Authorization: Bearer $VLLM_API_KEY" http://127.0.0.1:8000/v1/models
    exit 0
  fi
  sleep 1
done
echo "TIMEOUT — vLLM not ready after 600s. Check $LOG"; tail -20 "$LOG"; exit 1
