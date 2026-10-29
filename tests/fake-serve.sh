#!/usr/bin/env bash
# fake-serve.sh — stand-in for ops/serve-*.sh in router v2 local tests.
# Mimics the serve-script contract the router depends on: the port comes from
# the VLLM_PORT env var ({port} in the config cmd), VLLM_API_KEY comes from
# the router's environment (inherited), and the process stays in the foreground.
# Usage: fake-serve.sh <model-name> [--load-delay S]
set -euo pipefail
NAME="$1"; shift
HERE="$(cd "$(dirname "$0")" && pwd)"
exec python3 "$HERE/fake_upstream.py" --port "${VLLM_PORT:?VLLM_PORT not set}" --name "$NAME" --key-env FAKE_UPSTREAM_KEY "$@"
