# llama-proxy-go

Terminal-side model router for the InferenceHost endpoint — the private-path router that
sits **behind** upstream-portal and in front of a single vLLM session on the H200 box
(<ROUTER_HOST>). Implements the REV-4 handoff contract (C12).

**Status (2026-10-28):** v1 complete, verified 18/18 against the live vLLM
(`tests/run-local-tests.sh`). The Python prototype is shelved — this is the backend.

## Architecture

```
upstream-portal ──(LAN, service key)──▶ llama-proxy :8080 ──(api-key)──▶ vLLM :8000
                                        (this service)                    (one model at a time)
```

Two secrets, never in this repo:
- `LLAMA_PROXY_SERVICE_KEY` — portal → router. Required on **every** route (portal
  2026-10-25: "a requirement, not an optional thin guard").
- `VLLM_API_KEY` — router → vLLM. Injected by the router; client `Authorization`
  headers are never forwarded (C12.4).

The router never starts, stops, or warms models (C12.6): a cold model is answered
instantly with `503 + Retry-After`. Model swaps are operator-driven
(`llama-proxy/ops/switch-model.sh`).

## Layout

| File | Role |
|---|---|
| `main.go` | entrypoint: config, key fail-fast, listen, graceful shutdown |
| `config.go` | YAML loader + env overrides (`LLAMA_PROXY_LISTEN`, `VLLM_UPSTREAM_BASE`) |
| `portpool.go` | 5800-6100 lazy-start pool with release (v2 seam) |
| `proxy.go` | auth, route allowlist, forwarding, unbuffered SSE relay, model polling |
| `telemetry.go` | SQLite usage table — telemetry only, never billed (C12.2) |
| `tests/run-local-tests.sh` | 18-test C12 acceptance battery |

## Build

Requires Go ≥ 1.24 and `gcc` (cgo for mattn/go-sqlite3).

```sh
go build -o llama-proxy .
go vet ./...
```

The binary is a build artifact — it is gitignored and never committed.

## Run

```sh
export LLAMA_PROXY_SERVICE_KEY=*** rand -hex 32)
export VLLM_API_KEY=*** rand -hex 32)
./llama-proxy --config ./config.yaml
```

Missing keys fail fast at startup (C12.14). Production unit + cutover scripts in
`deploy/`.

## Configuration

`config.yaml` in this checkout is a **symlink to `../llama-proxy/config.yaml`**
(sibling repo) — one shared config, source of truth for both implementations.
Consequences:

- a fresh clone of *this* repo alone has a dangling symlink; clone both as siblings,
  or copy the real file from `<PRIVATE_GIT_ORG>/llama-proxy`;
- deployment to inferencehost copies the resolved file (`deploy/install-router.sh` does this).

Model keys in the config are the **served names** (`qwen3.8-27b`,
`nemotron-3.5-lightning-30b`) — config key == served name == portal-priced name (C5.1).
While the flagless upstream session is still running, the router transparently
translates to the name the upstream currently accepts; the translation is a no-op
once the `--served-model-name` contract flag is in effect.

## Dev + test loop

```sh
# dev key generated locally, never through chat (the transport redacts inline keys)
umask 077 && [ -f .devkey ] || openssl rand -hex 16 > .devkey
LLAMA_PROXY_LISTEN=127.0.0.1:18080 \
VLLM_UPSTREAM_BASE=http://<ROUTER_HOST>:8000 \
LLAMA_PROXY_SERVICE_KEY="$(cat .devkey)" VLLM_API_KEY=*** .devkey)" \
  ./llama-proxy --config ./config.yaml &
bash tests/run-local-tests.sh   # defaults to ROUTER=http://127.0.0.1:18080
```

The battery exercises the router, not vLLM (per the contract: "run the C12 tests
against the router's address"). It consumes a few hundred tokens on the upstream.

## Contract test map (2026-10-28 result: 18/18)

| C12 item | Behavior | Test |
|---|---|---|
| C12.1 | unbuffered SSE relay, flush per write | T3, TTFB 0.12s / 1.93s total |
| C12.2 | telemetry only (bytes/4), never billed | billing rows |
| C12.3 | body verbatim (`cache_salt` intact); response headers passed through | T4/T5 |
| C12.4 | exact 6-route allowlist; no client Host/path/query/hop-by-hop/Auth forwarding | T6, traversal 404 |
| C12.5 | `/metrics`, `/health`, `/tokenize` passthrough; `/v1/models` with `max_model_len` | T1, T8 |
| C12.6 | cold model → instant 503 + `Retry-After: 180` (measured 6-7ms) | T2-cold |
| C12.7 | client disconnect cancels upstream | T7 (running → 0 in 3s) |
| C5.1 | served-name translation to the upstream's accepted name | T3/T4/T5 |
| auth | service key on every route: 401 without/wrong | T2 |

## Deployment

See `deploy/`: `install-router.sh` (on inferencehost), `llama-proxy.service` (systemd),
`cutover-vllm.sh` (the moment-of-truth vLLM restart — the only downtime window),
`verify-remote.sh` (from Box). The vLLM session scripts live in the sibling repo:
`<PRIVATE_GIT_ORG>/llama-proxy/ops/`.

## Security notes

- Bind plan: `0.0.0.0:8080` + ufw allow-list for the portal host IP only
  (C12.8/C2.1/C2.4); T9 must show refuse/timeout, not 401. ufw rule pending the
  portal host IP from the portal team.
- `:8000` moves to `127.0.0.1` bind only after the router fronts it (needs a second
  vLLM restart — scheduled, not yet done).
- Secrets live in `/opt/llama-proxy/env.d/keys` (0600) on inferencehost — generated there,
  never committed, never in chat.
