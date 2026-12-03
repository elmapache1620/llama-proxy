# llama-proxy-go

A single-GPU **model router and launcher** for local inference servers. You ask it for a model; it
starts that model with the arguments the model needs, swaps it in without deadlocking the GPU, unloads
what has gone idle, and serves an OpenAI-compatible surface plus an admin panel in front of it.

**Intended use case:** one accelerator, several large models, several clients. A gateway, an agent
harness, or a small team sharing a single box that should be able to say "use the 27B model now" and
have the machine actually make room for it — instead of hanging forever while two sessions wait for
each other.

```
client / harness  ──(service key)──▶  llama-proxy :8080  ──(api key)──▶  vLLM / llama.cpp
                                        (this project)                     one model at a time
```

## Why it exists

The obvious swap order — *start the new model, stop the old one once the new is ready* — works when
there is spare VRAM and fails permanently when there isn't. Two sessions parked at 0.92 memory
utilization can never both be resident, so the new one never becomes ready and the old one is never
stopped. No error is raised; the swap just hangs.

This was reproduced on real hardware with two large models on a 141 GB card. The fix here is
**sequenced swap**: stop the loaded model *before* spawning the target, keeping the legacy
zero-downtime order only when spare capacity is configured. If the old session can't be stopped, the
swap **rolls back** rather than leaving two models fighting for VRAM.

## What it does

| Capability | Source |
|---|---|
| Per-model launch commands (`cmd:` with `{port}` substitution) | `config.example.yaml`, `swap.go` |
| Sequenced single-GPU swap with rollback, single-flight guard, per-model cooldown | `swap.go`, `proxy.go` |
| TTL auto-unload of idle models, with in-flight and swap guards | `ttl.go` |
| Detection and self-heal of dead upstream sessions | `portpool.go`, `gpu.go` |
| Three key classes — service, admin, named user keys — over Bearer **and** Basic | `main.go`, `panel.go` |
| Client `Authorization` headers are never forwarded upstream | `proxy.go` |
| Cold model → instant `503 + Retry-After`, never a blocking wait | `proxy.go` |
| Unbuffered SSE relay; real token counts when the upstream reports them, `bytes/4` estimate otherwise | `sse.go`, `usage_vllm.go` |
| Admin panel: state, activity table, log streams, in-flight cancel, GPU scrape | `panel.go`, `ui/index.html` |
| Request/response capture ring for debugging | `capture.go` |

## Requirements

Go **≥ 1.24**, a C toolchain (`gcc`) — SQLite is `mattn/go-sqlite3` via cgo — and two direct
dependencies: `github.com/mattn/go-sqlite3` and `gopkg.in/yaml.v3`.

## Quickstart

```bash
go build -o llama-proxy .

cp config.example.yaml config.yaml    # edit the upstream base and models[] cmd lines

umask 077
[ -f .devkey ] || openssl rand -hex 16 > .devkey
export LLAMA_PROXY_SERVICE_KEY="$(cat .devkey)"
export LLAMA_PROXY_ADMIN_KEY="$(openssl rand -hex 16)"
export VLLM_API_KEY="***"

./llama-proxy --config config.yaml
curl -H "Authorization: Bearer $(cat .devkey)" http://127.0.0.1:8080/v1/models
```

Secrets come from the environment; `config.yaml` stores only the **names** of the variables. Missing
keys fail fast at startup rather than booting a half-secured server.

A model entry is just a launch command, so the router works with anything you can start from a shell:

```yaml
models:
  - key: qwen3.8-27b
    upstream: http://127.0.0.1:5800/v1
    cmd: "vllm serve Qwen/Qwen3.8-27B --host 127.0.0.1 --port {port} --served-model-name qwen3.8-27b"
    max_model_len: 131072
```

## Testing — no GPU required

Every behaviour suite starts fake upstreams (`tests/fake_upstream.py`) and a real router binary, so
they run on a laptop or in CI with no accelerator present. Measured on 2026-12-02:

| Suite | Result | Covers |
|---|---|---|
| `tests/swap-local-test.sh` | **90 passed, 0 failed** | swap ordering, rollback, cooldown, abort, metrics |
| `tests/keys-test.sh` | **34 passed, 0 failed** | key classes × credential shapes, admin closure, telemetry labels, boot fail-fast |
| `tests/wedge-test.sh` | **37 passed, 0 failed** | wedged-upstream detection, recovery, clean shutdown |
| `tests/playground-test.sh` | **23 passed, 0 failed** | panel routes, cold 503 latency, cancellation, row attribution |
| `tests/inflight-test.sh` | **23 passed, 0 failed** | in-flight table, admin cancel, version label |
| `tests/single-gpu-test.sh` | **22 passed, 0 failed** | sequenced swap and its legacy-ordering fallback |
| `tests/activity-test.sh`, `tests/ttl-test.sh` | green | activity table; TTL unload with guards |

```bash
make test        # go test ./...
make batteries   # the suites above, self-contained
make lint        # gofmt check + go vet
```

> **Known wrinkle, stated rather than hidden:** `tests/run-local-tests.sh` is a *contract* suite
> against an already-running deployed router (`ROUTER=http://host:port`). It is not self-provisioning;
> with nothing listening it reports failures instead of skipping. Use it against a deployment, and use
> the batteries above for CI.

## Layout

| File | Role |
|---|---|
| `main.go` | entrypoint: config, key fail-fast, boot-time desired-model swap, graceful shutdown |
| `config.go` | YAML loader + env overrides |
| `proxy.go` | auth tiers, route allowlist, forwarding, unbuffered SSE relay, health polling |
| `swap.go` | background load scheduler, `/admin/swap`, swap-state metrics |
| `portpool.go` | lazy port pool with idempotent release |
| `ttl.go` · `inflight.go` · `gpu.go` | idle unload, live-request control, upstream GPU metrics scrape |
| `telemetry.go` · `usage_vllm.go` · `capture.go` | SQLite activity, usage extraction, capture ring |
| `panel.go` · `ui/index.html` | admin routes and the single-file embedded UI |
| `deploy/` | systemd unit, install, cutover, firewall lockdown, remote verification scripts |
| `docs/DESIGN-NOTES.md` | the original design log — contract reasoning, route tables, swap procedure |

## Prior art, and what was ported

This borrows deliberately from [**llama-swap**](https://github.com/mostlygeek/llama-swap) by Benson
Wong. Some panel/event plumbing was ported from it (MIT License, pinned at upstream commit `c803e04`)
with original copyright headers preserved — the file-by-file provenance table is in
**[PORTED.md](PORTED.md)**.

The difference is the constraint each project assumes. llama-swap is built to swap many small
llama.cpp servers with minimal downtime. This router was written for one saturated accelerator where
"minimal downtime" is impossible, plus a client contract that forbids the caller from ever waiting
through a model load, and per-user key accounting. Both were evaluated for the same deployment before
this design was chosen.

## Limitations

- **Single-GPU by design.** No multi-node scheduling, no tensor-parallel orchestration.
- Sequenced swap trades availability for correctness: you get a gap between stop and ready. That is
  the right trade on a full card and the wrong one if you have spare VRAM — hence the flag.
- Telemetry depth (token usage, engine-failure signatures) is written for vLLM; other backends route
  fine but report less.
- Not a general-purpose API gateway: no request body inspection beyond usage extraction, no rate
  limiting, no multi-tenant isolation beyond key classes.

## License

Apache License 2.0 — see [LICENSE](LICENSE). Ported portions from llama-swap remain under the MIT
License with their original notices retained in [PORTED.md](PORTED.md).

Please read [SECURITY.md](SECURITY.md) before filing anything that touches keys or auth.
