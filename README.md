# llama-proxy-go

Terminal-side model router for the InferenceHost endpoint — the private-path router that
sits **behind** upstream-portal and in front of a single vLLM session on the H200 box
(<ROUTER_HOST>). Implements the REV-4 handoff contract (C12).

**Status (2026-10-28):** v1 complete, verified 18/18 against the live vLLM
(`tests/run-local-tests.sh`). The Python prototype is shelved — this is the backend.

**Status (2026-10-29):** v2 swap scheduler built on branch `v2/swap-scheduler`,
verified 49/49 in the local scenario battery (`tests/swap-local-test.sh` — fake
upstreams, no GPU needed). Deploy to inferencehost is owner-timed (see below).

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

The router never starts, stops, or warms models **for the portal** (C12.6): a
cold model is answered instantly with `503 + Retry-After`, and the portal never
waits through a load. In **v1** that meant the router never touches model
processes at all — swaps were operator-driven (`llama-proxy/ops/switch-model.sh`).
In **v2** (branch `v2/swap-scheduler`) the router takes over that terminal-side
chore: it can start a model on a pool port and stop the old session itself.
Terminal-side automation is C12-compliant — the contract forbids the *portal*
from warming/swapping, not the router from managing its own upstreams.

## v2 — router-managed model swap (branch `v2/swap-scheduler`)

Owner requirement (10-28): "just change the model being served in the harness
and the swap happens in the background, like llama-swap did."

**Triggers** (all terminal-side; the portal never calls these):
- `POST /admin/swap` `{"model": "<served name>"}` — explicit control endpoint
  (service-key guarded like every other route). `202` started, `200` already
  ready, `409` swap in flight (single-flight), `429` per-model cooldown,
  `400` model has no `cmd:`, `404` unknown model.
- `POST /admin/swap/abort` — kill an in-flight load (operator override).
- `GET /admin/swap` — full state: phase, model, pool port, desired, cooldowns,
  router-managed sessions (base + pid), last error/duration.
- config `proxy.desired` — model to have loaded at boot (optional).
- **demand-load fallback** (`proxy.demand_load: true`): the first cold request
  for a model the router *can* start kicks off the load in the background.
  That request itself still gets the fast `503 + Retry-After` (C12.6 intact).

**Swap procedure** (single-GPU sequenced, one load at a time, per-model
cooldown after failure — a flapping name or broken checkpoint cannot loop):

```
start new on a pool port (5800-6100, 127.0.0.1) → health-poll (check endpoint
+ served name in /v1/models, `health_timeout`) → routing flip → stop old
session → done.
```

Stopping the old session: router-managed pool sessions are killed directly
(process-group TERM→grace→KILL, same standard as `cutover-vllm.sh`);
operator-started sessions (static upstream) are stopped via `proxy.stop_cmd`
(`{port}` template, e.g. `bash ops/stop-vllm.sh {port}` from the sibling repo).
If the old session cannot be stopped, the swap **rolls back** (new child killed,
port released, cooldown set) rather than leave two models fighting for VRAM.

**Visibility:** `/metrics` = upstream vLLM series + router swap-state series
(`llama_proxy_desired_model`, `llama_proxy_swap_phase`, `llama_proxy_swap_port`,
`llama_proxy_swap_started_timestamp_seconds`, `llama_proxy_swap_last_duration_seconds`,
`llama_proxy_swap_last_error`). ETA is derivable from start timestamp +
`health_timeout`; a second GPU makes the architecture zero-downtime (one model
per GPU/port, instant flip) — the pool already anticipates it.

**Config (v2 fields)** — see the shared `config.yaml` (sibling repo):
`demand_load`, `swap_cooldown`, `stop_cmd`, `stop_timeout` under `proxy:`;
`cmd:` per model (`{port}` placeholder; children inherit the router's env, so
`VLLM_API_KEY` reaches the serve script). Models keep their `upstream:` entry —
the router fronts a running session there and can also start the model on a
pool port. **A router restart never orphans a vLLM child** (process-group kill
on shutdown).

**Verified (10-29, `tests/swap-local-test.sh`, 49/49 local):** demand-load
fallback with fast 503, background sequenced swap, stop_cmd at the operator
session vs direct kill of router-owned sessions, single-flight 409, cooldown
429, failed-load rollback + error recording, abort, /metrics combined stream,
graceful-shutdown child kill, and the full v1 contract regression (streaming,
usage, X-Request-Id, cache_salt, allowlist).

**Deploy (owner-timed):** build from this branch → `deploy/install-router.sh`
on inferencehost (config now carries the v2 fields; v1 ignored them, so the shared
config is safe either way) → `ops/stop-vllm.sh` must be in
`/opt/llama-proxy/ops/` → re-run `deploy/verify-remote.sh` + the real swap test
(`swap-test-procedure-2026-10-28.md`).

## Panel (branch `panel/v1`)

Owner-facing admin panel on `:8080/admin/` — build plan in
`~/Hermes Documents/LLAMA-PROXY-PANEL-BUILD-PLAN-20261031.md` (S0–S7;
S0–S6 done, S7 playground pending). Dual-key auth (S1): the admin key
(`LLAMA_PROXY_ADMIN_KEY`, optional at boot — unset = panel disabled,
`/admin/*` answers 404) opens `/admin/*` and also authenticates inference
routes; the service key never opens the panel. All new routes live under
`/admin/*` — the C12-governed portal path stays byte-identical.

| Route | Purpose |
|---|---|
| `GET /admin/` | the panel (single-file UI, go:embed; Basic auth, password = admin key) |
| `GET /admin/state` | full snapshot: models, swap, desired, pool, TTL, uptime, version |
| `GET /admin/events` · `GET /admin/logs` | SSE: state/in-flight snapshots · proxy + per-model log streams |
| `POST /admin/swap` · `POST /admin/swap/abort` | start load · kill an in-flight load |
| `POST /admin/pause` · `POST /admin/resume` | operator maintenance window (fast 503) |
| `POST /admin/models/unload` | stop one (or all) ready models |
| `GET /admin/gpu` | router-side dcgm scrape (the panel browser can't reach :9400 — D3) |
| `GET /admin/inflight` · `POST /admin/inflight/{id}/cancel` | live request table + operator abort (S4) |
| `POST /admin/ttl` | runtime idle-unload toggle (S5; restart resets to config) |
| `GET /admin/activity` | paged request log, model/status filters (S6) |

**Real token counts (S6):** every routed model request lands a row in the
`activity` table carrying the upstream usage-block counts when present
(`src=usage`) or a bytes/4 estimate (`src=estimate`). Extraction reads a
bounded 256 KiB response-tail window, so responses stay unbuffered (C12.1);
stream usage appears only when the client sent `stream_options.include_usage`
(vLLM semantics). The portal `usage` table is untouched (same 2xx-only gate,
same estimates — C12.2/portal contract).

## v2.3 — named user keys + Basic-on-inference (branch `panel/v1`)

**Auth model, three key classes** (all from on-box env/files, never committed,
never in chat):

| Key | Opens inference/state routes | Opens `/admin/*` | Telemetry label |
|---|---|---|---|
| service key (`LLAMA_PROXY_SERVICE_KEY`) | yes (C12, portal) | no | `portal-<sha4>` |
| admin key (`LLAMA_PROXY_ADMIN_KEY`) | yes (owner direct) | **yes — only class that does** | `admin-<sha4>` |
| user keys (`proxy.user_keys_file`, N named) | yes (User B/User C/User A/User D) | no | `<name>-<sha4>` |

- **User keys file**: one `name:hexkey` per line (`name` =
  `[a-z0-9][a-z0-9-]{0,31}`, key = 16–128 lowercase hex; `#` comments + blank
  lines ignored). Unset `user_keys_file` = no user keys; set-but-missing or
  any malformed line = **fatal at boot** (fail-fast, same class as the
  service key). `portal`/`admin` are reserved names (they own the telemetry
  label space); duplicate key values are rejected.
- **Credential shapes**: inference/state routes accept **both** `Bearer
  <key>` (C12 shape — the portal sends this and is byte-identically served)
  and **`Basic anything:<key>`** (browser). The Basic acceptance is what
  makes the panel **playground** work: the page authenticates the browser
  once (password = admin key) and every same-origin fetch/EventSource
  re-sends those Basic credentials — pre-v2.3 the inference routes parsed
  Bearer only, so playground chat 401'd with "missing or malformed
  Authorization header". Additive server-side leniency; no route, header,
  or response on the portal path changed.
- **Rotation**: keys live in `/opt/llama-proxy/env.d/keys` (service = line
  1, vLLM upstream = line 2, admin = line 3) + the user-keys file, all 0600
  on inferencehost. A rotation = new values on-box + router restart (the
  router-managed vLLM children inherit the new upstream key from the router
  env at load time — no separate vLLM re-fire). A retired key can ride
  temporarily as a named user-keys entry (`retired-<sha4>`) for a grace
  period, then is deleted.

**Battery**: `tests/keys-test.sh` (34 checks: shape × class matrix, panel
closure for user keys, fail-fast 401 messages, telemetry labels, boot
fail-fast matrix). `verify-remote.sh` gains K1–K5 (deploy gate; K1–K3 need
`USERKEY=`).

## Layout

| File | Role |
|---|---|
| `main.go` | entrypoint: config, key fail-fast, boot-time `desired` swap, listen, graceful shutdown |
| `config.go` | YAML loader + env overrides (`LLAMA_PROXY_LISTEN`, `VLLM_UPSTREAM_BASE`) |
| `portpool.go` | 5800-6100 lazy-start pool with idempotent release |
| `proxy.go` | auth, route allowlist, forwarding, unbuffered SSE relay, model polling |
| `swap.go` | **v2**: background-load scheduler, `/admin/swap` control, swap-state /metrics |
| `telemetry.go` | SQLite `usage` + `activity` tables — telemetry only, never billed (C12.2) |
| `panel.go` · `sse.go` · `gpu.go` | **panel (S1–S5)**: admin routes + activity query, SSE bus + log streams, dcgm scrape, in-flight + TTL controls |
| `usage_vllm.go` | **panel (S6)**: usage-block extractor + response-tail ring (real token counts, unbuffered) |
| `ui/index.html` | panel UI (Status / Activity / Logs, go:embed, single file) |
| `tests/run-local-tests.sh` | 18-test C12 acceptance battery (vs a live upstream) |
| `tests/swap-local-test.sh` | **v2** 49-check scenario battery (fully local, fake vLLMs: `tests/fake_upstream.py`) |
| `tests/inflight-test.sh` · `tests/ttl-test.sh` | **panel (S4/S5)** scenario batteries (fully local) |
| `tests/activity-test.sh` | **panel (S6)** scenario battery (fully local) |

## Build

Requires Go ≥ 1.24 and `gcc` (cgo for mattn/go-sqlite3).

```sh
go build -o llama-proxy .
go vet ./...
```

The binary is a build artifact — it is gitignored and never committed.

## Run

```sh
export LLAMA_PROXY_SERVICE_KEY=***$(openssl rand -hex 32)
export VLLM_API_KEY=***$(openssl rand -hex 32)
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

# Post-cutover (2026-11-03) the upstream is the router-managed pool child on
# inferencehost's LOOPBACK (:5800) — reach it over SSH, never via LAN (:8000 is
# stopped and ufw-closed). The child carries the real VLLM api-key (injected
# by the live router from /opt/llama-proxy/env.d/keys, line 2) — fetch it the
# same way, never printed, never pasted through chat.
ssh -N -f -L 15800:127.0.0.1:5800 inferencehost
VKEY="$(ssh inferencehost 'sed -n 2p /opt/llama-proxy/env.d/keys | cut -d= -f2')"
LLAMA_PROXY_LISTEN=127.0.0.1:18080 \
VLLM_UPSTREAM_BASE=http://127.0.0.1:15800 \
LLAMA_PROXY_SERVICE_KEY="$(cat .devkey)" VLLM_API_KEY="$VKEY" \
  ./llama-proxy --config ./config.yaml &
KEY="$(cat .devkey)" bash tests/run-local-tests.sh   # defaults to ROUTER=http://127.0.0.1:18080
```

The battery exercises the router, not vLLM (per the contract: "run the C12 tests
against the router's address"). It consumes a few hundred tokens on the upstream.
Cold-model demand-load attempts in the dev instance fail harmlessly (no GPU on
the dev box) — C12.6 only checks the fast 503 + Retry-After, not the load.

## Contract test map (2026-10-28 result: 18/18; re-verified 2026-11-03 post-cutover via tunnel)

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
  never committed, never in chat. User keys: `/opt/llama-proxy/env.d/user-keys`
  (0600, `name:hexkey` per line — same rules).
