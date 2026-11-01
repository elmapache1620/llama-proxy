# Ported third-party code

llama-proxy-go contains code ported from **[llama-swap](https://github.com/mostlygeek/llama-swap)**
(Benson Wong), used under the **MIT License**. Ported at upstream commit
`c803e04` on 2026-10-31 (panel workstream, S0 of
`~/Hermes Documents/LLAMA-PROXY-PANEL-BUILD-PLAN-20261031.md`).

## Files

| File here | File upstream (llama-swap @ c803e04) | Changes |
|---|---|---|
| `internal/event/event.go` | `internal/event/event.go` | import path only (none — stdlib-only package); original Roman Atachiants copyright header preserved |
| `internal/event/default.go` | `internal/event/default.go` | as above |
| `internal/event/event_test.go` | `internal/event/event_test.go` | testify assertions → stdlib helpers (`assertEq`/`assertPanics`/`assertNoError`) to keep llama-proxy's zero-extra-dependency policy |
| `internal/event/default_test.go` | `internal/event/default_test.go` | one testify assertion → stdlib |
| `internal/event/README.md` | `internal/event/README.md` | verbatim |
| `internal/logmon/logging.go` | `internal/logmon/logging.go` | import path (`…/llama-swap/internal/event` → `llama-proxy-go/internal/event`) |
| `internal/logmon/group.go` | `internal/logmon/group.go` | verbatim |
| `internal/logmon/logging_test.go` | `internal/logmon/logging_test.go` | verbatim |
| `internal/logmon/group_test.go` | `internal/logmon/group_test.go` | verbatim |
| `inflight.go` (S4) | `internal/server/inflight.go` | **adapted, not verbatim**: 250ms-batched response-byte updates, non-blocking outbox, and per-request cancel context ported as-is; wire format changed to full snapshots (upstream's upsert/remove envelopes dropped — our S2 snapshot doctrine); tracker trimmed to the router's needs (no response headers, no metadata) |
| `ttl.go` (S5) | `internal/process/process_command.go` (per-process idle-unload timer) + `internal/config/load.go` (per-model `ttl` resolution: absent = inherit global, 0 = never) | **concept ported, re-implemented**: the per-process TTL timer becomes a single 1s sweep over router-owned state (no per-model process tree here); expiry reuses the swap scheduler's stop-old path (router-owned kill / operator-owned stop_cmd) so session bookkeeping stays identical to a manual unload; in-flight generations and paused router are never candidates |
| `usage_vllm.go` (S6) | `internal/server/usage/vllm.go` (+ `api.go` usage-block semantics) | **modeled, not ported**: stdlib-only extractor (upstream rides gjson + the store framework; build plan §1 keeps go.mod at yaml.v3 + go-sqlite3); a bounded 256 KiB response-tail ring keeps the response unbuffered (C12.1) |

No new dependencies were added: `go.mod` remains `gopkg.in/yaml.v3` +
`github.com/mattn/go-sqlite3`.

## MIT License (llama-swap)

```
MIT License

Copyright (c) 2024 Benson Wong

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the “Software”), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED “AS IS”, WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
```

The `internal/event/` files additionally carry the original copyright notice
of their first authors (Roman Atachiants and contributors), preserved per the
MIT terms.
