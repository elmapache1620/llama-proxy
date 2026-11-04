#!/usr/bin/env python3
"""llama-proxy load test + live metrics watcher.

Runs ON inferencehost (as root/sudo, so it can read the on-box key file, run
nvidia-smi, and reach the loopback router + vLLM). Stdlib only (no
`requests` dependency) so it works with inferencehost's system python3.

Fires `--total` requests at the llama-proxy router (:8080) against a model,
bounded to `--concurrency` in flight at once. Each request streams so we can
measure time-to-first-token (TTFT) and read the upstream usage block (real
token counts). In parallel, a sampler thread captures GPU state (nvidia-smi),
the router's live in-flight table (/admin/inflight), and vLLM /metrics
(num_requests_running, KV-cache usage) every `--sample-interval` seconds.

Outputs (written to --out, default /tmp/loadtest-<ts>/):
  results.jsonl  one line per request (status, ttft_ms, total_ms, tokens, error)
  metrics.csv    one row per sample (GPU + in-flight + vLLM gauges)
  summary.json   aggregates (throughput, tok/s, p50/p95/p99, error rate, peaks)
The summary is also printed to stdout (comes back over ssh).

Usage (on inferencehost):
  sudo python3 loadtest.py --concurrency 8 --total 100 --model qwen3.8-27b
  # tiny proof-of-function:
  sudo python3 loadtest.py --concurrency 4 --total 8 --max-tokens 32
"""
import argparse
import csv
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

KEYFILE = "/opt/llama-proxy/env.d/keys"
USERKEYS = "/opt/llama-proxy/env.d/user-keys"
BASE = "http://127.0.0.1:8080"

_conc = 0
_peak = 0
_cloc = threading.Lock()


def conc_inc():
    global _conc, _peak
    with _cloc:
        _conc += 1
        _peak = max(_peak, _conc)
        return _conc


def conc_dec():
    global _conc
    with _cloc:
        _conc -= 1


def read_key(name):
    """Resolve a key by NAME from env.d/keys (NAME=value) or user-keys (name:hexkey).

    The key value is read directly from disk and used in a header; it is never
    printed (the chat/transport redaction layer corrupts secrets in transit).
    """
    try:
        with open(KEYFILE) as f:
            for l in f:
                l = l.strip()
                if l.startswith(name + "="):
                    return l.split("=", 1)[1].strip()
    except FileNotFoundError:
        pass
    try:
        with open(USERKEYS) as f:
            for l in f:
                l = l.strip()
                if not l or l.startswith("#"):
                    continue
                nm, sep, val = l.partition(":")
                if sep and nm.strip() == name:
                    return val.strip()
    except FileNotFoundError:
        pass
    raise SystemExit("key %r not found in %s or %s" % (name, KEYFILE, USERKEYS))


def http_get(url, key, timeout=8):
    req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def vllm_metric(text, name):
    """Best-effort: last value of a vLLM metric (with or without labels)."""
    val = None
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.rsplit(" ", 1)
        if len(parts) != 2:
            continue
        base = parts[0].split("{")[0]
        if base == name:
            try:
                val = float(parts[1])
            except ValueError:
                pass
    return val


def gpu():
    try:
        out = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=memory.used,memory.total,utilization.gpu,temperature.gpu",
             "--format=csv,noheader,nounits"], timeout=5).decode().strip()
        a, b, u, t = out.split(",")
        return int(a.strip()), int(b.strip()), int(u.strip()), int(t.strip())
    except Exception:
        return None, None, None, None


def inflight_count(admin_key):
    try:
        d = json.loads(http_get(BASE + "/admin/inflight", admin_key))
        for k in ("inflight", "rows", "live", "active", "requests"):
            v = d.get(k)
            if isinstance(v, list):
                return len(v)
        if isinstance(d, list):
            return len(d)
    except Exception:
        pass
    return None


def sampler(admin_key, svc_key, interval, out_csv, stop):
    with open(out_csv, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_epoch", "t_local", "gpu_mem_used", "gpu_mem_total",
                    "gpu_util", "gpu_temp", "inflight", "vllm_running",
                    "vllm_waiting", "vllm_kv_cache_pct"])
        while not stop.is_set():
            mem_u, mem_t, util, temp = gpu()
            inf = inflight_count(admin_key)
            run = wait = kvc = None
            try:
                m = http_get(BASE + "/metrics", svc_key, timeout=8)
                run = vllm_metric(m, "vllm:num_requests_running")
                wait = vllm_metric(m, "vllm:num_requests_waiting")
                kvc = vllm_metric(m, "vllm:gpu_cache_usage_perc")
            except Exception:
                pass
            w.writerow([time.time(), datetime.now().strftime("%H:%M:%S"),
                        mem_u, mem_t, util, temp, inf, run, wait, kvc])
            f.flush()
            stop.wait(interval)


def one_request(svc_key, model, max_tokens, prompt, timeout):
    body = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "stream": True,
        "stream_options": {"include_usage": True},
        "temperature": 0.0,
    }
    data = json.dumps(body).encode()
    req = urllib.request.Request(
        BASE + "/v1/chat/completions", data=data,
        headers={"Authorization": "Bearer " + svc_key, "Content-Type": "application/json"})
    conc_inc()
    t0 = time.time()
    ttft = None
    in_tok = out_tok = status = err = None
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            for raw in resp:
                line = raw.decode("utf-8", "replace").strip()
                if not line or not line.startswith("data:"):
                    continue
                payload = line[5:].strip()
                if payload == "[DONE]":
                    break
                if ttft is None:
                    ttft = time.time() - t0
                try:
                    j = json.loads(payload)
                except ValueError:
                    continue
                u = j.get("usage")
                if u:
                    in_tok = u.get("prompt_tokens")
                    out_tok = u.get("completion_tokens")
        return dict(status=status,
                    ttft_ms=round(ttft * 1000, 1) if ttft is not None else None,
                    total_ms=round((time.time() - t0) * 1000, 1),
                    in_tok=in_tok, out_tok=out_tok, error=None)
    except urllib.error.HTTPError as e:
        try:
            err = "HTTP %s %s" % (e.code, e.read()[:160].decode("utf-8", "replace"))
        except Exception:
            err = "HTTP %s" % e.code
        return dict(status=e.code, ttft_ms=None,
                    total_ms=round((time.time() - t0) * 1000, 1),
                    in_tok=None, out_tok=None, error=err)
    except Exception as e:
        return dict(status=None, ttft_ms=None,
                    total_ms=round((time.time() - t0) * 1000, 1),
                    in_tok=None, out_tok=None, error=repr(e))
    finally:
        conc_dec()


def pct(vals, p):
    if not vals:
        return None
    vals = sorted(vals)
    k = (len(vals) - 1) * (p / 100.0)
    f = int(k)
    c = min(f + 1, len(vals) - 1)
    return round(vals[f] + (vals[c] - vals[f]) * (k - f), 1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--concurrency", type=int, default=8)
    ap.add_argument("--total", type=int, default=100)
    ap.add_argument("--model", default="qwen3.8-27b")
    ap.add_argument("--max-tokens", type=int, default=128)
    ap.add_argument("--prompt", default="Reply with the single word: ok")
    ap.add_argument("--key-name", default="LLAMA_PROXY_SERVICE_KEY",
                    help="service key name in env.d/keys, or a user-key name in user-keys (e.g. 'user-d')")
    ap.add_argument("--admin-name", default="LLAMA_PROXY_ADMIN_KEY",
                    help="admin key name (opens /admin/inflight for the watcher)")
    ap.add_argument("--sample-interval", type=int, default=2)
    ap.add_argument("--timeout", type=int, default=120)
    ap.add_argument("--out", default=None)
    a = ap.parse_args()

    ts = time.strftime("%Y%m%d-%H%M%S")
    outdir = a.out or ("/tmp/loadtest-" + ts)
    os.makedirs(outdir, exist_ok=True)

    svc = read_key(a.key_name)
    admin = read_key(a.admin_name)

    stop = threading.Event()
    csv_path = outdir + "/metrics.csv"
    st = threading.Thread(target=sampler,
                          args=(admin, svc, a.sample_interval, csv_path, stop), daemon=True)
    st.start()

    t_start = time.time()
    results = []
    step = max(1, a.total // 20)
    with ThreadPoolExecutor(max_workers=a.concurrency) as ex:
        futs = [ex.submit(one_request, svc, a.model, a.max_tokens, a.prompt, a.timeout)
                for _ in range(a.total)]
        for i, fu in enumerate(futs, 1):
            results.append(fu.result())
            if i % step == 0 or i == a.total:
                sys.stderr.write("  progress %d/%d\n" % (i, a.total))
                sys.stderr.flush()
    wall = time.time() - t_start
    stop.set()
    st.join(timeout=3)

    with open(outdir + "/results.jsonl", "w") as f:
        for r in results:
            f.write(json.dumps(r) + "\n")

    ok = [r for r in results if r["status"] == 200 and not r["error"]]
    errs = [r for r in results if r not in ok]
    ttfts = [r["ttft_ms"] for r in ok if r["ttft_ms"] is not None]
    tots = [r["total_ms"] for r in ok]
    out_toks = [r["out_tok"] for r in ok if r["out_tok"]]
    in_toks = [r["in_tok"] for r in ok if r["in_tok"]]
    out_tok_sum = sum(out_toks)
    summary = {
        "model": a.model,
        "concurrency": a.concurrency,
        "total": a.total,
        "wall_s": round(wall, 2),
        "ok": len(ok),
        "errors": len(errs),
        "error_rate_pct": round(100.0 * len(errs) / a.total, 2),
        "throughput_req_per_s": round(len(ok) / wall, 3) if wall else 0,
        "output_tokens_per_s": round(out_tok_sum / wall, 1) if wall else 0,
        "avg_in_tok": round(statistics.mean(in_toks), 1) if in_toks else 0,
        "avg_out_tok": round(statistics.mean(out_toks), 1) if out_toks else 0,
        "peak_concurrent": _peak,
        "ttft_ms": {"p50": pct(ttfts, 50), "p95": pct(ttfts, 95), "p99": pct(ttfts, 99),
                     "min": min(ttfts) if ttfts else None,
                     "max": max(ttfts) if ttfts else None},
        "total_ms": {"p50": pct(tots, 50), "p95": pct(tots, 95), "p99": pct(tots, 99),
                      "min": min(tots) if tots else None,
                      "max": max(tots) if tots else None},
        "error_samples": [r["error"] for r in errs[:5]],
    }
    try:
        with open(csv_path) as f:
            rows = list(csv.DictReader(f))

        def mx(col):
            vals = [float(r[col]) for r in rows
                    if r.get(col) not in (None, "", "None")]
            return max(vals) if vals else None

        summary["gpu"] = {"peak_util": mx("gpu_util"), "peak_mem_used": mx("gpu_mem_used"),
                          "peak_temp": mx("gpu_temp")}
        summary["vllm"] = {"peak_running": mx("vllm_running"),
                           "peak_kv_cache_pct": mx("vllm_kv_cache_pct")}
    except Exception as e:
        summary["gpu"] = {"note": "metrics.csv unreadable: %r" % e}
    with open(outdir + "/summary.json", "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=2))
    print("\nresults dir: " + outdir)


if __name__ == "__main__":
    main()
