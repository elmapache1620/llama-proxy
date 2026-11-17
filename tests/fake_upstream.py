#!/usr/bin/env python3
"""Fake vLLM upstream for llama-proxy v2 local tests.

Mimics the vLLM surface the router touches:
  GET  /health                  200 {"status":"ok"}
  GET  /v1/models               200 {data:[{id: NAME}]} (key-gated if --key-env set)
  GET  /metrics                 a few vllm: series
  POST /v1/chat/completions     stream + non-stream, usage in final chunk
  POST /tokenize                {"count": 7}

--load-delay simulates weight loading (sleeps BEFORE binding the port).
--key-env reads the expected Bearer key from a named env var (never argv).

S6 flags (vLLM-accurate usage semantics):
  stream responses carry the usage chunk ONLY when the request sends
  stream_options.include_usage (as real vLLM does); --no-usage drops the
  usage block from non-stream responses too; --chat-error CODE answers chat
  with that HTTP code (error-row path).
"""
import argparse
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ap = argparse.ArgumentParser()
ap.add_argument("--port", type=int, required=True)
ap.add_argument("--name", required=True)
ap.add_argument("--key-env", default="")
ap.add_argument("--load-delay", type=float, default=0.0)
ap.add_argument("--chat-delay", type=float, default=0.0)
ap.add_argument("--no-usage", action="store_true")
ap.add_argument("--chat-error", type=int, default=0)
args = ap.parse_args()

KEY = os.environ.get(args.key_env, "") if args.key_env else ""
NAME = args.name
CHAT_DELAY = args.chat_delay  # S4: sleep before answering chat (simulate a long prefill / stuck generation)
NO_USAGE = args.no_usage
CHAT_ERROR = args.chat_error


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _auth_ok(self):
        if not KEY:
            return True
        return self.headers.get("Authorization", "") == "Bearer " + KEY

    def _send(self, code, obj, headers=None):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self._send(200, {"status": "ok"})
        elif self.path == "/v1/models":
            if not self._auth_ok():
                return self._send(401, {"error": "unauthorized"})
            self._send(200, {"object": "list", "data": [{
                "id": NAME, "object": "model", "created": 1, "owned_by": "fake",
                "root": NAME, "parent": None, "max_model_len": 262144, "permission": [],
            }]})
        elif self.path == "/metrics":
            body = b"vllm:fake_one 1\nvllm:fake_two 2\nvllm:fake_three 3\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(n)
        try:
            req = json.loads(raw or b"{}")
        except Exception:
            req = {}
        if self.path == "/v1/chat/completions":
            if not self._auth_ok():
                return self._send(401, {"error": "unauthorized"})
            t0 = time.time()
            if CHAT_DELAY > 0:
                time.sleep(CHAT_DELAY)
            if CHAT_ERROR:
                return self._send(CHAT_ERROR, {"error": {"message": "fake chat error", "type": "fake_error"}})
            try:
                if req.get("stream"):
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("X-Request-Id", "fake-req-1")
                    self.end_headers()
                    self.wfile.write(b'data: {"id":"c1","object":"chat.completion.chunk","choices":[{"delta":{"content":"hi"},"finish_reason":"stop","index":0}]}\n\n')
                    self.wfile.flush()
                    if not NO_USAGE and (req.get("stream_options") or {}).get("include_usage"):
                        self.wfile.write(b'data: {"id":"c1","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}\n\n')
                    self.wfile.write(b'data: [DONE]\n\n')
                    self.wfile.flush()
                else:
                    body = {
                        "id": "c1", "object": "chat.completion",
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}],
                    }
                    if not NO_USAGE:
                        body["usage"] = {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8}
                    self._send(200, body, headers={"X-Request-Id": "fake-req-1"})
            except OSError:
                # S4: client (or router cancelling the upstream) went away
                # mid-generation — the proxy's abort is visible HERE.
                print(f"fake-upstream: ABORTED {self.path} after {time.time()-t0:.1f}s (client disconnected)",
                      file=sys.stderr, flush=True)
            return
        elif self.path == "/tokenize":
            if not self._auth_ok():
                return self._send(401, {"error": "unauthorized"})
            self._send(200, {"count": 7})
        else:
            self._send(404, {"error": "not found"})


def main():
    if args.load_delay > 0:
        print(f"fake-upstream: simulating {args.load_delay}s weight load", file=sys.stderr, flush=True)
        threading.Event().wait(args.load_delay)
    # Threading: a stuck --chat-delay generation must not queue the router's
    # /v1/models + /health polls behind it (S4 battery depends on this).
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), H)
    print(f"fake-upstream: {NAME} ready on 127.0.0.1:{args.port}", file=sys.stderr, flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
