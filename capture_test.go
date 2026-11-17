package main

// Tier 3 (request capture) tests: ring semantics, side caps, SSE
// reassembly, entry assembly, and a full end-to-end pass through the
// router with a fake upstream.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// ── ring ────────────────────────────────────────────────────────────────────

func TestCaptureRingEvictionAndOrder(t *testing.T) {
	c := newCaptureRing()
	c.Set(true)
	seed := newCaptureSeed("m", []byte(`{"model":"m"}`))
	ids := make([]int64, 0, captureRingSize+5)
	for i := 0; i < captureRingSize+5; i++ {
		e := c.Start("/v1/chat/completions", "m", "m", "u", seed)
		if e == nil {
			t.Fatal("Start returned nil while enabled? ring was not armed")
		}
		c.Store(e)
		ids = append(ids, e.ID)
	}
	_, out := c.Snapshot()
	if len(out) != captureRingSize {
		t.Fatalf("ring holds %d entries, want %d", len(out), captureRingSize)
	}
	// newest first, oldest (ids[0..4]) evicted
	for i, e := range out {
		want := ids[captureRingSize+5-1-i]
		if e.ID != want {
			t.Fatalf("position %d: id %d, want %d (newest-first ordering)", i, e.ID, want)
		}
	}
}

func TestCaptureRingGating(t *testing.T) {
	c := newCaptureRing()
	seed := newCaptureSeed("m", []byte(`{"model":"m"}`))
	if e := c.Start("/v1/chat/completions", "m", "m", "u", seed); e != nil {
		t.Fatal("Start while disabled must return nil")
	}
	c.Set(true)
	e := c.Start("/v1/chat/completions", "m", "m", "u", seed)
	if e == nil {
		t.Fatal("Start while enabled returned nil")
	}
	_, out := c.Snapshot()
	if len(out) != 0 {
		t.Fatal("unfinalized entry visible before Store")
	}
	c.Store(e)
	_, out = c.Snapshot()
	if len(out) != 1 || out[0].ID != e.ID {
		t.Fatalf("after Store: got %d entries, want 1 with id %d", len(out), e.ID)
	}
	c.Clear()
	_, out = c.Snapshot()
	if len(out) != 0 {
		t.Fatal("Clear did not drop entries")
	}
}

// ── side cap ────────────────────────────────────────────────────────────────

func TestCapReaderCapsAndFlags(t *testing.T) {
	e := &captureEntry{}
	big := bytes.Repeat([]byte("x"), captureSideBytes+100)
	cr := &capReader{r: bytes.NewReader(big), e: e}
	got, err := io.ReadAll(cr)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(big) {
		t.Fatalf("read %d bytes, want full %d (cap must not starve the copy)", len(got), len(big))
	}
	if len(e.respBuf) != captureSideBytes {
		t.Fatalf("respBuf %d, want cap %d", len(e.respBuf), captureSideBytes)
	}
	if !e.RespTrunc {
		t.Fatal("RespTrunc not set on overflow")
	}
}

func TestCaptureSeedCaps(t *testing.T) {
	s := newCaptureSeed("m", bytes.Repeat([]byte("y"), captureSideBytes+10))
	if !s.trunc || len(s.body) != captureSideBytes {
		t.Fatalf("seed trunc=%v len=%d, want trunc with cap len", s.trunc, len(s.body))
	}
	s2 := newCaptureSeed("m", []byte(`{"model":"m"}`))
	if s2.trunc || len(s2.body) != 13 {
		t.Fatalf("small body must not be truncated (trunc=%v len=%d)", s2.trunc, len(s2.body))
	}
}

// ── SSE reassembly ──────────────────────────────────────────────────────────

const sseSample = `data: {"choices":[{"delta":{"content":"Hel"}}]}

data: {"choices":[{"delta":{"content":"lo "}}]}
data: {"choices":[{"delta":{"content":"world"}}]}

data: {"choices":[{"delta":{},"finish_reason":"stop"}]}
data: {"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}}

data: [DONE]

`

func TestAssembleStream(t *testing.T) {
	content, finish, usage, chunks := assembleStream([]byte(sseSample))
	if content != "Hello world" {
		t.Fatalf("content %q, want %q", content, "Hello world")
	}
	if finish != "stop" {
		t.Fatalf("finish %q, want stop", finish)
	}
	if chunks != 3 {
		t.Fatalf("chunks %d, want 3", chunks)
	}
	if usage == nil {
		t.Fatal("usage missing")
	}
	if pt, _ := usage["prompt_tokens"].(float64); pt != 7 {
		t.Fatalf("prompt_tokens %v, want 7", usage["prompt_tokens"])
	}
}

func TestAssembleStreamEmptyAndMalformed(t *testing.T) {
	content, finish, usage, chunks := assembleStream([]byte(""))
	if content != "" || finish != "" || usage != nil || chunks != 0 {
		t.Fatal("empty input must yield nothing")
	}
	content, _, _, _ = assembleStream([]byte("data: {not json\ndata: [DONE]\n"))
	if content != "" {
		t.Fatalf("malformed frame must be skipped, got %q", content)
	}
}

// ── entry assembly ──────────────────────────────────────────────────────────

func TestCaptureEntryFinish(t *testing.T) {
	// non-stream JSON success
	e := &captureEntry{rawReq: []byte(`{"model":"m","stream":false}`)}
	e.respBuf = []byte(`{"id":"c1","choices":[{"message":{"content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1}}`)
	e.finish(200, "ok", 120*time.Millisecond, 7, 2, "usage", "application/json", 90)
	if e.Status != 200 || e.Outcome != "ok" || e.LatencyMs != 120 || e.InTok != 7 || e.TokSrc != "usage" {
		t.Fatalf("meta wrong: %+v", e)
	}
	if e.Request["model"] != "m" {
		t.Fatalf("request not parsed: %v", e.Request)
	}
	if e.Response["id"] != "c1" {
		t.Fatalf("response not parsed: %v", e.Response)
	}

	// stream success
	e2 := &captureEntry{rawReq: []byte(`{"model":"m","stream":true}`)}
	e2.respBuf = []byte(sseSample)
	e2.finish(200, "ok", 5*time.Second, 7, 3, "usage", "text/event-stream", 400)
	if e2.Response["stream"] != true || e2.Response["content"] != "Hello world" {
		t.Fatalf("stream response wrong: %v", e2.Response)
	}

	// error status: error document stored as-is
	e3 := &captureEntry{rawReq: []byte(`{"model":"m"}`)}
	e3.respBuf = []byte(`{"error":{"message":"boom","type":"invalid_request_error"}}`)
	e3.finish(400, "error", time.Second, 0, 0, "estimate", "application/json", 50)
	if e3.Outcome != "error" {
		t.Fatalf("outcome %q, want error", e3.Outcome)
	}
	errDoc, ok := e3.Response["error"].(map[string]any)
	if !ok || errDoc["message"] != "boom" {
		t.Fatalf("error document not preserved: %v", e3.Response)
	}

	// truncated non-JSON body → raw fallback
	e4 := &captureEntry{rawReq: []byte(`{"model":"m","huge":"...`)}
	e4.finish(200, "ok", time.Second, 1, 1, "estimate", "application/json", 10)
	if e4.Request["raw"] == nil {
		t.Fatal("truncated request body should fall back to raw")
	}
}

// ── end-to-end through the router ───────────────────────────────────────────

// fakeUpstream — minimal vLLM: /v1/models + /v1/chat/completions (stream
// and non-stream).
func fakeUpstream(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"data":[{"id":"test-model"}]}`)
		case "/v1/chat/completions":
			var body struct {
				Model  string `json:"model"`
				Stream bool   `json:"stream"`
			}
			json.NewDecoder(r.Body).Decode(&body)
			if body.Stream {
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"Hi "}}]}

`)
				fl.Flush()
				fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"there"}}]}

`)
				fl.Flush()
				fmt.Fprint(w, `data: {"choices":[{"delta":{},"finish_reason":"stop"}]}
data: {"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}

data: [DONE]

`)
				fl.Flush()
				return
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"id":"c-echo","model":%q,"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":1,"total_tokens":6}}`, body.Model)
		default:
			http.NotFound(w, r)
		}
	}))
}

func newTestProxy(t *testing.T, upstreamURL string) *Proxy {
	t.Helper()
	cfg := Config{
		Proxy: ProxyConfig{
			Listen:         "127.0.0.1:0",
			StartPort:      5990,
			MaxPorts:       3,
			RequestTimeout: 30,
			ModelsInterval: 100000, // no interference from the poll loop
			MaxBodyBytes:   1 << 20,
			DBPath:         filepath.Join(t.TempDir(), "capture-test.db"),
			RetryAfter:     1,
			DeadPolls:      5,
		},
		Models: map[string]ModelConfig{
			"test-model": {Upstream: upstreamURL, UpstreamNames: []string{"alias-model"}, MaxModelLen: 4096},
		},
	}
	p, err := NewProxy(cfg, "svc-key", "up-key", "admin-key", nil)
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(p.Close)
	return p
}

func captureGet(t *testing.T, url, admin string) map[string]any {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url+"/admin/capture", nil)
	req.Header.Set("Authorization", "Bearer "+admin)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var doc map[string]any
	json.NewDecoder(resp.Body).Decode(&doc)
	if resp.StatusCode != 200 {
		t.Fatalf("GET /admin/capture → %d: %v", resp.StatusCode, doc)
	}
	return doc
}

func TestCaptureEndToEnd(t *testing.T) {
	up := fakeUpstream(t)
	defer up.Close()
	p := newTestProxy(t, up.URL)
	srv := httptest.NewServer(p)
	defer srv.Close()

	chat := func(model string, stream bool) int {
		t.Helper()
		payload := fmt.Sprintf(`{"model":%q,"stream":%v,"messages":[{"role":"user","content":"hello"}]}`, model, stream)
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer svc-key")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	toggle := func(on bool) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/admin/capture",
			strings.NewReader(fmt.Sprintf(`{"enabled":%v}`, on)))
		req.Header.Set("Authorization", "Bearer admin-key")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("toggle → %d", resp.StatusCode)
		}
	}

	// 1. model is ready (alias resolution works)
	if st := chat("alias-model", false); st != 200 {
		t.Fatalf("baseline chat → %d, want 200", st)
	}
	// 2. OFF by default: nothing captured
	doc := captureGet(t, srv.URL, "admin-key")
	if doc["enabled"] != false || doc["count"].(float64) != 0 {
		t.Fatalf("expected empty ring at boot: %v", doc)
	}
	// 3. a request while OFF stays uncaptured
	chat("alias-model", false)
	doc = captureGet(t, srv.URL, "admin-key")
	if doc["count"].(float64) != 0 {
		t.Fatalf("OFF request was captured: %v", doc["count"])
	}
	// 4. arm it
	toggle(true)
	// 5. non-stream request via alias → entry with served/model split
	if st := chat("alias-model", false); st != 200 {
		t.Fatalf("captured chat → %d", st)
	}
	doc = captureGet(t, srv.URL, "admin-key")
	if doc["enabled"] != true || doc["count"].(float64) != 1 {
		t.Fatalf("want 1 entry after arm+chat: %v", doc)
	}
	entries := doc["captures"].([]any)
	e0 := entries[0].(map[string]any)
	if e0["model"] != "test-model" || e0["served"] != "alias-model" {
		t.Fatalf("model/served wrong: %v / %v", e0["model"], e0["served"])
	}
	if e0["status"].(float64) != 200 || e0["outcome"] != "ok" {
		t.Fatalf("status/outcome wrong: %v %v", e0["status"], e0["outcome"])
	}
	if e0["user"] == "" || e0["user"] == "admin-00000000" {
		t.Fatalf("user label wrong: %v", e0["user"])
	}
	reqDoc := e0["request"].(map[string]any)
	if reqDoc["model"] != "alias-model" {
		t.Fatalf("captured request must keep the client-sent model field: %v", reqDoc["model"])
	}
	respDoc := e0["response"].(map[string]any)
	if respDoc["id"] != "c-echo" {
		t.Fatalf("response document wrong: %v", respDoc)
	}
	if e0["in_tok"].(float64) != 5 || e0["tok_src"] != "usage" {
		t.Fatalf("token accounting wrong: %v %v", e0["in_tok"], e0["tok_src"])
	}
	// 6. stream request → reassembled content + usage
	if st := chat("test-model", true); st != 200 {
		t.Fatalf("stream chat → %d", st)
	}
	doc = captureGet(t, srv.URL, "admin-key")
	entries = doc["captures"].([]any)
	if len(entries) != 2 {
		t.Fatalf("want 2 entries, got %d", len(entries))
	}
	e1 := entries[0].(map[string]any) // newest first → the stream one
	sresp := e1["response"].(map[string]any)
	if sresp["stream"] != true || sresp["content"] != "Hi there" {
		t.Fatalf("stream reassembly wrong: %v", sresp)
	}
	if sresp["finish_reason"] != "stop" {
		t.Fatalf("finish_reason: %v", sresp["finish_reason"])
	}
	if sresp["usage"] == nil {
		t.Fatal("stream usage block missing")
	}
	// 7. disarm → new requests stop landing
	toggle(false)
	chat("test-model", false)
	doc = captureGet(t, srv.URL, "admin-key")
	if doc["count"].(float64) != 2 {
		t.Fatalf("disarmed request was captured: %v", doc["count"])
	}
	// 8. clear → empty
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/admin/capture/clear", nil)
	req.Header.Set("Authorization", "Bearer admin-key")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	doc = captureGet(t, srv.URL, "admin-key")
	if doc["count"].(float64) != 0 {
		t.Fatalf("clear failed: %v", doc["count"])
	}
	// 9. service key must NOT reach the admin routes
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/admin/capture", nil)
	req.Header.Set("Authorization", "Bearer svc-key")
	resp, _ = http.DefaultClient.Do(req)
	if resp.StatusCode != 401 {
		t.Fatalf("service key opened /admin/capture: %d", resp.StatusCode)
	}
}
