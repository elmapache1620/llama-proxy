package main

// ── Panel (Tier 3): request capture — opt-in, in-memory, capped ring ────────
//
// What it is: when the operator enables capture (POST /admin/capture), every
// model-routed request that actually reaches forward() lands in a fixed
// 20-entry ring holding the FULL parsed request body (parameters, messages,
// tools — exactly as forwarded upstream) and the assembled response
// (streamed SSE reassembled to content + finish_reason + usage; JSON bodies
// verbatim). The panel's Capture page (#/capture) renders that anatomy.
//
// What it is NOT (deliberate):
//   - not persisted — the ring is in-memory only; a router restart wipes it.
//     Prompt data never touches disk (C12.2: journal + activity DB keep
//     counts only).
//   - not a header grab — no Authorization or hop-by-hop headers are
//     captured. The "user" field is the telemetry label (name + 8-hex key
//     fingerprint), the same label the activity table uses.
//   - not unlimited — each side (request body / response bytes) is capped at
//     256 KB; excess is dropped and flagged req_truncated / resp_truncated.
//     The ring keeps the newest 20 entries; older ones are evicted.
//   - not on by default — OFF at boot. The toggle is session-scoped (a
//     restart resets it to OFF, like the TTL toggle).

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// captureRingSize — newest-N ring (spec: ~20 requests).
	captureRingSize = 20
	// captureSideBytes — per-side cap (request body / response bytes).
	captureSideBytes = 256 * 1024
)

// captureSeed — the pre-rewrite request side, stashed on the request context
// by forwardModelRoute (before rewriteModelField replaces the client-sent
// model name) and picked up by forward. Nil / absent when capture is OFF.
type captureSeed struct {
	served string // model field exactly as the client sent it
	body   []byte // request body copy, capped at captureSideBytes
	trunc  bool
}

type captureSeedCtxKey struct{}

// newCaptureSeed — cheap enough to run only when capture is armed.
func newCaptureSeed(served string, body []byte) *captureSeed {
	s := &captureSeed{served: served}
	if len(body) > captureSideBytes {
		s.body = append([]byte(nil), body[:captureSideBytes]...)
		s.trunc = true
	} else {
		s.body = append([]byte(nil), body...)
	}
	return s
}

// captureEntry — one captured request (JSON shape = what the panel renders).
// Unexported fields are assembly scratch — never serialized.
type captureEntry struct {
	ID        int64          `json:"id"`
	TS        string         `json:"ts"`     // RFC3339 UTC, request start
	Model     string         `json:"model"`  // canonical config key
	Served    string         `json:"served"` // model field as the client sent it
	User      string         `json:"user"`   // telemetry label (name + key fingerprint)
	Path      string         `json:"path"`
	Status    int            `json:"status"`
	Outcome   string         `json:"outcome"` // ok | error | canceled | aborted | no_response
	LatencyMs int64          `json:"latency_ms"`
	InTok     int64          `json:"in_tok"`
	OutTok    int64          `json:"out_tok"`
	TokSrc    string         `json:"tok_src"` // usage | estimate
	ReqBytes  int            `json:"req_bytes"`
	RespBytes int64          `json:"resp_bytes"`
	ReqTrunc  bool           `json:"req_truncated,omitempty"`
	RespTrunc bool           `json:"resp_truncated,omitempty"`
	Request   map[string]any `json:"request,omitempty"`  // parsed request body
	Response  map[string]any `json:"response,omitempty"` // assembled/parsed response

	// scratch (never serialized)
	rawReq  []byte
	respBuf []byte
	respCT  string
	done    bool
}

// captureRing — the opt-in ring. All methods are safe for concurrent use;
// the ring is small and writes happen once per captured request.
type captureRing struct {
	mu      sync.Mutex
	enabled atomic.Bool
	slots   [captureRingSize]*captureEntry
	pos     int
	nextID  int64
}

func newCaptureRing() *captureRing { return &captureRing{} }

func (c *captureRing) Enabled() bool { return c.enabled.Load() }

// Set — runtime opt-in toggle (POST /admin/capture). Session-scoped.
func (c *captureRing) Set(on bool) { c.enabled.Store(on) }

// Clear — drop every entry (POST /admin/capture/clear).
func (c *captureRing) Clear() {
	c.mu.Lock()
	for i := range c.slots {
		c.slots[i] = nil
	}
	c.pos = 0
	c.mu.Unlock()
}

// Start — allocate the next entry at request start. Returns nil when capture
// is OFF (checked once per request — a mid-request toggle never
// half-captures: either the whole request is captured or none of it).
func (c *captureRing) Start(path, model, served, user string, seed *captureSeed) *captureEntry {
	if !c.Enabled() {
		return nil
	}
	e := &captureEntry{
		TS:       time.Now().UTC().Format(time.RFC3339),
		Path:     path,
		Model:    model,
		Served:   served,
		User:     user,
		ReqBytes: len(seed.body),
		ReqTrunc: seed.trunc,
		rawReq:   seed.body,
	}
	c.mu.Lock()
	c.nextID++
	e.ID = c.nextID
	c.slots[c.pos] = e // evicts the oldest slot
	c.pos = (c.pos + 1) % captureRingSize
	c.mu.Unlock()
	return e
}

// Store — mark an entry finalized. Entries become visible to Snapshot only
// after this, so the panel never renders a half-assembled capture.
func (c *captureRing) Store(e *captureEntry) {
	c.mu.Lock()
	e.done = true
	c.mu.Unlock()
}

// Snapshot — enabled flag + all finalized entries, newest first.
func (c *captureRing) Snapshot() (bool, []*captureEntry) {
	c.mu.Lock()
	out := make([]*captureEntry, 0, captureRingSize)
	for _, e := range c.slots {
		if e != nil && e.done {
			out = append(out, e)
		}
	}
	c.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	return c.enabled.Load(), out
}

// finish — assemble the stored entry from the retained bytes. Called once
// per captured request from forward()'s completion defer, after tokens and
// outcome are settled.
func (e *captureEntry) finish(status int, outcome string, d time.Duration,
	inTok, outTok int64, tokSrc string, respCT string, respBytes int64) {
	e.Status = status
	e.Outcome = outcome
	e.LatencyMs = d.Milliseconds()
	e.InTok, e.OutTok, e.TokSrc = inTok, outTok, tokSrc
	e.RespBytes = respBytes
	e.respCT = respCT

	if len(e.rawReq) > 0 {
		var doc map[string]any
		if err := json.Unmarshal(e.rawReq, &doc); err == nil {
			e.Request = doc
		} else {
			// truncated body (or non-JSON) — keep the raw prefix; the panel
			// renders it in the raw tab with the truncation flag.
			e.Request = map[string]any{"raw": string(e.rawReq)}
		}
	}

	switch {
	case status < 200 || status >= 300:
		// error document: store as-is (parsed when it is JSON).
		e.Response = parseOrRaw(e.respBuf)
	case strings.Contains(strings.ToLower(respCT), "text/event-stream"):
		content, finishReason, usage, chunks := assembleStream(e.respBuf)
		resp := map[string]any{"stream": true, "content": content, "chunks": chunks}
		if finishReason != "" {
			resp["finish_reason"] = finishReason
		}
		if usage != nil {
			resp["usage"] = usage
		}
		e.Response = resp
	default:
		e.Response = parseOrRaw(e.respBuf)
	}
}

// parseOrRaw — JSON document when it parses, {"raw": …} otherwise.
func parseOrRaw(b []byte) map[string]any {
	var doc map[string]any
	if len(b) > 0 && json.Unmarshal(b, &doc) == nil {
		return doc
	}
	return map[string]any{"raw": string(b)}
}

// assembleStream — reassemble a chat-completions SSE body: concatenated
// delta content, the final finish_reason, and the usage block (the portal
// shape sends stream_options.include_usage, so the last data frame carries
// it). Same line doctrine as the panel's playground parser: only "data:"
// lines, "[DONE]" terminates.
func assembleStream(b []byte) (content, finishReason string, usage map[string]any, chunks int) {
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimRight(line, "\r")
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(line[len("data:"):])
		if data == "" || data == "[DONE]" {
			continue
		}
		var doc struct {
			Usage   *map[string]any `json:"usage"`
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(data), &doc); err != nil {
			continue
		}
		if doc.Usage != nil {
			usage = *doc.Usage
		}
		for _, ch := range doc.Choices {
			if ch.Delta.Content != "" {
				content += ch.Delta.Content
				chunks++
			}
			if ch.FinishReason != nil && *ch.FinishReason != "" {
				finishReason = *ch.FinishReason
			}
		}
	}
	return
}

// capReader — tees the upstream response body into a capture entry's bounded
// buffer. It wraps the usage-tail reader, so usage extraction still sees
// every byte; capture only APPENDS. Once the side cap is reached, appending
// stops (flagged) but reading is untouched.
type capReader struct {
	r io.Reader
	e *captureEntry
}

func (c *capReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		if len(c.e.respBuf) < captureSideBytes {
			room := captureSideBytes - len(c.e.respBuf)
			take := n
			if take > room {
				take = room
				c.e.RespTrunc = true
			}
			c.e.respBuf = append(c.e.respBuf, p[:take]...)
		} else {
			c.e.RespTrunc = true
		}
	}
	return n, err
}

// ── handlers (admin key) ────────────────────────────────────────────────────

// handleCaptureGet — GET /admin/capture: ring status + every finalized
// entry, newest first. The Capture page polls this every 3s (like the
// activity table — no SSE for a history view).
func (p *Proxy) handleCaptureGet(w http.ResponseWriter) {
	on, entries := p.capture.Snapshot()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"enabled":   on,
		"count":     len(entries),
		"ring_size": captureRingSize,
		"captures":  entries,
	})
}

// handleCaptureSet — POST /admin/capture {"enabled":true|false}: the runtime
// opt-in toggle. Session-scoped — a restart resets capture to OFF.
func (p *Proxy) handleCaptureSet(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil || req.Enabled == nil {
		writeError(w, http.StatusBadRequest, "bad_request", `body must be {"enabled":true|false}`)
		return
	}
	p.capture.Set(*req.Enabled)
	verb := "disabled"
	if *req.Enabled {
		verb = "ENABLED"
	}
	log.Printf("panel: request capture %s (in-memory ring, %d entries)", verb, captureRingSize)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "enabled": *req.Enabled})
}

// handleCaptureClear — POST /admin/capture/clear: drop the ring.
func (p *Proxy) handleCaptureClear(w http.ResponseWriter) {
	p.capture.Clear()
	log.Printf("panel: request capture ring cleared")
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true})
}
