package main

// inflight.go — panel S4: in-flight request tracking + operator cancel.
//
// Adapted from llama-swap (github.com/mostlygeek/llama-swap @ c803e04,
// internal/server/inflight.go — MIT, Benson Wong 2024; see PORTED.md):
//   - response-byte updates coalesced to at most one emit per request per
//     250ms, so a hot token stream bounds the frame rate;
//   - a non-blocking outbox: a stuck publisher can never stall the request
//     path (overflow is harmless because every frame is full state);
//   - a per-request cancel context, so the operator can abort a tracked
//     upstream request the same way a client disconnect does (C12.7).
//
// Wire difference (S2 doctrine): our panel speaks FULL SNAPSHOTS, not
// upsert/remove envelopes. Every frame is idempotent — a dropped, slow or
// duplicate frame is re-synced by the next one, so the UI never merges
// deltas.

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	inflightUpdateInterval = 250 * time.Millisecond
	inflightRecentMax      = 100 // completed-row ring shown in the UI history strip
)

// inflightEntry — one row of the in-flight table. The same struct carries
// completion fields (outcome/duration/tokens) into the recent ring, so the
// UI renders live and recent rows from one shape.
type inflightEntry struct {
	ID        string    `json:"id"`
	Model     string    `json:"model,omitempty"` // canonical config key; "" for /health, /metrics
	Method    string    `json:"method"`
	Path      string    `json:"path"`
	Remote    string    `json:"remote"` // client host (port stripped)
	Start     time.Time `json:"start"`
	ElapsedMs int64     `json:"elapsed_ms"`
	RespBytes int64     `json:"resp_bytes"`
	Status    int       `json:"status,omitempty"` // 0 = upstream headers not written yet
	// Completion fields (recent ring only):
	Outcome    string `json:"outcome,omitempty"` // ok|error|canceled|aborted|no_response
	DurationMs int64  `json:"duration_ms,omitempty"`
	InTok      int64  `json:"in_tok,omitempty"`  // real upstream tokens when a usage block was present (S6), else bytes/4 estimate
	OutTok     int64  `json:"out_tok,omitempty"` // same
}

type inflightReq struct {
	entry       inflightEntry
	cancel      context.CancelFunc
	lastEmitted time.Time
	timer       *time.Timer
}

// inflightTracker — live in-flight rows + the recent-completion ring.
// Snapshot frames are authoritative (full state), so dropped emits are
// harmless by construction.
type inflightTracker struct {
	nextID     atomic.Uint64
	pubRunning atomic.Bool
	closed     atomic.Bool

	mu       sync.RWMutex
	requests map[string]*inflightReq
	recent   []inflightEntry // newest first

	wake    chan struct{} // coalesced wake signal (buffer 1)
	publish func([]byte)  // emit one snapshot frame onto the panel bus
}

func newInflightTracker(publish func([]byte)) *inflightTracker {
	return &inflightTracker{
		requests: make(map[string]*inflightReq),
		wake:     make(chan struct{}, 1),
		publish:  publish,
	}
}

// Add — register a tracked request under a cancellable derived context;
// returns the row id. The model is the canonical config key ("" for
// non-model routes).
func (t *inflightTracker) Add(r *http.Request, model string, cancel context.CancelFunc) string {
	id := strconv.FormatUint(t.nextID.Add(1), 10)
	entry := inflightEntry{
		ID: id, Model: model, Method: r.Method, Path: r.URL.Path,
		Remote: clientHost(r), Start: time.Now(),
	}
	t.mu.Lock()
	t.requests[id] = &inflightReq{entry: entry, cancel: cancel, lastEmitted: time.Now()}
	t.mu.Unlock()
	t.kick()
	return id
}

// clientHost — RemoteAddr without the port (the panel shows WHO is
// streaming; the port is noise).
func clientHost(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// SetStatus — the upstream response status landed (headers written).
// No kick: the first response byte (or completion) emits the frame, and
// Add's initial kick already made the row visible.
// HasLiveFor — true if any tracked (not yet finalized) request belongs to
// model. S5 TTL guard: a live generation is never "idle", no matter how long
// it has been running.
func (t *inflightTracker) HasLiveFor(model string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, e := range t.requests {
		if e.entry.Model == model {
			return true
		}
	}
	return false
}

func (t *inflightTracker) SetStatus(id string, status int) {
	t.mu.Lock()
	if req, ok := t.requests[id]; ok {
		req.entry.Status = status
	}
	t.mu.Unlock()
}

// AddResponseBytes — n response bytes just streamed. Coalesced to at most
// one emit per 250ms per request (upstream pattern): the frame rate stays
// bounded under a hot token stream.
func (t *inflightTracker) AddResponseBytes(id string, n int) {
	if n <= 0 {
		return
	}
	t.mu.Lock()
	req, ok := t.requests[id]
	if !ok {
		t.mu.Unlock()
		return
	}
	req.entry.RespBytes += int64(n)
	now := time.Now()
	remaining := inflightUpdateInterval - now.Sub(req.lastEmitted)
	if remaining <= 0 && req.timer == nil {
		req.lastEmitted = now
		t.mu.Unlock()
		t.kick()
		return
	}
	if req.timer == nil {
		if remaining < 0 {
			remaining = 0
		}
		req.timer = time.AfterFunc(remaining, func() { t.emitPending(id) })
	}
	t.mu.Unlock()
}

// emitPending — the per-request 250ms budget elapsed: emit once.
func (t *inflightTracker) emitPending(id string) {
	t.mu.Lock()
	req, ok := t.requests[id]
	if !ok {
		t.mu.Unlock()
		return
	}
	req.timer = nil
	req.lastEmitted = time.Now()
	t.mu.Unlock()
	t.kick()
}

// Finalize — the tracked request ended: drop the live row and record the
// completion in the recent ring (capped at inflightRecentMax).
func (t *inflightTracker) Finalize(id, outcome string, inTok, outTok int64) {
	t.mu.Lock()
	req, ok := t.requests[id]
	if ok {
		delete(t.requests, id)
		if req.timer != nil {
			req.timer.Stop()
		}
		e := req.entry
		e.Outcome = outcome
		e.DurationMs = time.Since(e.Start).Milliseconds()
		e.ElapsedMs = e.DurationMs
		e.InTok, e.OutTok = inTok, outTok
		t.recent = append([]inflightEntry{e}, t.recent...)
		if len(t.recent) > inflightRecentMax {
			t.recent = t.recent[:inflightRecentMax]
		}
	}
	t.mu.Unlock()
	if ok {
		t.kick()
	}
}

// Cancel — operator abort: cancel the request's derived context, which
// aborts the upstream request (same semantics as a client disconnect,
// C12.7). The row stays live until the request actually ends; Finalize
// then records it in the recent ring with outcome "canceled".
func (t *inflightTracker) Cancel(id string) bool {
	t.mu.RLock()
	req, ok := t.requests[id]
	t.mu.RUnlock()
	if !ok {
		return false
	}
	req.cancel()
	return true
}

// Snapshot — the /admin/inflight document: live rows (elapsed refreshed
// at emit time) + the recent ring. Served verbatim by the REST endpoint
// and as the SSE inflight frame (bootstrap + every change).
func (t *inflightTracker) Snapshot() []byte {
	t.mu.RLock()
	live := make([]inflightEntry, 0, len(t.requests))
	for _, req := range t.requests {
		e := req.entry
		if el := time.Since(e.Start); el > 0 {
			e.ElapsedMs = el.Milliseconds()
		}
		live = append(live, e)
	}
	recent := make([]inflightEntry, len(t.recent))
	copy(recent, t.recent)
	t.mu.RUnlock()

	sort.Slice(live, func(i, j int) bool {
		if live[i].Start.Equal(live[j].Start) {
			return live[i].ID < live[j].ID
		}
		return live[i].Start.Before(live[j].Start)
	})
	doc, err := json.Marshal(map[string]any{"inflight": live, "recent": recent})
	if err != nil {
		return []byte(`{"inflight":[],"recent":[]}`)
	}
	return doc
}

// kick — wake the publisher without ever blocking the request path. The
// outbox holds at most one signal: extra work coalesces into the next
// frame, which is full state — nothing is lost (upstream pattern).
func (t *inflightTracker) kick() {
	if t.closed.Load() {
		return
	}
	select {
	case t.wake <- struct{}{}:
	default:
	}
	if t.pubRunning.CompareAndSwap(false, true) {
		go t.publishLoop()
	}
}

// publishLoop — one frame per wake. A kick racing the exit re-arms the
// loop (same dance as upstream); the CAS makes the handoff race-free.
func (t *inflightTracker) publishLoop() {
	for {
		select {
		case <-t.wake:
			if t.closed.Load() {
				t.pubRunning.Store(false)
				return
			}
			t.publish(t.Snapshot())
		default:
			t.pubRunning.Store(false)
			if len(t.wake) > 0 && t.pubRunning.CompareAndSwap(false, true) {
				continue
			}
			return
		}
	}
}

// Close — stop emitting (called on router shutdown, before the bus closes).
func (t *inflightTracker) Close() {
	t.closed.Store(true)
	t.mu.Lock()
	for _, req := range t.requests {
		if req.timer != nil {
			req.timer.Stop()
		}
	}
	t.mu.Unlock()
}
