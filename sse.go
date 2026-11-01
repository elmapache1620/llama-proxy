package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"llama-proxy-go/internal/event"
	"llama-proxy-go/internal/logmon"
)

// ── SSE endpoints (S2): /admin/events + /admin/logs (admin key) ──────────────
//
// Both endpoints share the pattern: one subscription per connection, a
// non-blocking outbound channel (full → drop; snapshots re-sync, and the
// logmon monitor itself reports dropped bytes in-stream), a 30s keepalive
// comment so intermediaries don't reap the connection, and cleanup on client
// disconnect via the request context. The server has no WriteTimeout (only
// ReadHeaderTimeout), which long-lived SSE streams require.

const sseConnBuf = 256 // per-connection outbound channel depth

func sseHeaders(w http.ResponseWriter) bool {
	if _, ok := w.(http.Flusher); !ok {
		writeError(w, http.StatusInternalServerError, "internal_error", "streaming unsupported")
		return false
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	return true
}

// handleEvents — GET /admin/events: the panel's live bus.
// Frame 1 = full state snapshot (bootstrap); then one snapshot per change
// (readiness flip, swap phase transition).
func (p *Proxy) handleEvents(w http.ResponseWriter, r *http.Request) {
	if !sseHeaders(w) {
		return
	}
	fl := w.(http.Flusher)

	ch := make(chan []byte, sseConnBuf)
	unsub := event.Subscribe(p.bus, func(ev stateEvent) {
		select {
		case ch <- ev.payload:
		default: // slow connection: drop; the next snapshot re-syncs
		}
	})
	defer unsub()

	// S4: in-flight frames (live rows + recent ring). Same drop-on-overflow
	// safety — every frame is full state.
	ifch := make(chan []byte, sseConnBuf)
	unsubInflight := event.Subscribe(p.bus, func(ev inflightEvent) {
		select {
		case ifch <- ev.payload:
		default:
		}
	})
	defer unsubInflight()

	if data, err := p.stateJSON(); err == nil {
		fmt.Fprintf(w, "event: state\ndata: %s\n\n", data)
		fl.Flush()
	}
	// S4: inflight bootstrap frame — the UI has live rows + the recent
	// strip immediately, without waiting for the first change.
	fmt.Fprintf(w, "event: inflight\ndata: %s\n\n", p.inflight.Snapshot())
	fl.Flush()

	ka := time.NewTicker(30 * time.Second)
	defer ka.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case data := <-ch:
			fmt.Fprintf(w, "event: state\ndata: %s\n\n", data)
			fl.Flush()
		case data := <-ifch:
			fmt.Fprintf(w, "event: inflight\ndata: %s\n\n", data)
			fl.Flush()
		case <-ka.C:
			fmt.Fprint(w, ": keepalive\n\n")
			fl.Flush()
		}
	}
}

// logFrame — one JSON-wrapped log chunk. SSE data fields must be single-line;
// JSON encoding keeps newlines escaped and gives the UI a typed payload.
func logFrame(stream string, data []byte) []byte {
	out, err := json.Marshal(map[string]string{"s": stream, "t": string(data)})
	if err != nil {
		return []byte(`{"s":"` + stream + `","t":"<unencodable>"}`)
	}
	return out
}

// handleLogs — GET /admin/logs?stream=proxy|<model> (repeatable; default
// "proxy"): SSE log streams. 100KB backlog replay on connect, then live
// tail. ?no_history=1 skips the backlog. Multiple streams multiplex on the
// frame's event name + "s" field.
func (p *Proxy) handleLogs(w http.ResponseWriter, r *http.Request) {
	if !sseHeaders(w) {
		return
	}
	fl := w.(http.Flusher)

	streams := r.URL.Query()["stream"]
	if len(streams) == 0 {
		streams = []string{"proxy"}
	}
	monitors := make([]*logmon.Monitor, 0, len(streams))
	for _, name := range streams {
		m, ok := p.logMonitor(name)
		if !ok {
			writeError(w, http.StatusNotFound, "not_found",
				fmt.Sprintf("unknown log stream %q (known: %s)", name, p.logStreamNames()))
			return
		}
		monitors = append(monitors, m)
	}

	ch := make(chan []byte, sseConnBuf)
	unsubs := make([]context.CancelFunc, 0, len(monitors))
	for i, m := range monitors {
		name := streams[i]
		if r.URL.Query().Get("no_history") == "" {
			if h := m.GetHistory(); len(h) > 0 {
				fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, logFrame(name, h))
			}
		}
		unsubs = append(unsubs, m.OnLogData(func(data []byte) {
			select {
			case ch <- logFrame(name, data):
			default: // slow connection: drop (the monitor also reports
				// its own dropped bytes in-stream)
			}
		}))
	}
	defer func() {
		for _, u := range unsubs {
			u()
		}
	}()
	fl.Flush()

	ka := time.NewTicker(30 * time.Second)
	defer ka.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case frame := <-ch:
			fmt.Fprintf(w, "data: %s\n\n", frame)
			fl.Flush()
		case <-ka.C:
			fmt.Fprint(w, ": keepalive\n\n")
			fl.Flush()
		}
	}
}
