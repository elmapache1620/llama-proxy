package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"llama-proxy-go/internal/event"
	"llama-proxy-go/internal/logmon"
)

// ── Panel bus (S2): state snapshots on the event bus ─────────────────────────
// Design choice (vs llama-swap's fine-grained envelopes): the panel speaks a
// SINGLE event type — a full state snapshot. Snapshots are idempotent, so a
// slow or dead SSE connection may drop events without losing state (the next
// snapshot re-syncs it). The UI bootstraps from the first frame and never
// merges deltas. Backpressure is safe by construction: the per-connection
// outbound send is non-blocking, so a stuck client can never stall the
// (backpressuring) bus publisher.

const evTypeState = uint32(0x0101)
const evTypeInflight = uint32(0x0102)

// stateEvent carries a pre-serialized /admin/state document.
type stateEvent struct {
	payload []byte
}

func (stateEvent) Type() uint32 { return evTypeState }

// inflightEvent carries a pre-serialized /admin/inflight document (S4):
// live in-flight rows + the recent-completion ring. Same snapshot
// doctrine as stateEvent — one idempotent frame, the UI never merges
// deltas.
type inflightEvent struct {
	payload []byte
}

func (inflightEvent) Type() uint32 { return evTypeInflight }

// emitState — publish a fresh snapshot to the SSE bus. Called on readiness
// changes and swap transitions. No-op (harmless) with no subscribers.
// NEVER call while holding p.mu or p.swapMu (stateJSON takes both).
func (p *Proxy) emitState() {
	data, err := p.stateJSON()
	if err != nil {
		log.Printf("panel: state snapshot failed: %v", err)
		return
	}
	event.Publish(p.bus, stateEvent{payload: data})
}

// ── Log rings (S2): "proxy" ring + one per model with a router-started child ─

// logMonitor — resolve a named log stream ("proxy" or a model key).
func (p *Proxy) logMonitor(name string) (*logmon.Monitor, bool) {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	m, ok := p.logs[name]
	return m, ok
}

// logRingFor — (re)create the per-model log ring with the new child's log
// file as its stdout (one Write → file + ring + SSE subscribers). Any
// previous ring for the model is replaced: the old child is gone (single-
// flight swap) and its file handle is closed. The replaced monitor's
// broadcast goroutine runs until process exit — one per model reload,
// KB-scale; upstream logmon has no Close, accepted.
func (p *Proxy) logRingFor(model string, out io.Writer) *logmon.Monitor {
	m := logmon.NewWriter(out)
	p.logMu.Lock()
	p.logs[model] = m
	p.logMu.Unlock()
	return m
}

// proxyLog — the router's own std-log ring (main.go points log.SetOutput at
// it; its stdout is os.Stderr, so the journal keeps everything).
func (p *Proxy) proxyLog() *logmon.Monitor {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	return p.logs["proxy"]
}

// logStreamNames — for 404 messages.
func (p *Proxy) logStreamNames() string {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	names := make([]string, 0, len(p.logs))
	for n := range p.logs {
		names = append(names, n)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// ── Panel controls (S3): pause/resume + unload ──────────────────────────────

// handlePauseResume — POST /admin/pause | /admin/resume (admin key).
// Pause = operator maintenance window: inference routes answer fast 503 and
// demand-load is suppressed; MANUAL swaps still work (plan, S3). In-flight
// requests run to completion — nothing is aborted.
func (p *Proxy) handlePauseResume(w http.ResponseWriter, pause bool) {
	verb := "resumed"
	if pause {
		verb = "PAUSED (inference 503, demand-load off; manual swaps still allowed)"
	}
	if p.paused.Swap(pause) != pause {
		log.Printf("panel: router %s", verb)
		p.emitState()
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "paused": p.paused.Load()})
}

// handleUnload — POST /admin/models/unload (admin key).
// Body: {"model":"<key>"} or {} (unload EVERY ready model). Reuses the same
// stop path as sequenced swaps (stopOldSession): router-owned → killTree +
// pool release; operator-owned → stop_cmd. A swap in flight refuses (409).
func (p *Proxy) handleUnload(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "unreadable request body")
		return
	}
	var req struct {
		Model string `json:"model"`
	}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request_error", "body must be {} or {\"model\":\"<key>\"}")
			return
		}
	}
	p.swapMu.Lock()
	if p.swap.Phase != phaseIdle {
		p.swapMu.Unlock()
		writeError(w, http.StatusConflict, "swap_in_flight", "a swap is in flight — abort it first, then unload")
		return
	}
	p.swapMu.Unlock()

	var targets []string
	if req.Model != "" {
		canonical, ok := p.resolveModel(req.Model)
		if !ok {
			writeError(w, http.StatusNotFound, "model_not_found", fmt.Sprintf("unknown model %q", req.Model))
			return
		}
		targets = []string{canonical}
	} else {
		for _, n := range sortedModelNames(p.cfg.Models) {
			if p.modelReady(n) {
				targets = append(targets, n)
			}
		}
	}
	if len(targets) == 0 {
		writeError(w, http.StatusBadRequest, "not_loaded", "no ready models to unload")
		return
	}
	results := map[string]any{}
	for _, t := range targets {
		if err := p.unloadModel(t); err != nil {
			results[t] = err.Error()
			continue
		}
		results[t] = "stopped"
	}
	p.emitState()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "results": results})
}

// unloadModel — stop one ready model's session (swap stop-old path).
func (p *Proxy) unloadModel(name string) error {
	if !p.modelReady(name) {
		return fmt.Errorf("not loaded")
	}
	base := p.effectiveBase(name)
	ok, err := p.stopOldSession(name, base)
	if !ok {
		return err
	}
	log.Printf("unload: %q stopped (session on %s)", name, base)
	return nil
}

// ── Panel controls (S4): in-flight table + operator cancel ─────────────────

// handleInflight — GET /admin/inflight (admin key): live in-flight rows +
// the recent-completion ring (last 100). Also the SSE bootstrap frame
// (sse.go) — a new connection gets the full picture before the first
// change lands.
func (p *Proxy) handleInflight(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Write(p.inflight.Snapshot())
}

// handleInflightCancel — POST /admin/inflight/{id}/cancel (admin key):
// operator abort. Cancels the tracked request's derived context, which
// aborts the upstream request (same semantics as a client disconnect,
// C12.7) — the client's stream simply ends. 404 when the id is unknown
// (already completed or never existed).
func (p *Proxy) handleInflightCancel(w http.ResponseWriter, id string) {
	if id == "" || strings.ContainsAny(id, "/") {
		writeError(w, http.StatusNotFound, "not_found",
			"route not allowed: /admin/inflight/{id}/cancel")
		return
	}
	if !p.inflight.Cancel(id) {
		writeError(w, http.StatusNotFound, "not_found",
			fmt.Sprintf("no in-flight request with id %q (already completed or unknown)", id))
		return
	}
	log.Printf("panel: in-flight request %s canceled by operator", id)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "id": id})
}

// handleTtlSet — POST /admin/ttl (admin key): runtime TTL toggle. Partial
// update: omitted fields keep their current value. Session-scoped — a
// router restart restores the config.yaml values (the UI tooltip says so).
func (p *Proxy) handleTtlSet(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled *bool `json:"enabled"`
		Seconds *int  `json:"seconds"`
		Desired *bool `json:"desired"` // true → the serving model is unloader-eligible too
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if req.Seconds != nil && *req.Seconds < 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "seconds must be >= 0")
		return
	}
	p.ttlSet(req.Enabled, req.Seconds, req.Desired)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "ttl": p.ttlSnapshot()})
}

// ── Panel (S6): activity table + real token counts ──────────────────────────

// activitySortCols — whitelist for the sort parameter (no client string ever
// reaches the SQL ORDER BY).
var activitySortCols = map[string]string{
	"ts": "ts", "id": "id", "model": "model", "status": "status",
	"in_tok": "in_tok", "out_tok": "out_tok", "latency_ms": "latency_ms",
	"src": "src", "req_id": "req_id",
}

// handleActivity — GET /admin/activity (admin key): paged activity rows with
// model/status filters, a whitelisted sort column, and the filtered-set token
// totals for the UI header. One row per routed model request (any outcome —
// recordActivity, S6); tokens are the real upstream counts (src=usage) or
// bytes/4 estimates (src=estimate).
//
//	Query: page (≥1, default 1) · limit (1..200, default 50) ·
//	sort (whitelisted column, default id) · order (asc|desc, default desc) ·
//	model (exact config key) · status (exact integer).
func (p *Proxy) handleActivity(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page, _ := strconv.Atoi(q.Get("page"))
	if page < 1 {
		page = 1
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit < 1 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	col := activitySortCols[q.Get("sort")]
	if col == "" {
		col = "id"
	}
	order := "desc"
	if q.Get("order") == "asc" {
		order = "asc"
	}

	where := make([]string, 0, 2)
	args := make([]any, 0, 2)
	if m := q.Get("model"); m != "" {
		where = append(where, "model = ?")
		args = append(args, m)
	}
	if s := q.Get("status"); s != "" {
		code, err := strconv.Atoi(s)
		if err != nil || code < 0 {
			writeError(w, http.StatusBadRequest, "bad_request", "status must be a non-negative integer")
			return
		}
		where = append(where, "status = ?")
		args = append(args, code)
	}
	whereSQL := ""
	if len(where) > 0 {
		whereSQL = " WHERE " + strings.Join(where, " AND ")
	}

	var total int
	var sumIn, sumOut int64
	if err := p.db.QueryRow(
		"SELECT COUNT(*), COALESCE(SUM(in_tok),0), COALESCE(SUM(out_tok),0) FROM activity"+whereSQL,
		args...,
	).Scan(&total, &sumIn, &sumOut); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "activity query failed")
		return
	}

	rows, err := p.db.Query(
		"SELECT id, ts, model, status, in_tok, out_tok, latency_ms, src, req_id FROM activity"+
			whereSQL+" ORDER BY "+col+" "+order+", id DESC LIMIT ? OFFSET ?",
		append(args, limit, (page-1)*limit)...,
	)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "activity query failed")
		return
	}
	defer rows.Close()

	type rowOut struct {
		ID        int64  `json:"id"`
		TS        string `json:"ts"`
		Model     string `json:"model"`
		Status    int    `json:"status"`
		InTok     int64  `json:"in_tok"`
		OutTok    int64  `json:"out_tok"`
		LatencyMs int64  `json:"latency_ms"`
		Src       string `json:"src"`
		ReqID     string `json:"req_id"`
	}
	out := make([]rowOut, 0, limit)
	for rows.Next() {
		var x rowOut
		if err := rows.Scan(&x.ID, &x.TS, &x.Model, &x.Status, &x.InTok, &x.OutTok, &x.LatencyMs, &x.Src, &x.ReqID); err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "activity row scan failed")
			return
		}
		out = append(out, x)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"rows":   out,
		"page":   page,
		"limit":  limit,
		"total":  total,
		"totals": map[string]any{"rows": total, "in_tok": sumIn, "out_tok": sumOut},
	})
}
