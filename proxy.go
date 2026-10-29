package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

// isHopByHop — RFC 7230 §6.1. Stripped in BOTH directions (C12.4).
func isHopByHop(key string) bool {
	lk := strings.ToLower(key)
	switch lk {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"te", "trailers", "transfer-encoding", "upgrade":
		return true
	}
	return strings.HasPrefix(lk, "proxy-")
}

type Proxy struct {
	cfg         Config
	serviceKey  string
	upstreamKey string
	client      *http.Client
	db          *sql.DB
	pool        *PortPool

	mu     sync.RWMutex
	loaded map[string]map[string]bool // upstream base → model names currently loaded there
	// deadBases — bases the router just STOPPED: polling a dying process can
	// still succeed for seconds after stop, and "keep last known on failure"
	// would then advertise a dead model as ready (routing to a dead base → 502).
	// modelReady is forced false for these bases until the window expires; a
	// successful poll (e.g. operator restarted the session) clears the mark.
	deadBases map[string]time.Time

	// ── v2 swap scheduler state ──
	swapMu   sync.Mutex
	swap     SwapInfo
	desired  string
	dynamic  map[string]string    // model → router-started session base (pool port)
	children map[string]*exec.Cmd // model → router-owned session process
	cooldown map[string]time.Time // model → earliest retry after a failed load
	closed   atomic.Bool          // set on shutdown; runSwap bails and cleans up
}

func NewProxy(cfg Config, serviceKey, upstreamKey string) (*Proxy, error) {
	db, err := openTelemetry(cfg.Proxy.DBPath)
	if err != nil {
		return nil, fmt.Errorf("telemetry db: %w", err)
	}
	p := &Proxy{
		cfg:         cfg,
		serviceKey:  serviceKey,
		upstreamKey: upstreamKey,
		// No global client timeout: per-request context governs (C9.3) and
		// client disconnect cancels the upstream request (C12.7).
		client:    &http.Client{},
		db:        db,
		pool:      NewPortPool(cfg.Proxy.StartPort, cfg.Proxy.MaxPorts),
		loaded:    make(map[string]map[string]bool),
		deadBases: make(map[string]time.Time),
		dynamic:   make(map[string]string),
		children:  make(map[string]*exec.Cmd),
		cooldown:  make(map[string]time.Time),
		swap:      SwapInfo{Phase: phaseIdle}, // zero value would be "" — RequestSwap would see it as "busy"
	}
	p.refreshModels(context.Background())
	go p.pollLoop()
	return p, nil
}

// ── model availability (C12.6) ───────────────────────────────────────────────

func (p *Proxy) pollLoop() {
	t := time.NewTicker(time.Duration(p.cfg.Proxy.ModelsInterval) * time.Second)
	defer t.Stop()
	for range t.C {
		p.refreshModels(context.Background())
	}
}

// refreshModels asks each distinct upstream — static AND router-started pool
// sessions — which models it has loaded. On failure the last known set is kept
// (no flapping during a swap).
func (p *Proxy) refreshModels(ctx context.Context) {
	bases := map[string]bool{}
	for _, m := range p.cfg.Models {
		if m.Upstream != "" {
			bases[m.Upstream] = true
		}
	}
	p.swapMu.Lock()
	for _, b := range p.dynamic {
		bases[b] = true
	}
	p.swapMu.Unlock()
	for base := range bases {
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		req, err := http.NewRequestWithContext(cctx, http.MethodGet, base+"/v1/models", nil)
		if err != nil {
			cancel()
			log.Printf("models poll: %v", err)
			continue
		}
		req.Header.Set("Authorization", "Bearer "+p.upstreamKey)
		resp, err := p.client.Do(req)
		if err != nil {
			cancel()
			log.Printf("models poll %s: %v (keeping last known)", base, err)
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		cancel()
		var out struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
		}
		if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &out) != nil {
			log.Printf("models poll %s: %s (keeping last known)", base, resp.Status)
			continue
		}
		set := make(map[string]bool, len(out.Data))
		for _, d := range out.Data {
			set[d.ID] = true
		}
		p.mu.Lock()
		p.loaded[base] = set
		delete(p.deadBases, base) // base answered fresh — it is (back) alive
		p.mu.Unlock()
		log.Printf("models poll %s: loaded %v", base, setKeys(set))
	}
}

func setKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// resolveModel maps a requested name to the canonical config key — by key or by upstream alias.
func (p *Proxy) resolveModel(name string) (string, bool) {
	if _, ok := p.cfg.Models[name]; ok {
		return name, true
	}
	for key, m := range p.cfg.Models {
		for _, alias := range m.UpstreamNames {
			if alias == name {
				return key, true
			}
		}
	}
	return "", false
}

// effectiveBase — where a model is served RIGHT NOW: a router-started pool
// session if one exists (v2), else its static upstream (v1).
func (p *Proxy) effectiveBase(name string) string {
	if b := p.dynamicBase(name); b != "" {
		return b
	}
	if m, ok := p.cfg.Models[name]; ok {
		return m.Upstream
	}
	return ""
}

func (p *Proxy) clearLoaded(base string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.loaded[base] = map[string]bool{}
	// The session we just stopped may still answer polls while it dies (TERM
	// grace). Hold the base "dead" for the stop window so modelReady cannot
	// flap back to true on a dying process.
	p.deadBases[base] = time.Now().Add(time.Duration(p.cfg.Proxy.StopTimeout) * time.Second)
}

func (p *Proxy) modelReady(name string) bool {
	m, ok := p.cfg.Models[name]
	if !ok {
		return false
	}
	base := p.effectiveBase(name)
	if base == "" {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if until, ok := p.deadBases[base]; ok && time.Now().Before(until) {
		return false
	}
	set, ok := p.loaded[base]
	if !ok {
		return false
	}
	// The canonical config key counts as a match: v2 serve scripts launch
	// with --served-model-name = the config key, and many configs carry no
	// upstream_names at all. (Checking aliases only was a latent v1 bug —
	// an alias-less model could never become ready. Found 10-29 in v2 tests.)
	if set[name] {
		return true
	}
	for _, n := range m.UpstreamNames {
		if set[n] {
			return true
		}
	}
	return false
}

// loadedNameFor → the name the upstream CURRENTLY accepts for a canonical model
// (the alias present in the polled loaded set; first alias as fallback).
// While the live session runs flagless, that's the HF repo ID; once ops/serve-*.sh
// restarts it with --served-model-name, that's the config key itself (rewrite no-op).
func (p *Proxy) loadedNameFor(canonical string) string {
	m, ok := p.cfg.Models[canonical]
	if !ok {
		return ""
	}
	base := p.effectiveBase(canonical)
	if base == "" {
		return ""
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if set, ok := p.loaded[base]; ok {
		if set[canonical] {
			return canonical
		}
		for _, n := range m.UpstreamNames {
			if set[n] {
				return n
			}
		}
	}
	if len(m.UpstreamNames) > 0 {
		return m.UpstreamNames[0]
	}
	return canonical
}

// rewriteModelField returns the body with "model" set to the name the upstream
// accepts — the router's "routing by model" (07-addendum: keep). Everything else
// in the body (cache_salt, stream_options, …) survives byte-for-byte in value
// (C12.3: only X-Request-Id and cache_salt are the protected pass-throughs, and
// neither is touched).
func (p *Proxy) rewriteModelField(body []byte, canonical string) []byte {
	target := p.loadedNameFor(canonical)
	if target == "" {
		return body
	}
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return body
	}
	if m["model"] == target {
		return body
	}
	m["model"] = target
	out, err := json.Marshal(m)
	if err != nil {
		return body
	}
	return out
}

func (p *Proxy) firstReadyUpstream() (string, bool) {
	for _, n := range sortedModelNames(p.cfg.Models) {
		if p.modelReady(n) {
			return p.effectiveBase(n), true
		}
	}
	return "", false
}

// ── auth: one service key, required on EVERY route (portal, 2026-10-25) ─────

func (p *Proxy) checkServiceKey(w http.ResponseWriter, r *http.Request) bool {
	h := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		writeError(w, http.StatusUnauthorized, "authentication_error",
			"missing or malformed Authorization header — service key required on every route")
		return false
	}
	if subtle.ConstantTimeCompare([]byte(h[len(prefix):]), []byte(p.serviceKey)) != 1 {
		writeError(w, http.StatusUnauthorized, "authentication_error", "invalid service key")
		return false
	}
	return true
}

// ── routing (C12.4: exact allowlist; upstream URL built from config) ────────

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !p.checkServiceKey(w, r) {
		return
	}
	path := r.URL.Path
	switch {
	case path == "/v1/chat/completions" && r.Method == http.MethodPost:
		p.forwardModelRoute(w, r, "/v1/chat/completions")
	case path == "/tokenize" && r.Method == http.MethodPost:
		p.forwardModelRoute(w, r, "/tokenize")
	case path == "/v1/models" && r.Method == http.MethodGet:
		p.handleModels(w)
	case path == "/v1/billing/usage" && r.Method == http.MethodGet:
		p.handleBilling(w, r)
	case path == "/metrics" && r.Method == http.MethodGet:
		p.forwardMetricsRoute(w, r)
	case path == "/health" && r.Method == http.MethodGet:
		p.forwardUpstreamRoute(w, r, "/health")
	// v2 swap control (terminal-side; the portal never calls these — C12)
	case path == "/admin/swap" && r.Method == http.MethodGet:
		p.handleSwapState(w)
	case path == "/admin/swap" && r.Method == http.MethodPost:
		p.handleSwapSet(w, r)
	case path == "/admin/swap/abort" && r.Method == http.MethodPost:
		p.handleSwapAbort(w)
	default:
		writeError(w, http.StatusNotFound, "not_found",
			"route not allowed (C12.4): /v1/chat/completions, /v1/models, /v1/billing/usage, /tokenize, /metrics, /health, /admin/swap (GET/POST), /admin/swap/abort (POST)")
	}
}

// forwardModelRoute — POST routes whose body carries the model (chat, tokenize).
func (p *Proxy) forwardModelRoute(w http.ResponseWriter, r *http.Request, targetPath string) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, p.cfg.Proxy.MaxBodyBytes))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "unreadable or oversized request body")
		return
	}
	var req struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Model == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error",
			"request body must be JSON with a non-empty 'model' field")
		return
	}
	canonical, ok := p.resolveModel(req.Model)
	if !ok {
		writeError(w, http.StatusNotFound, "model_not_found", fmt.Sprintf("unknown model %q", req.Model))
		return
	}
	if !p.modelReady(canonical) {
		// C12.6: answer cold at once — fast 503 + Retry-After, never wait through a load.
		// v2 fallback (spec item 1): if the router can start this model, kick the
		// load off in the background NOW — this request still gets the fast 503.
		p.maybeDemandLoad(canonical)
		w.Header().Set("Retry-After", fmt.Sprintf("%d", p.cfg.Proxy.RetryAfter))
		writeError(w, http.StatusServiceUnavailable, "model_not_loaded",
			fmt.Sprintf("model %q is not currently loaded on this endpoint — retry after %ds", canonical, p.cfg.Proxy.RetryAfter))
		return
	}
	// Translate the served name to the name the upstream currently accepts (C5.1).
	body = p.rewriteModelField(body, canonical)
	p.forward(w, r, p.effectiveBase(canonical)+targetPath, body, canonical, nil, nil)
}

// upstreamBaseFor — target for GET passthroughs: ?model='s effective upstream
// first, else the first ready upstream, else the first configured one.
// Returns (base, httpStatus, errType, msg) — status 0 = OK.
func (p *Proxy) upstreamBaseFor(r *http.Request) (string, int, string, string) {
	if name := r.URL.Query().Get("model"); name != "" {
		canonical, ok := p.resolveModel(name)
		if !ok {
			return "", http.StatusNotFound, "model_not_found", fmt.Sprintf("unknown model %q", name)
		}
		if base := p.effectiveBase(canonical); base != "" {
			return base, 0, "", ""
		}
		return "", http.StatusServiceUnavailable, "model_not_loaded", fmt.Sprintf("model %q has no upstream", canonical)
	}
	if base, ok := p.firstReadyUpstream(); ok {
		return base, 0, "", ""
	}
	for _, n := range sortedModelNames(p.cfg.Models) { // engine may be mid-swap: fall back to first configured
		if b := p.effectiveBase(n); b != "" {
			return b, 0, "", ""
		}
	}
	return "", http.StatusServiceUnavailable, "no_upstream", "no model upstream configured"
}

// forwardUpstreamRoute — GET passthroughs (health).
func (p *Proxy) forwardUpstreamRoute(w http.ResponseWriter, r *http.Request, targetPath string) {
	base, status, etype, msg := p.upstreamBaseFor(r)
	if status != 0 {
		writeError(w, status, etype, msg)
		return
	}
	p.forward(w, r, base+targetPath, nil, "", nil, nil)
}

// forwardMetricsRoute — /metrics: upstream vLLM series + the router's own
// swap-state series appended (Content-Length stripped so the combined document
// streams as one chunked response).
func (p *Proxy) forwardMetricsRoute(w http.ResponseWriter, r *http.Request) {
	base, status, etype, msg := p.upstreamBaseFor(r)
	if status != 0 {
		writeError(w, status, etype, msg)
		return
	}
	p.forward(w, r, base+"/metrics", nil, "", []string{"Content-Length"}, p.writeLocalMetrics)
}

// forward — the ONLY place an upstream request is built (C12.4):
// URL from config, client Host/path/query/hop-by-hop and client Authorization
// never forwarded, upstream key injected, body verbatim (cache_salt intact, C12.3),
// response streamed unbuffered (C12.1), response headers passed through
// including X-Request-Id (C4.1/C12.3). stripHeaders drops listed response
// headers; appendAfter writes extra bytes AFTER the upstream body (used by
// /metrics to append the router's swap-state series).
func (p *Proxy) forward(w http.ResponseWriter, r *http.Request, targetURL string, body []byte, telemetryModel string, stripHeaders []string, appendAfter func(http.ResponseWriter)) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(p.cfg.Proxy.RequestTimeout)*time.Second)
	defer cancel()

	var reqBody io.Reader
	if len(body) > 0 {
		reqBody = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, targetURL, reqBody)
	if err != nil {
		writeError(w, http.StatusBadGateway, "proxy_error", "failed to build upstream request")
		return
	}
	req.Header.Set("Authorization", "Bearer "+p.upstreamKey)
	if ct := r.Header.Get("Content-Type"); ct != "" {
		req.Header.Set("Content-Type", ct)
	} else if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := p.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return // client went away (C12.7) — upstream already cancelled, nothing to write
		}
		log.Printf("upstream %s: %v", targetURL, err)
		writeError(w, http.StatusBadGateway, "proxy_error", "upstream request failed")
		return
	}
	defer resp.Body.Close()

	strip := map[string]bool{}
	for _, h := range stripHeaders {
		strip[strings.ToLower(h)] = true
	}
	for k, vals := range resp.Header {
		if isHopByHop(k) || strip[strings.ToLower(k)] {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	fw := &flushingWriter{w: w}
	if _, err := io.Copy(fw, resp.Body); err != nil && ctx.Err() == nil {
		log.Printf("upstream %s: copy: %v", targetURL, err)
	}
	if appendAfter != nil {
		appendAfter(w)
	}

	if telemetryModel != "" && resp.StatusCode < 300 {
		// Telemetry only (C12.2) — never billed. Successful responses only.
		p.recordUsage(telemetryModel, len(body)/4, int(fw.n)/4)
	}
}

// flushingWriter — flushes after EVERY write so SSE chunks reach the portal
// as they arrive (C12.1). n counts response bytes for telemetry.
type flushingWriter struct {
	w http.ResponseWriter
	n int64
}

func (f *flushingWriter) Write(b []byte) (int, error) {
	n, err := f.w.Write(b)
	f.n += int64(n)
	if fl, ok := f.w.(http.Flusher); ok {
		fl.Flush()
	}
	return n, err
}

// ── local endpoints ──────────────────────────────────────────────────────────

// handleModels — T1: every served name, with max_model_len, plus readiness.
func (p *Proxy) handleModels(w http.ResponseWriter) {
	type modelOut struct {
		ID          string `json:"id"`
		Object      string `json:"object"`
		Created     int64  `json:"created"`
		OwnedBy     string `json:"owned_by"`
		MaxModelLen int    `json:"max_model_len"`
		Ready       bool   `json:"ready"`
	}
	now := time.Now().Unix()
	data := make([]modelOut, 0, len(p.cfg.Models))
	for _, name := range sortedModelNames(p.cfg.Models) {
		m := p.cfg.Models[name]
		data = append(data, modelOut{
			ID: name, Object: "model", Created: now, OwnedBy: "llama-proxy",
			MaxModelLen: m.MaxModelLen, Ready: p.modelReady(name),
		})
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

func sortedModelNames(models map[string]ModelConfig) []string {
	out := make([]string, 0, len(models))
	for k := range models {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// handleBilling — /v1/billing/usage: private path, behind the service key,
// telemetry only (portal, 2026-10-25).
func (p *Proxy) handleBilling(w http.ResponseWriter, r *http.Request) {
	user := r.URL.Query().Get("user")
	if user == "" {
		user = p.telemetryUser()
	}
	rows, err := p.db.Query(
		"SELECT model, COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0), COALESCE(SUM(cost),0) FROM usage WHERE user = ? GROUP BY model",
		user,
	)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "telemetry query failed")
		return
	}
	defer rows.Close()
	type rowOut struct {
		Model  string  `json:"model"`
		InTok  int64   `json:"in_tok"`
		OutTok int64   `json:"out_tok"`
		Cost   float64 `json:"cost_usd"`
	}
	out := make([]rowOut, 0)
	for rows.Next() {
		var x rowOut
		rows.Scan(&x.Model, &x.InTok, &x.OutTok, &x.Cost)
		out = append(out, x)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"user":  user,
		"note":  "internal telemetry only — never billed (portal settles on vLLM usage)",
		"usage": out,
	})
}

// writeError — OpenAI-style JSON error body (C9.2): status + error object, never a hang.
func writeError(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"message": msg, "type": typ, "param": nil, "code": status},
	})
}

func (p *Proxy) Close() {
	p.closed.Store(true)
	// Kill every router-started session (process-group TERM→KILL): a router
	// restart must never orphan a vLLM child holding a pool port + VRAM.
	p.swapMu.Lock()
	kids := make(map[string]*exec.Cmd, len(p.children))
	for k, c := range p.children {
		kids[k] = c
	}
	p.children = make(map[string]*exec.Cmd)
	p.swapMu.Unlock()
	for name, c := range kids {
		log.Printf("shutdown: stopping router-managed session %q", name)
		killTree(c, 10*time.Second)
	}
	if p.db != nil {
		p.db.Close()
	}
}
