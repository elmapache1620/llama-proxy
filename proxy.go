package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"llama-proxy-go/internal/event"
	"llama-proxy-go/internal/logmon"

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
	adminKey    string    // panel (S1): empty = /admin/* disabled (404)
	userKeys    []UserKey // v2.3-keys: named direct-inference keys (no panel access)
	client      *http.Client
	db          *sql.DB
	pool        *PortPool
	startTime   time.Time

	// ── panel (S2): SSE event bus + log rings ──
	bus   *event.Dispatcher
	logMu sync.Mutex
	logs  map[string]*logmon.Monitor

	mu     sync.RWMutex
	loaded map[string]map[string]bool // upstream base → model names currently loaded there
	// deadBases — bases the router just STOPPED (or that failed DeadPolls
	// straight polls, 11-03 wedge fix): polling a dying process can
	// still succeed for seconds after stop, and "keep last known on failure"
	// would then advertise a dead model as ready (routing to a dead base → 502).
	// modelReady is forced false for these bases until the window expires; a
	// successful poll (e.g. operator restarted the session) clears the mark.
	deadBases map[string]time.Time
	// pollFail — base → consecutive /v1/models poll failures (11-03 wedge
	// fix). At DeadPolls the base is declared dead (handleDeadBase).
	pollFail map[string]int

	// ── v2 swap scheduler state ──
	swapMu   sync.Mutex
	swap     SwapInfo
	desired  string
	dynamic  map[string]string    // model → router-started session base (pool port)
	children map[string]*exec.Cmd // model → router-owned session process
	cooldown map[string]time.Time // model → earliest retry after a failed load
	// stopIntent (11-03 wedge fix): model → the router is intentionally
	// stopping its child right now (swap stop-old / unload / TTL). The
	// death watcher (watchChild) must not treat our own kill as a crash.
	stopIntent map[string]bool
	closed     atomic.Bool // set on shutdown; runSwap bails and cleans up

	// paused (panel, S3): operator pause — inference routes answer fast 503
	// and demand-load is suppressed; MANUAL swaps still work (maintenance
	// window). In-flight requests run to completion.
	paused atomic.Bool

	// ── panel (S4): in-flight table + operator cancel ──
	inflight *inflightTracker

	// ── panel (S5): TTL auto-unload (ttl.go) ──
	ttlMu   sync.RWMutex
	ttlOn   bool // runtime: feature enabled
	ttlSecs int  // runtime: idle seconds before unload (0 = off)
	ttlDes  bool // runtime: desired/serving model is TTL-eligible too (default false = stays warm)
	actMu   sync.Mutex
	lastAct map[string]time.Time // model → last activity (request start / 2xx completion)

	// ── panel (Tier 3): request capture (capture.go) ──
	capture *captureRing // opt-in, in-memory, 20-entry capped ring
}

func NewProxy(cfg Config, serviceKey, upstreamKey, adminKey string, userKeys []UserKey) (*Proxy, error) {
	db, err := openTelemetry(cfg.Proxy.DBPath)
	if err != nil {
		return nil, fmt.Errorf("telemetry db: %w", err)
	}
	// "proxy" ring: the router's own std log. Its stdout is os.Stderr so the
	// journal (systemd) keeps everything; main.go points log.SetOutput at it.
	proxyRing := logmon.NewWriter(os.Stderr)

	p := &Proxy{
		cfg:         cfg,
		serviceKey:  serviceKey,
		upstreamKey: upstreamKey,
		adminKey:    adminKey,
		userKeys:    userKeys,
		// No global client timeout: per-request context governs (C9.3) and
		// client disconnect cancels the upstream request (C12.7).
		client:     &http.Client{},
		db:         db,
		pool:       NewPortPool(cfg.Proxy.StartPort, cfg.Proxy.MaxPorts),
		startTime:  time.Now(),
		bus:        event.NewDispatcher(),
		logs:       map[string]*logmon.Monitor{"proxy": proxyRing},
		loaded:     make(map[string]map[string]bool),
		deadBases:  make(map[string]time.Time),
		pollFail:   make(map[string]int),
		dynamic:    make(map[string]string),
		children:   make(map[string]*exec.Cmd),
		cooldown:   make(map[string]time.Time),
		stopIntent: make(map[string]bool),
		swap:       SwapInfo{Phase: phaseIdle}, // zero value would be "" — RequestSwap would see it as "busy"
		// S5: TTL runtime state initializes from config (restart resets to it).
		ttlOn:   cfg.Proxy.TTL > 0,
		ttlSecs: cfg.Proxy.TTL,
		ttlDes:  cfg.Proxy.TTLDesired,
		lastAct: map[string]time.Time{},
	}
	// S4: in-flight tracker — snapshot frames onto the panel bus (the bus is
	// typed per event, so a second Subscribe picks these up; sse.go).
	p.inflight = newInflightTracker(func(data []byte) {
		event.Publish(p.bus, inflightEvent{payload: data})
	})
	// Tier 3: capture ring — OFF at boot; armed at runtime via
	// POST /admin/capture (session-scoped, like the TTL toggle).
	p.capture = newCaptureRing()
	p.refreshModels(context.Background())
	go p.pollLoop()
	go p.ttlSweep() // S5: idle auto-unload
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
	anyChanged := false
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
			p.pollFailNote(base) // 11-03 wedge fix: permanent death is not a blip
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
			p.pollFailNote(base) // 11-03 wedge fix: permanent death is not a blip
			continue
		}
		set := make(map[string]bool, len(out.Data))
		for _, d := range out.Data {
			set[d.ID] = true
		}
		p.mu.Lock()
		changed := !loadedSetEqual(p.loaded[base], set)
		p.loaded[base] = set
		delete(p.deadBases, base) // base answered fresh — it is (back) alive
		delete(p.pollFail, base)  // 11-03 wedge fix: failure streak broken
		p.mu.Unlock()
		log.Printf("models poll %s: loaded %v", base, setKeys(set))
		if changed {
			anyChanged = true
		}
	}
	// S2: readiness flip → snapshot on the panel bus (no-ops without subscribers).
	if anyChanged {
		p.emitState()
	}
}

// pollFailNote — 11-03 wedge fix: consecutive-failure accounting for one
// base. After DeadPolls straight failures the base is declared dead via
// handleDeadBase (router-owned pool session → cleared + re-loaded if it was
// the desired model; static upstream → modelReady forced false so requests
// get the fast 503 + demand-load path instead of a 502 black hole).
// Called from the poll loop only — safe to call past the threshold on every
// failed poll: handleDeadBase is idempotent.
func (p *Proxy) pollFailNote(base string) {
	p.mu.Lock()
	p.pollFail[base]++
	n := p.pollFail[base]
	p.mu.Unlock()
	if n < p.cfg.Proxy.DeadPolls {
		return
	}
	p.handleDeadBase(base, fmt.Sprintf("%d consecutive poll failures", n))
}

// loadedSetEqual — two "model loaded here" sets (all-true maps).
func loadedSetEqual(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if a[k] != b[k] {
			return false
		}
	}
	return true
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

// ── auth (panel S1 + v2.3-keys): service / admin / named user keys ─────────
//  - SERVICE key (portal, C12): required as before on the inference/state
//    routes. The portal never sees the admin or user keys.
//  - ADMIN key (owner, A2): opens /admin/* (admin-key ONLY) and ALSO
//    authenticates inference/state routes (owner's direct access without the
//    portal). Admin key unset at boot: every /admin/* route answers 404
//    (panel disabled).
//  - USER keys (v2.3-keys): N named keys from proxy.user_keys_file; each
//    authenticates inference/state routes like the service key but does NOT
//    open /admin/*. Telemetry label = "<name>-<sha4>".
//
// Credential SHAPES (v2.3-keys): both Bearer (C12 shape — portal, curl,
// tooling) and Basic password (browser). Before v2.3 the inference routes
// parsed Bearer only, so the panel playground — whose chat fetches ride on
// the browser's re-sent Basic credentials from the /admin/ dialog — 401'd
// with "missing or malformed Authorization header". The Bearer path is
// byte-identical (the portal sees no change); Basic acceptance is an
// additive server-side leniency on the same routes.

const bearerPrefix = "Bearer "

func bearerToken(r *http.Request) (string, bool) {
	h := r.Header.Get("Authorization")
	if len(h) <= len(bearerPrefix) || !strings.EqualFold(h[:len(bearerPrefix)], bearerPrefix) {
		return "", false
	}
	return h[len(bearerPrefix):], true
}

// telemetryUser — fingerprint of the key that authenticated THIS request
// (rotations stay distinguishable, the key itself never reaches the DB).
func (p *Proxy) telemetryUser(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:4])
}

// keyToken — the key from either credential shape:
//   - Bearer <key> (C12 shape: portal, terminal / curl / tooling)
//   - Basic <anything>:<key> (browser — the panel dialog trick, S3:
//     EventSource/fetch can't set headers, but the browser reuses the Basic
//     credentials it was prompted for on the same origin; v2.3 extends this
//     from /admin/* to the inference routes so the playground works)
func keyToken(r *http.Request) (string, bool) {
	if tok, ok := bearerToken(r); ok {
		return tok, true
	}
	if _, pass, ok := r.BasicAuth(); ok {
		return pass, true
	}
	return "", false
}

// authCheck — inference/state routes: service key OR admin key OR a named
// user key (v2.3-keys). Bearer or Basic password.
// Returns (ok, telemetry user label).
func (p *Proxy) authCheck(w http.ResponseWriter, r *http.Request) (bool, string) {
	tok, ok := keyToken(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "authentication_error",
			"missing or malformed Authorization header — service or admin key required")
		return false, ""
	}
	if subtle.ConstantTimeCompare([]byte(tok), []byte(p.serviceKey)) == 1 {
		return true, "portal-" + p.telemetryUser(p.serviceKey)
	}
	if p.adminKey != "" && subtle.ConstantTimeCompare([]byte(tok), []byte(p.adminKey)) == 1 {
		return true, "admin-" + p.telemetryUser(p.adminKey)
	}
	for _, uk := range p.userKeys {
		if subtle.ConstantTimeCompare([]byte(tok), []byte(uk.Key)) == 1 {
			return true, uk.Name + "-" + p.telemetryUser(uk.Key)
		}
	}
	writeError(w, http.StatusUnauthorized, "authentication_error", "invalid key")
	return false, ""
}

// adminCheck — /admin/* routes: ADMIN key only (Bearer or Basic password).
// 404 (not 401) when the admin key is unset: the panel simply does not exist
// yet on this deployment. The 401 carries WWW-Authenticate so browsers show
// the password dialog (password = admin key).
func (p *Proxy) adminCheck(w http.ResponseWriter, r *http.Request) bool {
	if p.adminKey == "" {
		writeError(w, http.StatusNotFound, "not_found",
			"admin panel disabled (admin key not configured)")
		return false
	}
	tok, ok := keyToken(r)
	if ok && subtle.ConstantTimeCompare([]byte(tok), []byte(p.adminKey)) == 1 {
		return true
	}
	w.Header().Set("WWW-Authenticate", `Basic realm="llama-proxy admin"`)
	writeError(w, http.StatusUnauthorized, "authentication_error",
		"admin key required (Bearer token, or Basic password)")
	return false
}

// ── routing (C12.4: exact allowlist; upstream URL built from config) ────────

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	// Panel (S1): /admin/* — ADMIN key only (the service key does NOT open
	// these; A2). Includes the pre-existing /admin/swap* control endpoints.
	if strings.HasPrefix(path, "/admin/") {
		if !p.adminCheck(w, r) {
			return
		}
		switch {
		case path == "/admin/swap" && r.Method == http.MethodGet:
			p.handleSwapState(w)
		case path == "/admin/swap" && r.Method == http.MethodPost:
			p.handleSwapSet(w, r)
		case path == "/admin/swap/abort" && r.Method == http.MethodPost:
			p.handleSwapAbort(w)
		case path == "/admin/state" && r.Method == http.MethodGet:
			p.handleState(w)
		case path == "/admin/events" && r.Method == http.MethodGet:
			p.handleEvents(w, r) // S2: SSE state snapshots
		case path == "/admin/logs" && r.Method == http.MethodGet:
			p.handleLogs(w, r) // S2: SSE log streams
		case (path == "/admin/" || path == "/admin") && r.Method == http.MethodGet:
			p.handleUI(w) // S3: the panel itself
		case path == "/admin/gpu" && r.Method == http.MethodGet:
			p.handleGpu(w) // S3: dcgm loopback scrape
		case path == "/admin/pause" && r.Method == http.MethodPost:
			p.handlePauseResume(w, true)
		case path == "/admin/resume" && r.Method == http.MethodPost:
			p.handlePauseResume(w, false)
		case path == "/admin/models/unload" && r.Method == http.MethodPost:
			p.handleUnload(w, r)
		case path == "/admin/inflight" && r.Method == http.MethodGet:
			p.handleInflight(w) // S4: live rows + recent ring
		case strings.HasPrefix(path, "/admin/inflight/") && r.Method == http.MethodPost:
			id := strings.TrimSuffix(strings.TrimPrefix(path, "/admin/inflight/"), "/cancel")
			p.handleInflightCancel(w, id) // S4: operator abort
		case path == "/admin/ttl" && r.Method == http.MethodPost:
			p.handleTtlSet(w, r) // S5: runtime TTL toggle
		case path == "/admin/activity" && r.Method == http.MethodGet:
			p.handleActivity(w, r) // S6: activity table + real token counts
		case path == "/admin/capture" && r.Method == http.MethodGet:
			p.handleCaptureGet(w) // Tier 3: capture ring (anatomy view data)
		case path == "/admin/capture" && r.Method == http.MethodPost:
			p.handleCaptureSet(w, r) // Tier 3: runtime opt-in toggle
		case path == "/admin/capture/clear" && r.Method == http.MethodPost:
			p.handleCaptureClear(w) // Tier 3: drop the ring
		default:
			writeError(w, http.StatusNotFound, "not_found",
				"route not allowed: /admin/ (panel UI), /admin/swap (GET/POST), /admin/swap/abort (POST), /admin/state (GET), /admin/events (GET,SSE), /admin/logs (GET,SSE), /admin/gpu (GET), /admin/pause (POST), /admin/resume (POST), /admin/models/unload (POST), /admin/inflight (GET), /admin/inflight/{id}/cancel (POST), /admin/ttl (POST), /admin/activity (GET), /admin/capture (GET/POST), /admin/capture/clear (POST)")
		}
		return
	}

	// Inference/state routes — service key (portal) OR admin key (owner).
	ok, user := p.authCheck(w, r)
	if !ok {
		return
	}
	switch {
	case path == "/v1/chat/completions" && r.Method == http.MethodPost:
		p.forwardModelRoute(w, r, "/v1/chat/completions", user)
	case path == "/tokenize" && r.Method == http.MethodPost:
		p.forwardModelRoute(w, r, "/tokenize", user)
	case path == "/v1/models" && r.Method == http.MethodGet:
		p.handleModels(w)
	case path == "/v1/billing/usage" && r.Method == http.MethodGet:
		p.handleBilling(w, r)
	case path == "/metrics" && r.Method == http.MethodGet:
		p.forwardMetricsRoute(w, r)
	case path == "/health" && r.Method == http.MethodGet:
		p.forwardUpstreamRoute(w, r, "/health")
	default:
		writeError(w, http.StatusNotFound, "not_found",
			"route not allowed (C12.4): /v1/chat/completions, /v1/models, /v1/billing/usage, /tokenize, /metrics, /health, /admin/* (admin key)")
	}
}

// forwardModelRoute — POST routes whose body carries the model (chat,
// tokenize). telemetryUser = fingerprint of the key that authenticated.
func (p *Proxy) forwardModelRoute(w http.ResponseWriter, r *http.Request, targetPath, telemetryUser string) {
	// S3: operator pause — no forwarding, no demand-load; fast 503 so the
	// portal (or the owner's direct call) gets a clean, fast answer.
	if p.paused.Load() {
		w.Header().Set("Retry-After", fmt.Sprintf("%d", p.cfg.Proxy.RetryAfter))
		writeError(w, http.StatusServiceUnavailable, "router_paused",
			"router is paused — resume from the admin panel (POST /admin/resume)")
		return
	}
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
	// Tier 3: seed the capture BEFORE the rewrite — the client-sent model
	// name is gone after this line, and the seed rides the request context
	// (nil when capture is OFF; forward() starts the entry from it).
	if p.capture.Enabled() {
		r = r.WithContext(context.WithValue(r.Context(), captureSeedCtxKey{},
			newCaptureSeed(req.Model, body)))
	}
	body = p.rewriteModelField(body, canonical)
	p.forward(w, r, p.effectiveBase(canonical)+targetPath, body, canonical, telemetryUser, nil, nil)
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
	p.forward(w, r, base+targetPath, nil, "", "", nil, nil)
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
	p.forward(w, r, base+"/metrics", nil, "", "", []string{"Content-Length"}, p.writeLocalMetrics)
}

// forward — the ONLY place an upstream request is built (C12.4):
// URL from config, client Host/path/query/hop-by-hop and client Authorization
// never forwarded, upstream key injected, body verbatim (cache_salt intact, C12.3),
// response streamed unbuffered (C12.1), response headers passed through
// including X-Request-Id (C4.1/C12.3). stripHeaders drops listed response
// headers; appendAfter writes extra bytes AFTER the upstream body (used by
// /metrics to append the router's swap-state series).
//
// Panel (S4): every forwarded request is tracked in the in-flight table
// under a derived context the admin panel can cancel (operator abort —
// same upstream-abort semantics as a client disconnect, C12.7). On
// completion the row lands in the recent ring with outcome and duration;
// tokens are the REAL upstream counts when the response carried a usage
// block, else the bytes/4 estimate (S6, usage_vllm.go). Model-routed
// requests also land one row in the activity table (S6).
func (p *Proxy) forward(w http.ResponseWriter, r *http.Request, targetURL string, body []byte, telemetryModel, telemetryUser string, stripHeaders []string, appendAfter func(http.ResponseWriter)) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(p.cfg.Proxy.RequestTimeout)*time.Second)
	defer cancel()

	// S4: derived, cancellable context for the panel's operator-abort.
	// Cancelling it aborts the upstream request; the client sees the stream
	// end (same as a disconnect).
	dctx, dcancel := context.WithCancel(ctx)
	defer dcancel()

	id := p.inflight.Add(r, telemetryModel, dcancel)
	p.noteActivity(telemetryModel) // S5: request start counts as activity
	// Tier 3: start the capture entry (nil when OFF or on non-model routes —
	// the seed only exists on model-routed requests, stashed by
	// forwardModelRoute before the model-field rewrite).
	var capEnt *captureEntry
	if seed, ok := r.Context().Value(captureSeedCtxKey{}).(*captureSeed); ok && seed != nil {
		capEnt = p.capture.Start(r.URL.Path, telemetryModel, seed.served, telemetryUser, seed)
	}
	var status int
	var respBytes int64
	var copyErr error
	var respCT string  // S6: response Content-Type (stream vs JSON detection)
	var tr *tailReader // S6: bounded response-tail ring (nil until headers land)
	t0 := time.Now()
	// Runs before dcancel/cancel (LIFO), so the context states below still
	// reflect WHO cancelled: ctx = client disconnect/timeout, dctx = operator.
	defer func() {
		var outcome string
		switch {
		case dctx.Err() == context.Canceled && ctx.Err() == nil:
			outcome = "canceled" // operator cancel from the panel
		case status == 0:
			outcome = "no_response" // upstream never answered (502, or client gone first)
		case copyErr != nil:
			// Body delivery ended early. NOTE: a client that received the
			// FULL body and then hung up leaves copyErr == nil, so a clean
			// 200 is never mislabeled by the client's farewell (curl always
			// closes right after a non-stream response).
			if ctx.Err() != nil {
				outcome = "aborted" // client disconnect or request timeout mid-stream
			} else {
				outcome = "error" // upstream died mid-body
			}
		case status >= 400:
			outcome = "error"
		default:
			outcome = "ok"
		}
		// S6: real token counts when a 2xx response carried a usage block
		// (extractUsage over the retained tail); else the bytes/4 estimate.
		// src marks which — the row carries it, the UI shows it.
		inTok, outTok := int64(len(body))/4, respBytes/4
		src := "estimate"
		if status >= 200 && status < 300 && tr != nil {
			if u, ok := extractUsage(tr.tail(), strings.Contains(strings.ToLower(respCT), "text/event-stream")); ok {
				inTok, outTok, src = u.PromptTokens, u.CompletionTokens, "usage"
			}
		}
		p.inflight.Finalize(id, outcome, inTok, outTok)
		if telemetryModel != "" {
			p.recordActivity(telemetryModel, status, inTok, outTok, time.Since(t0).Milliseconds(), src, id)
		}
		if capEnt != nil { // Tier 3: finalize + publish the capture entry
			capEnt.finish(status, outcome, time.Since(t0), inTok, outTok, src, respCT, respBytes)
			p.capture.Store(capEnt)
		}
	}()

	var reqBody io.Reader
	if len(body) > 0 {
		reqBody = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(dctx, r.Method, targetURL, reqBody)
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
		if ctx.Err() != nil || dctx.Err() != nil {
			if dctx.Err() == context.Canceled && ctx.Err() == nil {
				log.Printf("upstream %s: request %s canceled by operator (panel)", targetURL, id)
			}
			return // client went away (C12.7) or operator cancel — nothing to write
		}
		log.Printf("upstream %s: %v", targetURL, err)
		writeError(w, http.StatusBadGateway, "proxy_error", "upstream request failed")
		return
	}
	defer resp.Body.Close()
	status = resp.StatusCode
	respCT = resp.Header.Get("Content-Type")
	tr = newTailReader(resp.Body) // S6: retain the tail for usage extraction
	respSrc := io.Reader(tr)
	if capEnt != nil { // Tier 3: tee the body into the capture (bounded)
		capEnt.respCT = respCT
		respSrc = &capReader{r: tr, e: capEnt}
	}
	p.inflight.SetStatus(id, status)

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

	fw := &flushingWriter{w: w, track: func(n int) { p.inflight.AddResponseBytes(id, n) }}
	if _, err := io.Copy(fw, respSrc); err != nil {
		copyErr = err
		if ctx.Err() == nil && dctx.Err() == nil {
			log.Printf("upstream %s: copy: %v", targetURL, err)
		}
	}
	respBytes = fw.n
	if appendAfter != nil {
		appendAfter(w)
	}

	if telemetryModel != "" && resp.StatusCode < 300 {
		// Telemetry only (C12.2) — never billed. Successful responses only.
		// User label = the key that authenticated (panel, S1).
		p.noteActivity(telemetryModel) // S5: 2xx completion resets the idle timer
		p.recordUsage(telemetryModel, telemetryUser, len(body)/4, int(fw.n)/4)
	}
}

// flushingWriter — flushes after EVERY write so SSE chunks reach the portal
// as they arrive (C12.1). n counts response bytes for telemetry; track (S4)
// feeds per-write byte deltas into the in-flight tracker (250ms-coalesced
// there).
type flushingWriter struct {
	w     http.ResponseWriter
	n     int64
	track func(n int)
}

func (f *flushingWriter) Write(b []byte) (int, error) {
	n, err := f.w.Write(b)
	f.n += int64(n)
	if f.track != nil && n > 0 {
		f.track(n)
	}
	if fl, ok := f.w.(http.Flusher); ok {
		fl.Flush()
	}
	return n, err
}

// ── local endpoints ──────────────────────────────────────────────────────────

// stateModel — one model's live row on GET /admin/state (panel, S1).
type stateModel struct {
	Key         string   `json:"key"`
	Ready       bool     `json:"ready"`
	Base        string   `json:"base,omitempty"`
	BaseKind    string   `json:"base_kind,omitempty"` // "static" | "pool"
	PoolPort    int      `json:"pool_port,omitempty"`
	PID         string   `json:"pid,omitempty"` // router-started session only
	MaxModelLen int      `json:"max_model_len"`
	Aliases     []string `json:"aliases,omitempty"`
}

// handleState — GET /admin/state (admin key): the one rich snapshot the panel
// bootstraps from (panel, S1). Also the SSE snapshot payload (S2) via stateJSON.
func (p *Proxy) handleState(w http.ResponseWriter) {
	data, err := p.stateJSON()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "state snapshot failed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// stateJSON — the /admin/state document: composes the existing swapSnapshot()
// + readiness poll data + port pool; no new state is introduced. Safe to call
// from any goroutine (takes p.mu/p.swapMu itself, briefly).
func (p *Proxy) stateJSON() ([]byte, error) {
	info, desired, dyn, cool, pid := p.swapSnapshot()

	models := make([]stateModel, 0, len(p.cfg.Models))
	for _, name := range sortedModelNames(p.cfg.Models) {
		m := p.cfg.Models[name]
		sm := stateModel{
			Key: name, Ready: p.modelReady(name),
			MaxModelLen: m.MaxModelLen, Aliases: m.UpstreamNames, PID: pid[name],
		}
		if base := p.effectiveBase(name); base != "" {
			sm.Base = base
			if _, isDyn := dyn[name]; isDyn {
				sm.BaseKind = "pool"
				if prt, err := portOfBase(base); err == nil {
					sm.PoolPort = prt
				}
			} else {
				sm.BaseKind = "static"
			}
		}
		models = append(models, sm)
	}

	inUse := p.pool.InUse()
	doc := map[string]any{
		"models": models,
		"swap": map[string]any{
			"phase":                 string(info.Phase),
			"model":                 info.Model,
			"port":                  info.Port,
			"started_at":            info.StartedAt,
			"last_error":            info.LastError,
			"last_model":            info.LastModel,
			"last_finished_at":      info.LastFinishedAt,
			"last_duration_seconds": info.LastDuration,
		},
		"desired":          desired,
		"demand_load":      p.cfg.Proxy.DemandLoad,
		"paused":           p.paused.Load(), // S3: operator pause
		"ttl":              p.ttlSnapshot(), // S5: runtime TTL state (resets to config on restart)
		"cooldowns":        cool,
		"router_upstreams": dyn,
		"pool": map[string]any{
			"start":  p.cfg.Proxy.StartPort,
			"max":    p.cfg.Proxy.MaxPorts,
			"in_use": inUse,
			"free":   p.cfg.Proxy.MaxPorts - len(inUse),
		},
		"uptime_s": int(time.Since(p.startTime).Seconds()),
		"version":  version,
	}
	return json.Marshal(doc)
}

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
// telemetry only (portal, 2026-10-25). Default user = the PORTAL fingerprint
// (the portal settles here); admin-key traffic shows under its own
// "admin-<sha4>" label via ?user=.
func (p *Proxy) handleBilling(w http.ResponseWriter, r *http.Request) {
	user := r.URL.Query().Get("user")
	if user == "" {
		user = "portal-" + p.telemetryUser(p.serviceKey)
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
	if p.inflight != nil {
		p.inflight.Close() // S4: stop emitting before the bus closes
	}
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
	if p.bus != nil {
		p.bus.Close()
	}
	if p.db != nil {
		p.db.Close()
	}
}
