package main

// Swap scheduler — router-managed model start/stop (v2, Q-1 hub spec 10-28).
//
// Semantics (C12-compliant):
//   - The PORTAL never warms models (C12): all of this is terminal-side behavior.
//     Triggers: config `desired` at boot, the /admin/swap control endpoint, and
//     demand-load as a fallback (a cold request kicks off the load in the
//     background but the request ITSELF still gets the fast 503+Retry-After).
//   - Single-flight: one load at a time — a flapping model name cannot loop.
//   - Per-model cooldown after a FAILED load so a broken checkpoint cannot
//     hammer the GPU.
//   - Single-GPU sequenced swap: start new on a pool port → health-poll →
//     routing flip → stop old. Router-owned pool sessions are stopped directly
//     (the router started them); operator sessions (static upstream) are stopped
//     via `stop_cmd` — if that is not configured, the swap ROLLS BACK (kills the
//     new child, releases the port, sets cooldown) rather than leave two models
//     fighting for VRAM.
//   - Router restart while a load is in flight: the child is ours (process group
//     set), so Close() kills it; no orphan vLLM is left behind.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type swapPhase string

const (
	phaseIdle        swapPhase = "idle"
	phaseLoading     swapPhase = "loading"
	phaseStoppingOld swapPhase = "stopping_old"
)

// SwapInfo — observable state of the scheduler (JSON on /admin/swap).
type SwapInfo struct {
	Phase          swapPhase `json:"phase"`
	Model          string    `json:"model,omitempty"`
	Port           int       `json:"port,omitempty"`
	StartedAt      time.Time `json:"started_at,omitempty"`
	LastError      string    `json:"last_error,omitempty"`
	LastModel      string    `json:"last_model,omitempty"`
	LastFinishedAt time.Time `json:"last_finished_at,omitempty"`
	LastDuration   float64   `json:"last_duration_seconds,omitempty"`
}

func (p *Proxy) swapSnapshot() (SwapInfo, string, map[string]string, map[string]string, map[string]string) {
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	info := p.swap
	desired := p.desired
	dyn := make(map[string]string, len(p.dynamic))
	for k, v := range p.dynamic {
		dyn[k] = v
	}
	cool := make(map[string]string)
	for k, t := range p.cooldown {
		cool[k] = t.Format(time.RFC3339)
	}
	pid := make(map[string]string)
	for k, c := range p.children {
		pid[k] = strconv.Itoa(c.Process.Pid)
	}
	return info, desired, dyn, cool, pid
}

// RequestSwap is the single-flight entry point (control endpoint, boot `desired`,
// and demand-load all funnel here). Returns (httpStatus, message).
//
// NOTE: never call modelReady/effectiveBase while holding swapMu — they take
// swapMu (via dynamicBase). Check phase, release, probe readiness, re-check.
func (p *Proxy) RequestSwap(model string) (int, string) {
	m, ok := p.cfg.Models[model]
	if !ok {
		return http.StatusNotFound, fmt.Sprintf("unknown model %q", model)
	}

	p.swapMu.Lock()
	if p.swap.Phase != phaseIdle {
		inFlight := p.swap.Model
		p.swapMu.Unlock()
		return http.StatusConflict, fmt.Sprintf("swap in flight (model %q, phase %s) — retry after it finishes", inFlight, p.swap.Phase)
	}
	p.swapMu.Unlock()

	// Already ready (static upstream or a router-started session): no load
	// needed — just make it the desired model.
	if p.modelReady(model) {
		p.swapMu.Lock()
		p.desired = model
		p.swapMu.Unlock()
		return http.StatusOK, "already ready — no swap needed (desired updated)"
	}

	p.swapMu.Lock()
	if p.swap.Phase != phaseIdle { // lost the race between probe and re-lock
		p.swapMu.Unlock()
		return http.StatusConflict, "swap started concurrently — retry"
	}
	if m.Cmd == "" {
		p.swapMu.Unlock()
		return http.StatusBadRequest, fmt.Sprintf("model %q has no 'cmd' — the router cannot start it (operator-managed upstream)", model)
	}
	if until, ok := p.cooldown[model]; ok && time.Now().Before(until) {
		p.swapMu.Unlock()
		return http.StatusTooManyRequests, fmt.Sprintf("model %q is in cooldown after a failed load — retry after %s", model, until.Format(time.RFC3339))
	}
	p.desired = model
	p.swap = SwapInfo{Phase: phaseLoading, Model: model, StartedAt: time.Now()}
	p.swapMu.Unlock()
	log.Printf("swap: desired=%q → starting background load (single-flight)", model)
	p.emitState() // S2: panel sees the load start (lock is released above)
	go p.runSwap(model, m)
	return http.StatusAccepted, "background swap started"
}

// AbortSwap kills an in-flight load (operator override).
func (p *Proxy) AbortSwap() (int, string) {
	p.swapMu.Lock()
	if p.swap.Phase == phaseIdle {
		p.swapMu.Unlock()
		return http.StatusOK, "nothing in flight"
	}
	model := p.swap.Model
	p.swapMu.Unlock()

	if c, ok := p.childFor(model); ok {
		killTree(c, 10*time.Second)
	}
	p.finishSwap(fmt.Sprintf("aborted by operator (%s)", time.Now().Format(time.RFC3339)), true)
	return http.StatusOK, "in-flight load aborted"
}

// childFor → the router-owned child process for a model, if any.
func (p *Proxy) childFor(model string) (*exec.Cmd, bool) {
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	c, ok := p.children[model]
	return c, ok
}

func (p *Proxy) runSwap(model string, m ModelConfig) {
	started := time.Now()

	// Race guard: the model may have become ready (operator started it)
	// between RequestSwap's probe and here. Don't burn a pool port for it.
	if p.modelReady(model) {
		p.finishSwap("", false)
		log.Printf("swap: %q became ready before load started — no load needed", model)
		return
	}

	// Single-GPU pre-stop (added 11-17): on ONE GPU at high memory utilization,
	// a second model can NEVER reach ready while the first's session holds the
	// VRAM — the post-ready stop-old below is an architectural deadlock
	// (proved live 11-17: ornith EngineCore asked 128.6 GiB with qwen resident,
	// failed init in 33 s). With proxy.single_gpu, the already-loaded other
	// session is stopped FIRST, then the target loads into freed VRAM. The swap
	// window (stop + full cold load) has no serving model — same 2–5 min
	// reality the spec item 3 always described, just not deadlocked.
	if p.cfg.Proxy.SingleGPU {
		if oldBase, oldModel := p.conflictingBase(model, ""); oldBase != "" {
			log.Printf("swap: single-GPU — pre-stopping loaded %q (%s) before starting %q", oldModel, oldBase, model)
			p.setPhase(phaseStoppingOld)
			p.emitState()
			if ok, err := p.stopOldSession(oldModel, oldBase); !ok {
				p.failSwap(model, fmt.Sprintf("single-GPU pre-stop of %q failed: %v", oldModel, err))
				return
			}
			time.Sleep(5 * time.Second) // let VRAM reclaim before the profile probe
			p.setPhase(phaseLoading)
			p.emitState()
		}
	}

	port, err := p.pool.Acquire()
	if err != nil {
		p.failSwap(model, fmt.Sprintf("port pool: %v", err))
		return
	}
	p.setSwapPort(port)

	// Start the session. The child runs in its own process group so we can
	// always TERM→KILL the whole tree (bash -c → venv python → vLLM workers).
	cmdline := strings.ReplaceAll(m.Cmd, "{port}", strconv.Itoa(port))
	c := exec.Command("bash", "-c", cmdline)
	if m.CmdDir != "" {
		c.Dir = m.CmdDir
	}
	c.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	logDir := m.CmdDir
	if logDir == "" {
		logDir = "."
	}
	logPath := logDir + "/swap-" + model + ".log"
	lf, err := os.Create(logPath)
	if err != nil {
		lf = os.Stderr
	}
	// S2: child stdout/stderr → log file AND the per-model ring (panel log
	// stream) in one Write. The ring is (re)created per child: the previous
	// one, if any, wraps a closed file handle.
	c.Stdout = p.logRingFor(model, lf)
	c.Stderr = c.Stdout
	if err := c.Start(); err != nil {
		lf.Close()
		p.pool.Release(port)
		p.failSwap(model, fmt.Sprintf("start: %v", err))
		return
	}
	p.swapMu.Lock()
	p.children[model] = c
	p.swapMu.Unlock()
	log.Printf("swap: %q starting on :%d (pid %d, cmd: %s, log: %s)", model, port, c.Process.Pid, cmdline, logPath)

	waitCh := make(chan error, 1)
	go func() { waitCh <- c.Wait() }()

	// Health-poll until ready or timeout. Ready = checkEndpoint 200 AND the
	// served name visible in /v1/models (cutover standard, 10-28).
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	deadline := time.Now().Add(time.Duration(p.cfg.Proxy.HealthTimeout) * time.Second)
	ready := false
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for time.Now().Before(deadline) {
		select {
		case <-tick.C:
		case werr := <-waitCh:
			log.Printf("swap: %q child exited early: %v", model, werr)
			lf.Close()
			p.dropChild(model)
			p.pool.Release(port)
			p.failSwap(model, fmt.Sprintf("session exited before ready: %v (tail: %s)", werr, tailLog(logPath, 40)))
			return
		}
		if p.closed.Load() {
			killTree(c, 5*time.Second)
			lf.Close()
			p.dropChild(model)
			p.pool.Release(port)
			p.setPhaseIdle()
			return
		}
		if p.checkModelReady(base, model, m) {
			ready = true
			// Close the flip→poll gap: readiness is PROVEN here (200 + name
			// visible). Seed the loaded set NOW so modelReady is true the
			// instant routing flips — otherwise a request landing in the
			// ≤models_interval window before the next /v1/models poll sees
			// "not ready + phase idle" and starts a DUPLICATE load of the
			// same model (second session, orphaned child + pool port — found
			// 11-03 in the wedge battery). The next poll confirms/overwrites.
			p.mu.Lock()
			if p.loaded[base] == nil {
				p.loaded[base] = map[string]bool{}
			}
			p.loaded[base][model] = true
			for _, a := range m.UpstreamNames {
				p.loaded[base][a] = true
			}
			delete(p.deadBases, base)
			p.mu.Unlock()
			break
		}
	}
	lf.Close()
	if !ready {
		log.Printf("swap: %q not ready within %ds — killing session", model, p.cfg.Proxy.HealthTimeout)
		killTree(c, 10*time.Second)
		p.dropChild(model)
		p.pool.Release(port)
		p.failSwap(model, fmt.Sprintf("not ready within %ds (log: %s)", p.cfg.Proxy.HealthTimeout, logPath))
		return
	}

	log.Printf("swap: %q ready on :%d after %s — flipping routing", model, port, time.Since(started).Round(time.Second))
	p.setDynamic(model, base)
	p.emitState() // S2: routing flipped — the panel's snapshot is stale now

	// Stop the old session (single-GPU sequenced swap). Router-owned pool
	// sessions are killed directly; operator sessions need stop_cmd.
	if oldBase, oldModel := p.conflictingBase(model, base); oldBase != "" {
		p.setPhase(phaseStoppingOld)
		p.emitState() // S2: panel shows stopping_old (VRAM release in progress)
		log.Printf("swap: stopping old model %q on %s to free VRAM", oldModel, oldBase)
		if ok, err := p.stopOldSession(oldModel, oldBase); !ok {
			log.Printf("swap: could not stop old session (%s) — ROLLING BACK", err)
			if c, ok2 := p.childFor(model); ok2 {
				killTree(c, 10*time.Second)
			}
			p.dropChild(model)
			p.pool.Release(port)
			p.clearDynamic(model)
			p.failSwap(model, fmt.Sprintf("rollback: could not stop old session %q on %s: %v", oldModel, oldBase, err))
			return
		}
	}

	p.finishSwap("", false)
	log.Printf("swap: DONE %q → serving on %s (total %s)", model, base, time.Since(started).Round(time.Second))
	// 11-03 wedge fix: from here on the load phase's wait goroutine is the
	// ONLY thing watching this process. Keep watching it: a router-owned
	// session can die at any time (the 11-03 incident — SIGKILL during a
	// recovery fumble — went unnoticed forever: stale ready set → 502 loop,
	// no demand-load, no self-heal).
	go p.watchChild(model, c, base, port, waitCh)
}

// watchChild — 11-03 wedge fix: death watcher for a router-owned session
// AFTER it flipped to serving. On death: clear the dynamic base + child +
// pool port and re-fire the demand-load if the model was the desired one
// (self-heal). Intentional stops are NOT crashes: stopIntent is set before
// the router's own kills (stopOldSession → swap stop-old / unload / TTL) and
// p.closed on shutdown.
func (p *Proxy) watchChild(model string, c *exec.Cmd, base string, port int, waitCh <-chan error) {
	werr := <-waitCh
	if p.closed.Load() {
		return // shutdown is killing everything — nothing to heal
	}
	p.swapMu.Lock()
	cur, ok := p.children[model]
	intentional := p.stopIntent[model]
	if intentional {
		delete(p.stopIntent, model)
	}
	// Claim the cleanup atomically: an operator unload may have raced us
	// between Wait() waking and here.
	if ok && cur == c && !intentional {
		delete(p.children, model)
		if p.dynamic[model] == base {
			delete(p.dynamic, model)
		}
		wasDesired := p.desired == model
		p.swapMu.Unlock()

		p.pool.Release(port)
		p.clearLoaded(base)
		p.mu.Lock()
		delete(p.pollFail, base)
		p.mu.Unlock()
		log.Printf("swap: %q DIED after ready (%v) — clearing base %s + pool port %d", model, werr, base, port)
		p.emitState()
		if wasDesired {
			log.Printf("swap: %q was the desired model — re-firing demand load (self-heal)", model)
			p.maybeDemandLoad(model)
		}
		return
	}
	p.swapMu.Unlock()
	// Dropped, replaced, or intentionally stopped — not a crash.
}

// handleDeadBase — 11-03 wedge fix: a base that failed DeadPolls straight
// polls (pollFailNote) is declared dead. Router-owned pool session → clear
// the dynamic base + child + pool port and re-fire the demand-load if it
// was the desired model. Static upstream → force modelReady false (requests
// get the fast 503 + demand-load path instead of a 502 black hole).
// Idempotent — safe on every failed poll past the threshold.
func (p *Proxy) handleDeadBase(base, why string) {
	p.swapMu.Lock()
	if p.closed.Load() {
		p.swapMu.Unlock()
		return
	}
	// Router-owned pool session on this base? (one model per pool port)
	victim := ""
	for m, b := range p.dynamic {
		if b == base {
			if p.children[m] != nil {
				victim = m
				break
			}
		}
	}
	if victim != "" && p.swap.Model == victim && p.swap.Phase != phaseIdle {
		// A fresh load of this model is in flight — it replaces the dead
		// session; do not tear out its new child or port. If that load also
		// fails, the next poll cycle re-evaluates.
		p.swapMu.Unlock()
		return
	}
	if victim != "" {
		delete(p.children, victim)
		delete(p.dynamic, victim)
		delete(p.stopIntent, victim)
		wasDesired := p.desired == victim
		p.swapMu.Unlock()

		if port, err := portOfBase(base); err == nil {
			p.pool.Release(port)
		}
		p.clearLoaded(base)
		p.mu.Lock()
		delete(p.pollFail, base)
		p.mu.Unlock()
		log.Printf("swap: base %s DEAD (%s) — cleared router-owned session for %q", base, why, victim)
		p.emitState()
		if wasDesired {
			log.Printf("swap: %q was the desired model — re-firing demand load (self-heal)", victim)
			p.maybeDemandLoad(victim)
		}
		return
	}
	p.swapMu.Unlock()

	// Static upstream (or a base with no live child — nothing to kill):
	// force modelReady false until a poll succeeds again.
	p.mu.Lock()
	_, marked := p.deadBases[base]
	if !marked {
		p.deadBases[base] = time.Now().Add(time.Duration(p.cfg.Proxy.StopTimeout) * time.Second)
		p.loaded[base] = map[string]bool{}
		log.Printf("poll: base %s DEAD (%s) — modelReady forced false until a poll succeeds again", base, why)
	}
	p.mu.Unlock()
	if !marked {
		p.emitState()
	}
}

// stopOldSession stops the session on oldBase. Router-owned → kill child
// directly. Operator-owned (static upstream) → run stop_cmd with {port}.
// Returns (ok, err).
func (p *Proxy) stopOldSession(oldModel, oldBase string) (bool, error) {
	// Router-owned pool session?
	p.swapMu.Lock()
	c, owned := p.children[oldModel]
	dynBase, isDyn := p.dynamic[oldModel]
	if owned {
		// 11-03 wedge fix: mark the kill as intentional BEFORE it lands —
		// the death watcher (watchChild) must not read our own TERM as a
		// crash and self-heal a session the operator meant to stop.
		p.stopIntent[oldModel] = true
	}
	p.swapMu.Unlock()
	if owned && isDyn && dynBase == oldBase {
		log.Printf("swap: old session %q is router-owned — killing child directly", oldModel)
		killTree(c, 15*time.Second)
		p.dropChild(oldModel)
		p.clearDynamic(oldModel)
		if port, err := portOfBase(oldBase); err == nil {
			p.pool.Release(port)
		}
		p.clearLoaded(oldBase)
		return true, nil
	}
	// Operator session → stop_cmd is REQUIRED.
	if p.cfg.Proxy.StopCmd == "" {
		return false, fmt.Errorf("stop_cmd not configured and old session %q on %s is operator-managed", oldModel, oldBase)
	}
	port, err := portOfBase(oldBase)
	if err != nil {
		return false, err
	}
	stopLine := strings.ReplaceAll(p.cfg.Proxy.StopCmd, "{port}", strconv.Itoa(port))
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(p.cfg.Proxy.StopTimeout)*time.Second)
	defer cancel()
	stopLog, err := os.Create("swap-stop-" + strconv.Itoa(port) + ".log")
	if err != nil {
		stopLog = os.Stderr
	}
	sc := exec.CommandContext(ctx, "bash", "-c", stopLine)
	sc.Stdout, sc.Stderr = stopLog, stopLog
	runErr := sc.Run()
	stopLog.Close()
	if runErr != nil {
		return false, fmt.Errorf("stop_cmd failed: %v (log: swap-stop-%d.log)", runErr, port)
	}
	p.clearLoaded(oldBase)
	return true, nil
}

// conflictingBase → the base where another model is currently loaded (and is
// therefore holding VRAM), excluding the base we just became ready on.
func (p *Proxy) conflictingBase(model, newBase string) (string, string) {
	for _, n := range sortedModelNames(p.cfg.Models) {
		if n == model {
			continue
		}
		if !p.modelReady(n) {
			continue
		}
		if b := p.effectiveBase(n); b != "" && b != newBase {
			return b, n
		}
	}
	return "", ""
}

// maybeDemandLoad — fallback trigger (spec item 1): a cold request for a model
// the router CAN start kicks off the load in the background. The request
// itself is answered with the fast 503+Retry-After before this even returns.
func (p *Proxy) maybeDemandLoad(model string) {
	if !p.cfg.Proxy.DemandLoad {
		return
	}
	if p.paused.Load() {
		return // S3: pause suppresses demand-load (manual swaps still work)
	}
	m, ok := p.cfg.Models[model]
	if !ok || m.Cmd == "" {
		return
	}
	if status, msg := p.RequestSwap(model); status == http.StatusAccepted {
		log.Printf("swap: demand-load triggered by request for %q", model)
	} else if status != http.StatusConflict && status != http.StatusTooManyRequests {
		log.Printf("swap: demand-load for %q not started (%d): %s", model, status, msg)
	}
}

// checkModelReady — cutover standard (10-28): the model is READY only when
// /v1/models answers 200 AND the served name is visible (config key, any
// upstream alias, or the HF repo id while a session runs flagless).
func (p *Proxy) checkModelReady(base, model string, m ModelConfig) bool {
	cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, base+"/v1/models", nil)
	if err != nil {
		return false
	}
	req.Header.Set("Authorization", "Bearer "+p.upstreamKey)
	resp, err := p.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return false
	}
	var out struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &out) != nil {
		return false
	}
	want := map[string]bool{model: true}
	for _, a := range m.UpstreamNames {
		want[a] = true
	}
	if m.HFRepo != "" {
		want[m.HFRepo] = true
	}
	for _, d := range out.Data {
		if want[d.ID] {
			return true
		}
	}
	return false
}

// ── state mutation helpers (all under swapMu unless noted) ──────────────────

func (p *Proxy) setSwapPort(port int) {
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	p.swap.Port = port
}

func (p *Proxy) setPhase(ph swapPhase) {
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	p.swap.Phase = ph
}

func (p *Proxy) setPhaseIdle() {
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	p.swap.Phase = phaseIdle
	p.swap.Model = ""
	p.swap.Port = 0
}

func (p *Proxy) setDynamic(model, base string) {
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	p.dynamic[model] = base
}

func (p *Proxy) clearDynamic(model string) {
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	delete(p.dynamic, model)
}

func (p *Proxy) dynamicBase(model string) string {
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	return p.dynamic[model]
}

func (p *Proxy) dropChild(model string) {
	p.swapMu.Lock()
	defer p.swapMu.Unlock()
	delete(p.children, model)
}

// finishSwap — terminal state for a swap attempt. onFail sets cooldown.
// S2: emits a panel snapshot AFTER releasing the lock (stateJSON takes it).
func (p *Proxy) finishSwap(err string, onFail bool) {
	p.swapMu.Lock()
	model := p.swap.Model
	p.swap.LastModel = model
	p.swap.Phase = phaseIdle
	p.swap.LastError = err
	p.swap.LastFinishedAt = time.Now()
	if !p.swap.StartedAt.IsZero() {
		p.swap.LastDuration = time.Since(p.swap.StartedAt).Seconds()
		p.swap.StartedAt = time.Time{}
	}
	p.swap.Model = ""
	p.swap.Port = 0
	if onFail && model != "" {
		until := time.Now().Add(time.Duration(p.cfg.Proxy.SwapCooldown) * time.Second)
		p.cooldown[model] = until
		log.Printf("swap: %q failed — cooldown until %s (%s)", model, until.Format(time.RFC3339), err)
	}
	p.swapMu.Unlock()
	p.emitState()
}

func (p *Proxy) failSwap(model, err string) {
	p.finishSwap(err, true)
}

// ── process helpers ──────────────────────────────────────────────────────────

// killTree — TERM the process group, grace period, then KILL survivors
// (mirrors the cutover-vllm.sh 10-28 standard: a STOPPED process
// never processes TERM).
func killTree(c *exec.Cmd, grace time.Duration) {
	if c == nil || c.Process == nil {
		return
	}
	pgid, err := syscall.Getpgid(c.Process.Pid)
	if err != nil {
		return
	}
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) {
		if !procAlive(c.Process.Pid) {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
}

func procAlive(pid int) bool {
	if err := syscall.Kill(pid, 0); err != nil {
		return err == syscall.EPERM
	}
	return true
}

// portOfBase — "http://127.0.0.1:8000" → 8000.
func portOfBase(base string) (int, error) {
	s := base
	for _, pre := range []string{"http://", "https://"} {
		s = strings.TrimPrefix(s, pre)
	}
	idx := strings.LastIndex(s, ":")
	if idx < 0 {
		return 0, fmt.Errorf("no port in base %q", base)
	}
	port, err := strconv.Atoi(s[idx+1:])
	if err != nil {
		return 0, fmt.Errorf("bad port in base %q", base)
	}
	return port, nil
}

// tailLog — last n lines of a log file (for failure diagnostics).
func tailLog(path string, n int) string {
	f, err := os.Open(path)
	if err != nil {
		return "<unreadable>"
	}
	defer f.Close()
	lines := []string{}
	buf := make([]byte, 4096)
	total := int64(0)
	for {
		rdr, err := f.ReadAt(buf, total)
		if rdr > 0 {
			total += int64(rdr)
			lines = append(lines, strings.Split(string(buf[:rdr]), "\n")...)
		}
		if err != nil {
			break
		}
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, " | ")
}

// ── /admin/swap control endpoint (service-key guarded like every route) ─────

// handleSwapState — GET /admin/swap.
func (p *Proxy) handleSwapState(w http.ResponseWriter) {
	info, desired, dyn, cool, pid := p.swapSnapshot()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"phase":                 string(info.Phase),
		"model":                 info.Model,
		"port":                  info.Port,
		"started_at":            info.StartedAt,
		"desired":               desired,
		"last_error":            info.LastError,
		"last_model":            info.LastModel,
		"last_finished_at":      info.LastFinishedAt,
		"last_duration_seconds": info.LastDuration,
		"cooldowns":             cool,
		"router_upstreams":      dyn,
		"router_managed_pids":   pid,
		"note":                  "terminal-side control — the portal never calls this (C12)",
	})
}

// handleSwapSet — POST /admin/swap {"model": "..."}.
func (p *Proxy) handleSwapSet(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "unreadable request body")
		return
	}
	var req struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Model == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "body must be JSON: {\"model\": \"<served name>\"}")
		return
	}
	status, msg := p.RequestSwap(req.Model)
	if status >= 300 {
		writeError(w, status, "swap_rejected", msg)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"status": msg, "state": p.stateForJSON()})
}

// handleSwapAbort — POST /admin/swap/abort.
func (p *Proxy) handleSwapAbort(w http.ResponseWriter) {
	status, msg := p.AbortSwap()
	if status >= 300 {
		writeError(w, status, "swap_rejected", msg)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"status": msg, "state": p.stateForJSON()})
}

func (p *Proxy) stateForJSON() map[string]any {
	info, desired, dyn, cool, pid := p.swapSnapshot()
	return map[string]any{
		"phase":               string(info.Phase),
		"model":               info.Model,
		"port":                info.Port,
		"desired":             desired,
		"cooldowns":           cool,
		"router_upstreams":    dyn,
		"router_managed_pids": pid,
	}
}

// ── /metrics swap-state series (appended AFTER the upstream body) ───────────

// writeLocalMetrics emits the router's own swap-state series. Appended to the
// forwarded upstream /metrics body (Content-Length is stripped on that path so
// the combined document is chunked).
func (p *Proxy) writeLocalMetrics(w http.ResponseWriter) {
	info, desired, _, _, _ := p.swapSnapshot()
	var b strings.Builder
	fmt.Fprintf(&b, "# HELP llama_proxy_desired_model 1 for the model the router should have loaded\n# TYPE llama_proxy_desired_model gauge\n")
	if desired != "" {
		fmt.Fprintf(&b, "llama_proxy_desired_model{model=%q} 1\n", desired)
	}
	fmt.Fprintf(&b, "# HELP llama_proxy_swap_phase scheduler phase (0=idle, 1=loading, 2=stopping_old)\n# TYPE llama_proxy_swap_phase gauge\n")
	if info.Phase != phaseIdle && info.Model != "" {
		ph := 1
		if info.Phase == phaseStoppingOld {
			ph = 2
		}
		fmt.Fprintf(&b, "llama_proxy_swap_phase{model=%q} %d\n", info.Model, ph)
		if info.Port > 0 {
			fmt.Fprintf(&b, "# HELP llama_proxy_swap_port pool port of the in-flight load\n# TYPE llama_proxy_swap_port gauge\nllama_proxy_swap_port{model=%q} %d\n", info.Model, info.Port)
		}
		if !info.StartedAt.IsZero() {
			fmt.Fprintf(&b, "# HELP llama_proxy_swap_started_timestamp_seconds epoch of the in-flight load start\n# TYPE llama_proxy_swap_started_timestamp_seconds gauge\nllama_proxy_swap_started_timestamp_seconds{model=%q} %d\n", info.Model, info.StartedAt.Unix())
		}
	}
	if info.LastFinishedAt != (time.Time{}) {
		fmt.Fprintf(&b, "# HELP llama_proxy_swap_last_duration_seconds wall-clock seconds of the last completed swap attempt\n# TYPE llama_proxy_swap_last_duration_seconds gauge\nllama_proxy_swap_last_duration_seconds{model=%q} %.1f\n", lastSwapModel(info), info.LastDuration)
		if info.LastError != "" {
			fmt.Fprintf(&b, "# HELP llama_proxy_swap_last_error 1 if the last swap attempt failed\n# TYPE llama_proxy_swap_last_error gauge\nllama_proxy_swap_last_error{model=%q} 1\n", lastSwapModel(info))
		}
	}
	if b.Len() > 0 {
		io.WriteString(w, "\n")
		io.WriteString(w, b.String())
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
	}
}

// lastSwapModel — the completed-swap model for metrics labels (Model is
// cleared on completion, so LastModel carries it).
func lastSwapModel(info SwapInfo) string {
	if info.LastModel != "" {
		return info.LastModel
	}
	if info.Model != "" {
		return info.Model
	}
	return "unknown"
}
