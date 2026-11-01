package main

// ttl.go — panel S5: TTL auto-unload. Idle loaded models free their VRAM on
// their own, the way llama-swap's per-process TTL timer does — re-implemented
// here as a single sweep over router-owned state (there is no per-model
// process tree; sessions are either router children or operator-owned).
//
// Plan (tier 2a, A2): idle seconds configurable, the desired/serving model
// STAYS WARM by default, and it is a runtime toggle in the panel. Runtime
// state {enabled, seconds, desiredWarm} is initialized from config.yaml at
// boot and RESET TO CONFIG on router restart — POST /admin/ttl is
// session-scoped by design (the UI tooltip says so).
//
// A model is TTL-eligible iff ALL hold:
//   - runtime enabled && global seconds > 0
//   - per-model override allows it (llama-swap convention:
//     absent = inherit global; explicit 0 = never; >0 = N seconds)
//   - it is NOT the desired model, OR desiredWarm is set
//   - it is loaded, has NO live in-flight request, and no swap touches it
//   - the router is not paused (pause = operator maintenance window — no
//     auto-kills while paused)
//
// Expiry unloads through the SAME path as the swap scheduler's stop-old
// (router-owned: kill child + release pool port + clearLoaded; operator-owned:
// stop_cmd + clearLoaded), so session bookkeeping, deadBases, and pool ports
// stay exactly as consistent as a manual unload.

import (
	"log"
	"time"
)

// ttlSweep — the TTL engine: 1s tick, checks every loaded model. One sweep
// instead of per-model timers keeps expiry latency bounded (≤1s past the
// deadline) and survives runtime changes to {enabled, seconds} with no
// timer-rebuild machinery.
func (p *Proxy) ttlSweep() {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for range tick.C {
		if p.closed.Load() {
			return
		}
		p.ttlTick()
	}
}

func (p *Proxy) ttlTick() {
	p.ttlMu.RLock()
	enabled, secs, desEligible := p.ttlOn, p.ttlSecs, p.ttlDes
	p.ttlMu.RUnlock()
	if !enabled || secs <= 0 {
		return
	}
	if p.paused.Load() {
		return // maintenance window — never auto-unload while paused
	}
	info, desired, _, _, _ := p.swapSnapshot()

	now := time.Now()
	for _, name := range sortedModelNames(p.cfg.Models) {
		s := p.ttlSecondsFor(name, secs)
		if s <= 0 {
			continue // per-model "never" or feature off
		}
		if name == desired && !desEligible {
			continue // the serving model stays warm (default)
		}
		if !p.modelReady(name) {
			continue
		}
		if info.Phase != phaseIdle && info.Model == name {
			continue // a swap involving this model is in progress
		}
		if p.inflight.HasLiveFor(name) {
			continue // live generation — an in-flight stream is not idle,
			// no matter how long the request has been running
		}
		p.actMu.Lock()
		last := p.lastAct[name]
		p.actMu.Unlock()
		if last.IsZero() {
			last = p.startTime // idle since this router started
		}
		if now.Sub(last) > time.Duration(s)*time.Second {
			p.ttlUnload(name, s)
		}
	}
}

// ttlSecondsFor — per-model override resolution (llama-swap convention).
func (p *Proxy) ttlSecondsFor(name string, global int) int {
	m := p.cfg.Models[name]
	if m.TTL == nil {
		return global // absent → inherit
	}
	if *m.TTL == 0 {
		return 0 // explicit 0 → never (this model is TTL-immune)
	}
	return *m.TTL
}

// noteActivity — reset a model's idle timer. Called at request START and on
// 2xx completion: a long-running generation keeps its model warm from the
// moment the request lands, not just when it finishes.
func (p *Proxy) noteActivity(model string) {
	if model == "" {
		return
	}
	p.actMu.Lock()
	p.lastAct[model] = time.Now()
	p.actMu.Unlock()
}

// ttlUnload — expire one model through the same stop path as the swap
// scheduler's stop-old (keeps bookkeeping identical to a manual unload).
// A failed stop does not clear the idle timestamp — the next tick retries.
func (p *Proxy) ttlUnload(name string, secs int) {
	base := p.effectiveBase(name)
	if base == "" {
		return
	}
	owned := p.dynamic[name] != ""
	if !owned && p.cfg.Proxy.StopCmd == "" {
		return // operator-owned without stop_cmd: not unloadable, don't spin
	}
	ok, err := p.stopOldSession(name, base)
	if !ok {
		log.Printf("ttl: unload %q failed (%v) — retrying next tick", name, err)
		return
	}
	p.actMu.Lock()
	delete(p.lastAct, name) // fresh timer once it's loaded again
	p.actMu.Unlock()
	log.Printf("ttl: %q idle > %ds → unloaded (session on %s)", name, secs, base)
	p.emitState()
}

// ── runtime control (POST /admin/ttl) ───────────────────────────────────────

// ttlSet — session-scoped runtime toggle. Nil args keep the current value
// (the UI sends full state; partial updates stay possible).
func (p *Proxy) ttlSet(enabled *bool, seconds *int, desired *bool) {
	p.ttlMu.Lock()
	if enabled != nil {
		p.ttlOn = *enabled
	}
	if seconds != nil {
		p.ttlSecs = *seconds
	}
	if desired != nil {
		p.ttlDes = *desired
	}
	on, secs, des := p.ttlOn, p.ttlSecs, p.ttlDes
	p.ttlMu.Unlock()
	log.Printf("ttl: runtime state enabled=%v seconds=%d desired_warm=%v (restart restores config.yaml)", on, secs, des)
	p.emitState()
}

// ttlSnapshot — for /admin/state (and the POST response). desired_warm is
// inverted from the internal flag: true = the serving model is NOT protected.
func (p *Proxy) ttlSnapshot() map[string]any {
	p.ttlMu.RLock()
	defer p.ttlMu.RUnlock()
	return map[string]any{
		"enabled":      p.ttlOn,
		"seconds":      p.ttlSecs,
		"desired_warm": !p.ttlDes,
	}
}
