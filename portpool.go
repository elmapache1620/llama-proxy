package main

import (
	"errors"
	"sort"
	"sync"
)

// PortPool — the 5800-6100 lazy-start pool kept per the decided architecture
// (07-addendum: "Keep: lazy start, port pool, health polling, routing by model").
// v1 (static-upstream phase) does not acquire ports; per the portal's 2026-10-25
// refinement the pool RELEASES ports on Release() so the range can never exhaust
// (the old prototypes handed out 301 and then refused forever).
type PortPool struct {
	mu    sync.Mutex
	start int
	max   int
	next  int
	free  []int
	held  map[int]bool // ports currently out (makes Release idempotent)
}

func NewPortPool(start, max int) *PortPool {
	// next MUST start at `start`: the zero value hands out ports 0,1,2… —
	// privileged-port bind failures (found 10-29 when v2 first exercised the pool).
	return &PortPool{start: start, max: max, next: start, held: make(map[int]bool)}
}

func (p *PortPool) Acquire() (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.free) > 0 {
		port := p.free[len(p.free)-1]
		p.free = p.free[:len(p.free)-1]
		p.held[port] = true
		return port, nil
	}
	if p.next-p.start >= p.max {
		return 0, errors.New("port pool exhausted")
	}
	port := p.next
	p.next++
	p.held[port] = true
	return port, nil
}

// Release returns a port to the pool when its model stops (v2 lane).
// Idempotent: releasing a port that is not (or no longer) held is a no-op,
// so rollback + normal-completion paths can both call it safely.
func (p *PortPool) Release(port int) {
	if port < p.start || port >= p.start+p.max {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.held[port] {
		return
	}
	delete(p.held, port)
	p.free = append(p.free, port)
}

// InUse — sorted list of ports currently out (GET /admin/state, panel S1).
// Never nil so JSON renders [] instead of null.
func (p *PortPool) InUse() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]int, 0, len(p.held))
	for port := range p.held {
		out = append(out, port)
	}
	sort.Ints(out)
	return out
}
