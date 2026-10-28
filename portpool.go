package main

import (
	"errors"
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
}

func NewPortPool(start, max int) *PortPool {
	return &PortPool{start: start, max: max}
}

func (p *PortPool) Acquire() (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.free) > 0 {
		port := p.free[len(p.free)-1]
		p.free = p.free[:len(p.free)-1]
		return port, nil
	}
	if p.next-p.start >= p.max {
		return 0, errors.New("port pool exhausted")
	}
	port := p.next
	p.next++
	return port, nil
}

// Release returns a port to the pool when its model stops (v2 lane).
func (p *PortPool) Release(port int) {
	if port < p.start || port >= p.start+p.max {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.free = append(p.free, port)
}
