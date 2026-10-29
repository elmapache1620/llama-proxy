package main

import "testing"

// TestPortPoolBasics — regression: the pool must hand out ports starting at the
// configured start port (zero-value `next` handed out 0,1,2… — privileged-port
// bind failures, found 2026-10-29), and Release must be idempotent.
func TestPortPoolBasics(t *testing.T) {
	p := NewPortPool(15900, 8)
	for i := 0; i < 8; i++ {
		port, err := p.Acquire()
		if err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		want := 15900 + i
		if port != want {
			t.Fatalf("acquire %d = %d, want %d", i, port, want)
		}
	}
	if _, err := p.Acquire(); err == nil {
		t.Fatal("expected exhaustion after 8 acquires")
	}
	// Idempotent release: releasing the same port (or an out-of-range one)
	// must not corrupt the free list.
	p.Release(15900)
	p.Release(15900)
	p.Release(15900)
	p.Release(1)
	port, err := p.Acquire()
	if err != nil || port != 15900 {
		t.Fatalf("reacquire after release = %d, %v; want 15900, nil", port, err)
	}
	if _, err := p.Acquire(); err == nil {
		t.Fatal("expected exhaustion after re-acquire")
	}
}
