// llama-proxy — terminal-side model router for the InferenceHost endpoint.
//
// Role (decided 2026-10-27 + portal 2026-10-25): the private-path router BEHIND
// the upstream-portal. No user auth, no user billing, no JWT (dropped). One
// service key guards every route; the upstream vLLM api-key is the second layer.
//
//	v1 phase: static upstream fronting. Both models share the live vLLM on :8000
//	(one model at a time, operator swaps via llama-proxy/ops/switch-model.sh).
//	The router polls upstream /v1/models and answers cold models with fast
//	503 + Retry-After (C12.6) — it never starts, stops or warms models.
//
//	Contract: REV-4 portal bundle (~/Downloads/2026-10-25-REV-4 …), C12 in 07.
//	JWT code from the old prototype was DELETED per the 2026-10-27 decision.
package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	cfgPath := "config.yaml"
	for i := 1; i < len(os.Args); i++ {
		switch os.Args[i] {
		case "--config":
			if i+1 < len(os.Args) {
				cfgPath = os.Args[i+1]
				i++
			}
		default:
			if len(os.Args) == 2 {
				cfgPath = os.Args[i]
			}
		}
	}

	cfg, err := loadConfig(cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	serviceKey := os.Getenv(cfg.Proxy.ServiceKeyEnv)
	if serviceKey == "" {
		log.Fatalf("%s is not set — the portal service key is REQUIRED on every route (portal, 2026-10-25). Generate out-of-band: openssl rand -hex 32", cfg.Proxy.ServiceKeyEnv)
	}
	upstreamKey := os.Getenv(cfg.Proxy.UpstreamKeyEnv)
	if upstreamKey == "" {
		log.Fatalf("%s is not set — the upstream vLLM api-key is REQUIRED (C2.3). Generate out-of-band: openssl rand -hex 32", cfg.Proxy.UpstreamKeyEnv)
	}

	p, err := NewProxy(cfg, serviceKey, upstreamKey)
	if err != nil {
		log.Fatalf("proxy: %v", err)
	}
	defer p.Close()

	ln, err := net.Listen("tcp", cfg.Proxy.Listen)
	if err != nil {
		log.Fatalf("listen %s: %v", cfg.Proxy.Listen, err)
	}
	srv := &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Printf("llama-proxy v1 listening on %s — %d model(s) configured", cfg.Proxy.Listen, len(cfg.Models))
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Fatalf("serve: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	sig := <-stop
	log.Printf("llama-proxy: got %v — draining (15s max)", sig)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("llama-proxy: shutdown: %v", err)
	}
	log.Printf("llama-proxy: stopped")
}
