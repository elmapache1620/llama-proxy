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
//	v2 (this build): router-managed model start/stop on the port pool —
//	config-driven desired model + /admin/swap control endpoint, background
//	sequenced swaps (start new on pool port → health → routing flip → stop old),
//	demand-load fallback, swap-state on /metrics. C12.6 semantics unchanged:
//	cold requests still get the fast 503 + Retry-After, portal never waits.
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

// version — build label surfaced on GET /admin/state (panel, S1).
const version = "v2.5-singlegpu"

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
	// Admin key (panel, S1): OPTIONAL at boot — unset means /admin/* answers
	// 404 (panel disabled) and inference routes accept the service key only.
	adminKey := os.Getenv(cfg.Proxy.AdminKeyEnv)
	if adminKey == "" {
		log.Printf("admin: %s not set — /admin/* panel routes disabled (404) until it is provisioned", cfg.Proxy.AdminKeyEnv)
	}

	// User keys (v2.3-keys): OPTIONAL — unset = none. Set-but-unreadable or
	// malformed = fatal (fail-fast, same class as the service key).
	var userKeys []UserKey
	if cfg.Proxy.UserKeysFile != "" {
		userKeys, err = loadUserKeys(cfg.Proxy.UserKeysFile)
		if err != nil {
			log.Fatalf("user keys: %v", err)
		}
		log.Printf("user keys: %d named key(s) loaded from %s (inference routes only — /admin/* stays admin-key-only)", len(userKeys), cfg.Proxy.UserKeysFile)
	}

	p, err := NewProxy(cfg, serviceKey, upstreamKey, adminKey, userKeys)
	if err != nil {
		log.Fatalf("proxy: %v", err)
	}
	defer p.Close()

	// S2: router std log → "proxy" log ring (panel /admin/logs?stream=proxy).
	// The ring's stdout is os.Stderr, so the systemd journal keeps everything.
	log.SetOutput(p.proxyLog())

	// v2: boot-time desired model (config `proxy.desired`) — background swap
	// if it isn't already loaded; no-op otherwise.
	if cfg.Proxy.Desired != "" {
		if status, msg := p.RequestSwap(cfg.Proxy.Desired); status == http.StatusAccepted {
			log.Printf("boot: desired model %q → background swap started", cfg.Proxy.Desired)
		} else {
			log.Printf("boot: desired model %q → %d (%s)", cfg.Proxy.Desired, status, msg)
		}
	}

	ln, err := net.Listen("tcp", cfg.Proxy.Listen)
	if err != nil {
		log.Fatalf("listen %s: %v", cfg.Proxy.Listen, err)
	}
	srv := &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Printf("llama-proxy v2 listening on %s — %d model(s) configured", cfg.Proxy.Listen, len(cfg.Models))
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
