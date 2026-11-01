package main

import (
	_ "embed"
	"net/http"
)

// ── Panel UI (S3): single embedded file, no Node build chain on inferencehost ─────
// Deliberately NOT llama-swap's Svelte 5 SPA (that would drag a whole build
// chain into the router). One hand-rolled HTML file, hash-routed, live via
// the S2 SSE endpoints. Auth UX: the browser was prompted with Basic
// (password = admin key) when the page loaded; it reuses those credentials
// for the EventSources and fetch() calls on this origin.

//go:embed ui/index.html
var uiHTML []byte

// handleUI — GET /admin/ (admin key, Basic or Bearer).
func (p *Proxy) handleUI(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Write(uiHTML)
}
