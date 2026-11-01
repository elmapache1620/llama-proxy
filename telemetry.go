package main

import (
	"database/sql"
	"log"
)

const usageSchema = `
CREATE TABLE IF NOT EXISTS usage (
id INTEGER PRIMARY KEY AUTOINCREMENT,
ts DATETIME DEFAULT CURRENT_TIMESTAMP,
model TEXT, user TEXT,
input_tokens INTEGER, output_tokens INTEGER,
cost REAL
)`

// activitySchema — panel S6: one row per ROUTED MODEL REQUEST (any outcome).
// Unlike usage (2xx only, per-user, portal contract), activity is the panel's
// full request log: real token counts when the upstream sent a usage block
// (src="usage"), else the bytes/4 estimate (src="estimate"). req_id links the
// row to the S4 in-flight/recent ring row.
const activitySchema = `
CREATE TABLE IF NOT EXISTS activity (
id INTEGER PRIMARY KEY AUTOINCREMENT,
ts DATETIME DEFAULT CURRENT_TIMESTAMP,
model TEXT, status INTEGER,
in_tok INTEGER, out_tok INTEGER,
latency_ms INTEGER,
src TEXT, req_id TEXT
)`

// openTelemetry opens/creates the internal telemetry DB.
// Telemetry ONLY (decision 2026-10-27 + portal 2026-10-25): the portal settles
// on vLLM's own usage block (C3/C12.2) — nothing here is ever billed.
// One statement per Exec: go-sqlite3 executes a single statement per call.
func openTelemetry(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}
	for _, s := range []string{
		usageSchema,
		activitySchema,
		"CREATE INDEX IF NOT EXISTS idx_activity_ts ON activity (ts)",
		"CREATE INDEX IF NOT EXISTS idx_activity_model ON activity (model)",
	} {
		if _, err := db.Exec(s); err != nil {
			db.Close()
			return nil, err
		}
	}
	return db, nil
}

// recordUsage stores one telemetry row. user = fingerprint of the key that
// authenticated the request (panel, S1): "portal-<sha4>" or "admin-<sha4>" —
// rotations stay distinguishable, the key itself never reaches the DB.
// Token counts are bytes/4 estimates — explicitly acceptable for telemetry by
// the portal (2026-10-25: "character-based token estimates are fine for your
// telemetry. Billing uses only vLLM's own usage block").
func (p *Proxy) recordUsage(model, user string, inTok, outTok int) {
	mc := p.cfg.Models[model]
	cost := float64(inTok)/1e6*mc.CostPer1M + float64(outTok)/1e6*mc.OutCostPer1M
	if _, err := p.db.Exec(
		"INSERT INTO usage (model,user,input_tokens,output_tokens,cost) VALUES (?,?,?,?,?)",
		model, user, inTok, outTok, cost,
	); err != nil {
		log.Printf("telemetry: insert failed: %v", err)
	}
}

// recordActivity — one S6 activity row: every routed model request, any
// outcome (the status column carries it). inTok/outTok are the real upstream
// counts when a usage block was present, else the bytes/4 estimate — src
// marks which. req_id links to the S4 in-flight/recent row. Telemetry only,
// never billed (C12.2). The usage table above stays untouched (portal
// contract — same 2xx-only gate, same bytes/4 estimates).
func (p *Proxy) recordActivity(model string, status int, inTok, outTok, latencyMs int64, src, reqID string) {
	if _, err := p.db.Exec(
		"INSERT INTO activity (model,status,in_tok,out_tok,latency_ms,src,req_id) VALUES (?,?,?,?,?,?,?)",
		model, status, inTok, outTok, latencyMs, src, reqID,
	); err != nil {
		log.Printf("activity: insert failed: %v", err)
	}
}
