package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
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

// openTelemetry opens/creates the internal telemetry DB.
// Telemetry ONLY (decision 2026-10-27 + portal 2026-10-25): the portal settles
// on vLLM's own usage block (C3/C12.2) — nothing here is ever billed.
func openTelemetry(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(usageSchema); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// telemetryUser fingerprints the service key so key rotations stay distinguishable
// without ever storing the key itself (no secrets in the DB).
func (p *Proxy) telemetryUser() string {
	sum := sha256.Sum256([]byte(p.serviceKey))
	return "portal-" + hex.EncodeToString(sum[:4])
}

// recordUsage stores one telemetry row. Token counts are bytes/4 estimates —
// explicitly acceptable for telemetry by the portal (2026-10-25: "character-based
// token estimates are fine for your telemetry. Billing uses only vLLM's own usage block").
func (p *Proxy) recordUsage(model string, inTok, outTok int) {
	mc := p.cfg.Models[model]
	cost := float64(inTok)/1e6*mc.CostPer1M + float64(outTok)/1e6*mc.OutCostPer1M
	if _, err := p.db.Exec(
		"INSERT INTO usage (model,user,input_tokens,output_tokens,cost) VALUES (?,?,?,?,?)",
		model, p.telemetryUser(), inTok, outTok, cost,
	); err != nil {
		log.Printf("telemetry: insert failed: %v", err)
	}
}
