package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ── GPU row (S3): router-side dcgm scrape (D3 correction) ───────────────────
// The panel browser runs on the Box, and ufw restricts :9400 to the portal —
// so the ROUTER (co-located with the GPU on inferencehost) scrapes dcgm-exporter on
// loopback and serves JSON. The panel polls this every 5s. Unreachable →
// {"available":false}; nothing else in the router is affected.

type gpuRow struct {
	ID        int     `json:"id"`
	UtilPct   int     `json:"util_pct"`
	MemUsedMB int64   `json:"mem_used_mb"`
	MemFreeMB int64   `json:"mem_free_mb"`
	TempC     int     `json:"temp_c"`
	PowerW    float64 `json:"power_w"`
}

// dcgmMetric — the five series the panel shows (DCGM_FI_* names from
// dcgm-exporter's default DCGM_EXPORTer fields).
const (
	dcgmUtil   = "DCGM_FI_DEV_GPU_UTIL"
	dcgmFBUsed = "DCGM_FI_DEV_FB_USED"
	dcgmFBFree = "DCGM_FI_DEV_FB_FREE"
	dcgmTemp   = "DCGM_FI_DEV_MEMORY_TEMP"
	dcgmPower  = "DCGM_FI_DEV_POWER_USAGE"
)

// gpuStatus — scrape p.cfg.Proxy.DcgmURL (Prometheus text) and group the
// per-GPU series. ok=false when the exporter is unreachable or unparseable.
func (p *Proxy) gpuStatus() (bool, []gpuRow) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.cfg.Proxy.DcgmURL, nil)
	if err != nil {
		return false, nil
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return false, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return false, nil
	}

	// Minimal Prometheus-text parse for our five metric names:
	//   DCGM_FI_DEV_GPU_UTIL{gpu="0",uuid="..."} 45
	varies := map[string]float64{} // "<metric>|<gpu>" → value
	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' || !strings.Contains(line, "{") {
			continue
		}
		name, rest, _ := strings.Cut(line, "{") // metric names never contain "{"
		switch name {
		case dcgmUtil, dcgmFBUsed, dcgmFBFree, dcgmTemp, dcgmPower:
		default:
			continue
		}
		brace := strings.LastIndexByte(rest, '}')
		if brace < 0 {
			continue
		}
		val, err := strconv.ParseFloat(strings.TrimSpace(rest[brace+1:]), 64)
		if err != nil {
			continue
		}
		varies[name+"|"+gpuLabel(rest[:brace])] = val
	}
	if len(varies) == 0 {
		return false, nil
	}
	ids := map[int]bool{}
	for k := range varies {
		_, g, _ := strings.Cut(k, "|")
		if n, err := strconv.Atoi(g); err == nil {
			ids[n] = true
		}
	}
	rows := make([]gpuRow, 0, len(ids))
	for id := range ids {
		g := strconv.Itoa(id)
		rows = append(rows, gpuRow{
			ID:        id,
			UtilPct:   int(varies[dcgmUtil+"|"+g]),
			MemUsedMB: int64(varies[dcgmFBUsed+"|"+g]),
			MemFreeMB: int64(varies[dcgmFBFree+"|"+g]),
			TempC:     int(varies[dcgmTemp+"|"+g]),
			PowerW:    varies[dcgmPower+"|"+g],
		})
	}
	// stable order
	for i := 1; i < len(rows); i++ {
		for j := i; j > 0 && rows[j].ID < rows[j-1].ID; j-- {
			rows[j], rows[j-1] = rows[j-1], rows[j]
		}
	}
	return true, rows
}

// gpuLabel — the gpu="N" label from a Prometheus label set.
func gpuLabel(labels string) string {
	for _, kv := range strings.Split(labels, ",") {
		k, v, ok := strings.Cut(kv, "=")
		if ok && strings.TrimSpace(k) == "gpu" {
			return strings.Trim(strings.TrimSpace(v), `"`)
		}
	}
	return "?"
}

// handleGpu — GET /admin/gpu (admin key).
func (p *Proxy) handleGpu(w http.ResponseWriter) {
	ok, rows := p.gpuStatus()
	doc := map[string]any{"available": ok}
	if ok {
		doc["gpus"] = rows
	} else {
		doc["gpus"] = []any{}
		doc["note"] = fmt.Sprintf("dcgm-exporter unreachable at %s — GPU row unavailable (router unaffected)", p.cfg.Proxy.DcgmURL)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(doc)
}
