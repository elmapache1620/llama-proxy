package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

// Synthetic dcgm-exporter /metrics sample (two GPUs, subset of real fields).
const dcgmSample = `# HELP DCGM_FI_DEV_GPU_UTIL GPU utilization
# TYPE DCGM_FI_DEV_GPU_UTIL gauge
DCGM_FI_DEV_GPU_UTIL{gpu="0",uuid="GPU-abc",model="NVIDIA H200"} 45
DCGM_FI_DEV_GPU_UTIL{gpu="1",uuid="GPU-def",model="NVIDIA H200"} 100
# HELP DCGM_FI_DEV_FB_USED Frame buffer used (MiB)
DCGM_FI_DEV_FB_USED{gpu="0",uuid="GPU-abc"} 61440
DCGM_FI_DEV_FB_USED{gpu="1",uuid="GPU-def"} 12288
DCGM_FI_DEV_FB_FREE{gpu="0",uuid="GPU-abc"} 75776
DCGM_FI_DEV_FB_FREE{gpu="1",uuid="GPU-def"} 124928
DCGM_FI_DEV_MEMORY_TEMP{gpu="0",uuid="GPU-abc"} 43
DCGM_FI_DEV_MEMORY_TEMP{gpu="1",uuid="GPU-def"} 61
DCGM_FI_DEV_POWER_USAGE{gpu="0",uuid="GPU-abc"} 352.5
DCGM_FI_DEV_POWER_USAGE{gpu="1",uuid="GPU-def"} 710.25
# HELP process_cpu_seconds_total Total user and system CPU time spent in seconds.
# TYPE process_cpu_seconds_total counter
process_cpu_seconds_total 12.34
`

func TestGpuStatusParse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, dcgmSample)
	}))
	defer srv.Close()

	p := &Proxy{cfg: Config{Proxy: ProxyConfig{DcgmURL: srv.URL}}, client: &http.Client{}}
	ok, rows := p.gpuStatus()
	if !ok {
		t.Fatal("expected available=true")
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 gpus, got %d: %+v", len(rows), rows)
	}
	if rows[0].ID != 0 || rows[1].ID != 1 {
		t.Fatalf("bad order: %+v", rows)
	}
	if rows[0].UtilPct != 45 || rows[0].MemUsedMB != 61440 || rows[0].MemFreeMB != 75776 ||
		rows[0].TempC != 43 || rows[0].PowerW != 352.5 {
		t.Fatalf("gpu0 wrong: %+v", rows[0])
	}
	if rows[1].UtilPct != 100 || rows[1].MemUsedMB != 12288 || rows[1].TempC != 61 ||
		rows[1].PowerW != 710.25 {
		t.Fatalf("gpu1 wrong: %+v", rows[1])
	}
}

func TestGpuStatusUnavailable(t *testing.T) {
	// Nothing listens on this port.
	p := &Proxy{cfg: Config{Proxy: ProxyConfig{DcgmURL: "http://127.0.0.1:1/metrics"}}, client: &http.Client{}}
	if ok, _ := p.gpuStatus(); ok {
		t.Fatal("expected available=false for unreachable exporter")
	}
}
