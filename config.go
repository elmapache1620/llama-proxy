package main

import (
	"fmt"
	"log"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// ProxyConfig — router-level settings (config.yaml: proxy).
// Durations are plain integer SECONDS — avoids the yaml.v3 time.Duration type mismatch
// that made the old Go prototype's loadConfig unusable.
type ProxyConfig struct {
	Listen         string `yaml:"listen"`
	StartPort      int    `yaml:"start_port"`
	MaxPorts       int    `yaml:"max_ports"`
	HealthTimeout  int    `yaml:"health_timeout"`  // seconds (v2 lazy-start lane)
	RequestTimeout int    `yaml:"request_timeout"` // seconds, wall-clock cap per request (C9.3)
	ServiceKeyEnv  string `yaml:"service_key_env"`
	UpstreamKeyEnv string `yaml:"upstream_key_env"`
	// AdminKeyEnv (panel, S1): env name of the ADMIN key. It opens /admin/*
	// (admin-key-only routes) and ALSO authenticates inference/state routes
	// (owner's direct access, no portal). Empty env at boot = /admin/* disabled
	// (404) so a deploy without the key keeps working.
	AdminKeyEnv string `yaml:"admin_key_env"`
	// UserKeysFile (v2.3-keys): path to a file of NAMED extra keys for direct
	// inference access (one "name:hexkey" per line). Each key authenticates
	// the inference/state routes exactly like the service key but does NOT
	// open /admin/* (the panel stays admin-key-only, A2). Unset = no user
	// keys. Set-but-unreadable or malformed = fatal at boot (fail-fast, same
	// class as the service key). Keys are generated on-box, never committed,
	// never transited in chat (redaction rule).
	UserKeysFile   string `yaml:"user_keys_file"`
	DBPath         string `yaml:"db_path"`
	RetryAfter     int    `yaml:"retry_after"`     // seconds, sent with 503 model_not_loaded (C12.6)
	ModelsInterval int    `yaml:"models_interval"` // seconds, upstream /v1/models poll
	MaxBodyBytes   int64  `yaml:"max_body_bytes"`  // request body cap
	// ── v2 swap scheduler (Model-swap v2, Q-1 hub spec 10-28) ──
	Desired      string `yaml:"desired"`       // model the router should have loaded at boot (optional)
	DemandLoad   bool   `yaml:"demand_load"`   // a cold request triggers a background load (fallback); the request itself still gets fast 503+Retry-After (C12.6)
	SingleGPU    bool   `yaml:"single_gpu"`    // 11-17: one GPU at high gpu-mem-util cannot host two sessions — the sequenced swap pre-stops the loaded model BEFORE spawning the new one (otherwise the new EngineCore fails its VRAM profile). False = dual-GPU zero-downtime ordering kept.
	SwapCooldown int    `yaml:"swap_cooldown"` // seconds; after a FAILED load of model M, do not retry M for this long
	StopCmd      string `yaml:"stop_cmd"`      // template run to stop the OLD model's session ({port} = its listener port); REQUIRED for sequenced swaps on one GPU
	StopTimeout  int    `yaml:"stop_timeout"`  // seconds allowed for stop_cmd (must cover the script's TERM grace)
	// ── v2 dead-session self-heal (11-03 wedge fix) ──
	// DeadPolls — consecutive /v1/models poll failures for one base before it
	// is declared DEAD. Without this, a permanent session death is
	// indistinguishable from a transient blip ("keeping last known" keeps the
	// stale ready set → modelReady stays true → requests 502 forever and no
	// demand-load fires — the 11-03 wedge). Router-owned pool sessions get
	// cleared + (if desired) re-loaded; static upstreams get modelReady
	// forced false (fast 503 + demand-load instead of a 502 black hole).
	// Default 5 (× models_interval seconds of silence).
	DeadPolls int `yaml:"dead_polls"`
	// ── panel (S3): GPU row source ──
	// DcgmURL — Prometheus endpoint of dcgm-exporter. The router is
	// co-located with the GPU (inferencehost), so loopback works regardless of ufw
	// (the panel browser is NOT — D3 correction). Unreachable → the GPU row
	// degrades to "unavailable"; nothing else is affected.
	DcgmURL string `yaml:"dcgm_url"`
	// ── panel (S5): TTL auto-unload ──
	// TTL — idle seconds before an eligible loaded model unloads itself
	// (frees VRAM). 0 = feature OFF (default, A2). Runtime state initializes
	// from this and resets to it on restart; POST /admin/ttl overrides for
	// the session.
	TTL int `yaml:"ttl"`
	// TTLDesired — when true, the desired/serving model is TTL-eligible too.
	// Default false: the serving model stays warm.
	TTLDesired bool `yaml:"ttl_desired"`
}

// ModelConfig — one model the router can route to.
type ModelConfig struct {
	Upstream      string   `yaml:"upstream"`       // static base URL of a running server (v1 phase)
	UpstreamNames []string `yaml:"upstream_names"` // names the upstream may report for this model
	CheckEndpoint string   `yaml:"check_endpoint"`
	MaxModelLen   int      `yaml:"max_model_len"` // C5.2 / T1
	HFRepo        string   `yaml:"hf_repo"`
	Revision      string   `yaml:"revision"`        // C5.3 (informational here; the pin lives in ops/serve-*.sh)
	CostPer1M     float64  `yaml:"cost_per_1m"`     // telemetry-only, never billed
	OutCostPer1M  float64  `yaml:"out_cost_per_1m"` // telemetry-only, never billed
	Cmd           string   `yaml:"cmd"`             // v2 lazy-start lane: shell command that starts this model's vLLM session; {port} is replaced with the assigned pool port. Ignored in v1 deployments (no cmd configured).
	CmdDir        string   `yaml:"cmd_dir"`         // working directory for cmd (default: router's cwd)
	// TTL — per-model override of proxy.ttl (llama-swap convention):
	// absent = inherit proxy.ttl; 0 = never (this model is TTL-immune);
	// >0 = unload after this many idle seconds.
	TTL *int `yaml:"ttl"`
}

type Config struct {
	Proxy  ProxyConfig            `yaml:"proxy"`
	Models map[string]ModelConfig `yaml:"models"`
}

func loadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}
	if cfg.Proxy.Listen == "" {
		cfg.Proxy.Listen = "0.0.0.0:8080" // decided 2026-10-27; ufw on inferencehost restricts to the portal host
	}
	if cfg.Proxy.StartPort == 0 {
		cfg.Proxy.StartPort = 5800
	}
	if cfg.Proxy.MaxPorts == 0 {
		cfg.Proxy.MaxPorts = 301
	}
	if cfg.Proxy.HealthTimeout == 0 {
		cfg.Proxy.HealthTimeout = 600
	}
	if cfg.Proxy.RequestTimeout == 0 {
		cfg.Proxy.RequestTimeout = 900
	}
	if cfg.Proxy.ServiceKeyEnv == "" {
		cfg.Proxy.ServiceKeyEnv = "LLAMA_PROXY_SERVICE_KEY"
	}
	if cfg.Proxy.UpstreamKeyEnv == "" {
		cfg.Proxy.UpstreamKeyEnv = "VLLM_API_KEY"
	}
	if cfg.Proxy.AdminKeyEnv == "" {
		cfg.Proxy.AdminKeyEnv = "LLAMA_PROXY_ADMIN_KEY"
	}
	if cfg.Proxy.DBPath == "" {
		cfg.Proxy.DBPath = "llama_proxy.db"
	}
	if cfg.Proxy.RetryAfter == 0 {
		cfg.Proxy.RetryAfter = 180
	}
	if cfg.Proxy.ModelsInterval == 0 {
		cfg.Proxy.ModelsInterval = 2
	}
	if cfg.Proxy.MaxBodyBytes == 0 {
		cfg.Proxy.MaxBodyBytes = 32 << 20
	}
	if cfg.Proxy.SwapCooldown == 0 {
		cfg.Proxy.SwapCooldown = 300
	}
	if cfg.Proxy.StopTimeout == 0 {
		cfg.Proxy.StopTimeout = 150
	}
	if cfg.Proxy.DeadPolls == 0 {
		cfg.Proxy.DeadPolls = 5
	}
	if cfg.Proxy.DcgmURL == "" {
		cfg.Proxy.DcgmURL = "http://127.0.0.1:9400/metrics"
	}
	if len(cfg.Models) == 0 {
		return Config{}, fmt.Errorf("no models configured")
	}
	if cfg.Proxy.Desired != "" {
		if _, ok := cfg.Models[cfg.Proxy.Desired]; !ok {
			return Config{}, fmt.Errorf("proxy.desired %q is not a configured model", cfg.Proxy.Desired)
		}
	}
	// Dev/test overrides (env only, never in the committed config):
	if base := os.Getenv("VLLM_UPSTREAM_BASE"); base != "" {
		for name, m := range cfg.Models {
			m.Upstream = base
			cfg.Models[name] = m
		}
		log.Printf("config: VLLM_UPSTREAM_BASE override → %s", base)
	}
	if l := os.Getenv("LLAMA_PROXY_LISTEN"); l != "" {
		cfg.Proxy.Listen = l
		log.Printf("config: LLAMA_PROXY_LISTEN override → %s", l)
	}
	for name, m := range cfg.Models {
		if m.Upstream == "" && m.Cmd == "" {
			return Config{}, fmt.Errorf("model %q: needs 'upstream' (v1) or 'cmd' (v2)", name)
		}
		if m.TTL != nil && *m.TTL < 0 {
			return Config{}, fmt.Errorf("model %q: ttl must be >= 0 (0 = never, absent = inherit proxy.ttl)", name)
		}
		if m.Cmd != "" {
			log.Printf("config: model %q has cmd (v2 lazy-start lane) — router may start it on a pool port", name)
		}
		if m.CheckEndpoint == "" {
			m.CheckEndpoint = "/health"
		}
		cfg.Models[name] = ModelConfig{
			Upstream:      trimSlash(m.Upstream),
			UpstreamNames: m.UpstreamNames,
			CheckEndpoint: m.CheckEndpoint,
			MaxModelLen:   m.MaxModelLen,
			HFRepo:        m.HFRepo,
			Revision:      m.Revision,
			CostPer1M:     m.CostPer1M,
			OutCostPer1M:  m.OutCostPer1M,
			Cmd:           m.Cmd,
			CmdDir:        m.CmdDir,
			TTL:           m.TTL,
		}
	}
	return cfg, nil
}

// ── user keys (v2.3-keys) ────────────────────────────────────────────────────

// UserKey — a named extra key for direct inference access. Name = telemetry
// label prefix (visible in the usage DB as "<name>-<sha4>"); Key = the secret
// itself (never logged, never stored in the DB).
type UserKey struct {
	Name string
	Key  string
}

var (
	userKeyNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
	userKeyHexRe  = regexp.MustCompile(`^[0-9a-f]{16,128}$`)
)

// loadUserKeys — parse the user-keys file: one "name:hexkey" per line, blank
// lines and # comments ignored. Fail-fast on any malformed line, duplicate
// key value, or reserved name ("portal"/"admin" own the telemetry label
// space). An empty file is valid (zero user keys).
func loadUserKeys(path string) ([]UserKey, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var out []UserKey
	seen := map[string]string{} // key value → name (duplicate detection)
	for i, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, key, found := strings.Cut(line, ":")
		name = strings.TrimSpace(name)
		key = strings.TrimSpace(key)
		if !found || !userKeyNameRe.MatchString(name) {
			return nil, fmt.Errorf("%s:%d: malformed line (want \"name:hexkey\", name = [a-z0-9][a-z0-9-]{0,31}) — got %q", path, i+1, raw)
		}
		if !userKeyHexRe.MatchString(key) {
			return nil, fmt.Errorf("%s:%d: user %q — key must be 16-128 lowercase hex chars", path, i+1, name)
		}
		if name == "portal" || name == "admin" {
			return nil, fmt.Errorf("%s:%d: name %q is reserved (telemetry label space)", path, i+1, name)
		}
		if prev, dup := seen[key]; dup {
			return nil, fmt.Errorf("%s:%d: duplicate key value already assigned to %q", path, i+1, prev)
		}
		seen[key] = name
		out = append(out, UserKey{Name: name, Key: key})
	}
	return out, nil
}

func trimSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}
