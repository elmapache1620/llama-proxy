package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"

	yaml "gopkg.in/yaml.v3"
)

// ── Config types ────────────────────────────────────────────────────────────────────────

type Config struct {
	Proxy ProxyConfig           `yaml:"proxy"`
	Models map[string]ModelConfig `yaml:"models"`
}

type ProxyConfig struct {
	Listen        string        `yaml:"listen"`
	StartPort     int           `yaml:"start_port"`
	MaxPorts      int           `yaml:"max_ports"`
	HealthTimeout time.Duration `yaml:"health_timeout"`
}

type ModelConfig struct {
	Cmd            string  `yaml:"cmd"`
	Proxy          string  `yaml:"proxy"`
	CheckEndpoint  string  `yaml:"check_endpoint"`
	CostPer1M      float64 `yaml:"cost_per_1m"`
	OutCostPer1M   float64 `yaml:"out_cost_per_1m"`
}

// ── Token request ───────────────────────────────────────────────────────────────────────

type TokenRequest struct {
	Model  string `json:"model"`
	Text   string `json:"text"`
}

// ── Port pool ─────────────────────────────────────────────────────────────────────────

type PortPool struct {
	mu       sync.Mutex
	next     int
	start    int
	max      int
}

func NewPortPool(start, max int) *PortPool { return &PortPool{start: start, max: max} }

func (p *PortPool) Acquire() (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.next-p.start >= p.max {
		return 0, fmt.Errorf("port pool exhausted")
	}
	port := p.next
	p.next++
	return port, nil
}

// ── Model state ───────────────────────────────────────────────────────────────────────

type ModelState struct {
	Port     int
	ProcID   int
	Healthy  bool
	mu       sync.Mutex
	cancel   context.Context
	proc     context.Context
}

// ── Proxy core ────────────────────────────────────────────────────────────────────────

type Proxy struct {
	config   Config
	portPool *PortPool
	models   map[string]*ModelState
	mu       sync.Mutex
	db       *sql.DB
}

func NewProxy(cfg Config, dbPath string) (*Proxy, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, err
	}
	db.Exec(`CREATE TABLE IF NOT EXISTS usage (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		ts DATETIME DEFAULT CURRENT_TIMESTAMP,
		model TEXT, user TEXT,
		input_tokens INTEGER, output_tokens INTEGER,
		cost REAL
	)`)
	return &Proxy{
		config:   cfg,
		portPool: NewPortPool(cfg.Proxy.StartPort, cfg.Proxy.MaxPorts),
		models:   make(map[string]*ModelState),
		db:       db,
	}, nil
}

func (p *Proxy) getModelState(name string) (*ModelState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if ms, ok := p.models[name]; ok {
		return ms, nil
	}
	ms := &ModelState{}
	p.models[name] = ms
	return ms, nil
}

func (p *Proxy) ensureModelRunning(ctx context.Context, name string) error {
	ms, err := p.getModelState(name)
	if err != nil {
		return err
	}
	ms.mu.Lock()
	defer ms.mu.Unlock()

	if ms.Healthy && ms.Port > 0 {
		return nil
	}

	port, err := p.portPool.Acquire()
	if err != nil {
		return fmt.Errorf("port pool exhausted: %w", err)
	}

	ctx2, cancel := context.WithCancel(ctx)
	ms.ctx = ctx2
	ms.cancel = cancel
	ms.Port = port
	ms.Healthy = false

	go func() {
		defer cancel()
		cmdStr := os.Expand(p.config.Models[name].Cmd, func(v string) string {
			switch v {
			case "PORT": return fmt.Sprintf("%d", port)
			case "MODEL_ID": return name
			default: return ""
			}
		})
		log.Printf("starting model %s on port %d: %s", name, port, cmdStr)

		args := shlexSplit(cmdStr)
		if len(args) == 0 {
			log.Printf("empty cmd for %s", name)
			return
		}
		c := exec.CommandContext(ctx2, args[0], args[1:]...)
		c.Stdout = os.Stdout
		c.Stderr = os.Stderr

		if err := c.Start(); err != nil {
			log.Printf("failed to start %s: %v", name, err)
			return
		}
		ms.ProcID = c.Process.Pid

		go func() {
			c.Wait()
			ms.mu.Lock()
			ms.Healthy = false
			ms.mu.Unlock()
		}()

		// Health check loop.
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
		for range ticker.C {
			if ctx2.Err() != nil { return }
			checkURL := baseURL + p.config.Models[name].CheckEndpoint
			resp, err := http.Get(checkURL)
			if err == nil {
				if resp.StatusCode == 200 {
					ms.mu.Lock()
					ms.Healthy = true
					ms.mu.Unlock()
					log.Printf("model %s healthy on port %d", name, port)
					return
				} else if resp.StatusCode >= 400 && resp.StatusCode < 500 {
					resp.Body.Close()
					continue // client error, keep waiting
				}
			}
			resp.Body.Close()
		}
		log.Printf("model %s failed health check on port %d", name, port)
	}()

	return nil
}

func (p *Proxy) HandleV1(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	if path == "models" && r.Method == "GET" {
		p.handleListModels(w, r)
		return
	}
	if path == "billing/usage" && r.Method == "GET" {
		p.handleBillingUsage(w, r)
		return
	}
	if path == "tokenize" && r.Method == "GET" {
		p.handleTokenize(w, r)
		return
	}
	if path == "metrics" && r.Method == "GET" {
		p.handleMetrics(w, r)
		return
	}

	modelName := extractModel(r)
	if modelName == "" {
		http.Error(w, `{"error":"missing model field"}`, http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()

	if err := p.ensureModelRunning(ctx, modelName); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":"model %s not ready: %v"}`, modelName, err), http.StatusServiceUnavailable)
		return
	}

	ms, _ := p.getModelState(modelName)
	targetURL := fmt.Sprintf("http://127.0.0.1:%d/v1/%s", ms.Port, path)

	body, _ := io.ReadAll(r.Body)
	fwdReq, _ := http.NewRequestWithContext(ctx, r.Method, targetURL, bytes.NewReader(body))
	for k, vals := range r.Header {
		for _, v := range vals {
			fwdReq.Header.Add(k, v)
		}
	}
	fwdReq.Header.Del("Host")

	client := &http.Client{Timeout: 5 * time.Minute}
	resp, err := client.Do(fwdReq)
	if err != nil {
		http.Error(w, fmt.Sprintf(`{"error":"proxy error: %v"}`, err), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func (p *Proxy) handleListModels(w http.ResponseWriter, _ *http.Request) {
	type ModelInfo struct {
		ID    string `json:"id"`
		Object string `json:"object"`
		Ready bool   `json:"ready"`
	}
	result := make([]ModelInfo, 0)
	for name, cfg := range p.config.Models {
		ms, ok := p.models[name]
		result = append(result, ModelInfo{ID: name, Object: "model", Ready: ok && ms.Healthy})
		_ = cfg // unused here
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{"data": result, "object": "list"})
}

func (p *Proxy) handleBillingUsage(w http.ResponseWriter, r *http.Request) {
	user := r.URL.Query().Get("user")
	if user == "" { user = "anonymous" }
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{"user": user, "usage": []map[string]interface{}{}})
}

func (p *Proxy) handleTokenize(w http.ResponseWriter, r *http.Request) {
	modelName := extractModel(r)
	if modelName == "" {
		http.Error(w, `{"error":"missing model field"}`, http.StatusBadRequest)
		return
	}

	// Query parameter for text to tokenize
	text := r.URL.Query().Get("text")
	if text == "" {
		http.Error(w, `{"error":"missing text parameter"}`, http.StatusBadRequest)
		return
	}

	ms, _ := p.getModelState(modelName)
	// Use the first model's tokenizer as rough heuristic
	// In production, integrate tiktoken/fasttoken
	cmd := p.config.Models[modelName].Cmd
	// Simple placeholder: count characters/4
	tokens := len(text) / 4

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"model": modelName,
		"text": text,
		"token_count": tokens,
		"note": "placeholder — integrate tiktoken/fasttoken for accurate counting",
	})
}

func (p *Proxy) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	// Return proxy-level metrics from usage database
	var totalIn, totalOut float64
	rows, _ := p.db.Query("SELECT SUM(input_tokens), SUM(output_tokens) FROM usage")
	if rows.Next() {
		rows.Scan(&totalIn, &totalOut)
	}
	json.NewEncoder(w).Encode(map[string]interface{}{
		"total_input_tokens": int(totalIn),
		"total_output_tokens": int(totalOut),
		"note": "metrics placeholder — expand with per-model and per-user stats as needed",
	})
}

// ── Simple shlex splitter (handles quotes) ───────────────────────────────────────

func shlexSplit(s string) []string {
	var result []string
	var cur strings.Builder
	inQ := false
	qChar := byte(0)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQ {
			if c == qChar { inQ = false } else { cur.WriteByte(c) }
		} else if c == '\'' || c == '\"' {
			inQ = true; qChar = c
		} else if c == ' ' || c == '\t' {
			if cur.Len() > 0 { result = append(result, cur.String()); cur.Reset() }
		} else {
			cur.WriteByte(c)
		}
	}
	if cur.Len() > 0 { result = append(result, cur.String()) }
	return result
}

// ── Config loader ──────────────────────────────────────────────────────────────────

func loadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}

	var cfg struct {
		Proxy ProxyConfig `yaml:"proxy"`
		Models map[string]ModelConfig `yaml:"models"`
	}

	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, err
	}

	if cfg.Proxy.StartPort == 0 {
		cfg.Proxy.StartPort = 5800
	}
	if cfg.Proxy.MaxPorts == 0 {
		cfg.Proxy.MaxPorts = 301
	}
	if cfg.Proxy.HealthTimeout == 0 {
		cfg.Proxy.HealthTimeout = 60 * time.Second
	}

	return Config{
		Proxy: cfg.Proxy,
		Models: cfg.Models,
	}, nil
}

// ── Main entrypoint ──────────────────────────────────────────────────────────────────

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.Println("llama-proxy starting on :8080")

	cfg, err := loadConfig("config.yaml")
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	p, err := NewProxy(cfg, "/tmp/llama_proxy.db")
	if err != nil {
		log.Fatal(err)
	}
	http.HandleFunc("/v1/", p.HandleV1)
	log.Fatal(http.ListenAndServe(":8080", nil))
}
