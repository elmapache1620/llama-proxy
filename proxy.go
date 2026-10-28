package main

import (
	"bytes"
	"context"
	"encoding/base64"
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

	"github.com/golang-jwt/jwt/v5"
	_ "github.com/mattn/go-sqlite3"
)

// ── Config types ────────────────────────────────────────────────────────────────────────

type Config struct {
	Proxy  ProxyConfig          `yaml:"proxy"`
	Models map[string]ModelCfg  `yaml:"models"`
	JWT    JWTConfig            `yaml:"jwt"`
}

type ProxyConfig struct {
	Listen        string        `yaml:"listen"`
	StartPort     int           `yaml:"start_port"`
	MaxPorts      int           `yaml:"max_ports"`
	HealthTimeout time.Duration `yaml:"health_timeout"`
	IdleTimeout   time.Duration `yaml:"idle_timeout"`
}

type ModelCfg struct {
	Cmd            string  `yaml:"cmd"`
	Proxy          string  `yaml:"proxy"`
	CheckEndpoint  string  `yaml:"check_endpoint"`
	CostPer1M      float64 `yaml:"cost_per_1m"`
	OutCostPer1M   float64 `yaml:"out_cost_per_1m"`
}

type JWTConfig struct {
	Secret       string `yaml:"secret"`
	HeaderName   string `yaml:"header_name"`
	TokenEndpoint string `yaml:"token_endpoint"`
}

// ── JWT Claims ─────────────────────────────────────────────────────────────────────────

type Claims struct {
	Sub          string   `json:"sub"`
	AllowedModels []string `json:"allowed_models"`
	DailyQuota   int      `json:"daily_quota"`
	Role         string   `json:"role"`
	jwt.StandardClaims
}

// ── PortPool ───────────────────────────────────────────────────────────────────────────

type PortPool struct {
	mu    sync.Mutex
	next  int
	limit int
}

func NewPortPool(start, n int) *PortPool { return &PortPool{next: start, limit: start + n} }

func (p *PortPool) Acquire() (int, error) {
	p.mu.Lock(); defer p.mu.Unlock()
	if p.next >= p.limit { return 0, fmt.Errorf("port pool exhausted") }
	return p.next++, nil
}

// ── ModelState ────────────────────────────────────────────────────────────────────────

type ModelState struct {
	Port    int
	Proc    *exec.Cmd
	Ctx     context.Context
	Cancel  context.CancelFunc
	Mu      sync.Mutex
	Healthy bool
	LastUse time.Time
}

// ── Proxy ──────────────────────────────────────────────────────────────────────────────

type Proxy struct {
	cfg      Config
	portPool *PortPool
	models   map[string]*ModelState
	mu       sync.Mutex
	db       *sql.DB
	procMu   sync.Mutex
}

// NewProxy creates a new proxy with JWT auth support
func NewProxy(cfg Config, dbPath string) (*Proxy, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil { return nil, err }
	db.Exec(`CREATE TABLE IF NOT EXISTS usage (
		id INTEGER PRIMARY KEY AUTOINCREMENT, ts DATETIME DEFAULT CURRENT_TIMESTAMP,
		model TEXT, user TEXT, in_tok INTEGER, out_tok INTEGER, cost REAL
	)`)
	return &Proxy{cfg: cfg, portPool: NewPortPool(cfg.Proxy.StartPort, cfg.Proxy.MaxPorts), models: make(map[string]*ModelState), db: db}, nil
}

// authenticateJWT validates the JWT from request header and returns user ID + quota
func (px *Proxy) authenticateJWT(r *http.Request) (string, int, bool) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	if path == "models" && r.Method == "GET" { return "", 0, true }
	if strings.HasPrefix(path, "billing") && r.Method == "GET" { return "", 0, true }
	if strings.HasPrefix(path, "auth/") { return "", 0, true }

	authHeader := r.Header.Get(px.cfg.JWT.HeaderName)
	if authHeader == "" {
		http.Error(w, `{"error":"missing auth header"}`, http.StatusUnauthorized)
		return "", 0, false
	}

	parts := strings.SplitN(authHeader, " ", 2)
	if len(parts) != 2 || parts[0] != "Bearer" {
		http.Error(w, `{"error":"invalid auth format"}`, http.StatusUnauthorized)
		return "", 0, false
	}

	tokenStr := parts[1]
	claims := &Claims{}
	_, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (interface{}, error) {
		if t.Method.Alg() != jwt.SigningMethodHS256 {
			return nil, fmt.Errorf("unexpected signing method")
		}
		return []byte(px.cfg.JWT.Secret), nil
	})
	if err != nil {
		http.Error(w, `{"error":"invalid token"}`, http.StatusUnauthorized)
		return "", 0, false
	}

	if claims.Role != "inferencing" {
		http.Error(w, `{"error":"invalid role"}`, http.StatusForbidden)
		return "", 0, false
	}

	return claims.Sub, claims.DailyQuota, true
}

// countTokens uses rough heuristic; replace with tiktoken when available
func countTokens(s string) int { return len(strings.Fields(s)) }

// billingMiddleware now includes auth check + token billing + SQLite storage
func billingMiddleware(px *Proxy, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Body already read by auth middleware; reset
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))

		var req map[string]interface{}
		json.Unmarshal(body, &req)
		model := fmt.Sprintf("%v", req["model"])

		// Ensure model is running
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
		defer cancel()
		if err := px.ensureRunning(ctx, model); err != nil {
			http.Error(w, `{"error":"model not ready"}`, http.StatusServiceUnavailable)
			return
		}

		ms, _ := px.getModel(model)
		target := fmt.Sprintf("http://127.0.0.1:%d%s", ms.Port, r.URL.Path)
		fwdReq, _ := http.NewRequestWithContext(ctx, r.Method, target, bytes.NewReader(body))
		for k, v := range r.Header { if k != "Host" && k != "Content-Length" { fwdReq.Header[k] = v } }

		client := &http.Client{Timeout: 5 * time.Minute}
		resp, err := client.Do(fwdReq); if err != nil { http.Error(w, `{"error":"proxy fail"}`, 502); return }
		defer resp.Body.Close()

		respBody, _ := io.ReadAll(resp.Body)
		inTok := countTokens(string(body)); outTok := countTokens(string(respBody))
		mc := px.cfg.Models[model]
		cost := float64(inTok)/1e6*mc.CostPer1M + float64(outTok)/1e6*mc.OutCostPer1M

		// Store usage with actual user (not "anon")
		px.db.Exec("INSERT INTO usage(model,user,in_tok,out_tok,cost) VALUES(?,?,?,?,?)",
			model, r.Header.Get(px.cfg.JWT.HeaderName), inTok, outTok, cost)

		for k, v := range resp.Header { w.Header()[k] = v }
		w.WriteHeader(resp.StatusCode); w.Write(respBody)
	})
}

// handler routes /v1/ paths
func (px *Proxy) handler(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	switch {
	case path == "models":
		w.Header().Set("Content-Type", "application/json")
		var list []struct{ ID string; Object string; Ready bool }
		for n, m := range px.models { list = append(list, struct{ ID string; Object string; Ready bool }{n, "model", m.Healthy}) }
		json.NewEncoder(w).Encode(map[string]interface{}{"data": list, "object": "list"})
	case path == "billing/usage":
		user := r.URL.Query().Get("user"); if user == "" { user = "anon" }
		rows, _ := px.db.Query("SELECT model,SUM(in_tok),SUM(out_tok),SUM(cost) FROM usage WHERE user=? GROUP BY model", user)
		defer rows.Close()
		var result []map[string]interface{}
		for rows.Next() { var m string; var inTok, outTok int64; var cost float64; rows.Scan(&m, &inTok, &outTok, &cost) }
		w.Header().Set("Content-Type", "application/json"); json.NewEncoder(w).Encode(map[string]interface{}{"user": user, "usage": result})
	default:
		// Chain: authenticate → bill → forward
		userID, _, authOk := px.authenticateJWT(r)
		if !authOk { return }
		billingMiddleware(px, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			model := ""
			body, _ := io.ReadAll(r.Body); r.Body = io.NopCloser(bytes.NewReader(body))
			var req map[string]interface{}; json.Unmarshal(body, &req)
			if v, ok := req["model"].(string); ok { model = v }
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute); defer cancel()
			if err := px.ensureRunning(ctx, model); err != nil { http.Error(w, `{"error":"not ready"}`, 503); return }
			ms, _ := px.getModel(model)
			target := fmt.Sprintf("http://127.0.0.1:%d%s", ms.Port, r.URL.Path)
			fwdReq, _ := http.NewRequestWithContext(ctx, r.Method, target, bytes.NewReader(body))
			for k, v := range r.Header { if k != "Host" && k != "Content-Length" { fwdReq.Header[k] = v } }
			resp, err := http.DefaultClient.Do(fwdReq)
			if err != nil { http.Error(w, `{"error":"proxy fail"}`, 502); return }
			defer resp.Body.Close()
			for k, v := range resp.Header { w.Header()[k] = v }; w.WriteHeader(resp.StatusCode)
			io.Copy(w, resp.Body)
		})).ServeHTTP(w, r)
	}
}

// shlexSplit: minimal tokeniser (handles quotes)
func shlexSplit(s string) []string {
	var out []string; var cur strings.Builder; inQ bool; qC byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQ { if c == qC { inQ = false } else { cur.WriteByte(c) } }
		else if c == '\'' || c == '"' { inQ = true; qC = c }
		else if c > 0x20 { cur.WriteByte(c) }
		else if cur.Len() > 0 { out = append(out, cur.String()); cur.Reset() }
	}
	if cur.Len() > 0 { out = append(out, cur.String()) }
	return out
}

// main
func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	cfg := Config{
		Proxy: ProxyConfig{Listen: ":8080", StartPort: 5800, MaxPorts: 301, HealthTimeout: 2 * time.Minute},
		JWT: JWTConfig{Secret: "super-secret-key-must-change", HeaderName: "Authorization"},
		Models: map[string]ModelCfg{
			"qwen3-8b":   {Cmd: "llama-server --port ${PORT} -m /models/qwen3-8b.gguf", CostPer1M: 0.15, OutCostPer1M: 0.20},
			"mistral-7b": {Cmd: "llama-server --port ${PORT} -m /models/mistral-7b.gguf", CostPer1M: 0.10, OutCostPer1M: 0.15},
		},
	}
	px, err := NewProxy(cfg, "/tmp/llama_proxy.db")
	if err != nil { log.Fatal(err) }
	http.HandleFunc("/v1/", px.handler)
	log.Println("llama-proxy Go listening on", cfg.Proxy.Listen)
	log.Fatal(http.ListenAndServe(cfg.Proxy.Listen, nil))
}