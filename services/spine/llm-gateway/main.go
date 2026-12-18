package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type Provider struct {
	Name   string
	URL    string
	APIKey string
	Model  string
}

// Simple token-bucket rate limiter to prevent hammering free-tier APIs
type RateLimiter struct {
	mu         sync.Mutex
	tokens     float64
	maxTokens  float64
	refillRate float64 // tokens per second
	lastRefill time.Time
}

func NewRateLimiter(rpm float64) *RateLimiter {
	return &RateLimiter{
		tokens:     rpm,
		maxTokens:  rpm,
		refillRate: rpm / 60.0,
		lastRefill: time.Now(),
	}
}

func (rl *RateLimiter) refillLocked(now time.Time) {
	elapsed := now.Sub(rl.lastRefill).Seconds()
	rl.tokens += elapsed * rl.refillRate
	if rl.tokens > rl.maxTokens {
		rl.tokens = rl.maxTokens
	}
	rl.lastRefill = now
}

func (rl *RateLimiter) Allow() bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	rl.refillLocked(time.Now())
	if rl.tokens >= 1.0 {
		rl.tokens -= 1.0
		return true
	}
	return false
}

func (rl *RateLimiter) Remaining() (int, int) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	rl.refillLocked(time.Now())
	return int(rl.tokens), int(rl.maxTokens)
}

type ProviderStats struct {
	Requests         atomic.Int64
	TotalTokens      atomic.Int64
	PromptTokens     atomic.Int64
	CompletionTokens atomic.Int64
	Failovers        atomic.Int64
}

type DailyQuota struct {
	mu    sync.Mutex
	day   string
	used  int
	limit int
}

func NewDailyQuota(limit int) *DailyQuota {
	return &DailyQuota{
		day:   time.Now().UTC().Format("2006-01-02"),
		limit: limit,
	}
}

func (dq *DailyQuota) Inc() {
	dq.mu.Lock()
	defer dq.mu.Unlock()
	today := time.Now().UTC().Format("2006-01-02")
	if dq.day != today {
		dq.day = today
		dq.used = 0
	}
	dq.used++
}

func (dq *DailyQuota) Status() (int, int) {
	dq.mu.Lock()
	defer dq.mu.Unlock()
	today := time.Now().UTC().Format("2006-01-02")
	if dq.day != today {
		dq.day = today
		dq.used = 0
	}
	return dq.used, dq.limit
}

var (
	groqLimiter       = NewRateLimiter(25) // conservative free-tier RPM
	openrouterLimiter = NewRateLimiter(20)
	groqStats         = &ProviderStats{}
	openrouterStats   = &ProviderStats{}
	openrouterDaily   = NewDailyQuota(50)
	httpClient = &http.Client{
		Timeout: 120 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 20,
			IdleConnTimeout:     90 * time.Second,
		},
	}
)

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func newMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","service":"llm-gateway"}`))
	})
	mux.HandleFunc("/metrics", handleMetrics)
	mux.HandleFunc("/v1/chat/completions", handleChatCompletions)
	return mux
}

func main() {
	host := envOrDefault("BIND_HOST", "127.0.0.1")
	port := envOrDefault("GATEWAY_PORT", "8090")
	addr := host + ":" + port

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{
		Addr:              addr,
		Handler:           newMux(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("llm-gateway listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func handleMetrics(w http.ResponseWriter, r *http.Request) {
	gRem, gCap := groqLimiter.Remaining()
	oRem, oCap := openrouterLimiter.Remaining()
	orUsed, orLimit := openrouterDaily.Status()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"groq": map[string]any{
			"rpm_remaining":     gRem,
			"rpm_limit":         gCap,
			"requests":          groqStats.Requests.Load(),
			"total_tokens":      groqStats.TotalTokens.Load(),
			"prompt_tokens":     groqStats.PromptTokens.Load(),
			"completion_tokens": groqStats.CompletionTokens.Load(),
			"failovers":         groqStats.Failovers.Load(),
		},
		"openrouter": map[string]any{
			"rpm_remaining":     oRem,
			"rpm_limit":         oCap,
			"daily_used":        orUsed,
			"daily_limit":       orLimit,
			"requests":          openrouterStats.Requests.Load(),
			"total_tokens":      openrouterStats.TotalTokens.Load(),
			"prompt_tokens":     openrouterStats.PromptTokens.Load(),
			"completion_tokens": openrouterStats.CompletionTokens.Load(),
			"failovers":         openrouterStats.Failovers.Load(),
		},
	})
}

func recordUsage(provider string, rawBody []byte) {
	var parsed struct {
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
			TotalTokens      int64 `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		return
	}
	st := groqStats
	if provider == "openrouter" {
		st = openrouterStats
	}
	st.Requests.Add(1)
	st.PromptTokens.Add(parsed.Usage.PromptTokens)
	st.CompletionTokens.Add(parsed.Usage.CompletionTokens)
	st.TotalTokens.Add(parsed.Usage.TotalTokens)
}

func handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 10<<20))
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}

	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	tier, _ := payload["tier"].(string)
	delete(payload, "tier")
	explicitModel, _ := payload["model"].(string)
	stream, _ := payload["stream"].(bool)
	temp, _ := payload["temperature"].(float64)

	if r.Header.Get("X-Disable-Compaction") != "true" {
		maxTok := 0
		if h := r.Header.Get("X-Max-Input-Tokens"); h != "" {
			if v, err := strconv.Atoi(h); err == nil && v > 0 {
				maxTok = v
			}
		}
		compactMessages(payload, tier, maxTok)
	}

	bypassCache := stream || temp > 0.2 || r.Header.Get("X-Bypass-Cache") == "true"
	cKey := ""
	if !bypassCache {
		cKey = cacheKey(tier, explicitModel, payload)
		if cached, ok := getCachedResponse(cKey); ok {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Cache", "HIT")
			_, _ = w.Write(cached)
			return
		}
	}

	providers := []Provider{
		{
			Name:   "groq",
			URL:    "https://api.groq.com/openai/v1/chat/completions",
			APIKey: os.Getenv("GROQ_API_KEY"),
			Model:  envOrDefault("GROQ_MODEL", "openai/gpt-oss-20b"),
		},
		{
			Name:   "openrouter",
			URL:    "https://openrouter.ai/api/v1/chat/completions",
			APIKey: os.Getenv("OPENROUTER_API_KEY"),
			Model:  envOrDefault("OPENROUTER_MODEL", "nvidia/nemotron-3-ultra-550b-a55b:free"),
		},
	}

	if tier == "deep" {
		providers[0], providers[1] = providers[1], providers[0]
	} else if providerHealthScore(providers[1].Name) > providerHealthScore(providers[0].Name) {
		providers[0], providers[1] = providers[1], providers[0]
	}

	for _, p := range providers {
		if p.APIKey == "" {
			continue
		}
		if p.Name == "groq" && !groqLimiter.Allow() {
			log.Printf("rate-limit shield: skipping groq")
			groqStats.Failovers.Add(1)
			continue
		}
		if p.Name == "openrouter" && !openrouterLimiter.Allow() {
			log.Printf("rate-limit shield: skipping openrouter")
			openrouterStats.Failovers.Add(1)
			continue
		}

		if explicitModel == "" {
			payload["model"] = p.Model
		} else {
			payload["model"] = explicitModel
		}
		reqBody, err := json.Marshal(payload)
		if err != nil {
			http.Error(w, "failed to encode request", http.StatusInternalServerError)
			return
		}

		req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, p.URL, bytes.NewReader(reqBody))
		if err != nil {
			log.Printf("hop=llm provider=%s build_req_error=%v", p.Name, err)
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+p.APIKey)

		hopStart := time.Now()

		resp, err := httpClient.Do(req)
		hopDur := time.Since(hopStart)
		if err != nil {
			recordProviderResult(p.Name, false, hopDur)
			log.Printf("hop=llm provider=%s error=%v ttfb_ms=%d", p.Name, err, hopDur.Milliseconds())
			continue
		}
		recordProviderResult(p.Name, resp.StatusCode < 500, hopDur)
		log.Printf("hop=llm provider=%s status=%d ttfb_ms=%d", p.Name, resp.StatusCode, hopDur.Milliseconds())

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusNotFound || resp.StatusCode >= 500 {
			log.Printf("provider %s returned %d, failing over...", p.Name, resp.StatusCode)
			if p.Name == "groq" {
				groqStats.Failovers.Add(1)
			} else {
				openrouterStats.Failovers.Add(1)
			}
			resp.Body.Close()
			continue
		}

		if stream && resp.StatusCode == http.StatusOK {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("Connection", "keep-alive")
			w.Header().Set("X-LLM-Provider", p.Name)
			flusher, canFlush := w.(http.Flusher)
			buf := make([]byte, 4096)
			for {
				n, rerr := resp.Body.Read(buf)
				if n > 0 {
					_, _ = w.Write(buf[:n])
					if canFlush {
						flusher.Flush()
					}
				}
				if rerr != nil {
					break
				}
			}
			resp.Body.Close()
			return
		}

		respBytes, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			log.Printf("provider %s read error: %v, failing over...", p.Name, err)
			if p.Name == "groq" {
				groqStats.Failovers.Add(1)
			} else {
				openrouterStats.Failovers.Add(1)
			}
			continue
		}

		if p.Name == "openrouter" {
			openrouterDaily.Inc()
		}
		recordUsage(p.Name, respBytes)
		if !bypassCache && cKey != "" && resp.StatusCode == http.StatusOK {
			setCachedResponse(cKey, respBytes)
		}

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-LLM-Provider", p.Name)
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(respBytes)
		return
	}

	http.Error(w, "all providers exhausted or unconfigured", http.StatusServiceUnavailable)
}
