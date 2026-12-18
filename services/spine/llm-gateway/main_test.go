package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthAndMetrics(t *testing.T) {
	mux := newMux()

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "llm-gateway") {
		t.Fatalf("unexpected health body: %s", rec.Body.String())
	}

	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	mux.ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", mRec.Code)
	}
	var payload map[string]map[string]any
	if err := json.Unmarshal(mRec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("invalid metrics json: %v", err)
	}
	if payload["groq"]["rpm_limit"] != float64(25) {
		t.Fatalf("expected groq rpm_limit 25, got %v", payload["groq"]["rpm_limit"])
	}
	if payload["openrouter"]["daily_limit"] != float64(50) {
		t.Fatalf("expected openrouter daily_limit 50, got %v", payload["openrouter"]["daily_limit"])
	}
}

func TestChatCompletionsValidation(t *testing.T) {
	mux := newMux()

	getReq := httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil)
	getRec := httptest.NewRecorder()
	mux.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", getRec.Code)
	}

	badReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{bad"))
	badRec := httptest.NewRecorder()
	mux.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", badRec.Code)
	}
}

func TestRateLimiterCaps(t *testing.T) {
	rl := NewRateLimiter(2)
	if !rl.Allow() || !rl.Allow() {
		t.Fatal("expected first 2 requests to be allowed")
	}
	if rl.Allow() {
		t.Fatal("expected 3rd request to be rate-limited")
	}
}
