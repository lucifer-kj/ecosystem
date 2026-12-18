package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

type memIdemStore struct {
	mu   sync.Mutex
	keys map[string]bool
}

func newMemIdemStore() *memIdemStore {
	return &memIdemStore{keys: make(map[string]bool)}
}

func (m *memIdemStore) Exists(_ context.Context, key string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.keys[key], nil
}

func (m *memIdemStore) Record(_ context.Context, key, _, _, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.keys[key] = true
	return nil
}

type mockSender struct {
	emails   int
	failNext bool
	live     *LiveSender
}

func (m *mockSender) SendEmail(_ context.Context, _, _, _ string) error {
	if m.failNext {
		m.failNext = false
		return errors.New("smtp error")
	}
	m.emails++
	return nil
}

func (m *mockSender) SendWebhook(ctx context.Context, url string, payload any, headers map[string]string) (int, string, error) {
	return m.live.SendWebhook(ctx, url, payload, headers)
}

func TestHardBlocksWithoutValidApprovalToken(t *testing.T) {
	srv := &Server{
		approvals: &MultiApprovalValidator{staticSecret: "secret-approve-123"},
		idem:      newMemIdemStore(),
		sender:    &mockSender{live: &LiveSender{httpClient: http.DefaultClient}},
	}

	// Missing approval_token
	argsMissing, _ := json.Marshal(map[string]any{
		"to":      "user@example.com",
		"subject": "hi",
		"body":    "hello",
		"envelope": map[string]any{
			"trace_id":        "t-1",
			"idempotency_key": "k-1",
		},
	})
	if _, err := srv.handleToolCall(context.Background(), "send_email", argsMissing); err == nil {
		t.Fatal("expected error when approval_token is missing")
	}

	// Wrong approval_token
	argsWrong, _ := json.Marshal(map[string]any{
		"to":      "user@example.com",
		"subject": "hi",
		"body":    "hello",
		"envelope": map[string]any{
			"trace_id":        "t-1",
			"idempotency_key": "k-1",
			"approval_token":  "wrong-token",
		},
	})
	if _, err := srv.handleToolCall(context.Background(), "send_email", argsWrong); err == nil {
		t.Fatal("expected error when approval_token is invalid")
	}
}

func TestIdempotencyPreventsDuplicateSendAndAllowsRetryOnFailure(t *testing.T) {
	sender := &mockSender{failNext: true, live: &LiveSender{httpClient: http.DefaultClient}}
	srv := &Server{
		approvals: &MultiApprovalValidator{staticSecret: "secret-approve-123"},
		idem:      newMemIdemStore(),
		sender:    sender,
	}

	args, _ := json.Marshal(map[string]any{
		"to":      "user@example.com",
		"subject": "hi",
		"body":    "hello",
		"envelope": map[string]any{
			"trace_id":        "t-1",
			"idempotency_key": "k-dup",
			"approval_token":  "secret-approve-123",
		},
	})

	// First attempt fails -> should not record idempotency key
	if _, err := srv.handleToolCall(context.Background(), "send_email", args); err == nil {
		t.Fatal("expected smtp error on first attempt")
	}

	// Retry succeeds
	if _, err := srv.handleToolCall(context.Background(), "send_email", args); err != nil {
		t.Fatalf("expected retry to succeed, got: %v", err)
	}
	if sender.emails != 1 {
		t.Fatalf("expected 1 email sent, got %d", sender.emails)
	}

	// Duplicate send blocked
	if _, err := srv.handleToolCall(context.Background(), "send_email", args); err == nil {
		t.Fatal("expected duplicate idempotency_key to be blocked")
	}
	if sender.emails != 1 {
		t.Fatalf("expected still 1 email sent, got %d", sender.emails)
	}
}

func TestSendWebhookEndToEnd(t *testing.T) {
	var received bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer ts.Close()

	srv := &Server{
		approvals: &MultiApprovalValidator{staticSecret: "secret-approve-123"},
		idem:      newMemIdemStore(),
		sender:    &mockSender{live: &LiveSender{httpClient: ts.Client()}},
	}

	args, _ := json.Marshal(map[string]any{
		"url":     ts.URL,
		"payload": map[string]any{"event": "deploy"},
		"envelope": map[string]any{
			"trace_id":        "t-wh",
			"idempotency_key": "k-wh-1",
			"approval_token":  "secret-approve-123",
		},
	})

	res, err := srv.handleToolCall(context.Background(), "send_webhook", args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !received {
		t.Fatal("expected webhook server to receive request")
	}
	m := res.(map[string]any)
	if m["http_status"] != 200 || m["status"] != "sent" {
		t.Fatalf("unexpected result: %+v", m)
	}
}
