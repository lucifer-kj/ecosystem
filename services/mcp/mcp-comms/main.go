package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/smtp"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"ecosystem/pkg/common"
	"github.com/nats-io/nats.go/jetstream"
)

type ContextEnvelope struct {
	TraceID        string `json:"trace_id"`
	WorkspaceID    string `json:"workspace_id"`
	AuthScope      string `json:"auth_scope"`
	Timestamp      string `json:"timestamp"`
	ApprovalToken  string `json:"approval_token"`
	IdempotencyKey string `json:"idempotency_key"`
}

type RPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type ToolCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// ApprovalValidator verifies that an approval_token is present and valid.
type ApprovalValidator interface {
	Validate(ctx context.Context, token string) error
}

type MultiApprovalValidator struct {
	kv           jetstream.KeyValue
	staticSecret string
}

func (v *MultiApprovalValidator) Validate(ctx context.Context, token string) error {
	token = strings.TrimSpace(token)
	if token == "" {
		return errors.New("blocked: ContextEnvelope.approval_token is required")
	}
	if v.staticSecret != "" && subtle.ConstantTimeCompare([]byte(token), []byte(v.staticSecret)) == 1 {
		return nil
	}
	if v.kv != nil {
		entry, err := v.kv.Get(ctx, token)
		if err == nil && len(entry.Value()) > 0 && string(entry.Value()) != "revoked" {
			_ = v.kv.Delete(ctx, token)
			return nil
		}
	}
	return errors.New("blocked: invalid or expired approval_token")
}

// IdempotencyStore prevents duplicate sends for the same idempotency_key.
type IdempotencyStore interface {
	Exists(ctx context.Context, key string) (bool, error)
	Record(ctx context.Context, key, tool, traceID, target string) error
}

// SQLiteIdempotencyStore persists idempotency keys via sqlite3 CLI.
type SQLiteIdempotencyStore struct {
	dbPath string
	mu     sync.Mutex
}

func sqlQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func NewSQLiteIdempotencyStore(dbPath string) (*SQLiteIdempotencyStore, error) {
	if dir := filepath.Dir(dbPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("mkdir %s: %w", dir, err)
		}
	}
	s := &SQLiteIdempotencyStore{dbPath: dbPath}
	schema := `
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
CREATE TABLE IF NOT EXISTS idempotency_log (
	idempotency_key TEXT PRIMARY KEY,
	tool            TEXT NOT NULL,
	trace_id        TEXT NOT NULL,
	target          TEXT NOT NULL,
	created_at      TEXT NOT NULL
);`
	if _, err := s.execSQL(context.Background(), schema); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *SQLiteIdempotencyStore) execSQL(ctx context.Context, sql string) (string, error) {
	cmd := exec.CommandContext(ctx, "sqlite3", s.dbPath, sql)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("sqlite3: %s (%w)", strings.TrimSpace(stderr.String()), err)
	}
	return strings.TrimSpace(stdout.String()), nil
}

func (s *SQLiteIdempotencyStore) Exists(ctx context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := fmt.Sprintf("SELECT 1 FROM idempotency_log WHERE idempotency_key = %s LIMIT 1;", sqlQuote(key))
	out, err := s.execSQL(ctx, q)
	if err != nil {
		return false, err
	}
	return out == "1", nil
}

func (s *SQLiteIdempotencyStore) Record(ctx context.Context, key, tool, traceID, target string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC().Format(time.RFC3339)
	q := fmt.Sprintf(
		"INSERT INTO idempotency_log (idempotency_key, tool, trace_id, target, created_at) VALUES (%s, %s, %s, %s, %s);",
		sqlQuote(key), sqlQuote(tool), sqlQuote(traceID), sqlQuote(target), sqlQuote(now),
	)
	_, err := s.execSQL(ctx, q)
	return err
}

// Sender abstracts outbound email and webhook delivery for testability.
type Sender interface {
	SendEmail(ctx context.Context, to, subject, body string) error
	SendWebhook(ctx context.Context, url string, payload any, headers map[string]string) (int, string, error)
}

type LiveSender struct {
	httpClient *http.Client
}

func (s *LiveSender) SendEmail(_ context.Context, to, subject, body string) error {
	host := os.Getenv("SMTP_HOST")
	port := envOr("SMTP_PORT", "587")
	user := os.Getenv("SMTP_USER")
	pass := os.Getenv("SMTP_PASS")
	from := envOr("SMTP_FROM", user)
	if host == "" || from == "" {
		return errors.New("SMTP_HOST and SMTP_FROM/SMTP_USER must be configured")
	}

	msg := fmt.Sprintf("From: %s\r\nTo: %s\r\nSubject: %s\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n%s",
		from, to, subject, body)
	var auth smtp.Auth
	if user != "" && pass != "" {
		auth = smtp.PlainAuth("", user, pass, host)
	}
	return smtp.SendMail(host+":"+port, auth, from, []string{to}, []byte(msg))
}

func (s *LiveSender) SendWebhook(ctx context.Context, url string, payload any, headers map[string]string) (int, string, error) {
	if !(strings.HasPrefix(url, "http://") || strings.HasPrefix(url, "https://")) {
		return 0, "", errors.New("webhook url must start with http:// or https://")
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, "", fmt.Errorf("marshal payload: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, string(bodyBytes), fmt.Errorf("webhook returned status %d", resp.StatusCode)
	}
	return resp.StatusCode, string(bodyBytes), nil
}

type Server struct {
	approvals ApprovalValidator
	idem      IdempotencyStore
	sender    Sender
}

type baseArgs struct {
	Envelope       *ContextEnvelope `json:"envelope"`
	ApprovalToken  string           `json:"approval_token"`
	IdempotencyKey string           `json:"idempotency_key"`
	TraceID        string           `json:"trace_id"`
}

func extractEnvelope(raw json.RawMessage) (ContextEnvelope, error) {
	var b baseArgs
	if err := json.Unmarshal(raw, &b); err != nil {
		return ContextEnvelope{}, fmt.Errorf("invalid arguments: %w", err)
	}
	var env ContextEnvelope
	if b.Envelope != nil {
		env = *b.Envelope
	}
	if env.ApprovalToken == "" {
		env.ApprovalToken = b.ApprovalToken
	}
	if env.IdempotencyKey == "" {
		env.IdempotencyKey = b.IdempotencyKey
	}
	if env.TraceID == "" {
		env.TraceID = b.TraceID
	}
	if strings.TrimSpace(env.IdempotencyKey) == "" {
		return ContextEnvelope{}, errors.New("blocked: idempotency_key is required")
	}
	return env, nil
}

func (srv *Server) handleToolCall(ctx context.Context, name string, rawArgs json.RawMessage) (any, error) {
	env, err := extractEnvelope(rawArgs)
	if err != nil {
		return nil, err
	}
	if err := srv.approvals.Validate(ctx, env.ApprovalToken); err != nil {
		return nil, err
	}

	exists, err := srv.idem.Exists(ctx, env.IdempotencyKey)
	if err != nil {
		return nil, fmt.Errorf("idempotency check failed: %w", err)
	}
	if exists {
		return nil, fmt.Errorf("duplicate idempotency_key %q: already sent", env.IdempotencyKey)
	}

	switch name {
	case "send_email":
		var args struct {
			To      string `json:"to"`
			Subject string `json:"subject"`
			Body    string `json:"body"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, fmt.Errorf("invalid send_email arguments: %w", err)
		}
		if strings.TrimSpace(args.To) == "" || strings.TrimSpace(args.Subject) == "" || strings.TrimSpace(args.Body) == "" {
			return nil, errors.New("to, subject, and body are required")
		}
		if err := srv.sender.SendEmail(ctx, args.To, args.Subject, args.Body); err != nil {
			return nil, err
		}
		if err := srv.idem.Record(ctx, env.IdempotencyKey, name, env.TraceID, args.To); err != nil {
			return nil, fmt.Errorf("record idempotency_key: %w", err)
		}
		return map[string]any{
			"status":          "sent",
			"tool":            name,
			"to":              args.To,
			"idempotency_key": env.IdempotencyKey,
			"trace_id":        env.TraceID,
		}, nil

	case "send_webhook":
		var args struct {
			URL     string            `json:"url"`
			Payload any               `json:"payload"`
			Headers map[string]string `json:"headers"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, fmt.Errorf("invalid send_webhook arguments: %w", err)
		}
		if strings.TrimSpace(args.URL) == "" {
			return nil, errors.New("url is required")
		}
		status, respBody, err := srv.sender.SendWebhook(ctx, args.URL, args.Payload, args.Headers)
		if err != nil {
			return nil, err
		}
		if err := srv.idem.Record(ctx, env.IdempotencyKey, name, env.TraceID, args.URL); err != nil {
			return nil, fmt.Errorf("record idempotency_key: %w", err)
		}
		return map[string]any{
			"status":          "sent",
			"tool":            name,
			"url":             args.URL,
			"http_status":     status,
			"response":        respBody,
			"idempotency_key": env.IdempotencyKey,
			"trace_id":        env.TraceID,
		}, nil

	default:
		return nil, fmt.Errorf("unknown tool: %s", name)
	}
}

func (srv *Server) handleRPC(ctx context.Context, req RPCRequest) map[string]any {
	id := req.ID
	switch req.Method {
	case "initialize":
		return map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"result": map[string]any{
				"protocolVersion": "2024-11-05",
				"serverInfo":      map[string]any{"name": "mcp-comms", "version": "0.1.0"},
				"capabilities":    map[string]any{"tools": map[string]any{}},
			},
		}
	case "tools/list":
		return map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"result": map[string]any{
				"tools": []map[string]any{
					{
						"name":        "send_email",
						"description": "Send an outbound email (requires valid ContextEnvelope.approval_token and idempotency_key)",
						"inputSchema": map[string]any{
							"type":     "object",
							"required": []string{"to", "subject", "body", "envelope"},
						},
					},
					{
						"name":        "send_webhook",
						"description": "Send an outbound JSON webhook POST (requires valid ContextEnvelope.approval_token and idempotency_key)",
						"inputSchema": map[string]any{
							"type":     "object",
							"required": []string{"url", "payload", "envelope"},
						},
					},
				},
			},
		}
	case "tools/call":
		var p ToolCallParams
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return map[string]any{
				"jsonrpc": "2.0",
				"id":      id,
				"error":   map[string]any{"code": -32602, "message": err.Error()},
			}
		}
		val, err := srv.handleToolCall(ctx, p.Name, p.Arguments)
		if err != nil {
			return map[string]any{
				"jsonrpc": "2.0",
				"id":      id,
				"error":   map[string]any{"code": -32000, "message": err.Error()},
			}
		}
		text, _ := json.Marshal(val)
		return map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"result": map[string]any{
				"content": []map[string]any{{"type": "text", "text": string(text)}},
			},
		}
	default:
		return map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"error":   map[string]any{"code": -32601, "message": "method not found: " + req.Method},
		}
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx := context.Background()

	dbPath := envOr("MCP_COMMS_DB_PATH", "/var/lib/ecosystem/comms_idempotency.db")
	store, err := NewSQLiteIdempotencyStore(dbPath)
	if err != nil {
		logger.Error("init sqlite idempotency store failed", "err", err)
		os.Exit(1)
	}

	var approvalsKV jetstream.KeyValue
	if nc, err := common.ConnectNATS(ctx, "mcp-comms"); err == nil {
		defer nc.Close()
		if err := nc.BootstrapStreams(ctx); err == nil {
			approvalsKV, _ = nc.JS.KeyValue(ctx, "approvals")
		}
	} else {
		logger.Warn("nats unavailable, falling back to MCP_COMMS_APPROVAL_TOKEN only", "err", err)
	}

	srv := &Server{
		approvals: &MultiApprovalValidator{
			kv:           approvalsKV,
			staticSecret: os.Getenv("MCP_COMMS_APPROVAL_TOKEN"),
		},
		idem:   store,
		sender: &LiveSender{httpClient: &http.Client{Timeout: 10 * time.Second}},
	}

	host := envOr("BIND_HOST", "127.0.0.1")
	port := envOr("MCP_COMMS_PORT", "8095")
	addr := host + ":" + port
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","service":"mcp-comms"}`))
	})
	mcpHandler := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req RPCRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"error":   map[string]any{"code": -32700, "message": err.Error()},
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(srv.handleRPC(r.Context(), req))
	}
	mux.HandleFunc("/mcp", mcpHandler)
	mux.HandleFunc("/", mcpHandler)

	logger.Info("mcp-comms listening", "addr", addr, "db", dbPath)
	if err := http.ListenAndServe(addr, mux); err != nil {
		logger.Error("http server failed", "err", err)
		os.Exit(1)
	}
}
