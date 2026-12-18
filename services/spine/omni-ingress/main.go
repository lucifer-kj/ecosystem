package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	ecosystemv1 "ecosystem/contracts/gen/go/ecosystem/v1"
	"ecosystem/pkg/common"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type ContextEnvelope struct {
	TraceID        string `json:"trace_id"`
	WorkspaceID    string `json:"workspace_id"`
	AuthScope      string `json:"auth_scope"`
	IdempotencyKey string `json:"idempotency_key"`
	Timestamp      string `json:"timestamp"`
	Channel        string `json:"channel"`
	SenderID       string `json:"sender_id"`
	ChatID         string `json:"chat_id,omitempty"`
	Text           string `json:"text"`
	Tier           string `json:"tier,omitempty"`
}

type IngestRequest struct {
	WorkspaceID    string `json:"workspace_id"`
	AuthScope      string `json:"auth_scope"`
	IdempotencyKey string `json:"idempotency_key"`
	Channel        string `json:"channel"`
	SenderID       string `json:"sender_id"`
	ChatID         string `json:"chat_id"`
	Text           string `json:"text"`
	Tier           string `json:"tier"`
	Target         string `json:"target,omitempty"`
}

func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

type Ingress struct {
	log     *slog.Logger
	nc      *common.NATSClient
	idemp   jetstream.KeyValue
	results jetstream.KeyValue
}

func (in *Ingress) dispatch(ctx context.Context, req IngestRequest) (ContextEnvelope, bool, error) {
	if req.WorkspaceID == "" {
		req.WorkspaceID = "personal"
	}
	if req.AuthScope == "" {
		req.AuthScope = "standard"
	}
	if req.Channel == "" {
		req.Channel = "http"
	}
	if req.SenderID == "" {
		req.SenderID = "cli"
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = newUUID()
	}

	// Deduplicate via JetStream idempotency KV bucket
	if _, err := in.idemp.Create(ctx, req.IdempotencyKey, []byte("1")); err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return ContextEnvelope{}, true, nil
		}
		return ContextEnvelope{}, false, fmt.Errorf("idempotency kv: %w", err)
	}

	env := ContextEnvelope{
		TraceID:        newUUID(),
		WorkspaceID:    req.WorkspaceID,
		AuthScope:      req.AuthScope,
		IdempotencyKey: req.IdempotencyKey,
		Timestamp:      time.Now().UTC().Format(time.RFC3339),
		Channel:        req.Channel,
		SenderID:       req.SenderID,
		ChatID:         req.ChatID,
		Text:           req.Text,
		Tier:           req.Tier,
	}

	protoEnv := &ecosystemv1.ContextEnvelope{
		TraceId:        env.TraceID,
		WorkspaceId:    env.WorkspaceID,
		AuthScope:      ecosystemv1.ParseAuthScope(env.AuthScope),
		IdempotencyKey: env.IdempotencyKey,
		Timestamp:      env.Timestamp,
		Channel:        env.Channel,
		SenderId:       env.SenderID,
		ChatId:         env.ChatID,
		Text:           env.Text,
		Tier:           env.Tier,
	}
	subject := "jobs.dispatch.agent-forger"
	if req.Target == "agent-query" || req.Target == "query" {
		subject = "jobs.dispatch.query"
	}
	if err := in.nc.PublishProto(ctx, subject, protoEnv); err != nil {
		return env, false, fmt.Errorf("publish job: %w", err)
	}
	_ = in.nc.PublishProto(ctx, "events.ingress.received", protoEnv)

	in.log.Info("dispatched envelope", "trace_id", env.TraceID, "channel", env.Channel, "workspace_id", env.WorkspaceID)
	return env, false, nil
}

func (in *Ingress) handleIngest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req IngestRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		http.Error(w, "text is required", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	env, dup, err := in.dispatch(r.Context(), req)
	if err != nil {
		in.log.Error("dispatch failed", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if dup {
		_, _ = w.Write([]byte(`{"status":"duplicate"}`))
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":   "queued",
		"trace_id": env.TraceID,
	})
}

func (in *Ingress) handleResult(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	traceID := strings.TrimSpace(r.URL.Query().Get("trace_id"))
	if traceID == "" {
		http.Error(w, "trace_id is required", http.StatusBadRequest)
		return
	}
	entry, err := in.results.Get(r.Context(), traceID)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"status":"pending"}`))
			return
		}
		in.log.Error("results kv get failed", "trace_id", traceID, "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(entry.Value())
}

func runTelegramPoller(ctx context.Context, in *Ingress, token string) {
	client := &http.Client{
		Timeout: 35 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        20,
			MaxIdleConnsPerHost: 10,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	baseURL := "https://api.telegram.org/bot" + token
	offset := int64(0)

	// Subscribe to agent replies to forward back to Telegram
	if _, err := in.nc.Conn.Subscribe("events.agent.reply", func(msg *nats.Msg) {
		var reply ecosystemv1.AgentReplyEvent
		if err := common.UnmarshalProto(msg.Data, &reply); err != nil || reply.Envelope == nil {
			return
		}
		if reply.Envelope.Channel != "telegram" || reply.Envelope.ChatId == "" {
			return
		}
		body, err := json.Marshal(map[string]string{
			"chat_id": reply.Envelope.ChatId,
			"text":    reply.Reply,
		})
		if err != nil {
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/sendMessage", bytes.NewReader(body))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}); err != nil {
		in.log.Warn("telegram reply subscribe failed", "err", err)
	}

	in.log.Info("telegram poller active")
	backoff := time.NewTimer(3 * time.Second)
	backoff.Stop()
	defer backoff.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		url := fmt.Sprintf("%s/getUpdates?timeout=25&offset=%d", baseURL, offset)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			in.log.Warn("telegram getUpdates request build failed", "err", err)
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			backoff.Reset(3 * time.Second)
			select {
			case <-ctx.Done():
				return
			case <-backoff.C:
			}
			continue
		}
		var updates struct {
			OK     bool `json:"ok"`
			Result []struct {
				UpdateID int64 `json:"update_id"`
				Message  *struct {
					MessageID int64  `json:"message_id"`
					Text      string `json:"text"`
					Caption   string `json:"caption"`
					Document  *struct {
						FileID   string `json:"file_id"`
						FileName string `json:"file_name"`
					} `json:"document"`
					Photo []struct {
						FileID string `json:"file_id"`
					} `json:"photo"`
					Chat      struct {
						ID int64 `json:"id"`
					} `json:"chat"`
					From struct {
						ID int64 `json:"id"`
					} `json:"from"`
				} `json:"message"`
			} `json:"result"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&updates)
		resp.Body.Close()
		for _, u := range updates.Result {
			offset = u.UpdateID + 1
			if u.Message == nil {
				continue
			}
			chatIDStr := strconv.FormatInt(u.Message.Chat.ID, 10)
			if u.Message.Document != nil || len(u.Message.Photo) > 0 {
				fileID := ""
				origName := "telegram-upload.bin"
				if u.Message.Document != nil {
					fileID = u.Message.Document.FileID
					if u.Message.Document.FileName != "" {
						origName = u.Message.Document.FileName
					}
				} else if len(u.Message.Photo) > 0 {
					fileID = u.Message.Photo[len(u.Message.Photo)-1].FileID
					origName = fmt.Sprintf("photo-%d.jpg", u.Message.MessageID)
				}
				if savedName, err := downloadTelegramFile(ctx, client, token, fileID, origName); err == nil {
					sendTelegramText(client, baseURL, chatIDStr, "Saved file: "+savedName+" (workspace: personal)")
				} else {
					sendTelegramText(client, baseURL, chatIDStr, "File download failed: "+err.Error())
				}
				if strings.TrimSpace(u.Message.Caption) == "" && strings.TrimSpace(u.Message.Text) == "" {
					continue
				}
			}
			txt := strings.TrimSpace(u.Message.Text)
			if txt == "" {
				txt = strings.TrimSpace(u.Message.Caption)
			}
			if txt == "" {
				continue
			}
			if strings.HasPrefix(txt, "/approve") {
				tok := strings.TrimSpace(strings.TrimPrefix(txt, "/approve"))
				if tok == "" {
					tok = "apr_" + newUUID()[:12]
				}
				if kv, err := in.nc.JS.KeyValue(ctx, "approvals"); err == nil {
					_, _ = kv.Put(ctx, tok, []byte("telegram:"+strconv.FormatInt(u.Message.From.ID, 10)))
					sendTelegramText(client, baseURL, chatIDStr, "Approved token: "+tok)
				}
				continue
			}
			saveTelegramSession(ctx, chatIDStr, "user", txt)
			_, _, _ = in.dispatch(ctx, IngestRequest{
				WorkspaceID:    "personal",
				AuthScope:      "standard",
				IdempotencyKey: fmt.Sprintf("tg-%d", u.UpdateID),
				Channel:        "telegram",
				SenderID:       strconv.FormatInt(u.Message.From.ID, 10),
				ChatID:         chatIDStr,
				Text:           txt,
			})
		}
	}
}

func main() {
	logger := common.NewLogger("omni-ingress")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	nc, err := common.ConnectNATS(ctx, "omni-ingress")
	if err != nil {
		logger.Error("nats connect failed", "err", err)
		os.Exit(1)
	}
	defer nc.Conn.Close()

	if err := nc.BootstrapStreams(ctx); err != nil {
		logger.Error("bootstrap streams failed", "err", err)
		os.Exit(1)
	}
	idemp, err := nc.JS.KeyValue(ctx, "idempotency")
	if err != nil {
		logger.Error("open idempotency kv failed", "err", err)
		os.Exit(1)
	}
	resultsKV, err := nc.JS.KeyValue(ctx, "results")
	if err != nil {
		logger.Error("open results kv failed", "err", err)
		os.Exit(1)
	}

	in := &Ingress{log: logger, nc: nc, idemp: idemp, results: resultsKV}

	// Durable JetStream consumer for sentinel alerts and daily briefs
	alertChatID := os.Getenv("TELEGRAM_ALERT_CHAT_ID")
	tgToken := os.Getenv("TELEGRAM_BOT_TOKEN")
	alertClient := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        20,
			MaxIdleConnsPerHost: 10,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	sendAlert := func(text string) {
		if tgToken == "" || alertChatID == "" {
			return
		}
		body, err := json.Marshal(map[string]string{"chat_id": alertChatID, "text": text})
		if err != nil {
			return
		}
		if resp, err := alertClient.Post("https://api.telegram.org/bot"+tgToken+"/sendMessage", "application/json", bytes.NewReader(body)); err == nil {
			resp.Body.Close()
		}
	}
	if evCons, err := nc.JS.CreateOrUpdateConsumer(ctx, "EVENTS", jetstream.ConsumerConfig{
		Durable:        "omni-ingress-events",
		FilterSubjects: []string{"events.sentinel.alert", "events.brief.daily"},
		AckPolicy:      jetstream.AckExplicitPolicy,
	}); err == nil {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				msgs, err := evCons.Fetch(4, jetstream.FetchMaxWait(2*time.Second))
				if err != nil {
					continue
				}
				for msg := range msgs.Messages() {
					switch msg.Subject() {
					case "events.sentinel.alert":
						var alert ecosystemv1.SentinelAlertEvent
						if err := common.UnmarshalProto(msg.Data(), &alert); err == nil {
							logger.Warn("sentinel alert", "target", alert.Target, "url", alert.Url, "status", alert.StatusCode, "summary", alert.Summary)
							sendAlert(fmt.Sprintf("[SENTINEL ALERT] %s (%s): %s", alert.Target, alert.Url, alert.Summary))
						}
					case "events.brief.daily":
						var brief ecosystemv1.DailyBriefEvent
						if err := common.UnmarshalProto(msg.Data(), &brief); err == nil {
							logger.Info("daily brief received", "bullets", len(brief.Bullets), "scope_flags", len(brief.ScopeCreepFlags))
							sendAlert("[DAILY BRIEF]\n" + strings.Join(brief.Bullets, "\n"))
						}
					}
					_ = msg.Ack()
				}
			}
		}()
	} else {
		logger.Warn("failed to create durable EVENTS consumer", "err", err)
	}

	if tgToken != "" {
		go runTelegramPoller(ctx, in, tgToken)
		if alertChatID != "" {
			if _, err := nc.Conn.Subscribe("events.forger.draft", func(m *nats.Msg) {
				var evt struct {
					DocID string `json:"doc_id"`
					Title string `json:"title"`
				}
				_ = json.Unmarshal(m.Data, &evt)
				msg := "New draft strategy: " + evt.DocID
				if evt.Title != "" {
					msg += " (" + evt.Title + ")"
				}
				sendTelegramText(alertClient, "https://api.telegram.org/bot"+tgToken, alertChatID, msg)
			}); err != nil {
				logger.Warn("events.forger.draft subscribe failed", "err", err)
			}
		}
	} else {
		logger.Info("TELEGRAM_BOT_TOKEN not set; HTTP /ingest active, Telegram polling disabled")
	}

	host := envOrDefault("BIND_HOST", "127.0.0.1")
	port := envOrDefault("INGRESS_PORT", "8091")
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","service":"omni-ingress"}`))
	})
	mux.HandleFunc("/ingest", in.handleIngest)
	mux.HandleFunc("/result", in.handleResult)
	mux.HandleFunc("/upload", handleUpload)
	mux.HandleFunc("/files", handleFiles)
	mux.HandleFunc("/progress", handleProgress)
	mux.HandleFunc("/published/", handlePublished)

	_, _ = nc.Conn.Subscribe("events.progress.*", func(m *nats.Msg) {
		tid := strings.TrimPrefix(m.Subject, "events.progress.")
		if tid != "" {
			appendProgress(tid, string(m.Data))
		}
	})
	mux.HandleFunc("/approve", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Token string `json:"token"`
		}
		_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req)
		tok := strings.TrimSpace(req.Token)
		if tok == "" {
			tok = "apr_" + newUUID()[:12]
		}
		kv, err := nc.JS.KeyValue(r.Context(), "approvals")
		if err != nil {
			logger.Error("open approvals kv failed", "err", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		if _, err := kv.Put(r.Context(), tok, []byte("http:"+time.Now().UTC().Format(time.RFC3339))); err != nil {
			logger.Error("put approval token failed", "err", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "approved", "approval_token": tok})
	})

	srv := &http.Server{Addr: host + ":" + port, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	logger.Info("omni-ingress listening", "port", port)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("http server error", "err", err)
		os.Exit(1)
	}
}

var (
	reValidWS       = regexp.MustCompile(`^[a-z0-9_-]+$`)
	reSafeFilename  = regexp.MustCompile(`[^a-zA-Z0-9._-]+`)
)

func uploadsBaseDir() string {
	return envOrDefault("UPLOADS_DIR", "/var/lib/ecosystem/uploads")
}

func sanitizeFilename(name string) string {
	base := filepath.Base(strings.ReplaceAll(name, "\\", "/"))
	base = reSafeFilename.ReplaceAllString(base, "_")
	base = strings.TrimLeft(base, ".")
	if base == "" || base == "." || base == ".." {
		return fmt.Sprintf("upload-%d.bin", time.Now().Unix())
	}
	return base
}

func handleUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 25<<20)
	if err := r.ParseMultipartForm(25 << 20); err != nil {
		http.Error(w, "invalid multipart form or >25MB", http.StatusBadRequest)
		return
	}
	ws := strings.TrimSpace(r.FormValue("workspace_id"))
	if ws == "" {
		ws = "personal"
	}
	if !reValidWS.MatchString(ws) {
		http.Error(w, "invalid workspace_id", http.StatusBadRequest)
		return
	}
	f, hdr, err := r.FormFile("file")
	if err != nil {
		http.Error(w, "missing file field", http.StatusBadRequest)
		return
	}
	defer f.Close()

	fname := sanitizeFilename(hdr.Filename)
	dir := filepath.Join(uploadsBaseDir(), ws)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		http.Error(w, "mkdir failed", http.StatusInternalServerError)
		return
	}
	dstPath := filepath.Join(dir, fname)
	data, err := io.ReadAll(io.LimitReader(f, 25<<20))
	if err != nil {
		http.Error(w, "read upload failed", http.StatusBadRequest)
		return
	}
	if err := os.WriteFile(dstPath, data, 0o644); err != nil {
		http.Error(w, "write upload failed", http.StatusInternalServerError)
		return
	}
	sum := sha256.Sum256(data)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":       "ok",
		"workspace_id": ws,
		"filename":     fname,
		"path":         dstPath,
		"bytes":        len(data),
		"sha256":       hex.EncodeToString(sum[:]),
	})
}

func handleFiles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ws := strings.TrimSpace(r.URL.Query().Get("workspace_id"))
	if ws == "" {
		ws = "personal"
	}
	base := uploadsBaseDir()
	var workspaces []string
	if ws == "all" {
		entries, _ := os.ReadDir(base)
		for _, e := range entries {
			if e.IsDir() {
				workspaces = append(workspaces, e.Name())
			}
		}
	} else if reValidWS.MatchString(ws) {
		workspaces = []string{ws}
	} else {
		http.Error(w, "invalid workspace_id", http.StatusBadRequest)
		return
	}

	type fileInfo struct {
		WorkspaceID string `json:"workspace_id"`
		Filename    string `json:"filename"`
		Path        string `json:"path"`
		Bytes       int64  `json:"bytes"`
		ModifiedAt  string `json:"modified_at"`
	}
	files := []fileInfo{}
	for _, wsid := range workspaces {
		dir := filepath.Join(base, wsid)
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			info, err := e.Info()
			if err != nil {
				continue
			}
			files = append(files, fileInfo{
				WorkspaceID: wsid,
				Filename:    e.Name(),
				Path:        filepath.Join(dir, e.Name()),
				Bytes:       info.Size(),
				ModifiedAt:  info.ModTime().UTC().Format(time.RFC3339),
			})
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"files": files})
}

func sendTelegramText(client *http.Client, baseURL, chatID, text string) {
	body, _ := json.Marshal(map[string]string{"chat_id": chatID, "text": text})
	if r, err := client.Post(baseURL+"/sendMessage", "application/json", bytes.NewReader(body)); err == nil {
		r.Body.Close()
	}
}

func downloadTelegramFile(ctx context.Context, client *http.Client, token, fileID, origName string) (string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("https://api.telegram.org/bot%s/getFile?file_id=%s", token, fileID), nil)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var gf struct {
		OK     bool `json:"ok"`
		Result struct {
			FilePath string `json:"file_path"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&gf); err != nil || !gf.OK || gf.Result.FilePath == "" {
		return "", fmt.Errorf("getFile failed")
	}
	dlReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("https://api.telegram.org/file/bot%s/%s", token, gf.Result.FilePath), nil)
	dlResp, err := client.Do(dlReq)
	if err != nil {
		return "", err
	}
	defer dlResp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(dlResp.Body, 25<<20))
	if err != nil {
		return "", err
	}
	fname := sanitizeFilename(origName)
	dir := filepath.Join(uploadsBaseDir(), "personal")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dir, fname), data, 0o644); err != nil {
		return "", err
	}
	return fname, nil
}

func saveTelegramSession(ctx context.Context, chatID, role, text string) {
	vaultURL := envOrDefault("VAULT_URL", "http://127.0.0.1:8092")
	msgs, _ := json.Marshal([]map[string]string{{"role": role, "content": text}})
	payload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "session_save",
			"arguments": map[string]any{
				"session_id":    "tg:" + chatID,
				"workspace_id":  "personal",
				"channel":       "telegram",
				"title":         "Telegram " + chatID,
				"messages_json": string(msgs),
			},
		},
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, vaultURL, bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	if resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req); err == nil {
		resp.Body.Close()
	}
}

var (
	progressMu    sync.Mutex
	progressStore = map[string][]string{}
)

func appendProgress(traceID, line string) {
	progressMu.Lock()
	defer progressMu.Unlock()
	lines := append(progressStore[traceID], line)
	if len(lines) > 30 {
		lines = lines[len(lines)-30:]
	}
	progressStore[traceID] = lines
}

func handleProgress(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tid := strings.TrimSpace(r.URL.Query().Get("trace_id"))
	progressMu.Lock()
	lines := append([]string(nil), progressStore[tid]...)
	progressMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"trace_id": tid, "lines": lines})
}

func handlePublished(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	fname := sanitizeFilename(strings.TrimPrefix(r.URL.Path, "/published/"))
	pubDir := envOrDefault("PUBLISHED_DIR", "/var/lib/ecosystem/published")
	full := filepath.Join(pubDir, fname)
	data, err := os.ReadFile(full)
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if strings.HasSuffix(strings.ToLower(fname), ".pdf") {
		w.Header().Set("Content-Type", "application/pdf")
	}
	w.Header().Set("Content-Disposition", "attachment; filename=\""+fname+"\"")
	_, _ = w.Write(data)
}
