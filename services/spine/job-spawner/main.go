package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	ecosystemv1 "ecosystem/contracts/gen/go/ecosystem/v1"
	"ecosystem/pkg/common"
	"github.com/nats-io/nats.go/jetstream"
)

type WorkerSpec struct {
	Name      string
	Cmd       []string
	MemoryMax string
	Timeout   time.Duration
}

func defaultWorkers() map[string]WorkerSpec {
	return map[string]WorkerSpec{
		"worker-netsec": {
			Name:      "worker-netsec",
			Cmd:       []string{"/opt/ecosystem/bin/worker-netsec"},
			MemoryMax: "128M",
			Timeout:   40 * time.Second,
		},
		"worker-browser": {
			Name:      "worker-browser",
			Cmd:       []string{"/opt/ecosystem/workers/worker-browser/.venv/bin/python", "/opt/ecosystem/workers/worker-browser/main.py"},
			MemoryMax: "128M",
			Timeout:   35 * time.Second,
		},
		"worker-data": {
			Name:      "worker-data",
			Cmd:       []string{"/opt/ecosystem/workers/worker-data/.venv/bin/python", "/opt/ecosystem/workers/worker-data/main.py"},
			MemoryMax: "512M",
			Timeout:   45 * time.Second,
		},
		"worker-publish": {
			Name:      "worker-publish",
			Cmd:       []string{"/opt/ecosystem/bin/worker-publish"},
			MemoryMax: "64M",
			Timeout:   15 * time.Second,
		},
		"worker-sandbox": {
			Name:      "worker-sandbox",
			Cmd:       []string{"/opt/ecosystem/bin/worker-sandbox"},
			MemoryMax: "256M",
			Timeout:   30 * time.Second,
		},
		"worker-sync": {
			Name:      "worker-sync",
			Cmd:       []string{"/opt/ecosystem/bin/worker-sync"},
			MemoryMax: "128M",
			Timeout:   60 * time.Second,
		},
		"worker-docs": {
			Name:      "worker-docs",
			Cmd:       []string{"/opt/ecosystem/bin/worker-docs"},
			MemoryMax: "64M",
			Timeout:   20 * time.Second,
		},
		"worker-ast": {
			Name:      "worker-ast",
			Cmd:       []string{"/opt/ecosystem/bin/worker-ast"},
			MemoryMax: "64M",
			Timeout:   15 * time.Second,
		},
		"worker-artifact": {
			Name:      "worker-artifact",
			Cmd:       []string{"/opt/ecosystem/bin/worker-artifact"},
			MemoryMax: "128M",
			Timeout:   30 * time.Second,
		},
	}
}

func defaultFilterSubjects() []string {
	return []string{
		"jobs.dispatch.worker-netsec",
		"jobs.dispatch.worker-browser",
		"jobs.dispatch.worker-data",
		"jobs.dispatch.worker-publish",
		"jobs.dispatch.worker-sandbox",
		"jobs.dispatch.worker-sync",
		"jobs.dispatch.worker-docs",
		"jobs.dispatch.worker-ast",
		"jobs.dispatch.worker-artifact",
	}
}

func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func hasSystemdRun() bool {
	if os.Getenv("USE_SYSTEMD_RUN") == "0" {
		return false
	}
	if os.Geteuid() != 0 {
		return false
	}
	_, err := os.Stat("/usr/bin/systemd-run")
	return err == nil
}

func buildCommand(ctx context.Context, spec WorkerSpec, useSystemd bool) *exec.Cmd {
	if useSystemd {
		args := []string{
			"--scope", "--quiet",
			"-p", "MemoryMax=" + spec.MemoryMax,
			"-p", "CPUQuota=80%",
			"--",
		}
		args = append(args, spec.Cmd...)
		return exec.CommandContext(ctx, "/usr/bin/systemd-run", args...)
	}
	return exec.CommandContext(ctx, spec.Cmd[0], spec.Cmd[1:]...)
}

type Spawner struct {
	log        *slog.Logger
	nc         *common.NATSClient
	results    jetstream.KeyValue
	workers    map[string]WorkerSpec
	sem        chan struct{}
	useSystemd bool
	active     atomic.Int64
	completed  atomic.Int64
	failed     atomic.Int64
	maxConc    int
}

func (s *Spawner) runWorker(ctx context.Context, workerName string, payload []byte) ([]byte, error) {
	spec, ok := s.workers[workerName]
	if !ok {
		return nil, fmt.Errorf("unknown worker: %s", workerName)
	}

	s.sem <- struct{}{}
	s.active.Add(1)
	defer func() {
		s.active.Add(-1)
		<-s.sem
	}()

	runCtx, cancel := context.WithTimeout(ctx, spec.Timeout)
	defer cancel()

	cmd := buildCommand(runCtx, spec, s.useSystemd)
	cmd.Stdin = bytes.NewReader(payload)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		s.failed.Add(1)
		errMsg := strings.TrimSpace(stderr.String())
		if errMsg == "" {
			errMsg = err.Error()
		}
		return nil, fmt.Errorf("%s failed: %s", workerName, errMsg)
	}

	s.completed.Add(1)
	return bytes.TrimSpace(stdout.Bytes()), nil
}

func workerFromSubject(subject string) string {
	return strings.TrimPrefix(subject, "jobs.dispatch.")
}

func (s *Spawner) handleMsg(ctx context.Context, msg jetstream.Msg) {
	workerName := workerFromSubject(msg.Subject())
	var jobReq ecosystemv1.WorkerJobRequest
	if err := common.UnmarshalProto(msg.Data(), &jobReq); err != nil {
		s.log.Error("invalid proto WorkerJobRequest", "worker", workerName, "err", err)
		_ = msg.Ack()
		return
	}
	env := jobReq.Envelope
	if env == nil {
		env = &ecosystemv1.ContextEnvelope{TraceId: newUUID()}
	} else if env.TraceId == "" {
		env.TraceId = newUUID()
	}

	out, err := s.runWorker(ctx, workerName, jobReq.PayloadJson)
	if err != nil {
		s.log.Error("worker execution failed", "worker", workerName, "trace_id", env.TraceId, "err", err)
		errPayload, _ := json.Marshal(map[string]any{
			"status":   "error",
			"worker":   workerName,
			"trace_id": env.TraceId,
			"error":    err.Error(),
		})
		_, _ = s.results.Put(ctx, env.TraceId, errPayload)
		_ = s.nc.PublishProto(ctx, "dlq."+workerName, &ecosystemv1.WorkerJobResult{
			Envelope: env,
			Worker:   workerName,
			Status:   "error",
			Error:    err.Error(),
		})
		_ = msg.Ack()
		return
	}

	_, _ = s.results.Put(ctx, env.TraceId, out)
	_ = s.nc.PublishProto(ctx, "events.worker.done", &ecosystemv1.WorkerJobResult{
		Envelope:   env,
		Worker:     workerName,
		Status:     "done",
		OutputJson: out,
	})
	_ = msg.Ack()
	s.log.Info("worker completed", "worker", workerName, "trace_id", env.TraceId, "bytes", len(out))
}

type DispatchRequest struct {
	Worker  string         `json:"worker"`
	TraceID string         `json:"trace_id"`
	Payload map[string]any `json:"payload"`
}

func (s *Spawner) handleDispatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req DispatchRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if _, ok := s.workers[req.Worker]; !ok {
		http.Error(w, "unknown worker: "+req.Worker, http.StatusBadRequest)
		return
	}
	if req.TraceID == "" {
		req.TraceID = newUUID()
	}
	if req.Payload == nil {
		req.Payload = map[string]any{}
	}
	req.Payload["trace_id"] = req.TraceID

	data, _ := json.Marshal(req.Payload)
	jobReq := &ecosystemv1.WorkerJobRequest{
		Envelope: &ecosystemv1.ContextEnvelope{
			TraceId:   req.TraceID,
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		},
		Worker:      req.Worker,
		PayloadJson: data,
	}
	subject := "jobs.dispatch." + req.Worker
	if err := s.nc.PublishProto(r.Context(), subject, jobReq); err != nil {
		http.Error(w, "publish failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":   "queued",
		"worker":   req.Worker,
		"trace_id": req.TraceID,
	})
}

func (s *Spawner) handleResult(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	traceID := strings.TrimSpace(r.URL.Query().Get("trace_id"))
	if traceID == "" {
		http.Error(w, "trace_id is required", http.StatusBadRequest)
		return
	}
	entry, err := s.results.Get(r.Context(), traceID)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"status":"pending"}`))
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(entry.Value())
}

func main() {
	logger := common.NewLogger("job-spawner")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	nc, err := common.ConnectNATS(ctx, "job-spawner")
	if err != nil {
		logger.Error("nats connect failed", "err", err)
		os.Exit(1)
	}
	defer nc.Close()

	if err := nc.BootstrapStreams(ctx); err != nil {
		logger.Error("bootstrap streams failed", "err", err)
		os.Exit(1)
	}
	resultsKV, err := nc.JS.KeyValue(ctx, "results")
	if err != nil {
		logger.Error("open results kv failed", "err", err)
		os.Exit(1)
	}

	maxConc := 2
	if v, err := strconv.Atoi(os.Getenv("MAX_CONCURRENT_WORKERS")); err == nil && v > 0 {
		maxConc = v
	}

	sp := &Spawner{
		log:        logger,
		nc:         nc,
		results:    resultsKV,
		workers:    defaultWorkers(),
		sem:        make(chan struct{}, maxConc),
		useSystemd: hasSystemdRun(),
		maxConc:    maxConc,
	}

	cons, err := nc.JS.CreateOrUpdateConsumer(ctx, "JOBS", jetstream.ConsumerConfig{
		Durable:        "job-spawner",
		FilterSubjects: defaultFilterSubjects(),
		AckPolicy:      jetstream.AckExplicitPolicy,
	})
	if err != nil {
		logger.Error("create consumer failed", "err", err)
		os.Exit(1)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			msgs, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
			if err != nil {
				continue
			}
			for msg := range msgs.Messages() {
				m := msg
				wg.Add(1)
				go func() {
					defer wg.Done()
					sp.handleMsg(ctx, m)
				}()
			}
		}
	}()

	host := envOr("BIND_HOST", "127.0.0.1")
	port := envOr("SPAWNER_PORT", "8093")
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":         "ok",
			"service":        "job-spawner",
			"active":         sp.active.Load(),
			"max_concurrent": sp.maxConc,
			"completed":      sp.completed.Load(),
			"failed":         sp.failed.Load(),
			"systemd_run":    sp.useSystemd,
		})
	})
	mux.HandleFunc("/dispatch", sp.handleDispatch)
	mux.HandleFunc("/result", sp.handleResult)

	srv := &http.Server{Addr: host + ":" + port, Handler: mux}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	logger.Info("job-spawner listening", "port", port, "max_concurrent", maxConc, "systemd_run", sp.useSystemd)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("http server error", "err", err)
		os.Exit(1)
	}
	wg.Wait()
}
