package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type JobInput struct {
	TraceID       string `json:"trace_id"`
	Title         string `json:"title"`
	Content       string `json:"content"`
	Format        string `json:"format"`
	AuthScope     string `json:"auth_scope"`
	ApprovalToken string `json:"approval_token"`
}

type JobOutput struct {
	Status    string `json:"status"`
	Worker    string `json:"worker"`
	TraceID   string `json:"trace_id"`
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	Bytes     int    `json:"bytes"`
	Timestamp string `json:"timestamp"`
}

var nonSlug = regexp.MustCompile(`[^a-z0-9-]+`)

func slugify(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.ReplaceAll(s, " ", "-")
	s = nonSlug.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if s == "" {
		return "report"
	}
	if len(s) > 48 {
		s = s[:48]
	}
	return s
}

func processJob(in JobInput, outDir string) (JobOutput, error) {
	if strings.TrimSpace(in.Content) == "" {
		return JobOutput{}, fmt.Errorf("content is required")
	}
	if (in.AuthScope == "requires_approval" || in.AuthScope == "elevated") && strings.TrimSpace(in.ApprovalToken) == "" {
		return JobOutput{}, fmt.Errorf("approval_token required for elevated/requires_approval publish")
	}

	if outDir == "" {
		outDir = "/var/lib/ecosystem/published"
	}
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return JobOutput{}, fmt.Errorf("mkdir %s: %w", outDir, err)
	}

	ext := "md"
	payload := in.Content
	if strings.EqualFold(in.Format, "json") {
		ext = "json"
		b, _ := json.MarshalIndent(map[string]any{
			"title":     in.Title,
			"trace_id":  in.TraceID,
			"timestamp": time.Now().UTC().Format(time.RFC3339),
			"content":   in.Content,
		}, "", "  ")
		payload = string(b)
	} else if in.Title != "" && !strings.HasPrefix(strings.TrimSpace(in.Content), "#") {
		payload = fmt.Sprintf("# %s\n\n%s\n", in.Title, in.Content)
	}

	ts := time.Now().UTC().Format("20060102-150405")
	filename := fmt.Sprintf("%s-%s.%s", ts, slugify(in.Title), ext)
	fullPath := filepath.Join(outDir, filename)

	if err := os.WriteFile(fullPath, []byte(payload), 0644); err != nil {
		return JobOutput{}, fmt.Errorf("write file: %w", err)
	}

	sum := sha256.Sum256([]byte(payload))
	return JobOutput{
		Status:    "done",
		Worker:    "worker-publish",
		TraceID:   in.TraceID,
		Path:      fullPath,
		SHA256:    hex.EncodeToString(sum[:]),
		Bytes:     len(payload),
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}, nil
}

func main() {
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 4<<20))
	if err != nil {
		fmt.Fprintf(os.Stderr, "read stdin: %v\n", err)
		os.Exit(1)
	}

	var in JobInput
	if err := json.Unmarshal(raw, &in); err != nil {
		fmt.Fprintf(os.Stderr, "invalid json: %v\n", err)
		os.Exit(1)
	}

	out, err := processJob(in, os.Getenv("PUBLISH_DIR"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
}
