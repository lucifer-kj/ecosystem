package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type JobInput struct {
	TraceID         string `json:"trace_id"`
	Title           string `json:"title"`
	WorkspaceID     string `json:"workspace_id"`
	ContentMarkdown string `json:"content_markdown"`
	Template        string `json:"template"`
	OutputName      string `json:"output_name"`
}

type JobOutput struct {
	Status    string `json:"status"`
	Worker    string `json:"worker"`
	TraceID   string `json:"trace_id"`
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	Bytes     int64  `json:"bytes"`
	Timestamp string `json:"timestamp"`
}

var reSlug = regexp.MustCompile(`[^a-z0-9-]+`)

func slugify(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.ReplaceAll(s, "_", "-")
	s = strings.ReplaceAll(s, " ", "-")
	s = reSlug.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if s == "" {
		return fmt.Sprintf("artifact-%d", time.Now().Unix())
	}
	return s
}

func renderTypst(in JobInput) string {
	ws := strings.TrimSpace(in.WorkspaceID)
	if ws == "" {
		ws = "personal"
	}
	title := strings.TrimSpace(in.Title)
	if title == "" {
		title = "Ecosystem Report"
	}
	esc := func(s string) string {
		s = strings.ReplaceAll(s, `\`, `\\`)
		s = strings.ReplaceAll(s, `"`, `\"`)
		return s
	}
	var b strings.Builder
	b.WriteString("#set page(paper: \"a4\", margin: 20mm)\n")
	b.WriteString("#set text(font: \"Liberation Sans\", size: 10.5pt, fill: rgb(\"#1a1a1a\"))\n")
	b.WriteString(fmt.Sprintf("#block(fill: rgb(\"#111827\"), inset: 14pt, radius: 4pt, width: 100%%)[\n"))
	b.WriteString(fmt.Sprintf("  #text(fill: white, size: 16pt, weight: \"bold\")[%s]\n", esc(title)))
	b.WriteString("  #linebreak()\n")
	b.WriteString(fmt.Sprintf("  #text(fill: rgb(\"#9ca3af\"), size: 9pt)[Workspace: %s  |  Generated: %s]\n", esc(ws), time.Now().UTC().Format("2006-01-02")))
	b.WriteString("]\n#v(12pt)\n\n")

	for _, line := range strings.Split(in.ContentMarkdown, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "### "):
			b.WriteString("=== " + strings.TrimPrefix(trimmed, "### ") + "\n")
		case strings.HasPrefix(trimmed, "## "):
			b.WriteString("== " + strings.TrimPrefix(trimmed, "## ") + "\n")
		case strings.HasPrefix(trimmed, "# "):
			b.WriteString("= " + strings.TrimPrefix(trimmed, "# ") + "\n")
		default:
			b.WriteString(line + "\n")
		}
	}
	return b.String()
}

func processJob(in JobInput) (JobOutput, error) {
	if strings.TrimSpace(in.ContentMarkdown) == "" {
		return JobOutput{}, fmt.Errorf("content_markdown is required")
	}
	outDir := os.Getenv("PUBLISHED_DIR")
	if strings.TrimSpace(outDir) == "" {
		outDir = "/var/lib/ecosystem/published"
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return JobOutput{}, fmt.Errorf("mkdir %s: %w", outDir, err)
	}

	name := in.OutputName
	if strings.TrimSpace(name) == "" {
		name = in.Title
	}
	slug := slugify(name)
	pdfPath := filepath.Join(outDir, slug+".pdf")

	tmpFile, err := os.CreateTemp("", "ecosystem-artifact-*.typ")
	if err != nil {
		return JobOutput{}, fmt.Errorf("create temp typ: %w", err)
	}
	typPath := tmpFile.Name()
	defer os.Remove(typPath)

	if _, err := tmpFile.WriteString(renderTypst(in)); err != nil {
		tmpFile.Close()
		return JobOutput{}, fmt.Errorf("write typ: %w", err)
	}
	tmpFile.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "typst", "compile", typPath, pdfPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		return JobOutput{}, fmt.Errorf("typst compile: %w: %s", err, strings.TrimSpace(string(out)))
	}

	b, err := os.ReadFile(pdfPath)
	if err != nil {
		return JobOutput{}, fmt.Errorf("read pdf: %w", err)
	}
	sum := sha256.Sum256(b)
	return JobOutput{
		Status:    "ok",
		Worker:    "worker-artifact",
		TraceID:   in.TraceID,
		Path:      pdfPath,
		SHA256:    hex.EncodeToString(sum[:]),
		Bytes:     int64(len(b)),
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}, nil
}

func main() {
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 2*1024*1024))
	if err != nil {
		fmt.Fprintf(os.Stderr, "read stdin: %v\n", err)
		os.Exit(1)
	}
	var in JobInput
	if err := json.Unmarshal(raw, &in); err != nil {
		fmt.Fprintf(os.Stderr, "invalid json: %v\n", err)
		os.Exit(1)
	}
	out, err := processJob(in)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	_ = enc.Encode(out)
}
