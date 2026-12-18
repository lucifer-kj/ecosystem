package main

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type JobInput struct {
	TraceID string `json:"trace_id"`
	Path    string `json:"path"`
	Content string `json:"content"`
	Format  string `json:"format"`
}

type JobOutput struct {
	Status    string   `json:"status"`
	Worker    string   `json:"worker"`
	TraceID   string   `json:"trace_id"`
	Title     string   `json:"title"`
	Headings  []string `json:"headings"`
	Links     []string `json:"links"`
	Text      string   `json:"text"`
	Bytes     int      `json:"bytes"`
	Timestamp string   `json:"timestamp"`
}

var (
	reScriptStyle = regexp.MustCompile(`(?is)<(script|style)[^>]*>.*?</(script|style)>`)
	reHTMLTag     = regexp.MustCompile(`(?s)<[^>]+>`)
	reTitle       = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)
	reHref        = regexp.MustCompile(`(?is)href=["']([^"']+)["']`)
	reMDHeading   = regexp.MustCompile(`(?m)^#{1,6}\s+(.+)$`)
	reHTMLHeading = regexp.MustCompile(`(?is)<h[1-6][^>]*>(.*?)</h[1-6]>`)
	reWhitespace  = regexp.MustCompile(`[ \t\r\n]+`)
)

func processJob(in JobInput) (JobOutput, error) {
	raw := in.Content
	isPDF := strings.EqualFold(strings.TrimSpace(in.Format), "pdf") ||
		strings.EqualFold(filepath.Ext(strings.TrimSpace(in.Path)), ".pdf")

	if isPDF && strings.TrimSpace(in.Path) != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "pdftotext", "-layout", in.Path, "-")
		out, err := cmd.Output()
		if err != nil {
			return JobOutput{}, fmt.Errorf("pdftotext %s (ensure poppler-utils is installed): %w", in.Path, err)
		}
		raw = string(out)
	} else if strings.TrimSpace(raw) == "" && strings.TrimSpace(in.Path) != "" {
		b, err := os.ReadFile(in.Path)
		if err != nil {
			return JobOutput{}, fmt.Errorf("read %s: %w", in.Path, err)
		}
		raw = string(b)
	}
	if strings.TrimSpace(raw) == "" {
		return JobOutput{}, fmt.Errorf("content or path is required")
	}

	var title string
	var headings []string
	var links []string

	if m := reTitle.FindStringSubmatch(raw); len(m) > 1 {
		title = strings.TrimSpace(html.UnescapeString(reHTMLTag.ReplaceAllString(m[1], "")))
	}
	for _, m := range reHTMLHeading.FindAllStringSubmatch(raw, 25) {
		h := strings.TrimSpace(html.UnescapeString(reHTMLTag.ReplaceAllString(m[1], "")))
		if h != "" {
			headings = append(headings, h)
		}
	}
	for _, m := range reMDHeading.FindAllStringSubmatch(raw, 25) {
		h := strings.TrimSpace(m[1])
		if h != "" {
			headings = append(headings, h)
		}
	}
	if title == "" && len(headings) > 0 {
		title = headings[0]
	}

	seenLinks := map[string]bool{}
	for _, m := range reHref.FindAllStringSubmatch(raw, 50) {
		u := strings.TrimSpace(m[1])
		if u != "" && !seenLinks[u] {
			seenLinks[u] = true
			links = append(links, u)
		}
	}

	cleaned := reScriptStyle.ReplaceAllString(raw, " ")
	cleaned = reHTMLTag.ReplaceAllString(cleaned, " ")
	cleaned = html.UnescapeString(cleaned)
	cleaned = strings.TrimSpace(reWhitespace.ReplaceAllString(cleaned, " "))

	return JobOutput{
		Status:    "done",
		Worker:    "worker-docs",
		TraceID:   in.TraceID,
		Title:     title,
		Headings:  headings,
		Links:     links,
		Text:      cleaned,
		Bytes:     len(cleaned),
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}, nil
}

func main() {
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 8<<20))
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
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
}
