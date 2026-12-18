package main

import (
	"os"
	"strings"
	"testing"
)

func TestProcessJobApprovalGate(t *testing.T) {
	dir := t.TempDir()

	_, err := processJob(JobInput{
		TraceID:   "t1",
		Title:     "Report",
		Content:   "Hello",
		AuthScope: "requires_approval",
	}, dir)
	if err == nil || !strings.Contains(err.Error(), "approval_token required") {
		t.Fatalf("expected approval_token error, got %v", err)
	}

	out, err := processJob(JobInput{
		TraceID:       "t2",
		Title:         "mshelp.us Audit",
		Content:       "Fix HSTS and CSP headers.",
		Format:        "md",
		AuthScope:     "requires_approval",
		ApprovalToken: "approved-123",
	}, dir)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Status != "done" || len(out.SHA256) != 64 {
		t.Fatalf("unexpected output: %+v", out)
	}
	b, err := os.ReadFile(out.Path)
	if err != nil {
		t.Fatalf("failed reading published file: %v", err)
	}
	if !strings.Contains(string(b), "# mshelp.us Audit") || !strings.Contains(string(b), "Fix HSTS") {
		t.Fatalf("unexpected published content: %s", string(b))
	}
}

func TestProcessJobEmptyContentAndJSON(t *testing.T) {
	dir := t.TempDir()

	if _, err := processJob(JobInput{Title: "Empty", Content: "   "}, dir); err == nil {
		t.Fatal("expected error for empty content")
	}

	out, err := processJob(JobInput{
		TraceID: "t3",
		Title:   "JSON Report",
		Content: "body",
		Format:  "json",
	}, dir)
	if err != nil {
		t.Fatalf("unexpected json error: %v", err)
	}
	if !strings.HasSuffix(out.Path, ".json") {
		t.Fatalf("expected .json path, got %s", out.Path)
	}
}
