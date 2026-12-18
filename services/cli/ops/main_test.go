package main

import (
	"strings"
	"testing"
)

func TestRenderWelcomeCardAndLimits(t *testing.T) {
	m := &GatewayMetrics{
		Groq:       ProviderMetric{RPMRemaining: 24, RPMLimit: 25, TotalTokens: 150},
		OpenRouter: ProviderMetric{DailyUsed: 2, DailyLimit: 50, TotalTokens: 300},
	}

	line := formatLimitsLine(m)
	if !strings.Contains(line, "24/25 rpm") || !strings.Contains(line, "2/50 day") {
		t.Fatalf("unexpected limits line: %s", line)
	}

	card := renderWelcomeCard("http://127.0.0.1:8090", "fast", "", m)
	if !strings.Contains(card, "Welcome to Ecosystem Ops") {
		t.Fatalf("missing welcome pill in card")
	}
	if !strings.Contains(card, "24/25 rpm") {
		t.Fatalf("missing rate-limit caps in welcome card")
	}

	mobileCard := renderWelcomeCardWithWidth("http://127.0.0.1:8090", "fast", "", m, 44)
	if !strings.Contains(mobileCard, "Mobile") {
		t.Fatalf("expected compact mobile welcome card for narrow terminal")
	}
}

func TestRenderToolCallAndFooter(t *testing.T) {
	tc := renderToolCall("mcp-vault", "search: friday", "2 docs matched (12ms)", true)
	if !strings.Contains(tc, "mcp-vault") || !strings.Contains(tc, "2 docs matched") {
		t.Fatalf("unexpected tool call output: %s", tc)
	}

	m := &GatewayMetrics{
		Groq:       ProviderMetric{RPMRemaining: 20, RPMLimit: 25, TotalTokens: 500},
		OpenRouter: ProviderMetric{DailyUsed: 1, DailyLimit: 50, TotalTokens: 100},
	}
	footer := renderFooter(320, 42, m)
	if !strings.Contains(footer, "320ms") || !strings.Contains(footer, "42 tok") || !strings.Contains(footer, "20/25 rpm") {
		t.Fatalf("unexpected footer: %s", footer)
	}
}

func TestParseVaultAddArgs(t *testing.T) {
	id, title, content, ok := parseVaultAddArgs("doc1 | My Title | Some content here")
	if !ok || id != "doc1" || title != "My Title" || content != "Some content here" {
		t.Fatalf("failed to parse valid vault-add args: ok=%v id=%q title=%q content=%q", ok, id, title, content)
	}
	if _, _, _, ok := parseVaultAddArgs("missing pipes"); ok {
		t.Fatal("expected parseVaultAddArgs to fail without 3 pipe-separated parts")
	}
}

func TestWorkflowRegistryAndIntentRouting(t *testing.T) {
	specs := loadWorkflows()
	if len(specs) < 4 {
		t.Fatalf("expected at least 4 embedded workflows, got %d", len(specs))
	}

	d := ClassifyInput("@audit mshelp.us", specs)
	if d.Kind != RouteWorkflow || d.Workflow.ID != "site-audit" || d.Arg != "mshelp.us" {
		t.Fatalf("expected site-audit match, got kind=%v id=%q arg=%q", d.Kind, d.Workflow.ID, d.Arg)
	}

	d = ClassifyInput("@research rust sqlite-vec vs lancedb", specs)
	if d.Kind != RouteWorkflow || d.Workflow.ID != "deep-research" || d.Arg != "rust sqlite-vec vs lancedb" {
		t.Fatalf("expected deep-research match, got kind=%v id=%q arg=%q", d.Kind, d.Workflow.ID, d.Arg)
	}

	d = ClassifyInput("@data /tmp/sample.csv", specs)
	if d.Kind != RouteWorkflow || d.Workflow.ID != "data-health" || d.Arg != "/tmp/sample.csv" {
		t.Fatalf("expected @data match, got kind=%v id=%q arg=%q", d.Kind, d.Workflow.ID, d.Arg)
	}

	if d := ClassifyInput("explain what NATS JetStream does", specs); d.Kind != RouteChat {
		t.Fatalf("expected RouteChat fallback, got %v", d.Kind)
	}

	card := renderPonytailGain(nil)
	if !strings.Contains(card, "ponytail gain") || !strings.Contains(card, "53%") {
		t.Fatalf("unexpected ponytail gain card: %s", card)
	}
}

func TestExtractVaultDocAndSplitDataArg(t *testing.T) {
	title, content, ok := extractVaultDoc(`{"results":[{"title":"Audit","content":"# Plan\nFix headers"}]}`)
	if !ok || title != "Audit" || !strings.Contains(content, "Fix headers") {
		t.Fatalf("expected vault doc extraction, got ok=%v title=%q content=%q", ok, title, content)
	}
	if _, _, ok := extractVaultDoc(`{"results":[],"workspace_id":"personal"}`); ok {
		t.Fatal("expected empty vault results to return ok=false")
	}

	src, sql := splitDataArg("/tmp/data.parquet SELECT COUNT(*) FROM data")
	if src != "/tmp/data.parquet" || sql != "SELECT COUNT(*) FROM data" {
		t.Fatalf("unexpected splitDataArg: src=%q sql=%q", src, sql)
	}
	src, sql = splitDataArg("/tmp/data.csv")
	if src != "/tmp/data.csv" || sql != "" {
		t.Fatalf("unexpected splitDataArg without sql: src=%q sql=%q", src, sql)
	}
}
