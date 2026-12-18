package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestClassifyInputUserQueries(t *testing.T) {
	specs := loadWorkflows()
	if len(specs) < 10 {
		t.Fatalf("expected at least 10 workflows, got %d", len(specs))
	}

	tmpDir := t.TempDir()
	csvFile := filepath.Join(tmpDir, "sales_jan.csv")
	parquetFile := filepath.Join(tmpDir, "events.parquet")
	jsonlFile := filepath.Join(tmpDir, "server logs.jsonl")
	tsvFile := filepath.Join(tmpDir, "metrics.tsv")
	pdfFile := filepath.Join(tmpDir, "Board Deck 2026.pdf")
	pngFile := filepath.Join(tmpDir, "error_modal.png")
	webpFile := filepath.Join(tmpDir, "whiteboard_arch.webp")
	exeFile := filepath.Join(tmpDir, "payload.exe")
	for _, f := range []string{csvFile, parquetFile, jsonlFile, tsvFile, pdfFile, pngFile, webpFile, exeFile} {
		if err := os.WriteFile(f, []byte("stub"), 0644); err != nil {
			t.Fatalf("write stub %s: %v", f, err)
		}
	}

	cases := []struct {
		name       string
		input      string
		wantKind   RouteKind
		wantWF     string
		wantArg    string
		wantTarget string
	}{
		// Plain chat & empty/whitespace
		{"plain_chat", "Summarize the 3 main bottlenecks in our NATS JetStream setup.", RouteChat, "", "", ""},
		{"empty_input", "", RouteChat, "", "", ""},
		{"whitespace_input", "   \t\n  ", RouteChat, "", "", ""},

		// Commands
		{"cmd_fast", "/fast What is the default JetStream stream retention policy?", RouteCommand, "", "/fast What is the default JetStream stream retention policy?", ""},
		{"cmd_deep", "/deep Compare DuckDB vs Polars memory footprint on 500MB Parquet files.", RouteCommand, "", "/deep Compare DuckDB vs Polars memory footprint on 500MB Parquet files.", ""},
		{"cmd_vault", "/vault duckdb memory limit", RouteCommand, "", "/vault duckdb memory limit", ""},
		{"cmd_workspace", "/workspace client_a", RouteCommand, "", "/workspace client_a", ""},
		{"cmd_approve", "/approve tok_9f8a7b", RouteCommand, "", "/approve tok_9f8a7b", ""},
		{"cmd_sessions_gap", "/sessions", RouteCommand, "", "/sessions", ""},
		{"cmd_dlq_gap", "/dlq", RouteCommand, "", "/dlq", ""},
		{"cmd_unknown", "/drop-table", RouteCommand, "", "/drop-table", ""},

		// Workflows & aliases
		{"wf_audit", "@audit https://mshelp.us", RouteWorkflow, "site-audit", "https://mshelp.us", ""},
		{"wf_site_audit_id", "@site-audit https://docs.mybrand.dev", RouteWorkflow, "site-audit", "https://docs.mybrand.dev", ""},
		{"wf_pitch", "@pitch https://prospect-dental.com", RouteWorkflow, "client-pitch", "https://prospect-dental.com", ""},
		{"wf_gap_brief", "@gap-brief AI workflow automation for boutique agencies", RouteWorkflow, "gap-brief", "AI workflow automation for boutique agencies", ""},
		{"wf_doc_triage", "@doc-triage ./docs/client-a-msa.pdf", RouteWorkflow, "doc-triage", "./docs/client-a-msa.pdf", ""},
		{"wf_data_health", "@data-health ./exports/orders_2026.csv", RouteWorkflow, "data-health", "./exports/orders_2026.csv", ""},
		{"wf_data_alias", "@data ./exports/events.jsonl", RouteWorkflow, "data-health", "./exports/events.jsonl", ""},
		{"wf_combine", "@combine personal:meeting-mon personal:meeting-wed", RouteWorkflow, "combine-notes", "personal:meeting-mon personal:meeting-wed", ""},
		{"wf_research", "@research EU AI Act compliance timeline for small SaaS", RouteWorkflow, "deep-research", "EU AI Act compliance timeline for small SaaS", ""},
		{"wf_triage", "@triage llm-gateway", RouteWorkflow, "service-triage", "llm-gateway", ""},
		{"wf_pdf", "@pdf personal:q1-audit-summary", RouteWorkflow, "compile-pdf", "personal:q1-audit-summary", ""},
		{"wf_publish", "@publish personal:q1-audit-summary", RouteWorkflow, "publish-report", "personal:q1-audit-summary", ""},

		// @ref(...) collision & unknown @alias
		{"ref_prefix_not_workflow", "@ref(personal:note) summarize", RouteChat, "", "", ""},
		{"unknown_alias_falls_to_chat", "@nonexistent foo", RouteChat, "", "", ""},

		// File uploads
		{"upload_csv", csvFile, RouteFileUpload, "", "", "worker-data"},
		{"upload_parquet", parquetFile, RouteFileUpload, "", "", "worker-data"},
		{"upload_quoted_jsonl", `"` + jsonlFile + `"`, RouteFileUpload, "", "", "worker-data"},
		{"upload_tsv", tsvFile, RouteFileUpload, "", "", "worker-data"},
		{"upload_quoted_pdf", `"` + pdfFile + `"`, RouteFileUpload, "", "", "worker-docs"},
		{"upload_png", pngFile, RouteFileUpload, "", "", "llm-gateway-vision"},
		{"upload_webp", webpFile, RouteFileUpload, "", "", "llm-gateway-vision"},
		{"upload_missing_file", filepath.Join(tmpDir, "missing.csv"), RouteChat, "", "", ""},
		{"upload_directory", tmpDir, RouteChat, "", "", ""},
		{"upload_unsupported_ext", exeFile, RouteChat, "", "", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyInput(tc.input, specs)
			if got.Kind != tc.wantKind {
				t.Fatalf("ClassifyInput(%q).Kind = %q, want %q", tc.input, got.Kind, tc.wantKind)
			}
			if tc.wantWF != "" && got.Workflow.ID != tc.wantWF {
				t.Fatalf("ClassifyInput(%q).Workflow.ID = %q, want %q", tc.input, got.Workflow.ID, tc.wantWF)
			}
			if tc.wantArg != "" && got.Arg != tc.wantArg {
				t.Fatalf("ClassifyInput(%q).Arg = %q, want %q", tc.input, got.Arg, tc.wantArg)
			}
			if tc.wantTarget != "" && got.FileTarget != tc.wantTarget {
				t.Fatalf("ClassifyInput(%q).FileTarget = %q, want %q", tc.input, got.FileTarget, tc.wantTarget)
			}
		})
	}
}
