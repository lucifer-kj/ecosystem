package main

import (
	"os"
	"path/filepath"
	"strings"
)

type RouteKind string

const (
	RouteCommand    RouteKind = "command"
	RouteWorkflow   RouteKind = "workflow"
	RouteFileUpload RouteKind = "file_upload"
	RouteChat       RouteKind = "chat"
)

type RouteDecision struct {
	Kind       RouteKind
	Workflow   WorkflowSpec
	Arg        string
	FilePath   string
	FileTarget string // "worker-data", "worker-docs", or "llm-gateway-vision"
}

func ClassifyInput(input string, specs []WorkflowSpec) RouteDecision {
	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return RouteDecision{Kind: RouteChat}
	}

	candidate := strings.Trim(trimmed, `"'`)
	if target := detectFileTarget(candidate); target != "" {
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return RouteDecision{
				Kind:       RouteFileUpload,
				FilePath:   candidate,
				FileTarget: target,
			}
		}
	}

	if strings.HasPrefix(trimmed, "/") && !strings.Contains(trimmed[1:], "/") {
		return RouteDecision{Kind: RouteCommand, Arg: trimmed}
	}

	if strings.HasPrefix(trimmed, "@") && !strings.HasPrefix(trimmed, "@ref(") {
		parts := strings.SplitN(trimmed[1:], " ", 2)
		alias := strings.ToLower(strings.TrimSpace(parts[0]))
		arg := ""
		if len(parts) > 1 {
			arg = strings.TrimSpace(parts[1])
		}
		for _, wf := range specs {
			for _, a := range wf.Aliases {
				if strings.EqualFold(a, alias) {
					return RouteDecision{Kind: RouteWorkflow, Workflow: wf, Arg: arg}
				}
			}
			if strings.EqualFold(wf.ID, alias) {
				return RouteDecision{Kind: RouteWorkflow, Workflow: wf, Arg: arg}
			}
		}
	}

	return RouteDecision{Kind: RouteChat}
}

func detectFileTarget(path string) string {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".csv", ".tsv", ".parquet", ".jsonl":
		return "worker-data"
	case ".pdf":
		return "worker-docs"
	case ".png", ".jpg", ".jpeg", ".webp":
		return "llm-gateway-vision"
	default:
		return ""
	}
}
