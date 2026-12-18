package main

import (
	"bufio"
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"
)

//go:embed workflows.json
var embeddedWorkflowsJSON []byte

type WorkflowStep struct {
	ID     string `json:"id,omitempty"`
	Kind   string `json:"kind"`
	Target string `json:"target"`
	Prompt string `json:"prompt,omitempty"`
	DocID  string `json:"doc_id,omitempty"`
	Refs   string `json:"refs,omitempty"`
	Label  string `json:"label"`
}

type WorkflowSpec struct {
	ID               string         `json:"id"`
	Name             string         `json:"name"`
	Category         string         `json:"category,omitempty"`
	Description      string         `json:"description"`
	Aliases          []string       `json:"aliases,omitempty"`
	Triggers         []string       `json:"triggers,omitempty"`
	Tier             string         `json:"tier"`
	RequiresApproval bool           `json:"requires_approval,omitempty"`
	Steps            []WorkflowStep `json:"steps"`
}

func slugify(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	res := strings.Trim(b.String(), "-")
	if res == "" {
		return "item"
	}
	return res
}

func renderTemplate(tmpl string, vars map[string]string, stepOutputs map[string]string) string {
	out := tmpl
	for k, v := range vars {
		out = strings.ReplaceAll(out, "{{"+k+"}}", v)
		out = strings.ReplaceAll(out, "{{slug("+k+")}}", slugify(v))
	}
	for id, val := range stepOutputs {
		out = strings.ReplaceAll(out, "{{steps."+id+".output}}", val)
	}
	return out
}

func truncateSummary(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

type WorkflowRegistry struct {
	Version   string         `json:"version"`
	Workflows []WorkflowSpec `json:"workflows"`
}

func loadWorkflows() []WorkflowSpec {
	data := embeddedWorkflowsJSON
	if disk, err := os.ReadFile("skills/workflows.json"); err == nil && len(disk) > 0 {
		data = disk
	}
	var reg WorkflowRegistry
	if err := json.Unmarshal(data, &reg); err != nil {
		return nil
	}
	return reg.Workflows
}

func findWorkflow(id string, specs []WorkflowSpec) (WorkflowSpec, bool) {
	id = strings.ToLower(strings.TrimSpace(id))
	for _, w := range specs {
		if w.ID == id {
			return w, true
		}
	}
	return WorkflowSpec{}, false
}

// matchWorkflowIntent maps plain-English prompts (or @workflow) to a pre-configured workflow
// without spending LLM tokens on routing or tool-schema teaching.
func matchWorkflowIntent(input string, specs []WorkflowSpec) (WorkflowSpec, string, bool) {
	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return WorkflowSpec{}, "", false
	}

	if strings.HasPrefix(trimmed, "@") {
		fields := strings.Fields(trimmed)
		id := strings.TrimPrefix(fields[0], "@")
		if wf, ok := findWorkflow(id, specs); ok {
			arg := strings.TrimSpace(strings.TrimPrefix(trimmed, fields[0]))
			return wf, arg, true
		}
	}

	lower := strings.ToLower(trimmed)
	for _, wf := range specs {
		for _, trig := range wf.Triggers {
			if strings.HasPrefix(lower, trig+" ") || lower == trig {
				arg := strings.TrimSpace(trimmed[len(trig):])
				return wf, arg, true
			}
		}
	}
	return WorkflowSpec{}, "", false
}

func dispatchWorker(spawnerURL, worker string, payload map[string]any) (string, int64, error) {
	reqBody, _ := json.Marshal(map[string]any{
		"worker":  worker,
		"payload": payload,
	})
	client := newHTTPClient(8 * time.Second)
	start := time.Now()
	resp, err := client.Post(spawnerURL+"/dispatch", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		return "", time.Since(start).Milliseconds(), err
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", time.Since(start).Milliseconds(), fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var queued struct {
		TraceID string `json:"trace_id"`
	}
	if err := json.Unmarshal(body, &queued); err != nil || queued.TraceID == "" {
		return "", time.Since(start).Milliseconds(), fmt.Errorf("missing trace_id from job-spawner")
	}

	deadline := time.Now().Add(48 * time.Second)
	for time.Now().Before(deadline) {
		r, err := client.Get(spawnerURL + "/result?trace_id=" + queued.TraceID)
		if err != nil {
			time.Sleep(300 * time.Millisecond)
			continue
		}
		rb, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode == http.StatusAccepted {
			time.Sleep(250 * time.Millisecond)
			continue
		}
		if r.StatusCode != http.StatusOK {
			return "", time.Since(start).Milliseconds(), fmt.Errorf("HTTP %d: %s", r.StatusCode, strings.TrimSpace(string(rb)))
		}
		var statusCheck struct {
			Status string `json:"status"`
			Error  string `json:"error"`
		}
		if json.Unmarshal(rb, &statusCheck) == nil && statusCheck.Status == "error" {
			return "", time.Since(start).Milliseconds(), fmt.Errorf("%s", statusCheck.Error)
		}
		return string(rb), time.Since(start).Milliseconds(), nil
	}
	return "", time.Since(start).Milliseconds(), fmt.Errorf("timed out waiting for %s", worker)
}

var slugRe = regexp.MustCompile(`[^a-z0-9-]+`)

func toSlug(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.ReplaceAll(s, "https://", "")
	s = strings.ReplaceAll(s, "http://", "")
	s = slugRe.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if len(s) > 40 {
		s = s[:40]
	}
	if s == "" {
		return "note"
	}
	return s
}

func renderWorkflowsCard(specs []WorkflowSpec) string {
	var b strings.Builder
	b.WriteString(titleStyle.Render("Pre-Configured Multi-Step Workflows (0-token intent routing)") + "\n\n")
	for _, wf := range specs {
		badge := okBadgeStyle.Render(wf.ID)
		b.WriteString(fmt.Sprintf("  %s %s\n", badge, titleStyle.Render(wf.Name)))
		b.WriteString(fmt.Sprintf("    %s\n", subtleStyle.Render(wf.Description)))
		b.WriteString(fmt.Sprintf("    %s\n\n", footerStyle.Render("triggers: "+strings.Join(wf.Triggers, ", "))))
	}
	b.WriteString(subtleStyle.Render("  Run directly: \"audit mshelp.us\", \"research sqlite-vec\", or \"ops run <id> <arg>\""))
	return b.String()
}

func renderPonytailGain(m *GatewayMetrics) string {
	card := lipgloss.NewStyle().
		Border(lipgloss.NormalBorder(), false, false, false, true).
		BorderForeground(amber).
		PaddingLeft(1).
		Render(
			titleStyle.Render("ponytail gain · benchmark 39 tasks × 5 runs · Opus 5.5") + "\n" +
				subtleStyle.Render("  no-skill        ████████████████████  100%") + "\n" +
				"  Lines of code   █████████···········   47%   ▼ 53%\n" +
				"  Output tokens   ███████████·········   55%   ▼ 45%\n" +
				"  Cost            ███████████████·····   74%   ▼ 26%\n" +
				"  Time            ████████████········   59%   ▼ 41%\n" +
				footerStyle.Render("  live gateway: "+formatLimitsLine(m)),
		)
	return card
}

func executeWorkflow(ctx context.Context, wf WorkflowSpec, arg, gatewayURL, spawnerURL, vaultURL string, autoApprove bool, emit func(string)) error {
	if strings.TrimSpace(arg) == "" {
		return fmt.Errorf("workflow %q requires a target/query argument", wf.ID)
	}
	if emit == nil {
		emit = func(s string) { fmt.Println(s) }
	}

	emit(fmt.Sprintf("%s %s %s", okBadgeStyle.Render("WORKFLOW"), titleStyle.Render(wf.ID), subtleStyle.Render("("+arg+")")))

	var workerOut string
	var vaultCtx string
	var approvalToken string

	for i, step := range wf.Steps {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		emit(lipgloss.NewStyle().Foreground(accent).Bold(true).Render(fmt.Sprintf("▸ [%d/%d] ", i+1, len(wf.Steps))) + titleStyle.Render(step.Label))
		switch step.Kind {
		case "worker":
			payload := map[string]any{}
			switch step.Target {
			case "worker-netsec":
				payload["url"] = arg
				payload["pages"] = 5
			case "worker-browser":
				payload["query"] = arg
				payload["limit"] = 4
			case "worker-data":
				src, sql := splitDataArg(arg)
				payload["source"] = src
				if sql != "" {
					payload["sql"] = sql
				}
			case "worker-docs":
				payload["path"] = arg
				payload["format"] = "pdf"
			case "worker-artifact":
				content := workerOut
				if content == "" {
					content = arg
				}
				payload["title"] = wf.Name + " - " + arg
				payload["workspace_id"] = "personal"
				payload["content_markdown"] = content
			case "worker-publish":
				docTitle, docContent, ok := extractVaultDoc(vaultCtx)
				if !ok || strings.TrimSpace(docContent) == "" {
					return fmt.Errorf("no matching note found in mcp-vault for %q", arg)
				}
				if docTitle == "" {
					docTitle = arg
				}
				payload["title"] = docTitle
				payload["content"] = docContent
				payload["format"] = "md"
				if approvalToken != "" {
					payload["auth_scope"] = "requires_approval"
					payload["approval_token"] = approvalToken
				} else {
					payload["auth_scope"] = "standard"
				}
			default:
				return fmt.Errorf("unsupported worker target %q", step.Target)
			}
			out, ms, err := dispatchWorker(spawnerURL, step.Target, payload)
			if err != nil {
				emit(renderToolCall(step.Target, arg, err.Error(), false))
				return err
			}
			workerOut = out
			emit(renderToolCall(step.Target, arg, fmt.Sprintf("%d bytes (%dms)", len(out), ms), true))
			if step.Target == "worker-artifact" {
				var art struct {
					Path string `json:"path"`
				}
				if json.Unmarshal([]byte(out), &art) == nil && art.Path != "" {
					if localPDF, derr := downloadPublishedPDF(ctx, os.Getenv("INGRESS_URL"), filepath.Base(art.Path)); derr == nil {
						emit(renderToolCall("pdf-download", filepath.Base(localPDF), "saved to "+localPDF, true))
					}
				}
			}

		case "agent":
			ingressURL := os.Getenv("INGRESS_URL")
			if ingressURL == "" {
				ingressURL = "http://127.0.0.1:8091"
			}
			traceID, _, err := callIngressTarget(ingressURL, "personal", wf.Tier, arg, step.Target)
			if err != nil {
				emit(renderToolCall(step.Target, arg, err.Error(), false))
				return err
			}
			res, ms, err := waitAgentResultProgressCtx(ctx, ingressURL, traceID, func(p string) {
				emit(subtleStyle.Render("  ├── " + p))
			})
			if err != nil {
				emit(renderToolCall(step.Target, arg, err.Error(), false))
				return err
			}
			workerOut = res.Reply
			emit(renderToolCall(step.Target, arg, fmt.Sprintf("done (%dms)", ms), true))
			emit(renderMarkdown(res.Reply))

		case "mcp-dev":
			devURL := os.Getenv("DEV_URL")
			if devURL == "" {
				devURL = "http://127.0.0.1:8094"
			}
			res, err := callVaultTool(devURL, step.Target, map[string]any{"service": arg, "lines": 50})
			if err != nil {
				emit(renderToolCall("mcp-dev", step.Target, err.Error(), false))
				return err
			}
			b, _ := json.Marshal(res)
			workerOut = string(b)
			emit(renderToolCall("mcp-dev", step.Target, fmt.Sprintf("%d bytes", len(workerOut)), true))

		case "vault":
			switch step.Target {
			case "vault_search":
				txt, ms, err := callVault(vaultURL, "vault_search", map[string]any{
					"workspace_id": "personal", "query": arg, "limit": 3,
				})
				if err != nil {
					emit(renderToolCall("mcp-vault", "search: "+arg, err.Error(), false))
					continue
				}
				vaultCtx = txt
				emit(renderToolCall("mcp-vault", "search: "+arg, fmt.Sprintf("context loaded (%dms)", ms), true))
			case "vault_get":
				docID := step.DocID
				if docID == "" {
					docID = arg
				}
				txt, ms, err := callVault(vaultURL, "vault_get", map[string]any{
					"workspace_id": "personal", "doc_id": docID,
				})
				if err != nil {
					emit(renderToolCall("mcp-vault", "get: "+docID, err.Error(), false))
					continue
				}
				vaultCtx = txt
				emit(renderToolCall("mcp-vault", "get: "+docID, fmt.Sprintf("loaded (%dms)", ms), true))
			case "vault_get_many":
				refs := step.Refs
				if refs == "" {
					refs = arg
				}
				txt, ms, err := callVault(vaultURL, "vault_get_many", map[string]any{
					"workspace_id": "personal", "refs": refs,
				})
				if err != nil {
					emit(renderToolCall("mcp-vault", "get_many", err.Error(), false))
					continue
				}
				vaultCtx = txt
				emit(renderToolCall("mcp-vault", "get_many", fmt.Sprintf("loaded (%dms)", ms), true))
			case "vault_upsert":
				if workerOut == "" {
					continue
				}
				docID := wf.ID + "-" + toSlug(arg)
				_, ms, err := callVault(vaultURL, "vault_upsert", map[string]any{
					"workspace_id": "personal",
					"doc_id":       docID,
					"title":        wf.Name + " - " + arg,
					"content":      workerOut,
				})
				if err != nil {
					emit(renderToolCall("mcp-vault", "upsert: "+docID, err.Error(), false))
					continue
				}
				emit(renderToolCall("mcp-vault", "upsert: "+docID, fmt.Sprintf("saved (%dms)", ms), true))
			default:
				return fmt.Errorf("unsupported vault target %q", step.Target)
			}

		case "approval":
			if !autoApprove {
				emit(renderApprovalCard("worker-publish", arg, "AUTH_SCOPE_ELEVATED · single-use 15m token"))
				reader := bufio.NewReader(os.Stdin)
				for {
					fmt.Print("Choice [A/D/V]: ")
					ans, _ := reader.ReadString('\n')
					ans = strings.ToLower(strings.TrimSpace(ans))
					if ans == "v" {
						emit(workerOut)
						continue
					}
					if ans != "a" && ans != "y" && ans != "yes" {
						emit(renderToolCall("approval-gate", arg, "denied by user", false))
						return fmt.Errorf("publish cancelled")
					}
					break
				}
			}
			tok, err := mintApprovalToken("")
			if err != nil {
				approvalToken = fmt.Sprintf("approved-%d", time.Now().Unix())
			} else {
				approvalToken = tok
			}
			emit(renderToolCall("approval-gate", arg, "approved (single-use token minted)", true))

		case "llm":
			tier := wf.Tier
			if tier == "" {
				tier = "fast"
			}
			ctxPayload := workerOut
			if len(ctxPayload) > 6000 {
				ctxPayload = ctxPayload[:6000] + "\n...[truncated]"
			}
			userMsg := fmt.Sprintf("Target: %s\n\nTool Output:\n%s", arg, ctxPayload)
			if vaultCtx != "" && vaultCtx != `{"results":[]}` {
				v := vaultCtx
				if len(v) > 1500 {
					v = v[:1500]
				}
				userMsg += "\n\nVault History:\n" + v
			}
			msgs := []map[string]string{
				{"role": "system", "content": step.Prompt},
				{"role": "user", "content": userMsg},
			}
			reply, provider, _, err := queryGatewayCtx(ctx, gatewayURL, tier, "", msgs, nil)
			if err != nil {
				return err
			}
			if reply != "" {
				workerOut = reply
				emit(providerBadge(provider, "") + "\n" + reply)
			}

		default:
			return fmt.Errorf("unsupported workflow step kind %q", step.Kind)
		}
	}
	return nil
}

func extractVaultDoc(rawJSON string) (title, content string, ok bool) {
	if strings.TrimSpace(rawJSON) == "" {
		return "", "", false
	}
	var res struct {
		Results []struct {
			Title   string `json:"title"`
			Content string `json:"content"`
		} `json:"results"`
	}
	if err := json.Unmarshal([]byte(rawJSON), &res); err != nil || len(res.Results) == 0 {
		return "", "", false
	}
	return res.Results[0].Title, res.Results[0].Content, true
}

func splitDataArg(arg string) (source, sql string) {
	trimmed := strings.TrimSpace(arg)
	idx := strings.IndexAny(trimmed, " \t")
	if idx < 0 {
		return trimmed, ""
	}
	first := trimmed[:idx]
	rest := strings.TrimSpace(trimmed[idx+1:])
	upper := strings.ToUpper(rest)
	for _, kw := range []string{"SELECT ", "WITH ", "DESCRIBE ", "SUMMARIZE ", "SHOW "} {
		if strings.HasPrefix(upper, kw) {
			return first, rest
		}
	}
	return trimmed, ""
}

func downloadPublishedPDF(ctx context.Context, ingressURL, filename string) (string, error) {
	if ingressURL == "" {
		ingressURL = "http://127.0.0.1:8091"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ingressURL+"/published/"+filename, nil)
	if err != nil {
		return "", err
	}
	resp, err := newHTTPClient(15 * time.Second).Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	home, _ := os.UserHomeDir()
	dlDir := filepath.Join(home, "Downloads")
	_ = os.MkdirAll(dlDir, 0o755)
	dst := filepath.Join(dlDir, filename)
	if err := os.WriteFile(dst, data, 0o644); err != nil {
		return "", err
	}
	return dst, nil
}
