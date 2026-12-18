package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	ecosystemv1 "ecosystem/contracts/gen/go/ecosystem/v1"
	"ecosystem/pkg/common"
	"github.com/charmbracelet/lipgloss"
)

var (
	defaultGatewayURL = "http://127.0.0.1:8090"
	defaultIngressURL = "http://127.0.0.1:8091"
	defaultVaultURL   = "http://127.0.0.1:8092"
	defaultSpawnerURL = "http://127.0.0.1:8093"
	defaultDevURL     = "http://127.0.0.1:8094"
	defaultCommsURL   = "http://127.0.0.1:8095"
)

func serviceURL(envKey, defaultPort, fallback string) string {
	if v := os.Getenv(envKey); v != "" {
		return v
	}
	if host := os.Getenv("ECOSYSTEM_HOST"); host != "" {
		return fmt.Sprintf("http://%s:%s", host, defaultPort)
	}
	return fallback
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func startSpinner(label string) func() {
	info, err := os.Stderr.Stat()
	if err != nil || (info.Mode()&os.ModeCharDevice) == 0 {
		return func() {}
	}
	frames := []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		i := 0
		for {
			select {
			case <-done:
				fmt.Fprint(os.Stderr, "\r\033[K")
				return
			case <-time.After(80 * time.Millisecond):
				fmt.Fprintf(os.Stderr, "\r%s %s", subtleStyle.Render(frames[i%len(frames)]), subtleStyle.Render(label))
				i++
			}
		}
	}()
	return func() {
		close(done)
		wg.Wait()
	}
}

var sharedTransport = &http.Transport{
	MaxIdleConns:        50,
	MaxIdleConnsPerHost: 10,
	IdleConnTimeout:     90 * time.Second,
}

func newHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: sharedTransport,
	}
}

func fetchMetrics(gatewayURL string) *GatewayMetrics {
	client := newHTTPClient(3 * time.Second)
	resp, err := client.Get(gatewayURL + "/metrics")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	var m GatewayMetrics
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return nil
	}
	return &m
}

func queryGatewayCtx(ctx context.Context, gatewayURL, tier, model string, messages []map[string]string, onToken func(string)) (string, string, int, error) {
	payload := map[string]any{
		"tier":     tier,
		"messages": messages,
		"stream":   true,
	}
	if model != "" {
		payload["model"] = model
	}

	data, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gatewayURL+"/v1/chat/completions", bytes.NewReader(data))
	if err != nil {
		return "", "", 0, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := newHTTPClient(90 * time.Second).Do(req)
	if err != nil {
		return "", "", 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return "", "", 0, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	provider := resp.Header.Get("X-LLM-Provider")
	if provider == "" {
		provider = "llm"
	}

	if strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		var full strings.Builder
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			if ctx.Err() != nil {
				return "", provider, 0, ctx.Err()
			}
			ln := sc.Text()
			if !strings.HasPrefix(ln, "data:") {
				continue
			}
			chunk := strings.TrimSpace(strings.TrimPrefix(ln, "data:"))
			if chunk == "[DONE]" {
				break
			}
			var delta struct {
				Choices []struct {
					Delta struct {
						Content string `json:"content"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if json.Unmarshal([]byte(chunk), &delta) == nil && len(delta.Choices) > 0 {
				tok := delta.Choices[0].Delta.Content
				if tok != "" {
					full.WriteString(tok)
					if onToken != nil {
						onToken(tok)
					}
				}
			}
		}
		txt := strings.TrimSpace(full.String())
		return txt, provider, len(txt) / 4, nil
	}

	body, _ := io.ReadAll(resp.Body)
	var result struct {
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &result); err != nil || len(result.Choices) == 0 {
		return strings.TrimSpace(string(body)), provider, len(body) / 4, nil
	}
	txt := strings.TrimSpace(result.Choices[0].Message.Content)
	if onToken != nil && txt != "" {
		onToken(txt)
	}
	return txt, provider, result.Usage.TotalTokens, nil
}

func queryGateway(gatewayURL, tier, model string, messages []map[string]string, raw bool) (string, error) {
	payload := map[string]any{
		"tier":     tier,
		"messages": messages,
	}
	if model != "" {
		payload["model"] = model
	}
	if !raw {
		payload["stream"] = true
	}

	data, _ := json.Marshal(payload)
	client := newHTTPClient(90 * time.Second)

	start := time.Now()
	stopSpinner := startSpinner("thinking...")
	resp, err := client.Post(gatewayURL+"/v1/chat/completions", "application/json", bytes.NewReader(data))
	stopSpinner()
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	if !raw && strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		provider := resp.Header.Get("X-LLM-Provider")
		if provider == "" {
			provider = "llm"
		}
		fmt.Println(providerBadge(provider, model))
		var full strings.Builder
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			ln := sc.Text()
			if !strings.HasPrefix(ln, "data:") {
				continue
			}
			chunk := strings.TrimSpace(strings.TrimPrefix(ln, "data:"))
			if chunk == "[DONE]" {
				break
			}
			var delta struct {
				Choices []struct {
					Delta struct {
						Content string `json:"content"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if json.Unmarshal([]byte(chunk), &delta) == nil && len(delta.Choices) > 0 {
				tok := delta.Choices[0].Delta.Content
				if tok != "" {
					fmt.Print(tok)
					full.WriteString(tok)
				}
			}
		}
		fmt.Println()
		elapsedMs := time.Since(start).Milliseconds()
		metrics := fetchMetrics(gatewayURL)
		fmt.Println(renderFooter(elapsedMs, len(full.String())/4, metrics))
		fmt.Println(renderAttributionReceipt(provider, "chat", ""))
		return strings.TrimSpace(full.String()), nil
	}

	elapsedMs := time.Since(start).Milliseconds()
	body, _ := io.ReadAll(resp.Body)

	if raw {
		fmt.Println(string(body))
		return "", nil
	}

	var result struct {
		Model string `json:"model"`
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &result); err != nil || len(result.Choices) == 0 {
		fmt.Println(string(body))
		return "", nil
	}
	provider := resp.Header.Get("X-LLM-Provider")
	if provider == "" {
		provider = "llm"
	}
	content := strings.TrimSpace(result.Choices[0].Message.Content)
	metrics := fetchMetrics(gatewayURL)
	renderResponse(provider, result.Model, content, elapsedMs, result.Usage.TotalTokens, metrics)
	return content, nil
}

func callVault(vaultURL, tool string, args map[string]any) (string, int64, error) {
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      tool,
			"arguments": args,
		},
	}
	data, _ := json.Marshal(payload)
	client := newHTTPClient(5 * time.Second)
	start := time.Now()
	resp, err := client.Post(vaultURL+"/mcp", "application/json", bytes.NewReader(data))
	ms := time.Since(start).Milliseconds()
	if err != nil {
		return "", ms, err
	}
	defer resp.Body.Close()
	var rpc struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpc); err != nil {
		return "", ms, err
	}
	if rpc.Error != nil {
		return "", ms, fmt.Errorf("%s", rpc.Error.Message)
	}
	if len(rpc.Result.Content) == 0 {
		return "{}", ms, nil
	}
	return rpc.Result.Content[0].Text, ms, nil
}

func parseVaultAddArgs(input string) (docID, title, content string, ok bool) {
	parts := strings.SplitN(input, "|", 3)
	if len(parts) < 3 {
		return "", "", "", false
	}
	return strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1]), strings.TrimSpace(parts[2]), true
}

type AgentResult struct {
	Status    string `json:"status"`
	TraceID   string `json:"trace_id"`
	VaultHits int    `json:"vault_hits"`
	Provider  string `json:"provider"`
	Model     string `json:"model"`
	Reply     string `json:"reply"`
}

func callIngress(ingressURL, workspaceID, tier, text string) (string, int64, error) {
	return callIngressTarget(ingressURL, workspaceID, tier, text, "")
}

func callIngressTarget(ingressURL, workspaceID, tier, text, target string) (string, int64, error) {
	if workspaceID == "" {
		workspaceID = "personal"
	}
	payload := map[string]any{
		"workspace_id": workspaceID,
		"channel":      "ops-cli",
		"tier":         tier,
		"text":         text,
	}
	if target != "" {
		payload["target"] = target
	}
	data, _ := json.Marshal(payload)
	client := newHTTPClient(8 * time.Second)
	start := time.Now()
	resp, err := client.Post(ingressURL+"/ingest", "application/json", bytes.NewReader(data))
	ms := time.Since(start).Milliseconds()
	if err != nil {
		return "", ms, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return "", ms, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out struct {
		TraceID string `json:"trace_id"`
		Status  string `json:"status"`
	}
	_ = json.Unmarshal(body, &out)
	return out.TraceID, ms, nil
}

func waitAgentResult(ingressURL, traceID string) (*AgentResult, int64, error) {
	return waitAgentResultCtx(context.Background(), ingressURL, traceID)
}

func waitAgentResultCtx(ctx context.Context, ingressURL, traceID string) (*AgentResult, int64, error) {
	return waitAgentResultProgressCtx(ctx, ingressURL, traceID, nil)
}

func waitAgentResultProgressCtx(ctx context.Context, ingressURL, traceID string, onProgress func(string)) (*AgentResult, int64, error) {
	client := newHTTPClient(5 * time.Second)
	start := time.Now()
	deadline := start.Add(120 * time.Second)
	seen := 0
	lastLine := ""
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return nil, time.Since(start).Milliseconds(), ctx.Err()
		}
		if onProgress != nil {
			preq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ingressURL+"/progress?trace_id="+traceID, nil)
			if presp, perr := client.Do(preq); perr == nil {
				var pdata struct {
					Lines []string `json:"lines"`
				}
				_ = json.NewDecoder(presp.Body).Decode(&pdata)
				presp.Body.Close()
				for seen < len(pdata.Lines) {
					ln := pdata.Lines[seen]
					if ln != lastLine {
						onProgress(ln)
						lastLine = ln
					}
					seen++
				}
			}
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ingressURL+"/result?trace_id="+traceID, nil)
		resp, err := client.Do(req)
		if err != nil {
			select {
			case <-ctx.Done():
				return nil, time.Since(start).Milliseconds(), ctx.Err()
			case <-time.After(300 * time.Millisecond):
			}
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusAccepted {
			select {
			case <-ctx.Done():
				return nil, time.Since(start).Milliseconds(), ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}
		if resp.StatusCode != http.StatusOK {
			return nil, time.Since(start).Milliseconds(), fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var res AgentResult
		if err := json.Unmarshal(body, &res); err != nil {
			return nil, time.Since(start).Milliseconds(), err
		}
		return &res, time.Since(start).Milliseconds(), nil
	}
	return nil, time.Since(start).Milliseconds(), fmt.Errorf("timed out waiting for agent response")
}

func mintApprovalToken(token string) (string, error) {
	if token == "" {
		b := make([]byte, 12)
		_, _ = rand.Read(b)
		token = "apr_" + hex.EncodeToString(b)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nc, err := common.ConnectNATS(ctx, "ops-cli")
	if err != nil {
		return "", err
	}
	defer nc.Close()
	kv, err := nc.JS.KeyValue(ctx, "approvals")
	if err != nil {
		return "", err
	}
	if _, err := kv.Put(ctx, token, []byte("approved:"+time.Now().UTC().Format(time.RFC3339))); err != nil {
		return "", err
	}
	return token, nil
}

func runQueryCommand(workspaceID, query string) (string, error) {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	traceID := "q_" + hex.EncodeToString(b)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	nc, err := common.ConnectNATS(ctx, "ops-cli")
	if err != nil {
		return "", err
	}
	defer nc.Close()

	req := &ecosystemv1.QueryJobRequest{
		Envelope: &ecosystemv1.ContextEnvelope{
			TraceId:     traceID,
			WorkspaceId: workspaceID,
			AuthScope:   ecosystemv1.AuthScopeStandard,
			Timestamp:   time.Now().UTC().Format(time.RFC3339),
		},
		Query: query,
	}
	if err := nc.PublishProto(ctx, "jobs.dispatch.query", req); err != nil {
		return "", err
	}
	kv, err := nc.JS.KeyValue(ctx, "results")
	if err != nil {
		return "", err
	}
	for {
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("timed out waiting for agent-query (trace_id=%s)", traceID)
		default:
		}
		entry, err := kv.Get(ctx, traceID)
		if err == nil {
			return string(entry.Value()), nil
		}
		time.Sleep(300 * time.Millisecond)
	}
}

func runInteractive(gatewayURL, ingressURL, vaultURL, spawnerURL string) {
	runBubbleTeaInteractive(gatewayURL, ingressURL, vaultURL, spawnerURL)
}

func runLegacyREPL(gatewayURL, ingressURL, vaultURL, spawnerURL string) {
	tier := "fast"
	model := ""
	workspace := "personal"
	var history []map[string]string
	workflows := loadWorkflows()

	metrics := fetchMetrics(gatewayURL)
	fmt.Print(renderWelcomeCard(gatewayURL, tier, model, metrics))

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)

	promptLead := lipgloss.NewStyle().Foreground(terracotta).Bold(true)
	for {
		fmt.Printf("%s ", promptLead.Render("◆ "+tier+" ["+workspace+"] ❯"))
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		if strings.HasPrefix(line, "/") {
			fields := strings.Fields(line)
			cmd := strings.ToLower(fields[0])
			rest := strings.TrimSpace(strings.TrimPrefix(line, fields[0]))

			switch cmd {
			case "/exit", "/quit":
				fmt.Println(subtleStyle.Render("bye."))
				return
			case "/help":
				fmt.Println(subtleStyle.Render("  Natural language: \"audit mshelp.us\", \"research <topic>\", \"analyze <file>\", \"publish <title>\""))
				fmt.Println(subtleStyle.Render("  /workflows              List pre-configured multi-step skills"))
				fmt.Println(subtleStyle.Render("  /run <id> <arg>         Run a specific workflow (e.g. /run site-audit mshelp.us)"))
				fmt.Println(subtleStyle.Render("  /fast | /deep           Switch provider tier"))
				fmt.Println(subtleStyle.Render("  /model [id]             Set or clear model override"))
				fmt.Println(subtleStyle.Render("  /vault <query>          Search mcp-vault SQLite FTS5"))
				fmt.Println(subtleStyle.Render("  /vault-add id|title|txt Store note in mcp-vault"))
				fmt.Println(subtleStyle.Render("  /workspace [id]         Show or switch active workspace (default: personal)"))
				fmt.Println(subtleStyle.Render("  /agent <prompt>         Dispatch via omni-ingress -> NATS -> agent-forger"))
				fmt.Println(subtleStyle.Render("  /query <question>       Complexity-gated research via NATS -> agent-query"))
				fmt.Println(subtleStyle.Render("  /approve [token]        Mint an approval_token in NATS approvals KV"))
				fmt.Println(subtleStyle.Render("  /gain | /limits         Show token savings scoreboard & rate-limit caps"))
				fmt.Println(subtleStyle.Render("  /clear | /exit          Reset history or quit"))
			case "/workflows":
				fmt.Println(renderWorkflowsCard(workflows))
			case "/gain":
				fmt.Println(renderPonytailGain(fetchMetrics(gatewayURL)))
			case "/run":
				if len(fields) < 3 {
					fmt.Println(subtleStyle.Render("Usage: /run <workflow-id> <arg>"))
					continue
				}
				wf, ok := findWorkflow(fields[1], workflows)
				if !ok {
					fmt.Println(errBadgeStyle.Render("UNKNOWN WORKFLOW") + " " + subtleStyle.Render("Use /workflows to list"))
					continue
				}
				wfArg := strings.TrimSpace(strings.TrimPrefix(rest, fields[1]))
				if err := executeWorkflow(context.Background(), wf, wfArg, gatewayURL, spawnerURL, vaultURL, false, nil); err != nil {
					fmt.Printf("%s %v\n", errBadgeStyle.Render("ERROR"), err)
				}
			case "/fast":
				tier = "fast"
				fmt.Println(okBadgeStyle.Render("TIER: fast") + " " + subtleStyle.Render("Groq primary"))
				if rest != "" {
					history = append(history, map[string]string{"role": "user", "content": rest})
					reply, err := queryGateway(gatewayURL, tier, model, history, false)
					if err != nil {
						fmt.Printf("%s %v\n", errBadgeStyle.Render("ERROR"), err)
						history = history[:len(history)-1]
					} else if reply != "" {
						history = append(history, map[string]string{"role": "assistant", "content": reply})
					}
				}
			case "/deep":
				tier = "deep"
				fmt.Println(okBadgeStyle.Render("TIER: deep") + " " + subtleStyle.Render("OpenRouter 1M primary"))
				if rest != "" {
					history = append(history, map[string]string{"role": "user", "content": rest})
					reply, err := queryGateway(gatewayURL, tier, model, history, false)
					if err != nil {
						fmt.Printf("%s %v\n", errBadgeStyle.Render("ERROR"), err)
						history = history[:len(history)-1]
					} else if reply != "" {
						history = append(history, map[string]string{"role": "assistant", "content": reply})
					}
				}
			case "/model":
				model = rest
				if model == "" {
					fmt.Println(okBadgeStyle.Render("MODEL: auto"))
				} else {
					fmt.Println(okBadgeStyle.Render("MODEL: " + model))
				}
			case "/clear":
				history = nil
				fmt.Println(subtleStyle.Render("Conversation history cleared."))
			case "/limits", "/status":
				fmt.Println(renderLimitsCard(fetchMetrics(gatewayURL)))
			case "/workspace":
				if rest == "" {
					fmt.Println(okBadgeStyle.Render("WORKSPACE: " + workspace))
				} else {
					workspace = strings.TrimSpace(rest)
					fmt.Println(okBadgeStyle.Render("WORKSPACE: " + workspace))
				}
			case "/approve":
				tok, err := mintApprovalToken(strings.TrimSpace(rest))
				if err != nil {
					fmt.Printf("%s %v\n", errBadgeStyle.Render("APPROVAL ERROR"), err)
				} else {
					fmt.Println(okBadgeStyle.Render("APPROVED TOKEN") + " " + titleStyle.Render(tok))
				}
			case "/query":
				if rest == "" {
					fmt.Println(subtleStyle.Render("Usage: /query <question>"))
					continue
				}
				stopSpinner := startSpinner("agent-query researching...")
				res, err := runQueryCommand(workspace, rest)
				stopSpinner()
				if err != nil {
					fmt.Printf("%s %v\n", errBadgeStyle.Render("QUERY ERROR"), err)
					continue
				}
				fmt.Println(res)
			case "/vault":
				if rest == "" {
					fmt.Println(subtleStyle.Render("Usage: /vault <query>"))
					continue
				}
				txt, ms, err := callVault(vaultURL, "vault_search", map[string]any{
					"workspace_id": workspace, "query": rest, "limit": 3,
				})
				if err != nil {
					fmt.Println(renderToolCall("mcp-vault", "search: "+rest, err.Error(), false))
					continue
				}
				var res struct {
					Results []struct {
						DocID   string `json:"doc_id"`
						Title   string `json:"title"`
						Content string `json:"content"`
					} `json:"results"`
				}
				_ = json.Unmarshal([]byte(txt), &res)
				fmt.Println(renderToolCall("mcp-vault", "search: "+rest, fmt.Sprintf("%d docs matched (%dms)", len(res.Results), ms), true))
				for _, r := range res.Results {
					fmt.Printf("  %s %s\n", titleStyle.Render("• "+r.DocID+":"), subtleStyle.Render(r.Content))
				}
			case "/vault-add":
				docID, title, content, ok := parseVaultAddArgs(rest)
				if !ok {
					fmt.Println(subtleStyle.Render("Usage: /vault-add doc_id | title | content"))
					continue
				}
				_, ms, err := callVault(vaultURL, "vault_upsert", map[string]any{
					"workspace_id": workspace, "doc_id": docID, "title": title, "content": content,
				})
				if err != nil {
					fmt.Println(renderToolCall("mcp-vault", "upsert: "+docID, err.Error(), false))
					continue
				}
				fmt.Println(renderToolCall("mcp-vault", "upsert: "+docID, fmt.Sprintf("saved (%dms)", ms), true))
			case "/agent":
				if rest == "" {
					fmt.Println(subtleStyle.Render("Usage: /agent <prompt>"))
					continue
				}
				traceID, ingMs, err := callIngress(ingressURL, workspace, tier, rest)
				if err != nil {
					fmt.Println(renderToolCall("omni-ingress", "POST /ingest", err.Error(), false))
					continue
				}
				fmt.Println(renderToolCall("omni-ingress", "POST /ingest", fmt.Sprintf("queued trace_id=%s (%dms)", traceID, ingMs), true))

				stopSpinner := startSpinner("agent-forger running...")
				res, agMs, err := waitAgentResult(ingressURL, traceID)
				stopSpinner()
				if err != nil {
					fmt.Println(renderToolCall("agent-forger", "NATS JOBS", err.Error(), false))
					continue
				}
				fmt.Println(renderToolCall(
					"agent-forger",
					"mcp-vault + llm-gateway",
					fmt.Sprintf("vault_hits=%d · %s · %s (%dms)", res.VaultHits, res.Provider, res.Model, agMs),
					true,
				))
				renderResponse(res.Provider, res.Model, res.Reply, agMs, 0, fetchMetrics(gatewayURL))
			default:
				fmt.Println(errBadgeStyle.Render("UNKNOWN") + " " + subtleStyle.Render("Type /help for commands"))
			}
			fmt.Println()
			continue
		}

		line = expandVaultRefs(line, vaultURL)
		decision := ClassifyInput(line, workflows)
		if decision.Kind == RouteWorkflow {
			if err := executeWorkflow(context.Background(), decision.Workflow, decision.Arg, gatewayURL, spawnerURL, vaultURL, false, nil); err != nil {
				fmt.Printf("%s %v\n\n", errBadgeStyle.Render("ERROR"), err)
			} else {
				history = append(history, map[string]string{
					"role":    "assistant",
					"content": truncateSummary(fmt.Sprintf("[workflow:%s arg=%s] completed.", decision.Workflow.ID, decision.Arg), 2000),
				})
				fmt.Println()
			}
			continue
		}

		history = append(history, map[string]string{"role": "user", "content": line})
		reply, err := queryGateway(gatewayURL, tier, model, history, false)
		if err != nil {
			fmt.Printf("%s %v\n\n", errBadgeStyle.Render("ERROR"), err)
			history = history[:len(history)-1]
			continue
		}
		if reply != "" {
			history = append(history, map[string]string{"role": "assistant", "content": reply})
		}
		fmt.Println()
	}
}

func printUsage() {
	fmt.Println(`ops — Ecosystem CLI (Phase 3 Workflows + REPL)

Usage:
  ops                             Launch interactive smart-intent REPL
  ops workflows                   List pre-configured multi-step workflows
  ops run [-y] <id> <arg>         Run a multi-step workflow (site-audit, deep-research, data-analyze, publish-report)
  ops status                      Check spine & MCP services health
  ops limits                      Show token usage & rate-limit caps
  ops gain                        Show ponytail token-savings scoreboard & live caps
  ops ask  [-m <model>] <prompt>  One-shot fast tier query
  ops deep [-m <model>] <prompt>  One-shot deep tier query
  ops query <question>            Dispatch complexity-gated query to agent-query
  ops approve [token]             Mint an approval_token in NATS approvals KV
  ops bootstrap                   Bootstrap NATS JetStream streams & KV buckets`)
}

func checkServiceHealth(name, url string) bool {
	client := newHTTPClient(3 * time.Second)
	resp, err := client.Get(url + "/health")
	if err != nil {
		bar := lipgloss.NewStyle().
			Border(lipgloss.NormalBorder(), false, false, false, true).
			BorderForeground(coral).
			PaddingLeft(1).
			Render("● " + fmt.Sprintf("%-13s", name) + " " + subtleStyle.Render(fmt.Sprintf("DOWN (%v)", err)))
		fmt.Println(bar)
		return false
	}
	resp.Body.Close()
	bar := lipgloss.NewStyle().
		Border(lipgloss.NormalBorder(), false, false, false, true).
		BorderForeground(mint).
		PaddingLeft(1).
		Render("● " + fmt.Sprintf("%-13s", name) + " " + subtleStyle.Render(url))
	fmt.Println(bar)
	return true
}

func main() {
	gatewayURL := serviceURL("GATEWAY_URL", "8090", defaultGatewayURL)
	ingressURL := serviceURL("INGRESS_URL", "8091", defaultIngressURL)
	vaultURL := serviceURL("VAULT_URL", "8092", defaultVaultURL)
	spawnerURL := serviceURL("SPAWNER_URL", "8093", defaultSpawnerURL)
	devURL := serviceURL("DEV_URL", "8094", defaultDevURL)
	commsURL := serviceURL("COMMS_URL", "8095", defaultCommsURL)

	if len(os.Args) < 2 {
		runInteractive(gatewayURL, ingressURL, vaultURL, spawnerURL)
		return
	}

	cmd := os.Args[1]
	switch cmd {
	case "-h", "--help", "help":
		printUsage()

	case "workflows":
		fmt.Println(renderWorkflowsCard(loadWorkflows()))

	case "gain":
		fmt.Println(renderPonytailGain(fetchMetrics(gatewayURL)))

	case "run":
		fs := flag.NewFlagSet("run", flag.ExitOnError)
		yes := fs.Bool("y", false, "Auto-approve gated steps")
		_ = fs.Parse(os.Args[2:])
		if fs.NArg() < 2 {
			fmt.Println("Usage: ops run [-y] <workflow-id> <arg>")
			os.Exit(1)
		}
		workflows := loadWorkflows()
		wf, ok := findWorkflow(fs.Arg(0), workflows)
		if !ok {
			fmt.Printf("%s unknown workflow %q (run 'ops workflows' to list)\n", errBadgeStyle.Render("ERROR"), fs.Arg(0))
			os.Exit(1)
		}
		wfArg := strings.Join(fs.Args()[1:], " ")
		if err := executeWorkflow(context.Background(), wf, wfArg, gatewayURL, spawnerURL, vaultURL, *yes, nil); err != nil {
			fmt.Printf("%s %v\n", errBadgeStyle.Render("ERROR"), err)
			os.Exit(1)
		}

	case "status":
		ok1 := checkServiceHealth("llm-gateway", gatewayURL)
		ok2 := checkServiceHealth("omni-ingress", ingressURL)
		ok3 := checkServiceHealth("mcp-vault", vaultURL)
		ok4 := checkServiceHealth("job-spawner", spawnerURL)
		ok5 := checkServiceHealth("mcp-dev", devURL)
		ok6 := checkServiceHealth("mcp-comms", commsURL)
		if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6) {
			os.Exit(1)
		}

	case "approve":
		tokArg := ""
		if len(os.Args) > 2 {
			tokArg = os.Args[2]
		}
		tok, err := mintApprovalToken(tokArg)
		if err != nil {
			fmt.Printf("%s %v\n", errBadgeStyle.Render("APPROVAL ERROR"), err)
			os.Exit(1)
		}
		fmt.Println(tok)

	case "query":
		if len(os.Args) < 3 {
			fmt.Println("Usage: ops query <question>")
			os.Exit(1)
		}
		res, err := runQueryCommand(envOr("OPS_WORKSPACE", "personal"), strings.Join(os.Args[2:], " "))
		if err != nil {
			fmt.Printf("%s %v\n", errBadgeStyle.Render("QUERY ERROR"), err)
			os.Exit(1)
		}
		fmt.Println(res)

	case "limits":
		fmt.Println(renderLimitsCard(fetchMetrics(gatewayURL)))

	case "ask", "deep":
		fs := flag.NewFlagSet(cmd, flag.ExitOnError)
		model := fs.String("m", "", "Override model ID (e.g. qwen/qwen3.8-27b)")
		raw := fs.Bool("raw", false, "Print raw JSON response")
		_ = fs.Parse(os.Args[2:])

		if fs.NArg() < 1 {
			fmt.Printf("Usage: ops %s [-m <model>] \"<prompt>\"\n", cmd)
			os.Exit(1)
		}

		tier := "fast"
		if cmd == "deep" {
			tier = "deep"
		}
		prompt := strings.Join(fs.Args(), " ")
		msgs := []map[string]string{{"role": "user", "content": prompt}}
		if _, err := queryGateway(gatewayURL, tier, *model, msgs, *raw); err != nil {
			fmt.Printf("%s %v\n", errBadgeStyle.Render("ERROR"), err)
			os.Exit(1)
		}

	case "bootstrap":
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		nc, err := common.ConnectNATS(ctx, "ops-cli")
		if err != nil {
			fmt.Printf("%s %v\n", errBadgeStyle.Render("NATS ERROR"), err)
			os.Exit(1)
		}
		defer nc.Conn.Close()

		if err := nc.BootstrapStreams(ctx); err != nil {
			fmt.Printf("%s %v\n", errBadgeStyle.Render("BOOTSTRAP ERROR"), err)
			os.Exit(1)
		}
		fmt.Printf("%s %s\n", okBadgeStyle.Render("NATS JetStream"), subtleStyle.Render("streams [JOBS, EVENTS, DLQ], kv [idempotency, approvals]"))

	default:
		fmt.Printf("Unknown command: %s\n\n", cmd)
		printUsage()
		os.Exit(1)
	}
}
