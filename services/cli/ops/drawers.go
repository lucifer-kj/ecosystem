package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"time"
)

var reVaultRef = regexp.MustCompile(`@ref\(([a-zA-Z0-9_-]+:[a-zA-Z0-9_.-]+)\)`)

func expandVaultRefs(input, vaultURL string) string {
	return reVaultRef.ReplaceAllStringFunc(input, func(match string) string {
		m := reVaultRef.FindStringSubmatch(match)
		if len(m) < 2 {
			return match
		}
		parts := strings.SplitN(m[1], ":", 2)
		res, err := callVaultTool(vaultURL, "vault_get", map[string]any{
			"workspace_id": parts[0],
			"doc_id":       parts[1],
		})
		if err != nil {
			return match
		}
		if content, ok := res["content"].(string); ok && content != "" {
			return fmt.Sprintf("\n[ref:%s]\n%s\n[/ref]\n", m[1], content)
		}
		return match
	})
}

func callVaultTool(vaultURL, tool string, args map[string]any) (map[string]any, error) {
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      tool,
			"arguments": args,
		},
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequest(http.MethodPost, vaultURL, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := newHTTPClient(5 * time.Second).Do(req)
	if err != nil {
		return nil, err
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
		return nil, err
	}
	if rpc.Error != nil {
		return nil, fmt.Errorf("%s", rpc.Error.Message)
	}
	if len(rpc.Result.Content) == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	_ = json.Unmarshal([]byte(rpc.Result.Content[0].Text), &out)
	return out, nil
}

func openInEditor(initial string) (string, error) {
	tmp, err := os.CreateTemp("", "ops-vault-*.md")
	if err != nil {
		return "", err
	}
	path := tmp.Name()
	defer os.Remove(path)
	_, _ = tmp.WriteString(initial)
	tmp.Close()

	editor := os.Getenv("EDITOR")
	if editor == "" {
		editor = "notepad"
	}
	cmd := exec.Command(editor, path)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return "", err
	}
	b, err := os.ReadFile(path)
	return string(b), err
}
