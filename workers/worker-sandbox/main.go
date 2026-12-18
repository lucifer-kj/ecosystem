package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

const (
	defaultTimeout = 15 * time.Second
	maxTimeout     = 30 * time.Second
)

// JobInput represents the JSON payload received on stdin from job-spawner.
type JobInput struct {
	TraceID        string `json:"trace_id"`
	WorkspaceID    string `json:"workspace_id"`
	Language       string `json:"language"`
	Script         string `json:"script"`
	TimeoutSeconds int    `json:"timeout_seconds"`
}

// JobOutput represents the JSON result written to stdout.
type JobOutput struct {
	Status    string `json:"status"`
	Worker    string `json:"worker"`
	TraceID   string `json:"trace_id"`
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	ExitCode  int    `json:"exit_code"`
	TimedOut  bool   `json:"timed_out"`
	Timestamp string `json:"timestamp"`
}

// CommandResult captures the outcome of running the sandboxed command.
type CommandResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
	TimedOut bool
	Err      error
}

// Runner executes a command with the given context and returns its output.
type Runner func(ctx context.Context, name string, args []string) CommandResult

func execRunner(ctx context.Context, name string, args []string) CommandResult {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	res := CommandResult{
		Stdout: stdout.String(),
		Stderr: stderr.String(),
	}
	if ctx.Err() == context.DeadlineExceeded {
		res.TimedOut = true
		res.ExitCode = 124
		return res
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			res.ExitCode = exitErr.ExitCode()
			return res
		}
		res.Err = err
		res.ExitCode = -1
		return res
	}
	return res
}

func resolveInterpreter(lang string) ([]string, error) {
	switch strings.ToLower(strings.TrimSpace(lang)) {
	case "python", "python3":
		return []string{"python3", "-c"}, nil
	case "bash", "sh":
		return []string{"bash", "-c"}, nil
	default:
		return nil, fmt.Errorf("unsupported language %q: must be python or bash", lang)
	}
}

func resolveTimeout(seconds int) time.Duration {
	if seconds <= 0 {
		return defaultTimeout
	}
	d := time.Duration(seconds) * time.Second
	if d > maxTimeout {
		return maxTimeout
	}
	return d
}

// buildBwrapArgs constructs bubblewrap arguments with network disabled and minimal read-only binds.
func buildBwrapArgs(lang, script string) ([]string, error) {
	if strings.TrimSpace(script) == "" {
		return nil, fmt.Errorf("script is required")
	}
	interp, err := resolveInterpreter(lang)
	if err != nil {
		return nil, err
	}

	args := []string{
		"--unshare-all",
		"--die-with-parent",
		"--new-session",
		"--ro-bind", "/usr", "/usr",
		"--ro-bind", "/bin", "/bin",
		"--ro-bind", "/lib", "/lib",
		"--ro-bind-try", "/lib64", "/lib64",
		"--proc", "/proc",
		"--dev", "/dev",
		"--tmpfs", "/tmp",
		"--",
	}
	args = append(args, interp...)
	args = append(args, script)
	return args, nil
}

func processJob(ctx context.Context, in JobInput, run Runner) (JobOutput, error) {
	args, err := buildBwrapArgs(in.Language, in.Script)
	if err != nil {
		return JobOutput{}, err
	}

	timeout := resolveTimeout(in.TimeoutSeconds)
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	res := run(runCtx, "bwrap", args)
	if res.Err != nil {
		return JobOutput{}, fmt.Errorf("bwrap exec: %w", res.Err)
	}

	return JobOutput{
		Status:    "done",
		Worker:    "worker-sandbox",
		TraceID:   in.TraceID,
		Stdout:    res.Stdout,
		Stderr:    res.Stderr,
		ExitCode:  res.ExitCode,
		TimedOut:  res.TimedOut,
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

	out, err := processJob(context.Background(), in, execRunner)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
}
