package main

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestBuildBwrapArgs(t *testing.T) {
	args, err := buildBwrapArgs("python", "print(1+1)")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, flag := range []string{"--unshare-all", "--die-with-parent", "--new-session", "--tmpfs"} {
		if !slices.Contains(args, flag) {
			t.Errorf("expected flag %q in args %v", flag, args)
		}
	}
	if slices.Contains(args, "--share-net") {
		t.Errorf("network must be disabled, found --share-net in %v", args)
	}

	n := len(args)
	if n < 3 || args[n-3] != "--" || args[n-2] != "python3" || args[n-1] != "-c" {
		// Note: script is last element
		if n < 4 || args[n-4] != "--" || args[n-3] != "python3" || args[n-2] != "-c" || args[n-1] != "print(1+1)" {
			t.Fatalf("unexpected trailing command in %v", args)
		}
	}
}

func TestBuildBwrapArgsValidation(t *testing.T) {
	if _, err := buildBwrapArgs("python", "   "); err == nil {
		t.Fatal("expected error for empty script")
	}
	if _, err := buildBwrapArgs("ruby", "puts 1"); err == nil {
		t.Fatal("expected error for unsupported language")
	}
}

func TestResolveTimeout(t *testing.T) {
	if got := resolveTimeout(0); got != defaultTimeout {
		t.Fatalf("got %v, want %v", got, defaultTimeout)
	}
	if got := resolveTimeout(5); got != 5*time.Second {
		t.Fatalf("got %v, want 5s", got)
	}
	if got := resolveTimeout(120); got != maxTimeout {
		t.Fatalf("got %v, want %v", got, maxTimeout)
	}
}

func TestProcessJobSuccessAndNonZeroExit(t *testing.T) {
	var capturedName string
	var capturedArgs []string

	mockRunner := func(ctx context.Context, name string, args []string) CommandResult {
		capturedName = name
		capturedArgs = args
		return CommandResult{
			Stdout:   "hello\n",
			Stderr:   "warn\n",
			ExitCode: 2,
		}
	}

	out, err := processJob(context.Background(), JobInput{
		TraceID:  "trace-123",
		Language: "bash",
		Script:   "echo hello; exit 2",
	}, mockRunner)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if capturedName != "bwrap" {
		t.Fatalf("expected bwrap, got %s", capturedName)
	}
	if len(capturedArgs) == 0 || capturedArgs[len(capturedArgs)-2] != "-c" {
		t.Fatalf("unexpected args: %v", capturedArgs)
	}
	if out.Worker != "worker-sandbox" || out.TraceID != "trace-123" || out.ExitCode != 2 || out.Stdout != "hello\n" || out.Stderr != "warn\n" {
		t.Fatalf("unexpected output: %+v", out)
	}
}

func TestProcessJobTimeoutAndExecError(t *testing.T) {
	timeoutRunner := func(ctx context.Context, name string, args []string) CommandResult {
		return CommandResult{
			ExitCode: 124,
			TimedOut: true,
		}
	}

	out, err := processJob(context.Background(), JobInput{
		TraceID:        "trace-to",
		Language:       "python",
		Script:         "import time; time.sleep(60)",
		TimeoutSeconds: 1,
	}, timeoutRunner)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !out.TimedOut || out.ExitCode != 124 {
		t.Fatalf("expected timeout output, got %+v", out)
	}

	errRunner := func(ctx context.Context, name string, args []string) CommandResult {
		return CommandResult{Err: errors.New("bwrap not found")}
	}
	if _, err := processJob(context.Background(), JobInput{
		Language: "bash",
		Script:   "echo hi",
	}, errRunner); err == nil {
		t.Fatal("expected error when bwrap fails to start")
	}
}
