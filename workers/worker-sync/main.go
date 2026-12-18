package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

var validWorkspaceID = regexp.MustCompile(`^[a-z0-9_-]+$`)

// JobInput represents the JSON payload received on stdin from job-spawner.
type JobInput struct {
	TraceID     string `json:"trace_id"`
	WorkspaceID string `json:"workspace_id"`
	DBPath      string `json:"db_path"`
}

// JobOutput represents the JSON result written to stdout.
type JobOutput struct {
	Status       string `json:"status"`
	Worker       string `json:"worker"`
	TraceID      string `json:"trace_id"`
	WorkspaceID  string `json:"workspace_id"`
	DBPath       string `json:"db_path"`
	SnapshotPath string `json:"snapshot_path"`
	RusticOutput string `json:"rustic_output"`
	Timestamp    string `json:"timestamp"`
}

// Runner executes an external command and returns combined/stdout output or an error.
type Runner func(ctx context.Context, name string, args ...string) (string, error)

func execRunner(ctx context.Context, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errMsg := strings.TrimSpace(stderr.String())
		if errMsg == "" {
			errMsg = err.Error()
		}
		return stdout.String(), fmt.Errorf("%s: %s", name, errMsg)
	}
	return strings.TrimSpace(stdout.String()), nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func processJob(ctx context.Context, in JobInput, dataDir, tmpDir string, run Runner) (JobOutput, error) {
	if !validWorkspaceID.MatchString(in.WorkspaceID) {
		return JobOutput{}, fmt.Errorf("invalid workspace_id %q: must match ^[a-z0-9_-]+$", in.WorkspaceID)
	}

	if dataDir == "" {
		dataDir = "/var/lib/ecosystem/data"
	}
	if tmpDir == "" {
		tmpDir = "/tmp"
	}

	dbPath := strings.TrimSpace(in.DBPath)
	if dbPath == "" {
		dbPath = filepath.Join(dataDir, in.WorkspaceID+".db")
	}

	snapshotPath := filepath.Join(tmpDir, in.WorkspaceID+".db")
	_ = os.Remove(snapshotPath)
	defer func() {
		_ = os.Remove(snapshotPath)
	}()

	vacuumSQL := fmt.Sprintf("VACUUM INTO '%s'", filepath.ToSlash(snapshotPath))
	if _, err := run(ctx, "sqlite3", dbPath, vacuumSQL); err != nil {
		return JobOutput{}, fmt.Errorf("sqlite3 snapshot failed: %w", err)
	}

	rusticOut, err := run(ctx, "rustic", "backup", snapshotPath)
	if err != nil {
		return JobOutput{}, fmt.Errorf("rustic backup failed: %w", err)
	}

	return JobOutput{
		Status:       "done",
		Worker:       "worker-sync",
		TraceID:      in.TraceID,
		WorkspaceID:  in.WorkspaceID,
		DBPath:       dbPath,
		SnapshotPath: snapshotPath,
		RusticOutput: rusticOut,
		Timestamp:    time.Now().UTC().Format(time.RFC3339),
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

	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()

	out, err := processJob(ctx, in, envOr("ECOSYSTEM_DATA_DIR", "/var/lib/ecosystem/data"), "/tmp", execRunner)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
}
