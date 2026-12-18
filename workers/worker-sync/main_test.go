package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestProcessJobValidation(t *testing.T) {
	noop := func(ctx context.Context, name string, args ...string) (string, error) {
		return "", nil
	}
	for _, bad := range []string{"", "../etc", "UPPER", "has space", "a/b"} {
		if _, err := processJob(context.Background(), JobInput{WorkspaceID: bad}, "", t.TempDir(), noop); err == nil {
			t.Errorf("expected validation error for workspace_id %q", bad)
		}
	}
}

func TestProcessJobVacuumRusticAndCleanup(t *testing.T) {
	tmpDir := t.TempDir()
	dataDir := t.TempDir()

	type call struct {
		name string
		args []string
	}
	var calls []call

	mockRunner := func(ctx context.Context, name string, args ...string) (string, error) {
		calls = append(calls, call{name: name, args: args})
		if name == "sqlite3" {
			// Simulate sqlite3 creating the snapshot file in tmpDir.
			snap := filepath.Join(tmpDir, "client_a.db")
			if err := os.WriteFile(snap, []byte("sqlite-snapshot"), 0644); err != nil {
				return "", err
			}
			return "", nil
		}
		if name == "rustic" {
			return "snapshot abc123 saved", nil
		}
		return "", errors.New("unexpected command")
	}

	out, err := processJob(context.Background(), JobInput{
		TraceID:     "trace-sync-1",
		WorkspaceID: "client_a",
	}, dataDir, tmpDir, mockRunner)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(calls) != 2 {
		t.Fatalf("expected 2 commands, got %d: %+v", len(calls), calls)
	}
	if calls[0].name != "sqlite3" || len(calls[0].args) != 2 {
		t.Fatalf("unexpected sqlite3 call: %+v", calls[0])
	}
	wantDB := filepath.Join(dataDir, "client_a.db")
	if calls[0].args[0] != wantDB {
		t.Fatalf("got db %q, want %q", calls[0].args[0], wantDB)
	}
	wantSQL := "VACUUM INTO '" + filepath.ToSlash(filepath.Join(tmpDir, "client_a.db")) + "'"
	if calls[0].args[1] != wantSQL {
		t.Fatalf("got sql %q, want %q", calls[0].args[1], wantSQL)
	}

	if calls[1].name != "rustic" || len(calls[1].args) != 2 || calls[1].args[0] != "backup" {
		t.Fatalf("unexpected rustic call: %+v", calls[1])
	}

	// Verify snapshot was cleaned up after backup.
	if _, err := os.Stat(filepath.Join(tmpDir, "client_a.db")); !os.IsNotExist(err) {
		t.Fatalf("expected snapshot file to be removed, stat err=%v", err)
	}

	if out.Worker != "worker-sync" || out.WorkspaceID != "client_a" || out.RusticOutput != "snapshot abc123 saved" {
		t.Fatalf("unexpected output: %+v", out)
	}
}

func TestProcessJobCleansUpOnRusticFailure(t *testing.T) {
	tmpDir := t.TempDir()
	mockRunner := func(ctx context.Context, name string, args ...string) (string, error) {
		if name == "sqlite3" {
			_ = os.WriteFile(filepath.Join(tmpDir, "personal.db"), []byte("snap"), 0644)
			return "", nil
		}
		return "", errors.New("r2 unreachable")
	}

	if _, err := processJob(context.Background(), JobInput{
		WorkspaceID: "personal",
		DBPath:      "/custom/personal.db",
	}, "", tmpDir, mockRunner); err == nil {
		t.Fatal("expected error when rustic fails")
	}

	if _, err := os.Stat(filepath.Join(tmpDir, "personal.db")); !os.IsNotExist(err) {
		t.Fatalf("expected snapshot cleanup even on rustic failure, stat err=%v", err)
	}
}
