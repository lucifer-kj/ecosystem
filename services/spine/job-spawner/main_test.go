package main

import (
	"context"
	"slices"
	"testing"
)

func TestDefaultWorkersRegistered(t *testing.T) {
	workers := defaultWorkers()
	subjects := defaultFilterSubjects()

	for _, name := range []string{"worker-sandbox", "worker-sync"} {
		spec, ok := workers[name]
		if !ok {
			t.Fatalf("expected %s to be registered in defaultWorkers()", name)
		}
		if len(spec.Cmd) == 0 || spec.MemoryMax == "" || spec.Timeout <= 0 {
			t.Fatalf("invalid WorkerSpec for %s: %+v", name, spec)
		}
		wantSubject := "jobs.dispatch." + name
		if !slices.Contains(subjects, wantSubject) {
			t.Fatalf("expected %q in defaultFilterSubjects(): %v", wantSubject, subjects)
		}
		if got := workerFromSubject(wantSubject); got != name {
			t.Fatalf("workerFromSubject(%q) = %q, want %q", wantSubject, got, name)
		}
	}
}

func TestBuildCommand(t *testing.T) {
	spec := defaultWorkers()["worker-sandbox"]

	direct := buildCommand(context.Background(), spec, false)
	if direct.Path == "/usr/bin/systemd-run" {
		t.Fatalf("expected direct execution when useSystemd=false, got %v", direct.Args)
	}

	systemd := buildCommand(context.Background(), spec, true)
	if !slices.Contains(systemd.Args, "MemoryMax="+spec.MemoryMax) {
		t.Fatalf("expected MemoryMax=%s in systemd args %v", spec.MemoryMax, systemd.Args)
	}
}
