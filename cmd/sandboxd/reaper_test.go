package main

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/worker"
)

func TestReaperRequiresStateDirAndNode(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := runReaper(context.Background(), []string{"-node", "node-a"}, &stdout, &stderr); code != 2 {
		t.Fatalf("missing -state-dir exited with %d, want 2", code)
	}
	stdout.Reset()
	stderr.Reset()
	if code := runReaper(context.Background(), []string{"-state-dir", t.TempDir()}, &stdout, &stderr); code != 2 {
		t.Fatalf("missing -node exited with %d, want 2", code)
	}
	stdout.Reset()
	stderr.Reset()
	if code := runReaper(context.Background(), []string{
		"-state-dir", t.TempDir(), "-node", "node-a", "-interval", "-1s",
	}, &stdout, &stderr); code != 2 {
		t.Fatalf("a negative interval exited with %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "non-negative") {
		t.Fatalf("the negative interval was not explained: %s", stderr.String())
	}
}

// One pass over an empty state directory needs no Engine call, so it is the
// cheapest proof that the entry point is wired to the store and the report.
func TestReaperRunsOnePassOverAnEmptyStore(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runReaper(context.Background(), []string{
		"-state-dir", filepath.Join(t.TempDir(), "deadlines"),
		"-node", "node-a",
		"-socket", filepath.Join(t.TempDir(), "absent.sock"),
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("an empty pass exited with %d: %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "reap on node-a: 0 records") {
		t.Fatalf("unexpected report: %q", stdout.String())
	}
}

func TestReaperReportsAContainerItCouldNotEnd(t *testing.T) {
	store, err := worker.NewDeadlineStore(filepath.Join(t.TempDir(), "deadlines"))
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	name, err := runtime.ContainerName("task-1", runtime.KindExec, 1)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	if err := store.Persist(worker.DeadlineRecord{
		Container:  name,
		TaskID:     "task-1",
		Kind:       string(runtime.KindExec),
		Attempt:    1,
		NodeID:     "node-a",
		Deadline:   time.Now().UTC().Add(-time.Minute),
		RecordedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("Persist: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := runReaper(context.Background(), []string{
		"-state-dir", store.Dir(),
		"-node", "node-a",
		"-socket", filepath.Join(t.TempDir(), "absent.sock"),
	}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("an unconfirmed container exited with %d, want 1\nstdout: %s\nstderr: %s",
			code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "failed") {
		t.Fatalf("the unconfirmed container was not reported: %s", stdout.String())
	}
	if !strings.Contains(stderr.String(), "could not be confirmed ended") {
		t.Fatalf("the failure was not explained: %s", stderr.String())
	}
}
