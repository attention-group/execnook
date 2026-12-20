package worker

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// The node test of D12.1 runs Starter.StartExecution against a real Linux
// node: the confirmed Docker + gVisor profile starts the argv, the deadline
// record is made durable on the node's filesystem before Docker is called and
// survives the container's exit (until termination retires it), and the exit
// code and workspace writes come back as the process produced them.
//
// It runs only when EXECNOOK_NODE_SOCKET and EXECNOOK_NODE_WORKSPACE name the
// node's engine socket and XFS workspace root; otherwise it skips.

func nodeExecutionFixture(t *testing.T) (socket, workspaceRoot, image string) {
	t.Helper()
	rawSocket := strings.TrimSpace(os.Getenv("EXECNOOK_NODE_SOCKET"))
	workspaceRoot = strings.TrimSpace(os.Getenv("EXECNOOK_NODE_WORKSPACE"))
	if rawSocket == "" || workspaceRoot == "" {
		t.Skip("node execution test: set EXECNOOK_NODE_SOCKET and EXECNOOK_NODE_WORKSPACE to run against a real Linux node")
	}
	socket = strings.TrimPrefix(rawSocket, "unix://")
	if strings.Contains(socket, "://") {
		t.Fatalf("EXECNOOK_NODE_SOCKET = %q, want a local unix socket", rawSocket)
	}
	if !filepath.IsAbs(workspaceRoot) {
		t.Fatalf("EXECNOOK_NODE_WORKSPACE = %q, want an absolute path", workspaceRoot)
	}
	if info, err := os.Stat(workspaceRoot); err != nil || !info.IsDir() {
		t.Fatalf("EXECNOOK_NODE_WORKSPACE = %q is not a readable directory: %v", workspaceRoot, err)
	}
	image = strings.TrimSpace(os.Getenv("EXECNOOK_NODE_IMAGE"))
	if image == "" {
		image = "alpine:3.20"
	}
	return socket, workspaceRoot, image
}

func TestNodeStartExecutionRunsArgvAndPersistsDeadline(t *testing.T) {
	socket, workspaceRoot, image := nodeExecutionFixture(t)

	ws, err := os.MkdirTemp(workspaceRoot, "node-exec-worker-")
	if err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(ws) })
	if err := os.Chown(ws, runtime.SandboxUID, runtime.SandboxGID); err != nil {
		t.Fatalf("chown workspace: %v", err)
	}
	if err := os.Chmod(ws, 0o700); err != nil {
		t.Fatalf("chmod workspace: %v", err)
	}

	store, err := NewDeadlineStore(filepath.Join(t.TempDir(), "deadlines"))
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	lc := runtime.NewLifecycle(socket, 2*time.Minute)
	starter, err := NewStarter(store, lc, "node.test")
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// A request the profile refuses must not leave a record or a container.
	bad := runtime.ExecutionSpec{
		ExecutionID: "exe.node.bad",
		Attempt:     1,
		NodeID:      "node.test",
		Image:       image,
		Workspace:   ws,
	}
	if _, err := starter.StartExecution(ctx, bad, time.Now().UTC().Add(time.Minute)); err == nil {
		t.Fatal("StartExecution accepted an execution without argv")
	}
	if records, err := store.List(); err != nil || len(records) != 0 {
		t.Fatalf("a refused execution left records behind: %v (err %v)", records, err)
	}

	const executionID = "exe.node.worker"
	name, err := runtime.ContainerName(executionID, runtime.KindExec, 1)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := lc.Cleanup(cleanupCtx, name, 5*time.Second); err != nil {
			t.Errorf("cleanup container %s: %v", name, err)
		}
		_ = store.Remove(name)
	})

	spec := runtime.ExecutionSpec{
		ExecutionID: executionID,
		Attempt:     1,
		NodeID:      "node.test",
		Image:       image,
		Workspace:   ws,
		Command: runtime.Command{
			Argv: []string{"/bin/sh", "-c", "uname -r > kernel.txt; echo kept > done.txt; exit 5"},
		},
	}
	deadline := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Second)

	info, err := starter.StartExecution(ctx, spec, deadline)
	if err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	if info == nil || info.ID == "" || strings.TrimPrefix(info.Name, "/") != name {
		t.Fatalf("StartExecution returned %+v, want container %s", info, name)
	}

	rec, err := store.Load(name)
	if err != nil {
		t.Fatalf("deadline record was not durable after start: %v", err)
	}
	if rec.TaskID != executionID || rec.Kind != string(runtime.KindExec) || rec.Attempt != 1 ||
		rec.NodeID != "node.test" || rec.Workspace != ws || !rec.Deadline.Equal(deadline) {
		t.Errorf("deadline record = %+v, want this attempt with deadline %s", rec, deadline)
	}

	wait, err := lc.Wait(ctx, info.ID)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if wait.StatusCode != 5 {
		t.Fatalf("exit code = %d, want 5", wait.StatusCode)
	}
	stopped, err := lc.Inspect(ctx, info.ID)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if stopped.State.Running || stopped.State.ExitCode != 5 || stopped.State.OOMKilled {
		t.Errorf("state = %+v, want exited with code 5 and no OOM", stopped.State)
	}
	if stopped.HostConfig.Runtime != runtime.RequiredRuntime {
		t.Errorf("runtime = %q, want %q", stopped.HostConfig.Runtime, runtime.RequiredRuntime)
	}
	if !stopped.MatchesAttempt(executionID, runtime.KindExec, 1, "node.test") {
		t.Errorf("labels do not match the execution attempt: %v", stopped.Config.Labels)
	}

	// The record outlives the process: it is retired by termination, not by the
	// exit itself, so a container that exited is still visible to reconcile.
	if _, err := store.Load(name); err != nil {
		t.Errorf("deadline record disappeared when the container exited: %v", err)
	}

	kernel, err := os.ReadFile(filepath.Join(ws, "kernel.txt"))
	if err != nil {
		t.Fatalf("read kernel.txt written in the workspace: %v", err)
	}
	if !strings.Contains(string(kernel), "gvisor") {
		t.Errorf("kernel = %q, want a gVisor kernel", strings.TrimSpace(string(kernel)))
	}
	done, err := os.ReadFile(filepath.Join(ws, "done.txt"))
	if err != nil {
		t.Fatalf("read done.txt: %v", err)
	}
	if got := strings.TrimSpace(string(done)); got != "kept" {
		t.Errorf("done.txt = %q, want kept", got)
	}
	stat, err := os.Lstat(filepath.Join(ws, "done.txt"))
	if err != nil {
		t.Fatalf("stat done.txt: %v", err)
	}
	if unix := stat.Sys().(*syscall.Stat_t); unix.Uid != runtime.SandboxUID || unix.Gid != runtime.SandboxGID {
		t.Errorf("done.txt owned by %d:%d, want %d:%d", unix.Uid, unix.Gid, runtime.SandboxUID, runtime.SandboxGID)
	}
}
