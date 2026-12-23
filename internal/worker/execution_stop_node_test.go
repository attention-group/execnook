package worker

// The node test of D13.2 runs the stop-and-retain path against a real Linux
// node: a running execution is stopped, its termination is confirmed from the
// engine, its workspace and quota allocation are still the sandbox's after the
// stop, and the next command of the same sandbox reads the file the stopped
// command wrote.
//
//	EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
//	EXECNOOK_NODE_WORKSPACE=/srv/execnook-workspaces \
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	go test -count=1 -run TestNodeStopExecution -v ./internal/worker/
//
// It skips unless the engine socket, the XFS quota volume and root are present.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

func TestNodeStopExecutionRetainsWorkspaceAndNextCommandReadsFiles(t *testing.T) {
	socket, _, image := nodeExecutionFixture(t)
	root := strings.TrimSpace(os.Getenv(initNodeXFSRootEnv))
	if root == "" {
		t.Skipf("node stop test: set %s to a real XFS volume mounted with prjquota", initNodeXFSRootEnv)
	}
	if os.Geteuid() != 0 {
		t.Skipf("node stop test: provisioning the workspace needs root, this process runs as %d", os.Geteuid())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	quota, err := workspace.NewXFSQuota(root)
	if err != nil {
		t.Fatalf("NewXFSQuota: %v", err)
	}
	provisioner, err := workspace.NewProvisioner(root, t.TempDir(), quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	sandboxID := fmt.Sprintf("node-stop-%d", time.Now().UnixNano())
	alloc, err := provisioner.Provision(ctx, workspace.Spec{
		SandboxID: sandboxID, Quota: workspace.Quota{Bytes: 16 << 20, Inodes: 20000},
		Owner: runtime.SandboxUID, Group: runtime.SandboxGID,
	})
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}

	store, err := NewDeadlineStore(filepath.Join(t.TempDir(), "deadlines"))
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	const nodeID = "node.stop.test"
	lc := runtime.NewLifecycle(socket, 2*time.Minute)
	starter, err := NewStarter(store, lc, nodeID)
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}
	stopper, err := NewExecutionStopper(lc, store, nodeID, provisioner.Lookup)
	if err != nil {
		t.Fatalf("NewExecutionStopper: %v", err)
	}

	const executionID = "exe_node_stop"
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		for _, attempt := range []int{1, 2} {
			name, err := runtime.ContainerName(executionID, runtime.KindExec, attempt)
			if err == nil {
				if err := lc.Cleanup(cleanupCtx, name, 5*time.Second); err != nil {
					t.Logf("cleanup container %s: %v", name, err)
				}
				_ = store.Remove(name)
			}
		}
		if err := os.RemoveAll(alloc.Path); err != nil {
			t.Logf("cleanup workspace %s: %v", alloc.Path, err)
		}
		if err := quota.ClearLimits(cleanupCtx, alloc.ProjectID); err != nil {
			t.Logf("cleanup quota #%d: %v", alloc.ProjectID, err)
		}
	})

	// Attempt 1 writes a file and leaves a background child running, then
	// sleeps so it is still running when the stop arrives.
	spec1 := runtime.ExecutionSpec{
		ExecutionID: executionID, Attempt: 1, NodeID: nodeID, Image: image, Workspace: alloc.Path,
		Command: runtime.Command{Argv: []string{"/bin/sh", "-c",
			`printf kept > keep.txt; (sleep 600 & echo $! > child.pid; wait) & exec sleep 600`}},
	}
	info1, err := starter.StartExecution(ctx, spec1, time.Now().UTC().Add(3*time.Minute))
	if err != nil {
		t.Fatalf("StartExecution attempt 1: %v", err)
	}
	waitForFiles := func() {
		t.Helper()
		for {
			_, keepErr := os.Stat(filepath.Join(alloc.Path, "keep.txt"))
			pidInfo, pidErr := os.Stat(filepath.Join(alloc.Path, "child.pid"))
			if keepErr == nil && pidErr == nil && pidInfo.Size() > 0 {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("attempt 1 did not write its files: keep=%v child=%v", keepErr, pidErr)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	waitForFiles()

	// The container is genuinely running when we stop it.
	view, err := lc.Inspect(ctx, info1.ID)
	if err != nil {
		t.Fatalf("inspect attempt 1 before stop: %v", err)
	}
	if !view.State.Running {
		t.Fatalf("attempt 1 is not running before the stop: %+v", view.State)
	}

	report, err := stopper.StopAndRetain(ctx, StopRequest{ExecutionID: executionID, Attempt: 1, SandboxID: sandboxID})
	if err != nil {
		t.Fatalf("StopAndRetain: %v", err)
	}
	name1, _ := runtime.ContainerName(executionID, runtime.KindExec, 1)
	if report.Container != name1 || !report.WasRunning || !report.StopSent || report.Gone {
		t.Fatalf("report = %+v, want the running attempt 1 stopped by the engine", report)
	}
	if !report.Confirmed || report.Observation.Status != "exited" || report.Observation.Running {
		t.Fatalf("observation = %+v, want a confirmed exited container", report.Observation)
	}
	if report.Observation.ExitCode <= 0 || report.Observation.ExitCode > 255 {
		t.Errorf("stopped exit code = %d, want a real terminating signal code", report.Observation.ExitCode)
	}
	if !report.Workspace.Retained || report.Workspace.Path != alloc.Path || report.Workspace.ProjectID != alloc.ProjectID {
		t.Errorf("retention = %+v, want allocation %s (#%d) retained", report.Workspace, alloc.Path, alloc.ProjectID)
	}

	// The engine confirms the container is no longer running.
	after, err := lc.Inspect(ctx, info1.ID)
	if err != nil {
		t.Fatalf("inspect attempt 1 after stop: %v", err)
	}
	if after.State.Running || after.State.Status != "exited" {
		t.Errorf("attempt 1 after stop = %+v, want exited", after.State)
	}

	// The workspace files the stopped process wrote are intact and owned by
	// the sandbox identity.
	keep, err := os.ReadFile(filepath.Join(alloc.Path, "keep.txt"))
	if err != nil || string(keep) != "kept" {
		t.Fatalf("keep.txt = %q, %v; want kept", keep, err)
	}
	if child, err := os.ReadFile(filepath.Join(alloc.Path, "child.pid")); err != nil || strings.TrimSpace(string(child)) == "" {
		t.Fatalf("child.pid = %q, %v; want the background child pid", child, err)
	}

	// Retention is a durable property: the ledger still knows the allocation
	// and the volume still enforces its limits (no quota release happened).
	looked, err := provisioner.Lookup(sandboxID)
	if err != nil || looked.Path != alloc.Path || looked.ProjectID != alloc.ProjectID {
		t.Fatalf("allocation after stop = %+v, %v; want %s #%d", looked, err, alloc.Path, alloc.ProjectID)
	}
	reports, err := quota.Projects(ctx)
	if err != nil {
		t.Fatalf("quota Projects: %v", err)
	}
	found := false
	for _, r := range reports {
		if r.ID == alloc.ProjectID {
			found = true
			if r.HardBlocks <= 0 || r.HardInodes <= 0 {
				t.Errorf("quota project #%d = %s, want limits retained", alloc.ProjectID, r)
			}
		}
	}
	if !found {
		t.Errorf("quota project #%d disappeared from the volume report after stop", alloc.ProjectID)
	}
	if _, err := store.Load(name1); err != nil {
		t.Errorf("deadline record was retired by the stop: %v", err)
	}

	// The next command of the same sandbox reads the file the stopped command
	// left behind.
	spec2 := runtime.ExecutionSpec{
		ExecutionID: executionID, Attempt: 2, NodeID: nodeID, Image: image, Workspace: alloc.Path,
		Command: runtime.Command{Argv: []string{"/bin/sh", "-c",
			`test "$(cat keep.txt)" = kept && test -s child.pid && cat keep.txt > second.txt`}},
	}
	info2, err := starter.StartExecution(ctx, spec2, time.Now().UTC().Add(3*time.Minute))
	if err != nil {
		t.Fatalf("StartExecution attempt 2: %v", err)
	}
	wait2, err := lc.Wait(ctx, info2.ID)
	if err != nil {
		t.Fatalf("wait attempt 2: %v", err)
	}
	if wait2.StatusCode != 0 {
		t.Fatalf("attempt 2 exit code = %d, want 0 (it reads the retained files)", wait2.StatusCode)
	}
	second, err := os.ReadFile(filepath.Join(alloc.Path, "second.txt"))
	if err != nil || strings.TrimSpace(string(second)) != "kept" {
		t.Fatalf("second.txt = %q, %v; want kept copied after the stop", second, err)
	}
	// Attempt 2 finishing does not disturb the stopped attempt 1 record.
	if _, err := store.Load(name1); err != nil {
		t.Errorf("attempt 1 record disappeared: %v", err)
	}
}
