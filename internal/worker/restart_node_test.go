package worker

// Node-level restart drills for D24.3.
//
// Unit tests already prove the classification rules against scripted fakes.
// These drills run against a real Linux node (Docker Engine + gVisor runsc on
// an XFS volume mounted with prjquota) and restart the worker's view of the
// node the way a crash or a reboot does: a brand-new deadline store handle, a
// brand-new engine adapter and a fresh Reconciler, with nothing carried over in
// memory. Three scenarios are covered:
//
//   - Worker restart while an attempt is still running: the new worker adopts
//     the live container and must not run a second copy of the command.
//   - Docker restart: the attempt's container is no longer running while its
//     record still exists even though the deadline has not passed. The new
//     worker reports it as finished, the reaper collects it once the deadline
//     passes, and a deletion cleanup then explains and frees what is left.
//   - A managed container with no trusted record: reconciliation names it,
//     refuses to re-run it, and the reaper leaves it untouched for an operator.
//
// Environment boundary of the Docker restart scenario: on a daemon restart
// Docker ends containers whose restart policy is "no" (the profile forces that
// policy) and leaves them exited. The shared validation node also runs eight
// containers owned by someone else, so restarting the daemon itself would stop
// their work. The drill therefore produces exactly that observable state --
// the attempt container stopped out of band, Docker state intact -- with a
// direct stop of our own container, and lets the restarted worker discover it.
//
// It runs only when EXECNOOK_NODE_SOCKET and EXECNOOK_NODE_WORKSPACE name the
// node's engine socket and XFS workspace root and the process is root.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

// restartNodeFixture provisions one isolated workspace for a drill and returns
// the helpers every scenario needs. The workspace is removed again by
// uninstall so a drill leaves the shared volume as it found it.
type restartNodeFixture struct {
	socket        string
	workspaceRoot string
	image         string
	nodeID        string
	sandboxID     string
	stateDir      string
	provisioner   *workspace.Provisioner
	quota         *workspace.XFSQuota
	alloc         workspace.Allocation
}

func newRestartNodeFixture(t *testing.T, suffix string) *restartNodeFixture {
	t.Helper()
	socket, workspaceRoot, image := nodeExecutionFixture(t)
	if os.Geteuid() != 0 {
		t.Skipf("node restart drill: XFS project quotas and workspace ownership need root, this process runs as %d", os.Geteuid())
	}
	quota, err := workspace.NewXFSQuota(workspaceRoot)
	if err != nil {
		t.Fatalf("NewXFSQuota: %v", err)
	}
	provisioner, err := workspace.NewProvisioner(workspaceRoot, t.TempDir(), quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	stamp := time.Now().UnixNano()
	f := &restartNodeFixture{
		socket:        socket,
		workspaceRoot: workspaceRoot,
		image:         image,
		nodeID:        fmt.Sprintf("node-restart-%d", stamp%1_000_000_000),
		sandboxID:     fmt.Sprintf("nodetest-%s-%d", suffix, stamp),
		stateDir:      filepath.Join(t.TempDir(), "deadlines"),
		provisioner:   provisioner,
		quota:         quota,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	alloc, err := provisioner.Provision(ctx, workspace.Spec{
		SandboxID: f.sandboxID,
		Quota:     workspace.Quota{Bytes: 8 << 20, Inodes: 20000},
		Owner:     -1,
		Group:     -1,
	})
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	f.alloc = alloc
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = os.RemoveAll(filepath.Join(f.workspaceRoot, f.sandboxID))
		_ = quota.ClearLimits(cleanupCtx, alloc.ProjectID)
	})
	return f
}

// restartWorker builds a fresh view of the node, like a new worker process
// would have after a restart: only the on-disk deadline records survive.
func (f *restartNodeFixture) restartWorker(t *testing.T) (*DeadlineStore, *runtime.Lifecycle) {
	t.Helper()
	store, err := NewDeadlineStore(f.stateDir)
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	return store, runtime.NewLifecycle(f.socket, 2*time.Minute)
}

func waitForWorkspaceFile(t *testing.T, path string, want string) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		content, err := os.ReadFile(path)
		if err == nil && strings.Contains(string(content), want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("container never wrote %q to %s (last read %q, err %v)", want, path, content, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func readWorkspaceLines(t *testing.T, path string) []string {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var lines []string
	for _, line := range strings.Split(string(content), "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			lines = append(lines, trimmed)
		}
	}
	return lines
}

// managedForNode lists what the engine reports for this drill's node id only,
// so containers of other drills on the same node never blur a count.
func managedForNode(t *testing.T, lc *runtime.Lifecycle, nodeID string) []runtime.ContainerSummary {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rows, err := lc.ListManaged(ctx, nodeID)
	if err != nil {
		t.Fatalf("ListManaged: %v", err)
	}
	return rows
}

// TestNodeWorkerRestartAdoptsRunningAttemptWithoutRerunning restarts the worker
// while its execution container is still alive. The restarted worker must
// adopt the attempt as it is: same container, same deadline, one execution of
// the command, and a re-issued start of the same attempt must resolve to the
// existing container instead of creating a second copy.
func TestNodeWorkerRestartAdoptsRunningAttemptWithoutRerunning(t *testing.T) {
	f := newRestartNodeFixture(t, "restart-worker")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	store, lc := f.restartWorker(t)
	starter, err := NewStarter(store, lc, f.nodeID)
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}

	const executionID = "restart-worker-exec"
	name, err := runtime.ContainerName(executionID, runtime.KindExec, 1)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	spec := runtime.ExecutionSpec{
		ExecutionID: executionID,
		Attempt:     1,
		NodeID:      f.nodeID,
		Image:       f.image,
		Workspace:   f.alloc.Path,
		Command: runtime.Command{
			Argv: []string{"/bin/sh", "-c", "echo run >> count.txt; sleep 120"},
		},
	}
	deadline := time.Now().UTC().Add(3 * time.Minute).Truncate(time.Second)
	first, err := starter.StartExecution(ctx, spec, deadline)
	if err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		_ = lc.Cleanup(cleanupCtx, name, 5*time.Second)
	})
	waitForWorkspaceFile(t, filepath.Join(f.alloc.Path, "count.txt"), "run")

	// A new worker process: new store handle, new engine adapter, no memory.
	restartedStore, restartedLC := f.restartWorker(t)
	reconciler, err := NewReconciler(restartedStore, restartedLC, f.nodeID)
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	report, err := reconciler.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if report.NodeID != f.nodeID {
		t.Errorf("report node = %q, want %q", report.NodeID, f.nodeID)
	}
	if report.NeedsAttention() {
		t.Fatalf("a restarted worker must not need an operator for its own live attempt: %+v", report)
	}
	if len(report.Known) != 1 || len(report.Unknown) != 0 || len(report.Missing) != 0 || len(report.Foreign) != 0 {
		t.Fatalf("report = %+v, want exactly one known attempt and nothing else", report)
	}
	entry := report.Known[0]
	if entry.Container != name || entry.TaskID != executionID || entry.Kind != string(runtime.KindExec) ||
		entry.Attempt != 1 || entry.NodeID != f.nodeID {
		t.Errorf("adopted = %+v, want attempt %s of %s on %s", entry, name, executionID, f.nodeID)
	}
	if entry.Status != StatusAdopted || entry.Action != ActionKeep || !entry.Running {
		t.Errorf("adopted status = %s action = %s running = %v, want adopted / keep / running", entry.Status, entry.Action, entry.Running)
	}
	if !entry.Deadline.Equal(deadline) {
		t.Errorf("adopted deadline = %s, want the original %s", entry.Deadline, deadline)
	}

	// Re-issuing the same attempt after the restart must resolve to the same
	// container. The command must have run exactly once.
	restartedStarter, err := NewStarter(restartedStore, restartedLC, f.nodeID)
	if err != nil {
		t.Fatalf("NewStarter after restart: %v", err)
	}
	again, err := restartedStarter.StartExecution(ctx, spec, deadline)
	if err == nil && again != nil && again.ID != first.ID {
		t.Fatalf("restart re-created the attempt: container %s, want the existing %s", again.ID, first.ID)
	}
	rows := managedForNode(t, restartedLC, f.nodeID)
	if len(rows) != 1 {
		t.Fatalf("managed containers for the node = %d, want exactly 1 (no second copy)", len(rows))
	}
	if got := readWorkspaceLines(t, filepath.Join(f.alloc.Path, "count.txt")); len(got) != 1 || got[0] != "run" {
		t.Fatalf("command output = %v, want a single \"run\" line: the attempt must not be re-run", got)
	}
}

// TestNodeDockerRestartLeavesFinishedAttemptExplainable covers the state a
// Docker restart leaves behind: the container is stopped, the record is still
// there and the deadline has not even passed yet. The restarted worker reports
// the attempt as finished without asking for an operator; once the deadline
// passes the reaper collects it and retires the record; the deletion cleanup
// then reclaims the workspace that was waiting for it.
func TestNodeDockerRestartLeavesFinishedAttemptExplainable(t *testing.T) {
	f := newRestartNodeFixture(t, "restart-docker")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	store, lc := f.restartWorker(t)
	starter, err := NewStarter(store, lc, f.nodeID)
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}
	const executionID = "restart-docker-exec"
	name, err := runtime.ContainerName(executionID, runtime.KindExec, 1)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	spec := runtime.ExecutionSpec{
		ExecutionID: executionID,
		Attempt:     1,
		NodeID:      f.nodeID,
		Image:       f.image,
		Workspace:   f.alloc.Path,
		Command: runtime.Command{
			Argv: []string{"/bin/sh", "-c", "echo up >> up.txt; sleep 60"},
		},
	}
	// A short deadline so the drill does not sit out a production-sized one.
	deadline := time.Now().UTC().Add(8 * time.Second).Truncate(time.Second)
	if _, err := starter.StartExecution(ctx, spec, deadline); err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	waitForWorkspaceFile(t, filepath.Join(f.alloc.Path, "up.txt"), "up")

	// The state a daemon restart leaves for a restart-policy "no" container:
	// stopped, still present in Docker, record untouched on disk.
	if err := lc.Stop(ctx, name, 5*time.Second); err != nil {
		t.Fatalf("out-of-band stop: %v", err)
	}
	stopped, err := lc.Inspect(ctx, name)
	if err != nil {
		t.Fatalf("inspect stopped container: %v", err)
	}
	if stopped.State.Running {
		t.Fatalf("container still running after the out-of-band stop: %+v", stopped.State)
	}

	// Restarted worker reconciles before accepting work.
	restartedStore, restartedLC := f.restartWorker(t)
	reconciler, err := NewReconciler(restartedStore, restartedLC, f.nodeID)
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	report, err := reconciler.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if report.NeedsAttention() {
		t.Fatalf("a finished attempt with a trusted record must not need an operator: %+v", report)
	}
	if len(report.Known) != 1 || len(report.Unknown) != 0 || len(report.Missing) != 0 {
		t.Fatalf("report = %+v, want one known finished attempt", report)
	}
	entry := report.Known[0]
	if entry.Container != name || entry.Status != StatusFinished || entry.Action != ActionKeep || entry.Running {
		t.Errorf("finished entry = %+v, want finished / keep / not running for %s", entry, name)
	}
	if !entry.Deadline.Equal(deadline) {
		t.Errorf("finished attempt lost its deadline: got %s, want %s", entry.Deadline, deadline)
	}

	// Once the deadline passes, the reaper is what ends the leftover.
	for time.Now().UTC().Before(deadline) {
		if err := ctx.Err(); err != nil {
			t.Fatalf("waiting for the deadline: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	reaper, err := NewReaper(restartedStore, restartedLC, f.nodeID, 2*time.Second)
	if err != nil {
		t.Fatalf("NewReaper: %v", err)
	}
	reaped, err := reaper.Reap(ctx)
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if len(reaped.Entries) != 1 || reaped.Entries[0].Status != ReapCollected || reaped.Entries[0].Container != name {
		t.Fatalf("reap entries = %+v, want one collected entry for %s", reaped.Entries, name)
	}
	if reaped.Failed() != 0 || reaped.Reaped() != 1 {
		t.Errorf("reap summary = %q, want one reaped and no failures", reaped.Summary())
	}
	if _, err := restartedStore.Load(name); !errors.Is(err, ErrNoDeadline) {
		t.Errorf("deadline record after reap: %v, want retired", err)
	}
	if _, err := restartedLC.Inspect(ctx, name); !runtime.IsNotFound(err) {
		t.Errorf("container after reap: %v, want not-found", err)
	}
	if got := readWorkspaceLines(t, filepath.Join(f.alloc.Path, "up.txt")); len(got) != 1 {
		t.Errorf("command output = %v, want a single line: the attempt must not be re-run", got)
	}

	// What is left is the retained workspace. The deletion cleanup explains it
	// as reclaimable and frees it: no container is left to stop, the directory
	// goes, the project's limits are cleared and the ledger record is dropped.
	terminator, err := NewSandboxTerminator(restartedStore, restartedLC, f.nodeID, f.workspaceRoot, 5*time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	reclaimer, err := workspace.NewReclaimer(f.provisioner, terminator, workspace.ProcMounts{}, f.quota)
	if err != nil {
		t.Fatalf("NewReclaimer: %v", err)
	}
	job := CleanupJob{
		WorkerID:       f.nodeID,
		ProjectID:      "node-restart",
		SandboxID:      f.sandboxID,
		OperationID:    f.sandboxID + "-cleanup",
		AttemptVersion: 1,
	}
	source := &recordingCleanupSource{jobs: []CleanupJob{job}}
	runner, err := NewCleanupRunner(CleanupRunnerOptions{Source: source, Terminator: terminator, Workspace: reclaimer, WorkerID: f.nodeID})
	if err != nil {
		t.Fatalf("NewCleanupRunner: %v", err)
	}
	result, executed, err := runner.RunOnce(ctx)
	if err != nil || !executed || !result.Succeeded() {
		t.Fatalf("cleanup RunOnce: %+v executed=%v err=%v", result, executed, err)
	}
	if len(result.Termination.Containers) != 0 {
		t.Errorf("cleanup terminated %+v, want nothing left to stop after the reaper collected the attempt", result.Termination.Containers)
	}
	if !result.Reclaimed.DirectoryRemoved || !result.Reclaimed.LimitsCleared || !result.Reclaimed.RecordRemoved {
		t.Errorf("reclaim = %+v, want directory removed, limits cleared and record removed", result.Reclaimed)
	}
	if _, err := os.Lstat(f.alloc.Path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("workspace directory after cleanup: %v, want gone", err)
	}
	if _, err := f.provisioner.Lookup(f.sandboxID); !errors.Is(err, workspace.ErrUnprovisioned) {
		t.Errorf("workspace ledger after cleanup: %v, want ErrUnprovisioned", err)
	}
	if rows := managedForNode(t, restartedLC, f.nodeID); len(rows) != 0 {
		t.Errorf("managed containers after cleanup = %+v, want none", rows)
	}
}

// TestNodeRestartReportsUnknownContainerAndLeavesItUntouched puts a managed
// container on the node that no deadline record can explain. Reconciliation
// must name it, require an operator, and the reaper must not touch it: nothing
// on the node may guess its deadline, and re-running the attempt is exactly
// what must not happen.
func TestNodeRestartReportsUnknownContainerAndLeavesItUntouched(t *testing.T) {
	f := newRestartNodeFixture(t, "restart-unknown")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	store, lc := f.restartWorker(t)
	const strayTask = "restart-unknown-stray"
	name, err := runtime.ContainerName(strayTask, runtime.KindExec, 1)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	req := runtime.ExecRequest{
		Kind:      runtime.KindExec,
		TaskID:    strayTask,
		Attempt:   1,
		NodeID:    f.nodeID,
		Image:     f.image,
		Args:      []string{"sh", "-c", "echo stray >> stray.txt; sleep 120"},
		Workspace: f.alloc.Path,
	}
	info, err := lc.Create(ctx, req)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := lc.Start(ctx, info.ID); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		_ = lc.Cleanup(cleanupCtx, name, 5*time.Second)
	})
	waitForWorkspaceFile(t, filepath.Join(f.alloc.Path, "stray.txt"), "stray")

	// No record was ever made durable for this container.
	reconciler, err := NewReconciler(store, lc, f.nodeID)
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	report, err := reconciler.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !report.NeedsAttention() {
		t.Fatalf("an unrecorded managed container must need an operator: %+v", report)
	}
	if len(report.Unknown) != 1 || len(report.Known) != 0 || len(report.Missing) != 0 {
		t.Fatalf("report = %+v, want exactly one unknown container", report)
	}
	entry := report.Unknown[0]
	if entry.Container != name || entry.TaskID != strayTask || entry.Attempt != 1 || entry.NodeID != f.nodeID {
		t.Errorf("unknown entry = %+v, want %s of %s", entry, name, strayTask)
	}
	if entry.Status != StatusUnknown || entry.Action != ActionReport || !entry.Running {
		t.Errorf("unknown status = %s action = %s running = %v, want unknown / report / running", entry.Status, entry.Action, entry.Running)
	}
	if !strings.Contains(entry.Reason, "must not be re-run") {
		t.Errorf("unknown reason = %q, want it to say the attempt must not be re-run", entry.Reason)
	}

	// The reaper acts on trusted records only; with none, it has nothing to do.
	reaper, err := NewReaper(store, lc, f.nodeID, time.Second)
	if err != nil {
		t.Fatalf("NewReaper: %v", err)
	}
	reaped, err := reaper.Reap(ctx)
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if len(reaped.Entries) != 0 {
		t.Fatalf("reap entries = %+v, want none: an unknown container has no record to reap", reaped.Entries)
	}

	// Untouched and not duplicated: the container is still running, it is the
	// only managed container on this node, and its command ran once.
	still, err := lc.Inspect(ctx, name)
	if err != nil {
		t.Fatalf("inspect after reconcile and reap: %v", err)
	}
	if !still.State.Running || still.ID != info.ID {
		t.Errorf("container after reconcile and reap = %+v, want the same running container %s", still.State, info.ID)
	}
	if rows := managedForNode(t, lc, f.nodeID); len(rows) != 1 {
		t.Errorf("managed containers for the node = %d, want 1", len(rows))
	}
	if got := readWorkspaceLines(t, filepath.Join(f.alloc.Path, "stray.txt")); len(got) != 1 || got[0] != "stray" {
		t.Errorf("command output = %v, want a single \"stray\" line: the attempt must not be re-run", got)
	}

	// A second pass gives the same answer.
	again, err := reconciler.Reconcile(ctx)
	if err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if len(again.Unknown) != 1 || again.Unknown[0].Container != name || again.Unknown[0].Status != StatusUnknown {
		t.Errorf("second report unknown = %+v, want the same unknown container", again.Unknown)
	}
}
