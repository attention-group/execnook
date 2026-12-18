package worker

// The node test runs a cleanup job against a real Docker Engine with gVisor on
// a real XFS volume mounted with prjquota, as root inside the node. Unit tests
// prove the order against scripted fakes; this test proves that a container
// which is really running and writing to the workspace is stopped and removed,
// and only then is the directory deleted and the project's limits cleared.
//
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
//	go test -count=1 -run TestNodeCleanup -v ./internal/worker/
//
// The test skips when the volume is unset or the process is not root.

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

const (
	cleanupNodeXFSRootEnv = "EXECNOOK_XFS_ROOT"
	cleanupNodeSocketEnv  = "EXECNOOK_NODE_SOCKET"
	cleanupNodeImageEnv   = "EXECNOOK_NODE_IMAGE"
	cleanupNodeImage      = "alpine:3.20"
)

func TestNodeCleanupTearsDownRunningContainerAndWorkspace(t *testing.T) {
	root := strings.TrimSpace(os.Getenv(cleanupNodeXFSRootEnv))
	if root == "" {
		t.Skipf("node test: set %s to a real XFS volume mounted with prjquota", cleanupNodeXFSRootEnv)
	}
	if os.Geteuid() != 0 {
		t.Skipf("node test: XFS project quotas and workspace ownership need root, this process runs as %d", os.Geteuid())
	}
	socket := strings.TrimSpace(os.Getenv(cleanupNodeSocketEnv))
	if socket == "" {
		if _, err := os.Stat("/var/run/docker.sock"); err != nil {
			t.Skipf("node test: set %s to the node's Docker socket", cleanupNodeSocketEnv)
		}
		socket = "/var/run/docker.sock"
	}
	image := strings.TrimSpace(os.Getenv(cleanupNodeImageEnv))
	if image == "" {
		image = cleanupNodeImage
	}
	quota, err := workspace.NewXFSQuota(root)
	if err != nil {
		t.Fatalf("NewXFSQuota: %v", err)
	}
	provisioner, err := workspace.NewProvisioner(root, t.TempDir(), quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	store, err := NewDeadlineStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	lifecycle := runtime.NewLifecycle(socket, 2*time.Minute)

	const nodeID = "node-clean-test"
	sandboxID := fmt.Sprintf("nodetest-clean-%d", time.Now().UnixNano())
	alloc, err := provisioner.Provision(context.Background(), workspace.Spec{
		SandboxID: sandboxID,
		Quota:     workspace.Quota{Bytes: 8 << 20, Inodes: 20000},
		Owner:     -1,
		Group:     -1,
	})
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = lifecycle.Cleanup(cleanup, sandboxID+"-exec", 5*time.Second)
		_ = os.RemoveAll(alloc.Path)
		_ = quota.ClearLimits(cleanup, alloc.ProjectID)
	})

	taskID := sandboxID + "-exec"
	name, err := runtime.ContainerName(taskID, runtime.KindExec, 1)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	req := runtime.ExecRequest{
		Kind:      runtime.KindExec,
		TaskID:    taskID,
		Attempt:   1,
		NodeID:    nodeID,
		Image:     image,
		Args:      []string{"sh", "-c", "echo alive > /workspace/from-container.txt && sleep 300"},
		Workspace: alloc.Path,
	}
	info, err := lifecycle.Create(context.Background(), req)
	if err != nil {
		t.Fatalf("create container: %v", err)
	}
	now := time.Now().UTC()
	if err := store.Persist(DeadlineRecord{
		Version:    deadlineVersion,
		Container:  name,
		TaskID:     taskID,
		Kind:       string(runtime.KindExec),
		Attempt:    1,
		NodeID:     nodeID,
		Workspace:  alloc.Path,
		Deadline:   now.Add(10 * time.Minute),
		RecordedAt: now,
	}); err != nil {
		t.Fatalf("Persist deadline: %v", err)
	}
	if err := lifecycle.Start(context.Background(), info.ID); err != nil {
		t.Fatalf("start container: %v", err)
	}

	// Wait for the container to prove it is really running with the workspace
	// mounted read-write before cleanup is asked to end it.
	written := filepath.Join(alloc.Path, "from-container.txt")
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, err := os.Stat(written); err == nil {
			break
		}
		if time.Now().After(deadline) {
			running, _ := lifecycle.Inspect(context.Background(), name)
			t.Fatalf("container never wrote %s; inspect=%+v", written, running)
		}
		time.Sleep(250 * time.Millisecond)
	}
	if content, err := os.ReadFile(written); err != nil || strings.TrimSpace(string(content)) != "alive" {
		t.Fatalf("container wrote %q err=%v, want alive", content, err)
	}

	terminator, err := NewSandboxTerminator(store, lifecycle, nodeID, root, 5*time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	reclaimer, err := workspace.NewReclaimer(provisioner, terminator, workspace.ProcMounts{}, quota)
	if err != nil {
		t.Fatalf("NewReclaimer: %v", err)
	}
	job := CleanupJob{
		WorkerID:       nodeID,
		ProjectID:      "node-clean",
		SandboxID:      sandboxID,
		OperationID:    sandboxID + "-cleanup",
		AttemptVersion: 1,
	}
	source := &recordingCleanupSource{jobs: []CleanupJob{job, job}}
	runner, err := NewCleanupRunner(CleanupRunnerOptions{Source: source, Terminator: terminator, Workspace: reclaimer, WorkerID: nodeID})
	if err != nil {
		t.Fatalf("NewCleanupRunner: %v", err)
	}

	result, executed, err := runner.RunOnce(context.Background())
	if err != nil || !executed || !result.Succeeded() {
		t.Fatalf("RunOnce: %+v executed=%v err=%v", result, executed, err)
	}
	if len(result.Termination.Containers) != 1 {
		t.Fatalf("termination = %+v, want one container", result.Termination)
	}
	term := result.Termination.Containers[0]
	if term.Container != name || term.Action != TerminationRemovedRunning {
		t.Fatalf("terminated = %+v, want %s removed_running", term, name)
	}
	if !result.Reclaimed.DirectoryRemoved || !result.Reclaimed.LimitsCleared || !result.Reclaimed.RecordRemoved {
		t.Fatalf("reclaim = %+v, want directory removed, limits cleared and record removed", result.Reclaimed)
	}
	if result.Reclaimed.Freed.Bytes <= 0 || result.Reclaimed.Freed.Inodes < 2 {
		t.Fatalf("freed = %+v, want the written file and directory counted", result.Reclaimed.Freed)
	}

	// The container is gone from the real engine, not merely requested gone.
	if _, err := lifecycle.Inspect(context.Background(), name); !runtime.IsNotFound(err) {
		t.Fatalf("inspect after cleanup: %v, want not-found", err)
	}
	if _, err := os.Lstat(alloc.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("workspace directory after cleanup: %v, want gone", err)
	}
	if _, err := provisioner.Lookup(sandboxID); !errors.Is(err, workspace.ErrUnprovisioned) {
		t.Fatalf("workspace record after cleanup: %v, want ErrUnprovisioned", err)
	}
	if _, err := store.Load(name); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("deadline record after cleanup: %v, want retired", err)
	}
	reports, err := quota.Projects(context.Background())
	if err != nil {
		t.Fatalf("quota report: %v", err)
	}
	for _, report := range reports {
		if report.ID == alloc.ProjectID {
			t.Fatalf("project #%d still has limits after cleanup: %s", report.ID, report)
		}
	}
	if len(source.completions) != 1 || source.completions[0].outcome != CleanupSucceeded {
		t.Fatalf("completions = %+v, want one succeeded", source.completions)
	}

	// Repeating the same cleanup on the real node is safe and succeeds again:
	// nothing is left to stop and the already-forgotten workspace counts as
	// reclaimed.
	second, executed, err := runner.RunOnce(context.Background())
	if err != nil || !executed || !second.Succeeded() {
		t.Fatalf("second RunOnce: %+v executed=%v err=%v", second, executed, err)
	}
	if len(second.Termination.Containers) != 0 {
		t.Fatalf("second termination = %+v, want no containers", second.Termination)
	}
	if second.Reclaimed.DirectoryRemoved || second.Reclaimed.LimitsCleared || second.Reclaimed.RecordRemoved {
		t.Fatalf("second reclaim = %+v, want nothing left to do", second.Reclaimed)
	}
	if len(source.completions) != 2 || source.completions[1].outcome != CleanupSucceeded {
		t.Fatalf("completions = %+v, want two succeeded", source.completions)
	}
}

// recordingCleanupSource hands out pre-set jobs and records completions.
type recordingCleanupSource struct {
	jobs        []CleanupJob
	completions []cleanupCompletion
}

func (s *recordingCleanupSource) ClaimCleanup(context.Context, string, time.Duration) (CleanupJob, error) {
	if len(s.jobs) == 0 {
		return CleanupJob{}, ErrNoCleanupJob
	}
	job := s.jobs[0]
	s.jobs = s.jobs[1:]
	return job, nil
}

func (s *recordingCleanupSource) CompleteCleanup(_ context.Context, job CleanupJob, outcome CleanupOutcome, reason string) error {
	s.completions = append(s.completions, cleanupCompletion{job: job, outcome: outcome, reason: reason})
	return nil
}
