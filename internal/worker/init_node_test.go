package worker

// The node test is the only one that runs initialization against a real XFS
// volume mounted with prjquota and root privileges. The unit tests prove the
// runner's decisions against a recording xfs_quota; this test proves that a
// job which reported success really left a directory owned by the container
// identity with a hard limit the kernel enforces.
//
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	go test -count=1 -run TestNodeInitJob -v ./internal/worker/
//
// The state directory defaults to a temporary directory of the test binary.
// When the volume is unset (or the process is not root) the test skips.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/workspace"
)

const (
	initNodeXFSRootEnv  = "EXECNOOK_XFS_ROOT"
	initNodeXFSStateEnv = "EXECNOOK_XFS_STATE"
)

func TestNodeInitJobProvisionsAndEnforcesRealQuota(t *testing.T) {
	root := strings.TrimSpace(os.Getenv(initNodeXFSRootEnv))
	if root == "" {
		t.Skipf("node test: set %s to a real XFS volume mounted with prjquota", initNodeXFSRootEnv)
	}
	if os.Geteuid() != 0 {
		t.Skipf("node test: attaching a project and setting its limits needs root, this process runs as %d", os.Geteuid())
	}
	quota, err := workspace.NewXFSQuota(root)
	if err != nil {
		t.Fatalf("NewXFSQuota: %v", err)
	}
	state := strings.TrimSpace(os.Getenv(initNodeXFSStateEnv))
	if state == "" {
		state = t.TempDir()
	} else if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatalf("state dir %q: %v", state, err)
	}
	provisioner, err := workspace.NewProvisioner(root, state, quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}

	const sandboxID = "nodetest-init-%d"
	job := InitJob{
		WorkerID:        "node-init-test",
		ProjectID:       "node-init",
		SandboxID:       fmt.Sprintf(sandboxID, time.Now().UnixNano()),
		OperationID:     "node-init-op",
		AttemptVersion:  1,
		WorkspaceBytes:  8 << 20,
		WorkspaceInodes: 20000,
	}
	job.OperationID = job.SandboxID + "-init"
	source := &recordingInitSource{jobs: []InitJob{job}}
	// The default identity is the container identity (65532:65532); running
	// with it is the point of the node test.
	runner, err := NewInitRunner(InitRunnerOptions{Source: source, Workspace: provisioner, Quota: quota, WorkerID: "node-init-test"})
	if err != nil {
		t.Fatalf("NewInitRunner: %v", err)
	}

	result, executed, err := runner.RunOnce(context.Background())
	if err != nil || !executed || !result.Succeeded() {
		t.Fatalf("RunOnce: %+v executed=%v err=%v", result, executed, err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), workspace.DefaultQuotaTimeout)
		defer cancel()
		if rmErr := os.RemoveAll(result.Allocation.Path); rmErr != nil {
			t.Logf("cleanup: cannot remove %s: %v", result.Allocation.Path, rmErr)
		}
		if clearErr := quota.ClearLimits(cleanup, result.Allocation.ProjectID); clearErr != nil {
			t.Logf("cleanup: cannot clear limits of project %d: %v", result.Allocation.ProjectID, clearErr)
		}
	})
	if len(source.completions) != 1 || source.completions[0].outcome != InitSucceeded {
		t.Fatalf("completions = %+v, want one succeeded", source.completions)
	}

	info, err := os.Lstat(result.Allocation.Path)
	if err != nil {
		t.Fatalf("workspace directory: %v", err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Fatalf("workspace directory mode = %v", info.Mode())
	}
	stat := info.Sys().(*syscall.Stat_t)
	if int(stat.Uid) != workspace.DefaultOwner || int(stat.Gid) != workspace.DefaultGroup {
		t.Fatalf("workspace owner = %d:%d, want %d:%d", stat.Uid, stat.Gid, workspace.DefaultOwner, workspace.DefaultGroup)
	}

	reports, err := quota.Projects(context.Background())
	if err != nil {
		t.Fatalf("Projects: %v", err)
	}
	checked := false
	for _, report := range reports {
		if report.ID != result.Allocation.ProjectID {
			continue
		}
		checked = true
		if report.HardBlocks <= 0 || report.HardInodes != job.WorkspaceInodes {
			t.Fatalf("volume report for project #%d = %s, want hard limits %d bytes / %d inodes",
				report.ID, report, job.WorkspaceBytes, job.WorkspaceInodes)
		}
	}
	if !checked {
		t.Fatalf("project #%d missing from the volume report", result.Allocation.ProjectID)
	}

	// The kernel must refuse writes past the byte limit the init job applied.
	file, err := os.OpenFile(filepath.Join(result.Allocation.Path, "fill.bin"), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("create fill file: %v", err)
	}
	buf := make([]byte, 1<<20)
	var written int64
	for i := 0; i < 16; i++ {
		n, writeErr := file.Write(buf)
		written += int64(n)
		if writeErr != nil {
			break
		}
	}
	if err := file.Sync(); err != nil && written < job.WorkspaceBytes {
		t.Logf("sync after write stop: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Logf("close after write stop: %v", err)
	}
	if written > job.WorkspaceBytes {
		t.Fatalf("workspace accepted %d bytes, past its %d byte limit", written, job.WorkspaceBytes)
	}
	if written < job.WorkspaceBytes-(1<<20) {
		t.Fatalf("write stopped at %d bytes, far below the %d byte limit", written, job.WorkspaceBytes)
	}
}
