package workspace

// The reconciliation tests that need a real volume. Three things can only be
// proven on one: that the hand-written parser agrees with the table xfs_quota
// actually prints, that a limit cleared by a pass leaves the volume's report (its
// absence is the release), and that a project reserved and limited without a
// directory is exactly what the pass finds and releases.
//
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	EXECNOOK_XFS_STATE=/var/lib/execnook/workspace-state \
//	go test -count=1 -run TestNodeReconcile -v ./internal/workspace/

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// reconcileNode builds the reconciler a node runs, with the real report and the
// real mount table. The container probe stays scripted: which containers belong
// to a sandbox is the worker's knowledge, not the volume's.
func reconcileNode(t *testing.T, n xfsNode, p *Provisioner, containers ContainerProbe) *Reconciler {
	t.Helper()
	reclaimer := reclaimNode(t, n, p, containers)
	r, err := NewReconciler(p, reclaimer, n.quota)
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	return r
}

// projectRow reads the volume's report through the package's own parser, so the
// assertion uses the same reading the reconciler acts on. Absence of a row is the
// release: XFS drops a project that has no files and no limits.
func projectRow(t *testing.T, n xfsNode, projectID uint32) (ProjectReport, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), DefaultQuotaTimeout)
	defer cancel()
	reports, err := n.quota.Projects(ctx)
	if err != nil {
		t.Fatalf("Projects: %v", err)
	}
	for _, report := range reports {
		if report.ID == projectID && report.Name == "" {
			return report, true
		}
	}
	return ProjectReport{}, false
}

// outcomeOf returns the pass's outcome for one finding.
func outcomeOf(t *testing.T, result Result, kind FindingKind, name string) Outcome {
	t.Helper()
	for _, outcome := range result.Outcomes {
		if outcome.Finding.Kind != kind {
			continue
		}
		label := outcome.Finding.SandboxID
		if label == "" {
			label = fmt.Sprintf("#%d", outcome.Finding.ProjectID)
		}
		if label == name {
			return outcome
		}
	}
	t.Fatalf("the pass has no %s outcome for %s: %+v", kind, name, result.Outcomes)
	return Outcome{}
}

func TestNodeReconcileReadsTheVolumeReport(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)
	alloc := n.sandbox(t, p, Quota{Bytes: 8 << 20, Inodes: 1000})

	ctx, cancel := context.WithTimeout(context.Background(), DefaultQuotaTimeout)
	defer cancel()
	reports, err := n.quota.Projects(ctx)
	if err != nil {
		t.Fatalf("Projects: %v", err)
	}
	var found *ProjectReport
	for i, report := range reports {
		if report.ID == alloc.ProjectID && report.Name == "" {
			found = &reports[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("the report does not list project %d: %v", alloc.ProjectID, reports)
	}
	// The parser has to see the limits the provisioner just set; a row read
	// without them would make every allocation look like a phantom.
	if !found.InodesReported {
		t.Fatalf("the inode columns were not read from the real table: %+v", *found)
	}
	if !found.HasLimits() {
		t.Fatalf("the report does not show the limits of project %d: %+v", alloc.ProjectID, *found)
	}
	if !found.Managed() {
		t.Fatalf("project %d was read as unmanaged", alloc.ProjectID)
	}
	t.Logf("report row for project %d: %s", alloc.ProjectID, found.String())
}

func TestNodeReconcileFinishesAnInterruptedTeardown(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)
	alloc := n.sandbox(t, p, Quota{Bytes: 8 << 20, Inodes: 1000})

	// A teardown that died after the directory was removed but before the limits
	// were released: the record still names a project nothing accounts to.
	if err := os.WriteFile(filepath.Join(alloc.Path, "left.bin"), make([]byte, 64<<10), 0o600); err != nil {
		t.Fatalf("cannot write into the workspace: %v", err)
	}
	if err := os.RemoveAll(alloc.Path); err != nil {
		t.Fatalf("cannot remove the workspace directory: %v", err)
	}
	if row, found := projectRow(t, n, alloc.ProjectID); !found || !row.HasLimits() {
		t.Fatalf("project %d lost its limits before the pass, so there is nothing to reconcile: %+v", alloc.ProjectID, row)
	}

	r := reconcileNode(t, n, p, &fakeContainers{})
	result, err := r.Recover(context.Background())
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if !result.Complete() {
		t.Fatalf("the pass left failures: %+v", result.Outcomes)
	}
	if result.Reclaimed() != 1 {
		t.Fatalf("reclaimed %d workspaces, want 1: %+v", result.Reclaimed(), result.Outcomes)
	}
	reclaimed := outcomeOf(t, result, FindingOrphanedRecord, alloc.SandboxID)
	t.Logf("reclaimed %s: %s", alloc.SandboxID, reclaimed.Detail)
	if !reclaimed.Done || reclaimed.Err != nil {
		t.Fatalf("the orphaned record was not finished: %+v", reclaimed)
	}
	if _, found := projectRow(t, n, alloc.ProjectID); found {
		t.Fatalf("project %d still has an entry on the volume after the pass", alloc.ProjectID)
	}
	if _, err := p.Lookup(alloc.SandboxID); !errors.Is(err, ErrUnprovisioned) {
		t.Fatalf("the record survived the pass: %v", err)
	}

	// The pass is a fixpoint: a second one finds nothing, which is what makes a
	// restart in the middle of a reconciliation safe.
	again, err := r.Recover(context.Background())
	if err != nil {
		t.Fatalf("second Recover: %v", err)
	}
	if len(again.Plan.Actionable()) != 0 {
		t.Fatalf("the second pass still has work: %v", kindsOf(again.Plan))
	}
}

func TestNodeReconcileQuarantinesAnUntrackedDirectory(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)

	name := fmt.Sprintf("nodetest-orphan-%d", time.Now().UnixNano())
	path := filepath.Join(n.root, name)
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("cannot create the untracked directory %s: %v", path, err)
	}
	if err := os.WriteFile(filepath.Join(path, "unknown.bin"), make([]byte, 4096), 0o600); err != nil {
		t.Fatalf("cannot write into the untracked directory: %v", err)
	}

	r := reconcileNode(t, n, p, &fakeContainers{})
	result, err := r.Recover(context.Background())
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Quarantined() != 1 {
		t.Fatalf("quarantined %d directories, want 1: %+v", result.Quarantined(), result.Outcomes)
	}
	moved := outcomeOf(t, result, FindingUntrackedDirectory, name).MovedTo
	if moved == "" {
		t.Fatalf("the pass quarantined %s without saying where: %+v", name, result.Outcomes)
	}
	t.Logf("moved %s to %s", path, moved)
	t.Cleanup(func() {
		if err := os.RemoveAll(moved); err != nil {
			t.Logf("cleanup: cannot remove %s: %v", moved, err)
		}
	})
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the untracked directory still holds its workspace name: %v", err)
	}
	// The quarantine is a move, not a deletion: whatever was in the directory is
	// still there for an operator to look at.
	if _, err := os.Stat(filepath.Join(moved, "unknown.bin")); err != nil {
		t.Fatalf("the quarantined contents are gone: %v", err)
	}
	if !strings.HasPrefix(filepath.Base(moved), name+"-") {
		t.Fatalf("the quarantined name %q does not carry the original name", filepath.Base(moved))
	}

	// The volume's workspace namespace is clean again.
	next, err := r.Inspect(context.Background())
	if err != nil {
		t.Fatalf("second Inspect: %v", err)
	}
	if len(next.Actionable()) != 0 {
		t.Fatalf("the second pass still has work: %v", kindsOf(next))
	}
}

func TestNodeReconcileReleasesAProjectNothingUses(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)

	// The state a crash leaves between reserving an ID and recording the
	// allocation: the volume carries the limits, no directory and no record.
	p.mu.Lock()
	projectID, err := p.ledger.reserveProjectID()
	p.mu.Unlock()
	if err != nil {
		t.Fatalf("reserveProjectID: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), DefaultQuotaTimeout)
	defer cancel()
	if err := n.quota.SetHardLimits(ctx, projectID, Quota{Bytes: 4 << 20, Inodes: 500}); err != nil {
		t.Fatalf("SetHardLimits: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), DefaultQuotaTimeout)
		defer cleanupCancel()
		if err := n.quota.ClearLimits(cleanupCtx, projectID); err != nil {
			t.Logf("cleanup: cannot clear the limits of project %d: %v", projectID, err)
		}
	})
	if row, found := projectRow(t, n, projectID); !found || !row.HasLimits() {
		t.Fatalf("project %d does not show the limits the test set: %+v", projectID, row)
	}

	r := reconcileNode(t, n, p, &fakeContainers{})
	result, err := r.Recover(context.Background())
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	t.Logf("pass cleared %d limit sets: %+v", result.LimitsCleared(), result.Outcomes)
	if result.LimitsCleared() != 1 {
		t.Fatalf("cleared %d limit sets, want 1: %+v", result.LimitsCleared(), result.Outcomes)
	}
	if row, found := projectRow(t, n, projectID); found {
		t.Fatalf("project %d still shows an entry after the pass: %+v", projectID, row)
	}
	// The ID stays reserved: a released ID is never handed out again, so the
	// next allocation cannot merge its accounting with this one.
	if next, err := p.ledger.reserveProjectID(); err != nil || next <= projectID {
		t.Fatalf("the next allocation got project %d after %d was released (%v)", next, projectID, err)
	}
}
