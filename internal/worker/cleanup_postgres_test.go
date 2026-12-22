package worker

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/workspace"
)

// cleanupTestReleaser records ClearLimits calls without running xfs_quota.
type cleanupTestReleaser struct {
	cleared []uint32
	err     error
}

func (r *cleanupTestReleaser) ClearLimits(_ context.Context, projectID uint32) error {
	if r.err != nil {
		return r.err
	}
	r.cleared = append(r.cleared, projectID)
	return nil
}

// failingReclaimer refuses every reclaim with err, to exercise the cleanup
// failure path against the real control plane.
type failingReclaimer struct{ err error }

func (f failingReclaimer) Reclaim(context.Context, string) (workspace.ReclaimResult, error) {
	return workspace.ReclaimResult{}, f.err
}

// TestCleanupRunnerWithPostgresControlPlane drives the whole cleanup contract
// against a real migrated PostgreSQL database and the control plane's own state
// machine: deletion queues one cleanup operation; the assigned worker claims
// it through ClaimOperation, tears the workspace down, and reports through
// FinishManagedSandboxOperation, which marks the sandbox deleted and releases
// its platform quota. A refused teardown leaves the sandbox deleting with
// cleanup_status failed and the quota reserved. Only when set
// EXECNOOK_TEST_POSTGRES_DSN is the test run.
func TestCleanupRunnerWithPostgresControlPlane(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	prefix := "worker-clean-" + time.Now().UTC().Format("150405.000000000")
	project := prefix
	worker := prefix + "-w1"
	otherWorker := prefix + "-w2"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("sql %q: %v", query, err)
		}
	}
	exec("INSERT INTO projects (id, name) VALUES ($1, 'worker-clean')", project)
	exec(`INSERT INTO template_versions
		(project_id, id, name, version, image_ref, cpu_millicores, memory_bytes, workspace_bytes, pids_limit, approval_state)
		VALUES ($1, 'v1', 'clean', '1', 'example/alpine@sha256:' || repeat('b', 64), 250, 536870912, 8388608, 32, 'approved')`, project)
	exec("INSERT INTO project_quota_limits (project_id, resource, maximum) VALUES ($1, 'sandboxes', 5), ($1, 'queued_operations', 5)", project)
	exec(`INSERT INTO worker_nodes (id, disk_id, accepting, lease_until, cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
		VALUES ($1, 'disk-1', true, clock_timestamp() + interval '1 hour', 1000, 1073741824, 1073741824, 128),
		       ($2, 'disk-2', true, clock_timestamp() + interval '1 hour', 1000, 1073741824, 1073741824, 128)`,
		worker, otherWorker)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, query := range []string{
			"DELETE FROM execution_requests WHERE project_id=$1",
			"DELETE FROM operation_attempts WHERE project_id=$1",
			"DELETE FROM sandbox_operations WHERE project_id=$1",
			"DELETE FROM sandbox_renew_keys WHERE project_id=$1",
			"DELETE FROM sandbox_create_keys WHERE project_id=$1",
			"DELETE FROM sandboxes WHERE project_id=$1",
			"DELETE FROM usage_reservations WHERE project_id=$1",
			"DELETE FROM project_quota_limits WHERE project_id=$1",
			"DELETE FROM project_members WHERE project_id=$1",
			"DELETE FROM worker_instances WHERE worker_id IN ($1,$2)",
			"DELETE FROM worker_nodes WHERE id IN ($1,$2)",
		} {
			args := []any{project}
			if strings.Contains(query, "worker_nodes") || strings.Contains(query, "worker_instances") {
				args = []any{worker, otherWorker}
			}
			if _, err := db.ExecContext(cleanup, query, args...); err != nil {
				t.Logf("cleanup %q: %v", query, err)
			}
		}
	})

	// makeReady creates a sandbox and finishes its initialize operation through
	// the control plane's own functions, leaving it ready to be deleted.
	makeReady := func(key string) postgres.ManagedSandbox {
		t.Helper()
		created, err := postgres.CreateManagedSandbox(ctx, db, project, key, "v1", 300)
		if err != nil {
			t.Fatalf("CreateManagedSandbox(%s): %v", key, err)
		}
		serverTime := time.Now().UTC()
		version, err := postgres.ClaimOperation(ctx, db, project, created.ID+"-init", worker, serverTime.Add(time.Minute))
		if err != nil {
			t.Fatalf("claim initialize: %v", err)
		}
		if err := postgres.FinishManagedSandboxOperation(ctx, db, project, created.ID+"-init", worker, version, postgres.OperationSucceeded); err != nil {
			t.Fatalf("finish initialize: %v", err)
		}
		view, err := postgres.GetManagedSandbox(ctx, db, project, created.ID)
		if err != nil || view.Status != "ready" {
			t.Fatalf("sandbox after initialize = %+v err=%v, want ready", view, err)
		}
		return created
	}
	querySandbox := func(id string) (state, cleanupStatus string, quotaReserved int) {
		t.Helper()
		if err := db.QueryRowContext(ctx, "SELECT state, cleanup_status FROM sandboxes WHERE project_id=$1 AND id=$2", project, id).
			Scan(&state, &cleanupStatus); err != nil {
			t.Fatalf("read sandbox %s: %v", id, err)
		}
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM usage_reservations WHERE project_id=$1 AND resource='sandboxes' AND id=$2", project, id).
			Scan(&quotaReserved); err != nil {
			t.Fatalf("read sandbox quota reservation for %s: %v", id, err)
		}
		return state, cleanupStatus, quotaReserved
	}
	queryOperation := func(opID string) (result string, attempt string) {
		t.Helper()
		if err := db.QueryRowContext(ctx, "SELECT COALESCE(result,'') FROM sandbox_operations WHERE project_id=$1 AND id=$2", project, opID).Scan(&result); err != nil {
			t.Fatalf("read operation %s: %v", opID, err)
		}
		if err := db.QueryRowContext(ctx, "SELECT COALESCE(result,'') FROM operation_attempts WHERE project_id=$1 AND operation_id=$2 AND version=1", project, opID).Scan(&attempt); err != nil {
			t.Fatalf("read attempt of %s: %v", opID, err)
		}
		return result, attempt
	}

	// Local node state: a real provisioner, real reclaimer and real terminator
	// over a scripted engine with no containers.
	root, stateDir := t.TempDir(), t.TempDir()
	provisioner, err := workspace.NewProvisioner(root, stateDir, &fakeInitQuotaRunner{})
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	store, err := NewDeadlineStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	engine := newCleanupEngine(nil)
	terminator, err := NewSandboxTerminator(store, engine, worker, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	releaser := &cleanupTestReleaser{}
	// The reclaimer reads the node's mount table. macOS has no
	// /proc/self/mountinfo, so point it at an empty table for the test; the real
	// proc table is exercised by the node tests on Linux.
	emptyMounts := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(emptyMounts, nil, 0o600); err != nil {
		t.Fatalf("write empty mount table: %v", err)
	}
	reclaimer, err := workspace.NewReclaimer(provisioner, terminator, workspace.ProcMounts{File: emptyMounts}, releaser)
	if err != nil {
		t.Fatalf("NewReclaimer: %v", err)
	}
	source := &PostgresCleanupJobs{DB: db}

	// --- Scene 1: deletion, claim, confirmed teardown, deleted state. ---
	sb1 := makeReady("clean-key-ok")
	ws1, err := provisioner.Provision(ctx, workspace.Spec{SandboxID: sb1.ID, Quota: workspace.Quota{Bytes: 8 << 20, Inodes: workspace.DefaultInodes}, Owner: os.Getuid(), Group: os.Getgid()})
	if err != nil {
		t.Fatalf("provision workspace: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ws1.Path, "kept.txt"), []byte("data"), 0o600); err != nil {
		t.Fatalf("write workspace file: %v", err)
	}
	deleted, err := postgres.RequestSandboxDeletion(ctx, db, project, sb1.ID)
	if err != nil {
		t.Fatalf("RequestSandboxDeletion: %v", err)
	}
	if deleted.Status != "deleting" || deleted.CleanupStatus != "pending" {
		t.Fatalf("requested deletion = %+v, want deleting/pending", deleted)
	}
	if got, err := source.ClaimCleanup(ctx, otherWorker, time.Minute); !errors.Is(err, ErrNoCleanupJob) || got != (CleanupJob{}) {
		t.Fatalf("other worker claim = %+v, %v; want ErrNoCleanupJob", got, err)
	}
	runner, err := NewCleanupRunner(CleanupRunnerOptions{
		Source:        source,
		Terminator:    terminator,
		Workspace:     reclaimer,
		WorkerID:      worker,
		LeaseDuration: time.Minute,
	})
	if err != nil {
		t.Fatalf("NewCleanupRunner: %v", err)
	}
	result, executed, err := runner.RunOnce(ctx)
	if err != nil || !executed || !result.Succeeded() {
		t.Fatalf("RunOnce: %+v executed=%v err=%v", result, executed, err)
	}
	if result.Job.ProjectID != project || result.Job.SandboxID != sb1.ID || result.Job.OperationID != sb1.ID+"-cleanup" ||
		result.Job.AttemptVersion != 1 || result.Job.WorkerID != worker {
		t.Fatalf("claimed cleanup job = %+v", result.Job)
	}
	if !result.Reclaimed.DirectoryRemoved || !result.Reclaimed.LimitsCleared || !result.Reclaimed.RecordRemoved {
		t.Fatalf("reclaim result = %+v, want directory, limits and record all handled", result.Reclaimed)
	}
	if len(releaser.cleared) != 1 || releaser.cleared[0] != ws1.ProjectID {
		t.Fatalf("cleared limits = %v, want project %d", releaser.cleared, ws1.ProjectID)
	}
	if _, err := os.Lstat(ws1.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("workspace directory still exists: %v", err)
	}
	if _, err := provisioner.Lookup(sb1.ID); !errors.Is(err, workspace.ErrUnprovisioned) {
		t.Fatalf("workspace record still present: %v", err)
	}
	state, cleanupStatus, reserved := querySandbox(sb1.ID)
	if state != "deleted" || cleanupStatus != "complete" || reserved != 0 {
		t.Fatalf("sandbox after cleanup = state %q cleanup %q quota_reserved %d, want deleted/complete/0", state, cleanupStatus, reserved)
	}
	opResult, attemptResult := queryOperation(sb1.ID + "-cleanup")
	if opResult != "succeeded" || attemptResult != "succeeded" {
		t.Fatalf("cleanup operation = result %q attempt %q, want succeeded", opResult, attemptResult)
	}
	if _, executed, err := runner.RunOnce(ctx); err != nil || executed {
		t.Fatalf("second RunOnce executed=%v err=%v, want nothing to do", executed, err)
	}
	stale := result.Job
	stale.AttemptVersion = 99
	if err := source.CompleteCleanup(ctx, stale, CleanupFailed, "stale"); !errors.Is(err, postgres.ErrOperationLeaseConflict) {
		t.Fatalf("stale completion error = %v, want ErrOperationLeaseConflict", err)
	}
	if state, cleanupStatus, _ := querySandbox(sb1.ID); state != "deleted" || cleanupStatus != "complete" {
		t.Fatalf("stale completion changed sandbox: %q/%q", state, cleanupStatus)
	}

	// --- Scene 2: a refused teardown is reported failed and keeps everything. ---
	sb2 := makeReady("clean-key-fail")
	ws2, err := provisioner.Provision(ctx, workspace.Spec{SandboxID: sb2.ID, Quota: workspace.Quota{Bytes: 8 << 20, Inodes: workspace.DefaultInodes}, Owner: os.Getuid(), Group: os.Getgid()})
	if err != nil {
		t.Fatalf("provision second workspace: %v", err)
	}
	if _, err := postgres.RequestSandboxDeletion(ctx, db, project, sb2.ID); err != nil {
		t.Fatalf("RequestSandboxDeletion(fail): %v", err)
	}
	failing, err := NewCleanupRunner(CleanupRunnerOptions{
		Source:     source,
		Terminator: terminator,
		Workspace:  failingReclaimer{err: workspace.ErrStillMounted},
		WorkerID:   worker,
	})
	if err != nil {
		t.Fatalf("NewCleanupRunner(failing): %v", err)
	}
	result, executed, err = failing.RunOnce(ctx)
	if !errors.Is(err, workspace.ErrStillMounted) || !executed || result.Succeeded() || result.Outcome != CleanupFailed || !result.Reported {
		t.Fatalf("failing RunOnce: %+v executed=%v err=%v", result, executed, err)
	}
	state, cleanupStatus, reserved = querySandbox(sb2.ID)
	if state != "deleting" || cleanupStatus != "failed" || reserved != 1 {
		t.Fatalf("failed cleanup changed sandbox = state %q cleanup %q quota_reserved %d, want deleting/failed/1", state, cleanupStatus, reserved)
	}
	opResult, attemptResult = queryOperation(sb2.ID + "-cleanup")
	if opResult != "failed" || attemptResult != "failed" {
		t.Fatalf("failed cleanup operation = result %q attempt %q, want failed", opResult, attemptResult)
	}
	if _, err := os.Lstat(ws2.Path); err != nil {
		t.Fatalf("workspace of failed cleanup was touched: %v", err)
	}
	if _, err := provisioner.Lookup(sb2.ID); err != nil {
		t.Fatalf("workspace record of failed cleanup was touched: %v", err)
	}
	// Re-running finds the failed operation is no longer claimable: the
	// control plane records the failure and waits for operator handling.
	if _, executed, err := failing.RunOnce(ctx); err != nil || executed {
		t.Fatalf("re-run after failed cleanup executed=%v err=%v, want nothing claimable", executed, err)
	}

	// --- Scene 3: cleanup waits behind an unfinished earlier operation. ---
	sb3 := makeReady("clean-key-queue")
	execID, err := postgres.SubmitExecution(ctx, db, project, sb3.ID, "exec-key", execution.Request{Argv: []string{"true"}})
	if err != nil {
		t.Fatalf("SubmitExecution: %v", err)
	}
	if _, err := postgres.ClaimOperation(ctx, db, project, execID, worker, time.Now().UTC().Add(time.Minute)); err != nil {
		t.Fatalf("claim execute operation: %v", err)
	}
	if _, err := postgres.RequestSandboxDeletion(ctx, db, project, sb3.ID); err != nil {
		t.Fatalf("RequestSandboxDeletion(queue): %v", err)
	}
	if got, err := source.ClaimCleanup(ctx, worker, time.Minute); !errors.Is(err, ErrNoCleanupJob) {
		t.Fatalf("cleanup overtook an unfinished operation: %+v %v", got, err)
	}
	if err := postgres.FinishOperation(ctx, db, project, execID, worker, 1, postgres.OperationInterrupted); err != nil {
		t.Fatalf("finish execute operation: %v", err)
	}
	// sb3 has no workspace on the node: reclaim reports ErrUnprovisioned, which
	// the runner treats as already reclaimed.
	result, executed, err = runner.RunOnce(ctx)
	if err != nil || !executed || !result.Succeeded() || result.Job.SandboxID != sb3.ID {
		t.Fatalf("RunOnce(queue): %+v executed=%v err=%v", result, executed, err)
	}
	state, cleanupStatus, reserved = querySandbox(sb3.ID)
	if state != "deleted" || cleanupStatus != "complete" || reserved != 0 {
		t.Fatalf("queued cleanup result = state %q cleanup %q quota_reserved %d, want deleted/complete/0", state, cleanupStatus, reserved)
	}
}
