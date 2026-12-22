package worker

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/workspace"
)

// TestInitRunnerWithPostgresControlPlane runs the initialization job against a
// real migrated PostgreSQL database and the control plane's own sandbox state
// machine: CreateManagedSandbox queues the initialize operation, the worker
// claims it through ClaimOperation, provisions and verifies the workspace, and
// reports through FinishManagedSandboxOperation. Only then does the sandbox
// become ready; a workspace whose quota cannot be verified ends failed.
//
// It is optional like the registration integration test: set
// EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated database. Without it the
// test is skipped and go test ./... stays green on machines without PostgreSQL.
func TestInitRunnerWithPostgresControlPlane(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	prefix := "worker-init-" + time.Now().UTC().Format("150405.000000000")
	project := prefix
	worker := prefix + "-w1"
	otherWorker := prefix + "-w2"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("sql %q: %v", query, err)
		}
	}
	exec("INSERT INTO projects (id, name) VALUES ($1, 'worker-init')", project)
	exec(`INSERT INTO template_versions
		(project_id, id, name, version, image_ref, cpu_millicores, memory_bytes, workspace_bytes, pids_limit, approval_state)
		VALUES ($1, 'v1', 'init', '1', 'example/alpine@sha256:' || repeat('a', 64), 250, 536870912, 8388608, 32, 'approved')`, project)
	exec("INSERT INTO project_quota_limits (project_id, resource, maximum) VALUES ($1, 'sandboxes', 5), ($1, 'queued_operations', 5)", project)
	exec(`INSERT INTO worker_nodes (id, disk_id, accepting, lease_until, cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
		VALUES ($1, 'disk-1', true, clock_timestamp() + interval '1 hour', 1000, 1073741824, 1073741824, 128),
		       ($2, 'disk-2', true, clock_timestamp() + interval '1 hour', 1000, 1073741824, 1073741824, 128)`,
		worker, otherWorker)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, query := range []string{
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
			if strings.Contains(query, "worker_") && strings.Contains(query, "IN ($1,$2)") {
				args = []any{worker, otherWorker}
			}
			if _, err := db.ExecContext(cleanup, query, args...); err != nil {
				t.Logf("cleanup %q: %v", query, err)
			}
		}
		// template_versions rows are immutable by trigger and stay; the prefix
		// is unique per run so they do not affect another test.
	})

	source := &PostgresInitJobs{DB: db}
	quota := workspace.Quota{Bytes: 8 << 20, Inodes: workspace.DefaultInodes}
	reports := &recordingQuotaReports{reports: []workspace.ProjectReport{
		healthyInitReport(10000, quota),
		healthyInitReport(10001, quota),
	}}
	root, state := t.TempDir(), t.TempDir()
	provisioner, err := workspace.NewProvisioner(root, state, &fakeInitQuotaRunner{})
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	runner, err := NewInitRunner(InitRunnerOptions{
		Source:        source,
		Workspace:     provisioner,
		Quota:         reports,
		WorkerID:      worker,
		LeaseDuration: time.Minute,
		Owner:         os.Getuid(),
		Group:         os.Getgid(),
	})
	if err != nil {
		t.Fatalf("NewInitRunner: %v", err)
	}

	// Sandbox 1: the happy path.
	created, err := postgres.CreateManagedSandbox(ctx, db, project, "init-key-ok", "v1", 300)
	if err != nil {
		t.Fatalf("CreateManagedSandbox: %v", err)
	}
	if created.Status != "creating" {
		t.Fatalf("new sandbox status = %s, want creating", created.Status)
	}
	// The job belongs to the assigned worker only.
	if job, err := source.ClaimInitialization(ctx, otherWorker, time.Minute); !errors.Is(err, ErrNoInitJob) || job != (InitJob{}) {
		t.Fatalf("other worker claim = %+v %v, want ErrNoInitJob", job, err)
	}
	result, executed, err := runner.RunOnce(ctx)
	if err != nil || !executed || !result.Succeeded() {
		t.Fatalf("RunOnce: %+v executed=%v err=%v", result, executed, err)
	}
	if result.Job.ProjectID != project || result.Job.SandboxID != created.ID || result.Job.OperationID != created.ID+"-init" ||
		result.Job.AttemptVersion != 1 || result.Job.WorkspaceBytes != 8<<20 {
		t.Fatalf("claimed job = %+v", result.Job)
	}
	var stateName string
	var idleSet bool
	var initResult string
	var attempts int
	var opResult string
	if err := db.QueryRowContext(ctx, "SELECT state, idle_expires_at IS NOT NULL FROM sandboxes WHERE project_id=$1 AND id=$2", project, created.ID).
		Scan(&stateName, &idleSet); err != nil {
		t.Fatalf("read sandbox: %v", err)
	}
	if stateName != "ready" || !idleSet {
		t.Fatalf("sandbox after init = state %q idle_set %v, want ready with idle deadline", stateName, idleSet)
	}
	if err := db.QueryRowContext(ctx, "SELECT result, attempt_version FROM sandbox_operations WHERE project_id=$1 AND id=$2", project, created.ID+"-init").
		Scan(&initResult, &attempts); err != nil {
		t.Fatalf("read operation: %v", err)
	}
	if initResult != "succeeded" || attempts != 1 {
		t.Fatalf("operation = result %q attempt_version %d", initResult, attempts)
	}
	if err := db.QueryRowContext(ctx, "SELECT result FROM operation_attempts WHERE project_id=$1 AND operation_id=$2 AND version=1", project, created.ID+"-init").
		Scan(&opResult); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if opResult != "succeeded" {
		t.Fatalf("attempt result = %q", opResult)
	}
	var queued int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM usage_reservations WHERE project_id=$1 AND resource='queued_operations'", project).
		Scan(&queued); err != nil {
		t.Fatalf("queued reservations: %v", err)
	}
	if queued != 0 {
		t.Fatalf("queued operation reservations = %d, want the init queue slot released", queued)
	}
	// Nothing left to claim, and a stale attempt cannot overwrite the result.
	if _, executed, err := runner.RunOnce(ctx); err != nil || executed {
		t.Fatalf("second RunOnce executed=%v err=%v, want nothing to do", executed, err)
	}
	stale := result.Job
	stale.AttemptVersion = 99
	if err := source.CompleteInitialization(ctx, stale, InitFailed, "stale"); !errors.Is(err, postgres.ErrOperationLeaseConflict) {
		t.Fatalf("stale completion error = %v, want ErrOperationLeaseConflict", err)
	}

	// Sandbox 2: provisioning succeeds but the volume does not report the
	// requested limits, so the job must fail and the sandbox must not be ready.
	reports.reports = []workspace.ProjectReport{healthyInitReport(10000, quota)}
	failing, err := postgres.CreateManagedSandbox(ctx, db, project, "init-key-fail", "v1", 300)
	if err != nil {
		t.Fatalf("CreateManagedSandbox (failing): %v", err)
	}
	result, executed, err = runner.RunOnce(ctx)
	if !errors.Is(err, ErrQuotaUnverified) || !executed || result.Succeeded() || result.Outcome != InitFailed || !result.Reported {
		t.Fatalf("failing RunOnce: %+v executed=%v err=%v", result, executed, err)
	}
	if result.Job.SandboxID != failing.ID {
		t.Fatalf("failing job = %+v, want sandbox %s", result.Job, failing.ID)
	}
	if err := db.QueryRowContext(ctx, "SELECT state FROM sandboxes WHERE project_id=$1 AND id=$2", project, failing.ID).
		Scan(&stateName); err != nil {
		t.Fatalf("read failing sandbox: %v", err)
	}
	if stateName != "failed" {
		t.Fatalf("sandbox with unverified quota = %q, want failed", stateName)
	}
	if err := db.QueryRowContext(ctx, "SELECT result FROM sandbox_operations WHERE project_id=$1 AND id=$2", project, failing.ID+"-init").
		Scan(&initResult); err != nil {
		t.Fatalf("read failing operation: %v", err)
	}
	if initResult != "failed" {
		t.Fatalf("failing operation result = %q", initResult)
	}
	// The first sandbox stayed ready.
	if err := db.QueryRowContext(ctx, "SELECT state FROM sandboxes WHERE project_id=$1 AND id=$2", project, created.ID).
		Scan(&stateName); err != nil || stateName != "ready" {
		t.Fatalf("first sandbox state = %q err=%v, want ready", stateName, err)
	}
}
