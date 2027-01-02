package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/sdk"
)

// Run only on a disposable cluster. Keep both sides of each restore for inspection.
func TestRestoreAndResume(t *testing.T) {
	if os.Getenv("EXECNOOK_TEST_RESUME_DRILL") != "1" {
		t.Skip("set EXECNOOK_TEST_RESUME_DRILL=1 with libpq settings for a disposable cluster")
	}
	fresh := func() string {
		t.Helper()
		name := "execnook_resume_" + strings.ToLower(rand.Text())
		restoreTool(t, "createdb", "-T", "template0", name)
		t.Log("database", name)
		return name
	}
	source := fresh()
	files, err := filepath.Glob("../../migrations/[0-9][0-9][0-9][0-9]_*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("migrations: %v %v", files, err)
	}
	for _, file := range files {
		restoreTool(t, "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", source, "-f", file)
	}
	t.Setenv("EXECNOOK_TEST_POSTGRES_DSN", "dbname="+source)
	f := newSandboxFixture(t, 2*time.Minute)
	ctx := f.ctx
	client := func(db *sql.DB, project, token string) *sdk.Client {
		t.Helper()
		server := httptest.NewServer(httpapi.NewSandboxHandler(sandboxDBService{db: db}))
		t.Cleanup(server.Close)
		c, err := sdk.NewClient(server.URL, project, token, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	original := client(f.db, f.project, f.token)
	create := sdk.CreateRequest{TemplateVersionID: "v1", TTLSeconds: 300}
	box, err := original.CreateSandbox(ctx, "box", create)
	if err != nil {
		t.Fatal(err)
	}
	initID := box.ID + "-init"
	version, err := postgres.ClaimOperation(ctx, f.db, f.project, initID, f.node, time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if err := postgres.FinishManagedSandboxOperation(ctx, f.db, f.project, initID, f.node, version, postgres.OperationSucceeded); err != nil {
		t.Fatal(err)
	}

	// The source stays quiescent during each dump. Only the restored copy handles retries.
	restore := func(wantBlocker string) (*sql.DB, *sdk.Client) {
		t.Helper()
		f.exec("UPDATE worker_nodes SET accepting=false WHERE id=$1", f.node)
		archive := filepath.Join(t.TempDir(), "snapshot.dump")
		restoreTool(t, "pg_dump", "-Fc", "-f", archive, "-d", source)
		name := fresh()
		restoreTool(t, "pg_restore", "--exit-on-error", "-d", name, archive)
		check := exec.CommandContext(ctx, "psql", "-X", "-d", name, "-f", "../../ops/postgres/check_restore.sql")
		out, err := check.CombinedOutput()
		if wantBlocker == "" {
			if err != nil {
				t.Fatalf("restore check: %v: %s", err, out)
			}
		} else if err == nil || !strings.Contains(string(out), wantBlocker) {
			t.Fatalf("expected restore blocker %q, got %v: %s", wantBlocker, err, out)
		}
		db, err := sql.Open("postgres", "dbname="+name)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db, client(db, f.project, f.token)
	}

	clean, resumed := restore("")
	retry, err := resumed.CreateSandbox(ctx, "box", create)
	if err != nil || retry.ID != box.ID {
		t.Fatalf("create replay: %+v %v", retry, err)
	}
	view, err := resumed.GetSandbox(ctx, box.ID)
	if err != nil || view.Status != "ready" || !view.ExpiresAt.Equal(retry.ExpiresAt) {
		t.Fatalf("restored sandbox: %+v %v", view, err)
	}
	renewed, err := resumed.RenewSandbox(ctx, box.ID, "renew", 600)
	if err != nil || !renewed.ExpiresAt.After(view.ExpiresAt) {
		t.Fatalf("new renewal: %+v %v", renewed, err)
	}
	again, err := resumed.RenewSandbox(ctx, box.ID, "renew", 600)
	if err != nil || !again.ExpiresAt.Equal(renewed.ExpiresAt) {
		t.Fatalf("renewal replay: %+v %v", again, err)
	}
	if _, err := resumed.RenewSandbox(ctx, box.ID, "renew", 601); !hasRestoreStatus(err, http.StatusConflict) {
		t.Fatalf("renewal conflict: %v", err)
	}

	checkRestoreUsage(t, ctx, clean, f.project)

	// Record a lost result through the control-plane recovery transition.
	// No command runs and no node cleanup is exercised in this database drill.
	command := sdk.ExecutionRequest{Argv: []string{"go", "test"}}
	job, err := original.SubmitExecution(ctx, box.ID, "command", command)
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := postgres.ClaimExecutionJob(ctx, f.db, f.node)
	if err != nil || attempt.ID != job.ID {
		t.Fatalf("claim: %+v %v", attempt, err)
	}
	if err := postgres.MarkExecutionStarted(ctx, f.db, f.project, job.ID, f.node, attempt.Version); err != nil {
		t.Fatal(err)
	}
	f.exec("UPDATE operation_attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE project_id=$1 AND operation_id=$2", f.project, job.ID)
	if err := postgres.FinishRecoveredExecution(ctx, f.db, f.project, job.ID, f.node, attempt.Version); err != nil {
		t.Fatal(err)
	}

	blocked, reader := restore("unknown_execution project=" + f.project + " resource=" + job.ID)
	other := client(blocked, f.other, f.otherToken)
	if _, err := other.GetExecution(ctx, job.ID); !hasRestoreStatus(err, http.StatusNotFound) {
		t.Fatalf("other project: %v", err)
	}
	unknown, err := reader.GetExecution(ctx, job.ID)
	if err != nil || unknown.ID != job.ID || unknown.Status != "interrupted" || unknown.Reason != "result_unknown" || unknown.ExitCode != nil || unknown.StartedAt == nil || unknown.FinishedAt == nil {
		t.Fatalf("unknown result: %+v %v", unknown, err)
	}
	replay, err := reader.SubmitExecution(ctx, box.ID, "command", command)
	if err != nil || replay.ID != unknown.ID || replay.Status != unknown.Status || replay.Reason != unknown.Reason {
		t.Fatalf("execution replay: %+v %v", replay, err)
	}
	if _, err := reader.SubmitExecution(ctx, box.ID, "command", sdk.ExecutionRequest{Argv: []string{"other"}}); !hasRestoreStatus(err, http.StatusConflict) {
		t.Fatalf("key conflict: %v", err)
	}
	if _, err := postgres.ClaimExecutionJob(ctx, blocked, f.node); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unexpected claim: %v", err)
	}
	var attempts int
	if err := blocked.QueryRowContext(ctx, "SELECT count(*) FROM operation_attempts WHERE project_id=$1 AND operation_id=$2", f.project, job.ID).Scan(&attempts); err != nil || attempts != 1 {
		t.Fatalf("attempts=%d: %v", attempts, err)
	}
	checkRestoreUsage(t, ctx, blocked, f.project)
}

func restoreTool(t *testing.T, tool string, args ...string) {
	t.Helper()
	if out, err := exec.CommandContext(t.Context(), tool, args...).CombinedOutput(); err != nil {
		t.Fatalf("%s: %v: %s", tool, err, out)
	}
}

func hasRestoreStatus(err error, status int) bool {
	var problem *sdk.APIError
	return errors.As(err, &problem) && problem.StatusCode == status
}

func checkRestoreUsage(t *testing.T, ctx context.Context, db *sql.DB, project string) {
	t.Helper()
	var boxes, used, queue int
	err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM sandboxes WHERE project_id=$1),
 (SELECT used FROM project_quota_limits WHERE project_id=$1 AND resource='sandboxes'),
 (SELECT used FROM project_quota_limits WHERE project_id=$1 AND resource='queued_operations')`, project).Scan(&boxes, &used, &queue)
	if err != nil || boxes != 1 || used != 1 || queue != 0 {
		t.Fatalf("boxes=%d used=%d queued=%d: %v", boxes, used, queue, err)
	}
}
