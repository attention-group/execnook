package postgres

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/sandbox"
	_ "github.com/lib/pq"
)

func TestCompareAndSetSandboxStatePostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	project := "sandbox-cas-" + time.Now().UTC().Format("20060102T150405.000000000")
	otherProject := project + "-other"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{project, otherProject} {
		exec("INSERT INTO projects (id, name) VALUES ($1, 'CAS test')", id)
		exec("INSERT INTO template_versions (project_id, id, name, version, image_ref) VALUES ($1, 'v1', 'example', '1', 'example/alpine@sha256:' || repeat('a', 64))", id)
	}
	exec(`INSERT INTO sandboxes
		(project_id, id, template_version_id, cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
		VALUES ($1, 'shared', 'v1', 100, 1024, 1024, 10)`, project)
	exec(`INSERT INTO sandboxes
		(project_id, id, template_version_id, state, cancellation_pending,
		 cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
		VALUES ($1, 'shared', 'v1', 'deleting', true, 100, 1024, 1024, 10)`, otherProject)

	checkError := func(projectID string, expected SandboxState, next sandbox.State, want error) {
		t.Helper()
		_, err := CompareAndSetSandboxState(ctx, db, projectID, "shared", expected, next)
		if !errors.Is(err, want) {
			t.Fatalf("transition %+v to %s: got %v, want %v", expected, next, err, want)
		}
	}
	initial := SandboxState{State: sandbox.Creating}
	checkError(project, initial, sandbox.Deleted, sandbox.ErrInvalidTransition)
	checkError(otherProject, initial, sandbox.Ready, ErrSandboxStateConflict)
	checkError(otherProject, SandboxState{State: sandbox.Deleting}, sandbox.Deleted, ErrSandboxStateConflict)
	checkError(otherProject, SandboxState{State: sandbox.Deleting, CancellationPending: true}, sandbox.Deleted, sandbox.ErrInvalidTransition)

	first, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Rollback()
	second, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Rollback()

	var firstPID, secondPID int
	if err := first.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&firstPID); err != nil {
		t.Fatal(err)
	}
	if err := second.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&secondPID); err != nil {
		t.Fatal(err)
	}
	winner := sandbox.Ready
	newVersion, err := CompareAndSetSandboxState(ctx, first, project, "shared", initial, winner)
	if err != nil || newVersion != 1 {
		t.Fatalf("first update: version %d, error %v", newVersion, err)
	}

	secondResult := make(chan error, 1)
	go func() {
		_, err := CompareAndSetSandboxState(ctx, second, project, "shared", initial, sandbox.Failed)
		secondResult <- err
	}()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked bool
		err := db.QueryRowContext(ctx, "SELECT $1::integer = ANY(pg_blocking_pids($2))", firstPID, secondPID).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case err := <-secondResult:
			t.Fatalf("second update completed before the first transaction committed: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	if err := first.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-secondResult; !errors.Is(err, ErrSandboxStateConflict) {
		t.Fatalf("second update: got %v, want %v", err, ErrSandboxStateConflict)
	}
	if err := second.Commit(); err != nil {
		t.Fatal(err)
	}
	checkError(project, SandboxState{State: winner}, sandbox.Deleting, ErrSandboxStateConflict)

	var state sandbox.State
	var version int64
	var cancellationPending bool
	read := func(projectID string) {
		t.Helper()
		err := db.QueryRowContext(ctx, `SELECT state, state_version, cancellation_pending
			FROM sandboxes WHERE project_id = $1 AND id = 'shared'`, projectID).
			Scan(&state, &version, &cancellationPending)
		if err != nil {
			t.Fatal(err)
		}
	}
	read(project)
	if state != winner || version != 1 || cancellationPending {
		t.Fatalf("winning row = %s/%d/%t, want %s/1/false", state, version, cancellationPending, winner)
	}
	read(otherProject)
	if state != sandbox.Deleting || version != 0 || !cancellationPending {
		t.Fatalf("other project's row changed to %s/%d/%t", state, version, cancellationPending)
	}
}
