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

func TestSandboxRenewalPostgres(t *testing.T) {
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

	project := "sandbox-renewal-" + time.Now().UTC().Format("20060102T150405.000000000")
	other := project + "-other"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, owner := range []string{project, other} {
		exec("INSERT INTO projects (id, name) VALUES ($1, 'renewal test')", owner)
		exec("INSERT INTO template_versions (project_id, id, name, version, image_ref) VALUES ($1, 'v1', 'example', '1', 'example/alpine@sha256:' || repeat('a', 64))", owner)
		for _, id := range []string{"shared", "expired", "hard-expired", "legacy", "deleting"} {
			exec(`INSERT INTO sandboxes (project_id, id, template_version_id, state, cpu_millicores,
				memory_bytes, workspace_bytes, pids_limit)
				VALUES ($1, $2, 'v1', 'ready', 100, 1024, 1024, 10)`, owner, id)
		}
	}
	exec(`UPDATE sandboxes SET hard_expires_at = statement_timestamp() + interval '5 minutes',
		idle_expires_at = statement_timestamp() + interval '1 minute'
		WHERE project_id = $1 AND id = 'shared'`, project)
	exec(`UPDATE sandboxes SET hard_expires_at = statement_timestamp() + interval '5 minutes',
		idle_expires_at = statement_timestamp() - interval '1 second'
		WHERE project_id = $1 AND id = 'expired'`, project)
	exec(`UPDATE sandboxes SET hard_expires_at = statement_timestamp() - interval '1 second',
		idle_expires_at = statement_timestamp() - interval '1 second'
		WHERE project_id = $1 AND id = 'hard-expired'`, project)
	exec(`UPDATE sandboxes SET state = 'deleting', hard_expires_at = statement_timestamp() + interval '5 minutes',
		idle_expires_at = statement_timestamp() + interval '1 minute'
		WHERE project_id = $1 AND id = 'deleting'`, project)

	renew := func(owner, id string, ttl time.Duration, want error) time.Time {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		deadline, err := RenewSandbox(ctx, tx, owner, id, ttl)
		if !errors.Is(err, want) {
			t.Fatalf("renew %s/%s (%s): %v, want %v", owner, id, ttl, err, want)
		}
		if err == nil {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
		return deadline
	}

	renew(project, "shared", 0, ErrInvalidSandboxTTL)
	renew(project, "missing", time.Minute, sql.ErrNoRows)
	renew(other, "shared", time.Minute, ErrSandboxStateConflict)
	renew(project, "legacy", time.Minute, ErrSandboxStateConflict)
	renew(project, "expired", time.Minute, ErrSandboxExpired)
	renew(project, "hard-expired", time.Minute, ErrSandboxExpired)
	renew(project, "deleting", time.Minute, ErrSandboxStateConflict)
	renew(project, "shared", 6*time.Minute, ErrSandboxLifetimeExceeded)
	deadline := renew(project, "shared", 2*time.Minute, nil)
	if !renew(project, "shared", time.Second, nil).Equal(deadline) {
		t.Fatal("a shorter renewal must preserve the existing deadline")
	}
	var current, hard time.Time
	if err := db.QueryRowContext(ctx, `SELECT idle_expires_at, hard_expires_at
		FROM sandboxes WHERE project_id = $1 AND id = 'shared'`, project).Scan(&current, &hard); err != nil {
		t.Fatal(err)
	}
	if !current.Equal(deadline) || !current.Before(hard) {
		t.Fatalf("unexpected deadlines: current %s, hard %s, requested %s", current, hard, deadline)
	}

	deleting, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer deleting.Rollback()
	if _, err := CompareAndSetSandboxState(ctx, deleting, project, "shared", SandboxState{State: sandbox.Ready}, sandbox.Deleting); err != nil {
		t.Fatal(err)
	}
	renewal, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer renewal.Rollback()
	var deletingPID, renewalPID int
	if err := deleting.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&deletingPID); err != nil {
		t.Fatal(err)
	}
	if err := renewal.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&renewalPID); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	go func() {
		_, err := RenewSandbox(ctx, renewal, project, "shared", 3*time.Minute)
		result <- err
	}()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked bool
		if err := db.QueryRowContext(ctx, "SELECT $1::integer = ANY(pg_blocking_pids($2))", deletingPID, renewalPID).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case err := <-result:
			t.Fatalf("renewal ran without waiting for the sandbox lock: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	if err := deleting.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, ErrSandboxStateConflict) {
		t.Fatalf("renew after state transition: %v", err)
	}
}
