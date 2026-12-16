package postgres

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestOperationLeasePostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("EXECNOOK_TEST_POSTGRES_DSN is unset")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO projects (id, name) VALUES ('op-a', 'A'), ('op-b', 'B');
		INSERT INTO template_versions (project_id, id, name, version, image_ref) VALUES ('op-a', 'test', 'example', '1', 'example/alpine@sha256:' || repeat('a', 64));
		INSERT INTO sandboxes (project_id, id, template_version_id, cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
		VALUES ('op-a', 'sandbox', 'test', 1, 1, 1, 1)
	`); err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{"first", "second"} {
		seq, err := QueueOperation(ctx, tx, "op-a", "sandbox", id, "execute")
		if err != nil || seq != int64(i+1) {
			t.Fatalf("queue %s: sequence=%d err=%v", id, seq, err)
		}
	}
	validUntil := time.Now().Add(time.Hour)
	if _, err := ClaimOperation(ctx, tx, "op-b", "first", "worker", validUntil); !errors.Is(err, ErrOperationLeaseConflict) {
		t.Fatalf("cross-project claim: %v", err)
	}
	attempt, err := ClaimOperation(ctx, tx, "op-a", "first", "worker", validUntil)
	if err != nil || attempt != 1 {
		t.Fatalf("claim: attempt=%d err=%v", attempt, err)
	}
	var owner string
	var expiresAt time.Time
	if err := tx.QueryRowContext(ctx, `
		SELECT worker_id, lease_expires_at FROM operation_attempts
		WHERE project_id = 'op-a' AND operation_id = 'first' AND version = $1
	`, attempt).Scan(&owner, &expiresAt); err != nil || owner != "worker" || expiresAt.Sub(validUntil).Abs() > time.Millisecond {
		t.Fatalf("persisted lease: owner=%q expiration=%v err=%v", owner, expiresAt, err)
	}
	if _, err := ClaimOperation(ctx, tx, "op-a", "first", "other", validUntil); !errors.Is(err, ErrOperationLeaseConflict) {
		t.Fatalf("duplicate claim: %v", err)
	}
	for _, stale := range []struct {
		project string
		worker  string
		version int64
	}{
		{"op-b", "worker", attempt},
		{"op-a", "other", attempt},
		{"op-a", "worker", attempt - 1},
	} {
		if err := FinishOperation(ctx, tx, stale.project, "first", stale.worker, stale.version, OperationSucceeded); !errors.Is(err, ErrOperationLeaseConflict) {
			t.Fatalf("stale write must fail: %v", err)
		}
	}
	if err := FinishOperation(ctx, tx, "op-a", "first", "worker", attempt, OperationSucceeded); err != nil {
		t.Fatal(err)
	}
	var status OperationResult
	if err := tx.QueryRowContext(ctx, `
		SELECT operation.result FROM sandbox_operations AS operation
		JOIN operation_attempts AS attempt
		ON (operation.project_id, operation.id, operation.attempt_version) =
		   (attempt.project_id, attempt.operation_id, attempt.version)
		WHERE operation.id = 'first' AND attempt.result = operation.result
	`).Scan(&status); err != nil || status != OperationSucceeded {
		t.Fatalf("finish must persist both records: result=%q err=%v", status, err)
	}
	if err := FinishOperation(ctx, tx, "op-a", "first", "worker", attempt, OperationFailed); !errors.Is(err, ErrOperationLeaseConflict) {
		t.Fatalf("duplicate finish: %v", err)
	}
	if _, err := ClaimOperation(ctx, tx, "op-a", "second", "worker", time.Now().Add(-time.Hour)); !errors.Is(err, ErrOperationLeaseConflict) {
		t.Fatalf("already expired claim: %v", err)
	}
	expiring, err := ClaimOperation(ctx, tx, "op-a", "second", "worker", validUntil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE operation_attempts SET lease_expires_at = clock_timestamp()
		WHERE operation_id = 'second' AND version = $1
	`, expiring); err != nil {
		t.Fatal(err)
	}
	if err := FinishOperation(ctx, tx, "op-a", "second", "worker", expiring, OperationSucceeded); !errors.Is(err, ErrOperationLeaseConflict) {
		t.Fatalf("expired attempt write: %v", err)
	}
	if _, err := ClaimOperation(ctx, tx, "op-a", "second", "other", validUntil); !errors.Is(err, ErrOperationLeaseConflict) {
		t.Fatalf("must not automatically retry an in-flight operation: %v", err)
	}
}

// Test FIFO and workspace exclusivity under real PostgreSQL row contention.
func TestOperationLeaseConcurrentClaimPostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("EXECNOOK_TEST_POSTGRES_DSN is unset")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	project := "claim-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, statement := range []string{
		"INSERT INTO projects (id, name) VALUES ($1, 'Claim concurrency')",
		"INSERT INTO template_versions (project_id, id, name, version, image_ref) VALUES ($1, 'test', 'example', '1', 'example/alpine@sha256:' || repeat('a', 64))",
		`INSERT INTO sandboxes (project_id, id, template_version_id, cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
          VALUES ($1, 'sandbox', 'test', 1, 1, 1, 1)`,
	} {
		if _, err := tx.ExecContext(ctx, statement, project); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := QueueOperation(ctx, tx, project, "sandbox", "contested", "execute"); err != nil {
		t.Fatal(err)
	}
	if _, err := QueueOperation(ctx, tx, project, "sandbox", "next", "execute"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	locked, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer locked.Rollback()
	if _, err := locked.ExecContext(ctx, `
		SELECT id FROM sandbox_operations WHERE project_id = $1 AND id = 'contested' FOR UPDATE
	`, project); err != nil {
		t.Fatal(err)
	}
	validUntil := time.Now().Add(time.Hour)
	for _, id := range []string{"contested", "next"} {
		if _, err := ClaimOperation(ctx, db, project, id, "worker", validUntil); !errors.Is(err, ErrOperationLeaseConflict) {
			t.Fatalf("claim %s while queue head is locked: %v", id, err)
		}
	}
	if err := locked.Rollback(); err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		attempt int64
		worker  string
		err     error
	}
	start := make(chan struct{})
	outcomes := make(chan outcome, 2)
	for _, worker := range []string{"one", "two"} {
		go func(worker string) {
			<-start
			attempt, err := ClaimOperation(ctx, db, project, "contested", worker, time.Now().Add(time.Hour))
			outcomes <- outcome{attempt, worker, err}
		}(worker)
	}
	close(start)
	var wins, conflicts int
	var owner string
	for range 2 {
		got := <-outcomes
		switch {
		case got.attempt == 1 && got.err == nil:
			wins++
			owner = got.worker
		case got.attempt == 0 && errors.Is(got.err, ErrOperationLeaseConflict):
			conflicts++
		default:
			t.Fatalf("claim: attempt=%d err=%v", got.attempt, got.err)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatalf("wins=%d conflicts=%d", wins, conflicts)
	}
	var attempts int
	if err := db.QueryRowContext(ctx, `
		SELECT count(*) FROM operation_attempts WHERE project_id = $1 AND operation_id = 'contested'
	`, project).Scan(&attempts); err != nil || attempts != 1 {
		t.Fatalf("persisted attempts=%d err=%v", attempts, err)
	}
	if _, err := ClaimOperation(ctx, db, project, "next", "worker", validUntil); !errors.Is(err, ErrOperationLeaseConflict) {
		t.Fatalf("claim while queue head is active: %v", err)
	}
	if err := FinishOperation(ctx, db, project, "contested", owner, 1, OperationSucceeded); err != nil {
		t.Fatal(err)
	}
	if attempt, err := ClaimOperation(ctx, db, project, "next", "worker", validUntil); err != nil || attempt != 1 {
		t.Fatalf("claim next after head finishes: attempt=%d err=%v", attempt, err)
	}
}
