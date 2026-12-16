package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	_ "github.com/lib/pq"
)

func TestSandboxCreateIdempotencyPostgres(t *testing.T) {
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

	project := "sandbox-create-key-" + time.Now().UTC().Format("20060102T150405.000000000")
	other := project + "-other"
	for _, owner := range []string{project, other} {
		if _, err := db.ExecContext(ctx, "INSERT INTO projects (id, name) VALUES ($1, 'create key test')", owner); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO template_versions (project_id, id, name, version, image_ref) VALUES ($1, 'v1', 'example', '1', 'example/alpine@sha256:' || repeat('a', 64))", owner); err != nil {
			t.Fatal(err)
		}
	}
	begin := func() *sql.Tx {
		t.Helper()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback() })
		return tx
	}
	create := func(tx *sql.Tx, owner, sandboxID string) {
		t.Helper()
		_, err := tx.ExecContext(ctx, `INSERT INTO sandboxes
			(project_id, id, template_version_id, cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
			VALUES ($1, $2, 'v1', 100, 1024, 1024, 10)`, owner, sandboxID)
		if err != nil {
			t.Fatal(err)
		}
	}
	firstHash := sha256.Sum256([]byte("request v1"))
	changedHash := sha256.Sum256([]byte("request v2"))

	first, second := begin(), begin()
	id, claimed, err := ClaimSandboxCreateKey(ctx, first, project, "same-key", firstHash, "first")
	if id != "first" || !claimed || err != nil {
		t.Fatalf("first claim: %s %t %v", id, claimed, err)
	}
	create(first, project, id)
	var firstPID, secondPID int
	if err := first.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&firstPID); err != nil {
		t.Fatal(err)
	}
	if err := second.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&secondPID); err != nil {
		t.Fatal(err)
	}
	type claimResult struct {
		id      string
		claimed bool
		err     error
	}
	result := make(chan claimResult, 1)
	go func() {
		id, claimed, err := ClaimSandboxCreateKey(ctx, second, project, "same-key", firstHash, "second")
		result <- claimResult{id, claimed, err}
	}()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked bool
		if err := db.QueryRowContext(ctx, "SELECT $1::integer = ANY(pg_blocking_pids($2))", firstPID, secondPID).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case r := <-result:
			t.Fatalf("duplicate claim returned before commit: %+v", r)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	if err := first.Commit(); err != nil {
		t.Fatal(err)
	}
	if replay := <-result; replay.id != "first" || replay.claimed || replay.err != nil {
		t.Fatalf("duplicate claim: %+v", replay)
	}
	if err := second.Commit(); err != nil {
		t.Fatal(err)
	}

	conflict := begin()
	if _, _, err := ClaimSandboxCreateKey(ctx, conflict, project, "same-key", changedHash, "different"); !errors.Is(err, ErrSandboxCreateKeyConflict) {
		t.Fatalf("different request: %v", err)
	}
	independent := begin()
	id, claimed, err = ClaimSandboxCreateKey(ctx, independent, other, "same-key", changedHash, "independent")
	if id != "independent" || !claimed || err != nil {
		t.Fatalf("independent project: %s %t %v", id, claimed, err)
	}
	create(independent, other, id)
	if err := independent.Commit(); err != nil {
		t.Fatal(err)
	}

	aborted := begin()
	if _, claimed, err := ClaimSandboxCreateKey(ctx, aborted, project, "retry-key", firstHash, "uncreated"); !claimed || err != nil {
		t.Fatalf("claim in failed create: %t %v", claimed, err)
	}
	if err := aborted.Commit(); err == nil {
		t.Fatal("an idempotency record must not survive without its sandbox")
	}

	retry := begin()
	id, claimed, err = ClaimSandboxCreateKey(ctx, retry, project, "retry-key", firstHash, "recovered")
	if id != "recovered" || !claimed || err != nil {
		t.Fatalf("retry after failed create: %s %t %v", id, claimed, err)
	}
	create(retry, project, id)
	if err := retry.Commit(); err != nil {
		t.Fatal(err)
	}
}
