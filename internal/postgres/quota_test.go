package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestProjectQuotaPostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("EXECNOOK_TEST_POSTGRES_DSN is unset")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	project := fmt.Sprintf("quota-%d", time.Now().UnixNano())
	for _, statement := range []string{
		"INSERT INTO projects (id, name) VALUES ($1, $1)",
		"INSERT INTO template_versions (project_id, id, name, version, image_ref) VALUES ($1, 'test', 'example', '1', 'example/alpine@sha256:' || repeat('a', 64))",
		"INSERT INTO sandboxes (project_id, id, template_version_id, cpu_millicores, memory_bytes, workspace_bytes, pids_limit) VALUES ($1, 'sandbox', 'test', 1, 1, 1, 1)",
		"INSERT INTO project_quota_limits (project_id, resource, maximum) VALUES ($1, 'queued_operations', 1)",
	} {
		if _, err := db.ExecContext(ctx, statement, project); err != nil {
			t.Fatal(err)
		}
	}

	submit := func(id string, commit bool) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := QueueOperationWithQuota(ctx, tx, project, "sandbox", id, "execute"); err != nil {
			return err
		}
		if commit {
			return tx.Commit()
		}
		return tx.Rollback()
	}

	if err := submit("rolled-back", false); err != nil {
		t.Fatal(err)
	}

	type outcome struct {
		id  string
		err error
	}
	results := make(chan outcome, 2)
	start := make(chan struct{})
	for _, id := range []string{"first", "second"} {
		go func(id string) {
			<-start
			results <- outcome{id, submit(id, true)}
		}(id)
	}
	close(start)
	var accepted string
	var rejected int
	for i := 0; i < cap(results); i++ {
		result := <-results
		switch {
		case result.err == nil:
			accepted = result.id
		case errors.Is(result.err, ErrProjectQuotaExceeded):
			rejected++
		default:
			t.Fatalf("submit %s: %v", result.id, result.err)
		}
	}
	if accepted == "" || rejected != 1 {
		t.Fatalf("expected one acceptance and one quota rejection: accepted=%q rejected=%d", accepted, rejected)
	}
	var operationID, reservationID string
	var sequence, used, operations, reservations int64
	if err := db.QueryRowContext(ctx, `
		SELECT operation.id, operation.sequence, reservation.id, quota.used,
		       (SELECT count(*) FROM sandbox_operations WHERE project_id = $1),
		       (SELECT count(*) FROM usage_reservations WHERE project_id = $1)
		FROM sandbox_operations AS operation
		JOIN usage_reservations AS reservation USING (project_id)
		JOIN project_quota_limits AS quota USING (project_id, resource)
		WHERE operation.project_id = $1
	`, project).Scan(&operationID, &sequence, &reservationID, &used, &operations, &reservations); err != nil {
		t.Fatal(err)
	}
	if operationID != accepted || reservationID != accepted || sequence != 1 || used != 1 || operations != 1 || reservations != 1 {
		t.Fatalf("unexpected committed submission: operation=%q sequence=%d reservation=%q used=%d operations=%d reservations=%d", operationID, sequence, reservationID, used, operations, reservations)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, expected := range []bool{true, false} {
		released, err := ReleaseProjectQuota(ctx, tx, project, QueuedOperationQuota, accepted)
		if err != nil || released != expected {
			t.Fatalf("release: released=%t want=%t err=%v", released, expected, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := submit("after-release", true); err != nil {
		t.Fatal(err)
	}
}
