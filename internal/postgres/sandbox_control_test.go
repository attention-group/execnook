package postgres

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/sandbox"
)

func TestManagedSandboxLifecyclePostgres(t *testing.T) {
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
	project := "managed-" + time.Now().Format("150405.000000000")
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO projects (id, name) VALUES ($1, 'managed')", project)
	exec(`INSERT INTO template_versions
        (project_id, id, name, version, image_ref, cpu_millicores, memory_bytes, workspace_bytes, pids_limit, approval_state)
        VALUES ($1, 'v1', 'example', '1', 'example/alpine@sha256:' || repeat('a', 64), 750, 1073741824, 3221225472, 128, 'approved'),
               ($1, 'v2', 'example', '2', 'example/alpine@sha256:' || repeat('b', 64), 1000, 2147483648, 4294967296, 256, 'approved')`, project)
	for _, query := range []string{
		"UPDATE template_versions SET cpu_millicores=1 WHERE project_id=$1 AND id='v1'",
		"UPDATE template_versions SET image_ref='example/alpine@sha256:' || repeat('c', 64) WHERE project_id=$1 AND id='v1'",
		"DELETE FROM template_versions WHERE project_id=$1 AND id='v1'",
		"INSERT INTO template_versions (project_id, id, name, version, image_ref) VALUES ($1, 'tagged', 'example', '3', 'example/alpine:latest')",
	} {
		_, err := db.ExecContext(ctx, query, project)
		var state interface{ SQLState() string }
		if !errors.As(err, &state) || state.SQLState() != "23514" {
			t.Fatalf("invalid version write accepted or failed unexpectedly: %s: %v", query, err)
		}
	}
	exec("INSERT INTO project_quota_limits (project_id, resource, maximum) VALUES ($1, 'sandboxes', 5), ($1, 'queued_operations', 5)", project)
	prefix := project + "-"
	exec(`INSERT INTO worker_nodes (id, disk_id, accepting, lease_until, cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
		VALUES ($1, 'disk', false, clock_timestamp()+interval '1 hour', 1000, 2147483648, 2147483648, 256),
		       ($2, 'disk', true, clock_timestamp()-interval '1 second', 1000, 2147483648, 2147483648, 256),
		       ($3, 'disk', true, clock_timestamp()+interval '1 hour', 1000, 2147483648, 2147483648, 256),
		       ($4, 'disk', true, clock_timestamp()+interval '1 hour', 1000, 2147483648, 3221225472, 256)`,
		prefix+"a", prefix+"b", prefix+"c", prefix+"d")

	created, err := CreateManagedSandbox(ctx, db, project, "key", "v1", 300)
	if err != nil || created.Status != sandbox.Creating {
		t.Fatalf("create: %+v %v", created, err)
	}
	replay, err := CreateManagedSandbox(ctx, db, project, "key", "v1", 300)
	if err != nil || replay.ID != created.ID {
		t.Fatalf("replay: %+v %v", replay, err)
	}
	if _, err := CreateManagedSandbox(ctx, db, project, "key", "v1", 301); !errors.Is(err, ErrSandboxCreateKeyConflict) {
		t.Fatalf("conflicting replay: %v", err)
	}
	if _, err := CreateManagedSandbox(ctx, db, project, "other-key", "v1", 300); !errors.Is(err, ErrNoWorkerCapacity) {
		t.Fatalf("second allocation exceeded capacity: %v", err)
	}
	var worker, version, image string
	var resources templateResources
	err = db.QueryRowContext(ctx, `
        SELECT s.worker_id, s.template_version_id, v.image_ref, s.cpu_millicores,
               s.memory_bytes, s.workspace_bytes, s.pids_limit
        FROM sandboxes s JOIN template_versions v ON (v.project_id,v.id)=(s.project_id,s.template_version_id)
        WHERE s.project_id=$1 AND s.id=$2`, project, created.ID).
		Scan(&worker, &version, &image, &resources.cpu, &resources.memory, &resources.workspace, &resources.pids)
	want := templateResources{cpu: 750, memory: 1073741824, workspace: 3221225472, pids: 128}
	if err != nil || worker != prefix+"d" || version != "v1" || image != "example/alpine@sha256:"+strings.Repeat("a", 64) || resources != want {
		t.Fatalf("sandbox binding: worker=%q version=%q image=%q resources=%+v err=%v", worker, version, image, resources, err)
	}
	if _, err := CreateManagedSandbox(ctx, db, project, "", "v2", 300); !errors.Is(err, ErrNoWorkerCapacity) {
		t.Fatalf("v2 requires more workspace than any worker provides: %v", err)
	}
	if _, err := GetManagedSandbox(ctx, db, project+"-other", created.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("cross-project get: %v", err)
	}
	list, err := ListManagedSandboxes(ctx, db, project, "", 10)
	if err != nil || len(list) != 1 || list[0].ID != created.ID {
		t.Fatalf("list: %+v %v", list, err)
	}
	if _, err := ClaimOperation(ctx, db, project, created.ID+"-init", prefix+"a", time.Now().Add(time.Minute)); !errors.Is(err, ErrOperationLeaseConflict) {
		t.Fatalf("another node claimed init: %v", err)
	}
	snapshot, err := RequestSandboxDeletion(ctx, db, project, created.ID)
	if err != nil || snapshot.Status != sandbox.Deleting || snapshot.CleanupStatus != "pending" {
		t.Fatalf("delete: %+v %v", snapshot, err)
	}
	snapshot, err = RequestSandboxDeletion(ctx, db, project, created.ID)
	if err != nil || snapshot.Status != sandbox.Deleting {
		t.Fatalf("repeat delete: %+v %v", snapshot, err)
	}
	var initResult string
	var requests int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT result FROM sandbox_operations WHERE project_id=$1 AND id=$2),
		(SELECT count(*) FROM sandbox_operations WHERE project_id=$1 AND id=$3)`, project, created.ID+"-init", created.ID+"-cleanup").Scan(&initResult, &requests); err != nil || initResult != "interrupted" || requests != 1 {
		t.Fatalf("queue after delete: init=%s cleanup=%d error=%v", initResult, requests, err)
	}
}
