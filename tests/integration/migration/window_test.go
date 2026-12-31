package migration

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// This drill creates two databases. Keep them for inspection on a disposable
// cluster so a failed upgrade or reconciliation can be investigated.
func TestMigrationWindow(t *testing.T) {
	if os.Getenv("EXECNOOK_TEST_MIGRATION_DRILL") != "1" {
		t.Skip("set EXECNOOK_TEST_MIGRATION_DRILL=1 with libpq settings for a disposable cluster")
	}
	run := func(tool string, input []byte, wantError string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), tool, args...)
		cmd.Dir = "../../.."
		cmd.Stdin = bytes.NewReader(input)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if wantError != "" {
			if err == nil || !strings.Contains(stderr.String(), wantError) {
				t.Fatalf("%s: expected %q, got %v: %s", tool, wantError, err, stderr.String())
			}
		} else if err != nil {
			t.Fatalf("%s: %v: %s", tool, err, stderr.String())
		}
		return string(out)
	}
	fresh := func() string {
		t.Helper()
		db := "execnook_drill_" + strings.ToLower(rand.Text())
		run("createdb", nil, "", "-T", "template0", db)
		t.Log("database", db)
		return db
	}
	psql := func(db, wantError string, args ...string) string {
		t.Helper()
		return strings.TrimSpace(run("psql", nil, wantError, append([]string{"-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-d", db}, args...)...))
	}
	const upgrade = "ops/postgres/upgrade_0022.sql"
	const check = "ops/postgres/check_restore.sql"
	source := fresh()
	files, err := filepath.Glob("../../../migrations/[0-9][0-9][0-9][0-9]_*.sql")
	if err != nil || len(files) < 22 {
		t.Fatalf("migrations: %v %v", files, err)
	}
	for i, path := range files[:21] {
		if !strings.HasPrefix(filepath.Base(path), fmt.Sprintf("%04d_", i+1)) {
			t.Fatalf("unexpected migration %s", path)
		}
		psql(source, "", "-f", "migrations/"+filepath.Base(path))
	}
	psql(source, "", "-c", `
 INSERT INTO projects(id,name) VALUES ('a','before');
 INSERT INTO project_members VALUES ('a','owner','owner');
 INSERT INTO project_oidc_members VALUES ('a','issuer','subject','owner');
 INSERT INTO template_versions(project_id,id,name,version,image_ref) VALUES ('a','t','demo','1','demo@sha256:'||repeat('a',64));
 INSERT INTO sandboxes(project_id,id,template_version_id,state,cpu_millicores,memory_bytes,workspace_bytes,pids_limit,operation_sequence)
 VALUES ('a','box','t','ready',1,1,1,1,2);
 INSERT INTO project_quota_limits VALUES ('a','sandboxes',4,1);
 INSERT INTO usage_reservations VALUES ('a','sandboxes','box',1);
 INSERT INTO sandbox_operations(project_id,sandbox_id,id,kind,sequence,attempt_version,result)
 VALUES ('a','box','job','execute',1,1,'succeeded');
 INSERT INTO operation_attempts VALUES ('a','job',1,'node',now(),'succeeded',now());
 INSERT INTO execution_requests(project_id,id,input,timeout_seconds,deadline,started_at,finished_at,terminal_status,exit_code,log_status)
 VALUES ('a','job','{}',60,now(),now(),now(),'succeeded',0,'complete');
 INSERT INTO sandbox_operations(project_id,sandbox_id,id,kind,sequence,result)
 VALUES ('a','box','op','export',2,'succeeded');
 INSERT INTO export_requests(project_id,id,artifact_id,path,kind,object_key,size_bytes,sha256)
 VALUES ('a','op','artifact','out','file','a/out',10,repeat('a',64));
 INSERT INTO artifacts(project_id,id,operation_id,expires_at) VALUES ('a','artifact','op',now()+interval '1 hour');
 INSERT INTO file_audit_events(project_id,action,result,actor_kind,actor_id,sandbox_id,operation_id)
 VALUES ('a','download','succeeded','system','control','box','op');`)
	// A gap below the last version must block before any DDL.
	psql(source, "expected the complete", "-c", "BEGIN; UPDATE execnook_schema_migrations SET version=24 WHERE version=10", "-f", upgrade)
	// Force the second index build to fail after ALTER TABLE. The complete
	// migration, including the first index and its ledger entry, must roll back.
	psql(source, "", "-c", "ALTER TABLE template_approval_events RENAME TO offline_events")
	psql(source, "template_approval_events", "-f", upgrade)
	psql(source, "", "-c", "ALTER TABLE offline_events RENAME TO template_approval_events")
	if got := psql(source, "", "-c", "SELECT max(version) FROM execnook_schema_migrations WHERE to_regclass('file_audit_events_time') IS NULL AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='projects'::regclass AND attname='audit_window_days' AND NOT attisdropped)"); got != "21" {
		t.Fatal(got)
	}
	psql(source, "", "-f", upgrade)
	psql(source, "", "-f", upgrade)
	psql(source, "", "-c", "INSERT INTO projects(id,name) VALUES ('b','legacy write'); UPDATE projects SET audit_window_days=7 WHERE id='a'")
	inventory := psql(source, "", "-f", check)

	dump := run("pg_dump", nil, "", "-Fc", "-d", source)
	restored := fresh()
	run("pg_restore", []byte(dump), "", "--single-transaction", "--no-owner", "--no-privileges", "-d", restored)
	if got := psql(restored, "", "-f", check); got != inventory {
		t.Fatalf("recovery totals: %q, want %q", got, inventory)
	}
	const snapshot = `SELECT (SELECT string_agg(id||'='||audit_window_days,',' ORDER BY id) FROM projects),
 (SELECT principal_id FROM project_oidc_members), (SELECT terminal_status FROM execution_requests),
 (SELECT used FROM project_quota_limits),(SELECT count(*) FROM file_audit_events),
 (SELECT object_key FROM artifacts a JOIN export_requests e ON (e.project_id,e.id)=(a.project_id,a.operation_id))`
	for _, db := range []string{source, restored} {
		if got := psql(db, "", "-c", snapshot); got != "a=7,b=30|owner|succeeded|1|1|a/out" {
			t.Fatal(db, got)
		}
	}
	// Inject discrepancies only in the recovered drill database.
	psql(restored, "", "-c", "INSERT INTO worker_nodes(id,disk_id,accepting,lease_until,cpu_millicores,memory_bytes,workspace_bytes,pids_limit) VALUES ('node','disk',true,now()+interval '1 hour',1,1,1,1)")
	psql(restored, "worker_active", "-f", check)
	psql(restored, "", "-c", "UPDATE worker_nodes SET accepting=false")
	psql(restored, "", "-c", "UPDATE export_requests SET artifact_id='wrong'")
	psql(restored, "artifact_mismatch", "-f", check)
	psql(restored, "", "-c", "UPDATE export_requests SET artifact_id='artifact'")
	psql(restored, "", "-c", "UPDATE sandbox_operations SET attempt_version=2 WHERE id='job'")
	psql(restored, "unresolved_attempt", "-f", check)
	psql(restored, "", "-c", `UPDATE project_quota_limits SET used=2;
 UPDATE sandbox_operations SET result='interrupted',attempt_version=1 WHERE id='job';
 UPDATE operation_attempts SET result='interrupted';
 UPDATE execution_requests SET terminal_status='interrupted',reason='result_unknown',exit_code=NULL;`)
	psql(restored, "quota_mismatch", "-f", check)
	psql(restored, "", "-c", "UPDATE project_quota_limits SET used=1")
	psql(restored, "unknown_execution", "-f", check)
	if got := psql(restored, "", "-c", "SELECT reason FROM execution_requests"); got != "result_unknown" {
		t.Fatal(got)
	}
}
