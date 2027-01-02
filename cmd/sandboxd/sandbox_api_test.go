package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/postgres"
)

type sandboxFixture struct {
	ctx                                     context.Context
	db                                      *sql.DB
	project, other, token, otherToken, node string
	exec                                    func(string, ...any)
}

func sandboxTestDB(t *testing.T, timeout time.Duration) (context.Context, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return ctx, db
}

func newSandboxFixture(t *testing.T, timeout time.Duration) sandboxFixture {
	t.Helper()
	ctx, db := sandboxTestDB(t, timeout)
	project := "sandbox-api-" + time.Now().Format("150405.000000000")
	other := project + "-other"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	issue := func(owner string) string {
		t.Helper()
		exec("INSERT INTO projects (id, name) VALUES ($1, 'Sandbox API test')", owner)
		exec("INSERT INTO project_members (project_id, principal_id, role) VALUES ($1, 'owner', 'owner')", owner)
		exec(`INSERT INTO template_versions (project_id, id, name, version, image_ref, execution_timeout_seconds, execution_env_allowlist, approval_state)
			VALUES ($1, 'v1', 'example', '1', 'example/alpine@sha256:' || repeat('a', 64), 60, ARRAY['CI'], 'approved')`, owner)
		exec("INSERT INTO project_quota_limits (project_id, resource, maximum) VALUES ($1, 'sandboxes', 4), ($1, 'queued_operations', 4)", owner)
		_, token, err := postgres.IssueProjectServiceToken(ctx, db, owner, "owner",
			[]identity.ServiceTokenScope{identity.ServiceTokenExecute}, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	token, otherToken := issue(project), issue(other)
	node := project + "-node"
	exec(`INSERT INTO worker_nodes (id, disk_id, accepting, lease_until, cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
		VALUES ($1, 'test-disk', true, clock_timestamp()+interval '1 hour', 1000, 2147483648, 2147483648, 256)`, node)

	return sandboxFixture{ctx, db, project, other, token, otherToken, node, exec}
}

func TestMigrationReadinessWithPostgres(t *testing.T) {
	ctx, db := sandboxTestDB(t, 15*time.Second)
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	// Shadow only the ledger on a dedicated connection.
	db.SetMaxOpenConns(1)
	svc := sandboxDBService{db: db}
	if err := svc.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	exec("CREATE TEMP TABLE execnook_schema_migrations (version integer PRIMARY KEY)")
	exec("INSERT INTO execnook_schema_migrations SELECT generate_series(1,21)")
	checkBlocked := func() {
		t.Helper()
		if err := svc.Ready(ctx); !errors.Is(err, httpapi.ErrServiceUnavailable) {
			t.Fatalf("unexpected readiness: %v", err)
		}
	}
	checkBlocked()
	exec("INSERT INTO execnook_schema_migrations VALUES (22)")
	if err := svc.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	exec("UPDATE execnook_schema_migrations SET version=23 WHERE version=2")
	checkBlocked()
	exec("UPDATE execnook_schema_migrations SET version=2 WHERE version=23")
	exec("CREATE TEMP TABLE projects (id text PRIMARY KEY)")
	checkBlocked()
	exec("ALTER TABLE projects ADD COLUMN audit_window_days integer NOT NULL DEFAULT 30")
	if err := svc.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO execnook_schema_migrations VALUES (23)")
	checkBlocked()
}

func TestSandboxAPIWithPostgres(t *testing.T) {
	f := newSandboxFixture(t, 15*time.Second)
	ctx, db, exec := f.ctx, f.db, f.exec
	project, other, token, otherToken, node := f.project, f.other, f.token, f.otherToken, f.node
	handler := httpapi.NewSandboxHandler(sandboxDBService{db: db})
	call := func(method, path, key, bearer, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body)).WithContext(ctx)
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s %s = %d, want %d: %s", method, path, w.Code, status, w.Body.String())
		}
		return w
	}
	decode := func(w *httptest.ResponseRecorder) httpapi.Sandbox {
		t.Helper()
		var view httpapi.Sandbox
		if err := json.Unmarshal(w.Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
		return view
	}

	base := "/v1/projects/" + project + "/sandboxes"
	call("GET", "/readyz", "", "", "", 200)
	call("GET", base, "", "", "", 401)
	call("GET", base, "", otherToken, "", 401)
	first := decode(call("POST", base, "create", token, `{"template_version_id":"v1","ttl_seconds":300}`, 202))
	if first.Status != "creating" || first.ID == "" || first.ExpiresAt.IsZero() {
		t.Fatalf("unexpected create: %+v", first)
	}
	if replay := decode(call("POST", base, "create", token, `{"ttl_seconds":300,"template_version_id":"v1"}`, 202)); replay.ID != first.ID {
		t.Fatalf("replay returned a different sandbox: %+v", replay)
	}
	call("POST", base, "create", token, `{"template_version_id":"v1","ttl_seconds":301}`, 409)
	call("GET", "/v1/projects/"+other+"/sandboxes/"+first.ID, "", otherToken, "", 404)
	item := base + "/" + first.ID
	if view := decode(call("GET", item, "", token, "", 200)); view.Status != "creating" {
		t.Fatalf("unexpected creating view: %+v", view)
	}
	var page struct{ Items []httpapi.Sandbox }
	if err := json.Unmarshal(call("GET", base+"?limit=1", "", token, "", 200).Body.Bytes(), &page); err != nil || len(page.Items) != 1 || page.Items[0].ID != first.ID {
		t.Fatalf("list: %+v, %v", page, err)
	}
	finish := func(operationID string) {
		t.Helper()
		attempt, err := postgres.ClaimOperation(ctx, db, project, operationID, node, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(operationID, "-cleanup") {
			if view := decode(call("GET", item, "", token, "", 200)); view.CleanupStatus != "running" {
				t.Fatalf("cleanup claim was not visible: %+v", view)
			}
		}
		if err := postgres.FinishManagedSandboxOperation(ctx, db, project, operationID, node, attempt, postgres.OperationSucceeded); err != nil {
			t.Fatal(err)
		}
	}
	executions := item + "/executions"
	call("POST", executions, "execute", token, `{"argv":["go","test"]}`, 409)
	finish(first.ID + "-init")
	if view := decode(call("GET", item, "", token, "", 200)); view.Status != "ready" {
		t.Fatalf("unexpected initialized view: %+v", view)
	}
	renew := item + "/renew"
	call("POST", renew, "create", token, `{"ttl_seconds":500}`, 409)
	call("POST", renew, "", token, `{"ttl_seconds":28800}`, 409)
	renewed := decode(call("POST", renew, "renew", token, `{"ttl_seconds":500}`, 200))
	if renewed.Status != "ready" || !decode(call("POST", renew, "renew", token, `{"ttl_seconds":500}`, 200)).ExpiresAt.Equal(renewed.ExpiresAt) {
		t.Fatal("renewal replay changed the response")
	}
	for _, invalid := range []struct{ input, field string }{
		{`{"argv":["","test"]}`, "argv[0]"},
		{`{"argv":["go",null]}`, "argv[1]"},
		{`{"argv":["go",7]}`, "argv[1]"},
		{`{"argv":["go"],"cwd":"src/../dst"}`, "cwd"},
		{`{"argv":["go"],"timeout_seconds":61}`, "timeout_seconds"},
		{`{"argv":["go"],"env":{"SECRET":"private"}}`, "env.SECRET"},
		{`{"argv":["go"],"env":null}`, "env"},
	} {
		w := call("POST", executions, "execute", token, invalid.input, 400)
		if !strings.Contains(w.Body.String(), invalid.field) || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("unexpected field error: %s", w.Body.String())
		}
	}
	const command = `{"argv":["go","test"],"cwd":"src","env":{"CI":"true"}}`
	readExecution := func(w *httptest.ResponseRecorder) httpapi.Execution {
		t.Helper()
		var view httpapi.Execution
		if err := json.Unmarshal(w.Body.Bytes(), &view); err != nil || view.ID == "" || view.SandboxID != first.ID || view.Status != "queued" {
			t.Fatalf("execution response: %+v, %v", view, err)
		}
		return view
	}
	call("POST", "/v1/projects/"+other+"/sandboxes/"+first.ID+"/executions", "", otherToken, command, 404)
	call("POST", executions, "renew", token, command, 409)
	active := readExecution(call("POST", executions, "execute", token, command, 202)).ID
	if replay := readExecution(call("POST", executions, "execute", token, command, 202)); replay.ID != active {
		t.Fatalf("replay returned %s, want %s", replay.ID, active)
	}
	call("POST", executions, "execute", token, `{"argv":["go","build"]}`, 409)
	call("POST", renew, "execute", token, `{"ttl_seconds":500}`, 409)
	exec("UPDATE project_quota_limits SET maximum=1 WHERE project_id=$1 AND resource='queued_operations'", project)
	call("POST", executions, "", token, command, 429)
	var kind, cwd, ci string
	var timeout, sequence, usedQueue int
	var deadline time.Time
	err := db.QueryRowContext(ctx, `
		SELECT o.kind, o.sequence, e.input->>'cwd', e.input->'env'->>'CI', e.timeout_seconds, e.deadline, q.used
		FROM execution_requests e JOIN sandbox_operations o USING (project_id,id)
		JOIN project_quota_limits q ON q.project_id=e.project_id AND q.resource='queued_operations'
		WHERE e.project_id=$1 AND e.id=$2
	`, project, active).Scan(&kind, &sequence, &cwd, &ci, &timeout, &deadline, &usedQueue)
	if err != nil || kind != "execute" || sequence != 2 || cwd != "src" || ci != "true" ||
		timeout != 60 || deadline.Before(time.Now().Add(45*time.Second)) || usedQueue != 1 {
		t.Fatalf("queue record: kind=%s sequence=%d cwd=%s CI=%s timeout=%d deadline=%s used=%d err=%v",
			kind, sequence, cwd, ci, timeout, deadline, usedQueue, err)
	}
	attempt, err := postgres.ClaimOperation(ctx, db, project, active, node, time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}

	executionPath := "/v1/projects/" + project + "/executions/" + active
	call("GET", "/v1/projects/"+other+"/executions/"+active, "", otherToken, "", 404)
	statusOf := func(w *httptest.ResponseRecorder) httpapi.Execution {
		t.Helper()
		var view httpapi.Execution
		if err := json.Unmarshal(w.Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
		return view
	}
	if view := statusOf(call("GET", executionPath, "", token, "", 200)); view.Status != "starting" || view.LogsURL != executionPath+"/logs" {
		t.Fatalf("claimed execution: %+v", view)
	}
	if err := postgres.MarkExecutionStarted(ctx, db, project, active, node, attempt); err != nil {
		t.Fatal(err)
	}
	exec("UPDATE project_quota_limits SET maximum=4 WHERE project_id=$1 AND resource='queued_operations'", project)
	queued := readExecution(call("POST", executions, "", token, command, 202)).ID
	queuedPath := "/v1/projects/" + project + "/executions/" + queued
	if view := statusOf(call("POST", queuedPath+"/cancel", "", token, "", 202)); view.Status != "canceled" || view.FinishedAt == nil || view.StartedAt != nil {
		t.Fatalf("queued cancellation: %+v", view)
	}
	expiring := readExecution(call("POST", executions, "", token, command, 202)).ID
	exec("UPDATE execution_requests SET deadline=clock_timestamp()-interval '1 second' WHERE project_id=$1 AND id=$2", project, expiring)
	if _, err := postgres.ClaimOperation(ctx, db, project, expiring, node, time.Now().Add(time.Minute)); !errors.Is(err, postgres.ErrOperationLeaseConflict) {
		t.Fatalf("queued deadline did not reject a worker claim: %v", err)
	}
	if _, err := postgres.ExpireQueuedExecutions(ctx, db, 100); err != nil {
		t.Fatal(err)
	}
	if view := statusOf(call("GET", "/v1/projects/"+project+"/executions/"+expiring, "", token, "", 200)); view.Status != "timed_out" || view.Reason != "timeout" || view.FinishedAt == nil {
		t.Fatalf("queued timeout: %+v", view)
	}
	if view := statusOf(call("POST", executionPath+"/cancel", "", token, "", 202)); view.Status != "running" || !view.CancelRequested || view.StartedAt == nil {
		t.Fatalf("running cancellation must remain active: %+v", view)
	}
	if reason, err := postgres.ExecutionStopReason(ctx, db, project, active, node, attempt); reason != "canceled" || err != nil {
		t.Fatalf("current worker did not see cancellation: %q %v", reason, err)
	}
	if _, err := postgres.ExecutionStopReason(ctx, db, project, active, node, attempt+1); !errors.Is(err, postgres.ErrOperationLeaseConflict) {
		t.Fatalf("a stale attempt could read the stop signal: %v", err)
	}
	if view := statusOf(call("GET", executionPath, "", token, "", 200)); view.FinishedAt != nil || !view.CancelRequested {
		t.Fatalf("running cancellation was prematurely confirmed: %+v", view)
	}
	if err := db.QueryRowContext(ctx, "SELECT used FROM project_quota_limits WHERE project_id=$1 AND resource='queued_operations'", project).Scan(&usedQueue); err != nil || usedQueue != 1 {
		t.Fatalf("queue quota before worker settlement: %d %v", usedQueue, err)
	}
	waiting := readExecution(call("POST", executions, "", token, command, 202)).ID
	exec("UPDATE sandboxes SET idle_expires_at=clock_timestamp()-interval '1 second' WHERE project_id=$1 AND id=$2", project, first.ID)
	if _, err := postgres.ExpireManagedSandboxes(ctx, db, 100); err != nil {
		t.Fatal(err)
	}
	if view := decode(call("GET", item, "", token, "", 200)); view.Status != "ready" {
		t.Fatalf("idle sweep closed an active sandbox: %+v", view)
	}
	call("POST", renew, "", token, `{"ttl_seconds":100}`, 200)
	exec("UPDATE sandboxes SET hard_expires_at=clock_timestamp()-interval '1 second',idle_expires_at=NULL WHERE project_id=$1 AND id=$2", project, first.ID)
	call("POST", renew, "", token, `{"ttl_seconds":100}`, 410)
	call("POST", executions, "", token, command, 410)
	if _, err := postgres.ExpireManagedSandboxes(ctx, db, 100); err != nil {
		t.Fatal(err)
	}
	deleted := decode(call("GET", item, "", token, "", 200))
	if deleted.Status != "deleting" || deleted.CleanupStatus != "pending" {
		t.Fatalf("expiry did not schedule cleanup: %+v", deleted)
	}
	for i := 0; i < 2; i++ {
		call("DELETE", item, "", token, "", 202)
	}
	if view := statusOf(call("GET", "/v1/projects/"+project+"/executions/"+waiting, "", token, "", 200)); view.Status != "interrupted" || view.FinishedAt == nil || view.StartedAt != nil {
		t.Fatalf("sandbox expiry lost a queued execution result: %+v", view)
	}
	if _, err := postgres.ClaimOperation(ctx, db, project, first.ID+"-cleanup", node, time.Now().Add(time.Minute)); err == nil {
		t.Fatal("cleanup overtook an active operation")
	}
	if err := postgres.FinishExecution(ctx, db, project, active, node, attempt, execution.Outcome{
		Status: "canceled", Reason: "canceled", LogStatus: "truncated",
	}); err != nil {
		t.Fatal(err)
	}
	terminal := statusOf(call("POST", executionPath+"/cancel", "", token, "", 202))
	if terminal.Status != "canceled" || terminal.FinishedAt == nil || terminal.StartedAt == nil || terminal.LogStatus != "truncated" {
		t.Fatalf("confirmed cancellation: %+v", terminal)
	}
	if replay := statusOf(call("POST", executions, "execute", token, command, 202)); replay.ID != active || replay.Status != terminal.Status || replay.Reason != terminal.Reason || replay.FinishedAt == nil {
		t.Fatalf("replay lost terminal state: %+v", replay)
	}
	if err := postgres.FinishExecution(ctx, db, project, active, node, attempt, execution.Outcome{
		Status: "interrupted", Reason: "result_unknown", LogStatus: "interrupted",
	}); !errors.Is(err, postgres.ErrOperationLeaseConflict) {
		t.Fatalf("terminal result was mutable: %v", err)
	}

	if err := db.QueryRowContext(ctx, "SELECT used FROM project_quota_limits WHERE project_id=$1 AND resource='queued_operations'", project).Scan(&usedQueue); err != nil || usedQueue != 0 {
		t.Fatalf("queue quota after worker settlement: %d %v", usedQueue, err)
	}

	finish(first.ID + "-cleanup")
	completed := decode(call("DELETE", item, "", token, "", 200))
	if completed.Status != "deleted" || completed.CleanupStatus != "complete" {
		t.Fatalf("unexpected completed cleanup: %+v", completed)
	}
	var used int
	if err := db.QueryRowContext(ctx, "SELECT used FROM project_quota_limits WHERE project_id=$1 AND resource='sandboxes'", project).Scan(&used); err != nil || used != 0 {
		t.Fatalf("quota after cleanup: %d %v", used, err)
	}
	second := decode(call("POST", base, "", token, `{"template_version_id":"v1","ttl_seconds":300}`, 202))
	finish(second.ID + "-init")
	executionCollection := base + "/" + second.ID + "/executions"
	failed := statusOf(call("POST", executionCollection, "", token, command, 202)).ID
	expired := statusOf(call("POST", executionCollection, "", token, command, 202)).ID
	failedAttempt, err := postgres.ClaimOperation(ctx, db, project, failed, node, time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	code := 7
	outcome := execution.Outcome{Status: "failed", Reason: "user_exit", ExitCode: &code, LogStatus: "complete"}
	if err := postgres.FinishExecution(ctx, db, project, failed, node, failedAttempt, outcome); err == nil {
		t.Fatal("a user exit result was accepted before the process start")
	}
	if err := postgres.MarkExecutionStarted(ctx, db, project, failed, node, failedAttempt); err != nil {
		t.Fatal(err)
	}
	if err := postgres.FinishExecution(ctx, db, project, failed, node, failedAttempt, outcome); err != nil {
		t.Fatal(err)
	}
	failedPath := "/v1/projects/" + project + "/executions/" + failed
	if view := statusOf(call("GET", failedPath, "", token, "", 200)); view.Status != "failed" || view.Reason != "user_exit" ||
		view.ExitCode == nil || *view.ExitCode != code || view.LogStatus != "complete" ||
		view.StartedAt == nil || view.FinishedAt == nil || view.FinishedAt.Before(*view.StartedAt) {
		t.Fatalf("confirmed user exit: %+v", view)
	}
	exec("UPDATE execution_requests SET deadline=clock_timestamp()-interval '1 second' WHERE project_id=$1 AND id=$2", project, expired)
	if _, err := postgres.ClaimOperation(ctx, db, project, expired, node, time.Now().Add(time.Minute)); !errors.Is(err, postgres.ErrOperationLeaseConflict) {
		t.Fatalf("a worker claimed an expired queue head: %v", err)
	}
	if _, err := postgres.ExpireQueuedExecutions(ctx, db, 100); err != nil {
		t.Fatal(err)
	}
	exec("UPDATE worker_nodes SET accepting=false WHERE id=$1", node)
}
