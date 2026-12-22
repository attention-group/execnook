package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/postgres"
)

func TestWorkerAPIWithPostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated PostgreSQL database")
	}
	t.Setenv("EXECNOOK_POSTGRES_DSN", dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	prefix := "worker-api-" + time.Now().UTC().Format("150405.000000000")
	worker := prefix + "-node"
	token := prefix + "-token"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	provision := func(id, credential string) {
		t.Helper()
		digest := sha256.Sum256([]byte(credential))
		exec("INSERT INTO worker_credentials (worker_id, digest, expires_at) VALUES ($1,$2,clock_timestamp()+interval '1 hour')", id, digest[:])
	}
	provision(worker, token)
	provision(prefix+"-other", prefix+"-other-token")
	exec("INSERT INTO projects (id, name) VALUES ($1, 'Worker API test')", prefix)
	exec("INSERT INTO project_members (project_id, principal_id, role) VALUES ($1, 'owner', 'owner')", prefix)
	_, projectToken, err := postgres.IssueProjectServiceToken(ctx, db, prefix, "owner",
		[]identity.ServiceTokenScope{identity.ServiceTokenExecute}, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}

	reader, writer := io.Pipe()
	defer reader.Close()
	done := make(chan int, 1)
	go func() {
		defer writer.Close()
		done <- runAPI(ctx, []string{"-listen", "127.0.0.1:0"}, writer, io.Discard)
	}()
	line, err := bufio.NewReader(reader).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	address, found := strings.CutPrefix(strings.TrimSpace(line), "ExecNook API listening on ")
	if !found {
		t.Fatalf("unexpected startup message: %q", line)
	}

	call := func(method, path, bearer string, body any, status int, errorCode string) httpapi.WorkerLease {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, method, address+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		response, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != status {
			t.Fatalf("%s %s: got status %d and %s (%v); want %d", method, path, res.StatusCode, response, err, status)
		}
		if errorCode != "" {
			var problem struct {
				Code      string `json:"code"`
				RequestID string `json:"request_id"`
			}
			if err := json.Unmarshal(response, &problem); err != nil || problem.Code != errorCode || problem.RequestID == "" {
				t.Fatalf("error response %s, want %s", response, errorCode)
			}
			return httpapi.WorkerLease{}
		}
		var lease httpapi.WorkerLease
		if err := json.Unmarshal(response, &lease); err != nil {
			t.Fatal(err)
		}
		return lease
	}

	path := "/v1/workers/" + worker
	registration := map[string]any{"disk_id": "xfs-volume", "instance_id": "9f6ee009-99a3-4ef8-a255-55a3844d5732"}
	report := map[string]any{"session_id": "29676275-060e-41ac-9ab9-a7af184ed17b", "sequence": int64(1), "health": "ready"}
	capacity := map[string]int64{"cpu_millicores": 8000, "memory_bytes": 17179869184, "workspace_bytes": 107374182400, "pids_limit": 2048}
	report["capacity"] = capacity
	call("PUT", path+"/registration", "", registration, 401, "unauthenticated")
	call("PUT", path+"/registration", projectToken, registration, 401, "unauthenticated")
	call("PUT", path+"/registration", prefix+"-other-token", registration, 403, "permission_denied")
	call("POST", path+"/heartbeat", token, report, 404, "not_found")
	lease := call("PUT", path+"/registration", token, registration, 201, "")
	if lease.WorkerID != worker || lease.SessionID == "" || lease.AcceptingNewSandboxes || lease.LastSequence != 0 ||
		lease.HeartbeatIntervalSeconds != 15 || lease.LeaseExpiresAt.Sub(lease.ServerTime) != 45*time.Second {
		t.Fatalf("unexpected initial lease: %+v", lease)
	}
	replay := call("PUT", path+"/registration", token, registration, 200, "")
	if replay.SessionID != lease.SessionID || !replay.LeaseExpiresAt.Equal(lease.LeaseExpiresAt) {
		t.Fatal("registration retry changed its session or deadline")
	}
	report["session_id"] = lease.SessionID
	report["sequence"] = 2
	call("POST", path+"/heartbeat", token, report, 409, "state_conflict")
	report["sequence"] = 1
	delete(capacity, "pids_limit")
	call("POST", path+"/heartbeat", token, report, 400, "invalid_request")
	capacity["pids_limit"] = 2048
	first := call("POST", path+"/heartbeat", token, report, 200, "")
	if first.LastSequence != 1 || !first.AcceptingNewSandboxes || !first.LeaseExpiresAt.After(lease.LeaseExpiresAt) {
		t.Fatalf("heartbeat did not renew and enable the worker: %+v", first)
	}
	var cpu, memory, workspace, pids int64
	if err := db.QueryRowContext(ctx, "SELECT cpu_millicores,memory_bytes,workspace_bytes,pids_limit FROM worker_nodes WHERE id=$1", worker).Scan(&cpu, &memory, &workspace, &pids); err != nil ||
		cpu != capacity["cpu_millicores"] || memory != capacity["memory_bytes"] || workspace != capacity["workspace_bytes"] || pids != capacity["pids_limit"] {
		t.Fatalf("stored capacity %d %d %d %d: %v", cpu, memory, workspace, pids, err)
	}
	exec("INSERT INTO template_versions (project_id, id, name, version, image_ref, approval_state) VALUES ($1, 'v1', 'example', '1', 'example/alpine@sha256:' || repeat('a', 64), 'approved')", prefix)
	exec("INSERT INTO project_quota_limits (project_id, resource, maximum) VALUES ($1,'sandboxes',5),($1,'queued_operations',5)", prefix)
	sandbox, err := postgres.CreateManagedSandbox(ctx, db, prefix, "", "v1", 300)
	if err != nil {
		t.Fatalf("scheduler cannot allocate against reported capacity: %v", err)
	}
	var assigned string
	if err := db.QueryRowContext(ctx, "SELECT worker_id FROM sandboxes WHERE project_id=$1 AND id=$2", prefix, sandbox.ID).Scan(&assigned); err != nil || assigned != worker {
		t.Fatalf("sandbox assigned to %q instead of reporting worker: %v", assigned, err)
	}
	exec("UPDATE worker_nodes SET draining=true WHERE id=$1", worker)
	if _, err := postgres.CreateManagedSandbox(ctx, db, prefix, "", "v1", 300); !errors.Is(err, postgres.ErrNoWorkerCapacity) {
		t.Fatalf("scheduler accepted a drained worker: %v", err)
	}
	replay = call("POST", path+"/heartbeat", token, report, 200, "")
	if !replay.Draining || replay.AcceptingNewSandboxes || !replay.LeaseExpiresAt.Equal(first.LeaseExpiresAt) {
		t.Fatalf("heartbeat replay changed deadline or ignored drain: %+v", replay)
	}
	capacity["cpu_millicores"] = 0
	call("POST", path+"/heartbeat", token, report, 409, "state_conflict")
	report["sequence"] = 2
	second := call("POST", path+"/heartbeat", token, report, 200, "")
	if second.LastSequence != 2 || second.AcceptingNewSandboxes || !second.Draining {
		t.Fatalf("accepted report removed drain: %+v", second)
	}
	report["sequence"] = 1
	call("POST", path+"/heartbeat", token, report, 409, "state_conflict")

	newInstance := "23b23d6a-9d5f-4606-b1ad-a369dd4aa58e"
	oldInstance := registration["instance_id"]
	registration["instance_id"] = newInstance
	call("PUT", path+"/registration", token, registration, 409, "state_conflict")
	exec("UPDATE worker_nodes SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1", worker)
	call("POST", path+"/heartbeat", token, report, 410, "resource_expired")
	registration["disk_id"] = "different-volume"
	call("PUT", path+"/registration", token, registration, 409, "state_conflict")
	registration["disk_id"] = "xfs-volume"
	next := call("PUT", path+"/registration", token, registration, 201, "")
	if next.SessionID == lease.SessionID || next.LastSequence != 0 || next.AcceptingNewSandboxes || !next.Draining {
		t.Fatalf("unexpected replacement lease: %+v", next)
	}
	call("POST", path+"/heartbeat", token, report, 409, "state_conflict")
	exec("UPDATE worker_nodes SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1", worker)
	registration["instance_id"] = oldInstance
	call("PUT", path+"/registration", token, registration, 409, "state_conflict")

	// Concurrent replacements of the expired session must grant exactly one lease.
	registrations := make(chan error, 2)
	for _, candidate := range []string{"0f4fcdb0-a9f0-4483-8e11-26802f08c9eb", "6ee940c8-fe51-4bd8-b0f1-51108e7141c7"} {
		go func(instance string) {
			_, _, err := postgres.RegisterWorker(ctx, db, worker, token, "xfs-volume", instance)
			registrations <- err
		}(candidate)
	}
	r1, r2 := <-registrations, <-registrations
	if r1 != nil {
		r1, r2 = r2, r1
	}
	if r1 != nil || !errors.Is(r2, postgres.ErrWorkerSessionConflict) {
		t.Fatalf("concurrent registration results: %v, %v", r1, r2)
	}
	digest := sha256.Sum256([]byte(token))
	exec("UPDATE worker_credentials SET revoked_at=clock_timestamp() WHERE digest=$1", digest[:])
	call("PUT", path+"/registration", token, registration, 401, "unauthenticated")

	cancel()
	if got := <-done; got != 0 {
		t.Fatalf("API shutdown exit %d", got)
	}
}
