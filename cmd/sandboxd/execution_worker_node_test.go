package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/executionlog"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

func TestExecutionWorkerNode(t *testing.T) {
	root, socket, image := os.Getenv("EXECNOOK_XFS_ROOT"), os.Getenv("EXECNOOK_NODE_SOCKET"), os.Getenv("EXECNOOK_EXEC_TEST_IMAGE")
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if root == "" || socket == "" || image == "" || dsn == "" {
		t.Skip("requires PostgreSQL, Docker + runsc, an XFS quota mount and a pinned BusyBox test image")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	project := fmt.Sprintf("node-execution-%d", time.Now().UnixNano())
	node := project + "-node"
	state := t.TempDir()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO projects(id,name) VALUES($1,$1)", project)
	exec("INSERT INTO project_members(project_id,principal_id,role) VALUES($1,'owner','owner')", project)
	exec("INSERT INTO template_versions(project_id,id,name,version,image_ref) VALUES($1,'test','busybox','1',$2)", project, image)
	exec("INSERT INTO worker_nodes(id,disk_id,accepting,lease_until,cpu_millicores,memory_bytes,workspace_bytes,pids_limit) VALUES($1,$1,true,clock_timestamp()+interval '1 hour',1000,268435456,16777216,128)", node)
	exec(`INSERT INTO sandboxes(project_id,id,template_version_id,worker_id,state,cpu_millicores,memory_bytes,workspace_bytes,pids_limit,hard_expires_at)
		VALUES($1,'execution-node-test','test',$2,'ready',1000,268435456,16777216,128,clock_timestamp()+interval '5 minutes')`, project, node)
	exec("INSERT INTO project_quota_limits(project_id,resource,maximum) VALUES($1,'queued_operations',8)", project)
	_, token, err := postgres.IssueProjectServiceToken(ctx, db, project, "owner", []identity.ServiceTokenScope{identity.ServiceTokenExecute}, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	quota, err := workspace.NewXFSQuota(root)
	if err != nil {
		t.Fatal(err)
	}
	provisioner, err := workspace.NewProvisioner(root, state, quota)
	if err != nil {
		t.Fatal(err)
	}
	alloc, err := provisioner.Provision(ctx, workspace.Spec{
		SandboxID: "execution-node-test", Quota: workspace.Quota{Bytes: 16 << 20, Inodes: 20000}, Owner: runtime.SandboxUID, Group: runtime.SandboxGID,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(alloc.Path); err != nil {
			t.Error(err)
		}
		if err := quota.ClearLimits(context.Background(), alloc.ProjectID); err != nil {
			t.Error(err)
		}
	})
	handler := httpapi.NewSandboxHandler(sandboxDBService{db: db})
	base := "/v1/projects/" + project
	call := func(method, path, body string, code int) execution.View {
		t.Helper()
		req := httptest.NewRequest(method, base+path, strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != code {
			t.Fatalf("%s %s: HTTP %d, want %d: %s", method, path, w.Code, code, w.Body)
		}
		var out execution.View
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	submit := func(command string, timeout int) string {
		t.Helper()
		payload, err := json.Marshal(map[string]any{"argv": []string{"/bin/busybox", "sh", "-c", command}, "timeout_seconds": timeout})
		if err != nil {
			t.Fatal(err)
		}
		out := call(http.MethodPost, "/sandboxes/execution-node-test/executions", string(payload), 202)
		return "/executions/" + out.ID
	}
	t.Setenv("EXECNOOK_POSTGRES_DSN", dsn)
	args := []string{"-once", "-node", node, "-workspace-root", root, "-state-dir", state, "-socket", socket}
	runOnce := func() error {
		var stderr bytes.Buffer
		if code := runExecutionWorker(ctx, args, io.Discard, &stderr); code != 0 {
			return fmt.Errorf("worker exited %d: %s", code, stderr.String())
		}
		return nil
	}
	exited := submit("printf stdout; printf stderr >&2; exit 17", 30)
	if err := runOnce(); err != nil {
		t.Fatal(err)
	}
	out := call(http.MethodGet, exited, "", 200)
	if out.Status != "failed" || out.Reason != "user_exit" || out.ExitCode == nil || *out.ExitCode != 17 ||
		out.StartedAt == nil || out.FinishedAt == nil || out.LogStatus != "complete" || out.FinishedAt.Before(*out.StartedAt) {
		t.Fatalf("unexpected exit outcome: %+v", out)
	}
	spool, err := executionlog.OpenSpool(filepath.Join(state, "execution-logs"), executionlog.DefaultSpoolBytes)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := spool.List(out.ID)
	if err != nil {
		t.Fatal(err)
	}
	streams := map[executionlog.Stream]string{}
	for _, chunk := range chunks {
		streams[chunk.Stream] += string(chunk.Data)
	}
	if streams[executionlog.StreamStdout] != "stdout" || streams[executionlog.StreamStderr] != "stderr" {
		t.Fatalf("spool streams: %v", streams)
	}

	queued := submit("exit 0", 30)
	if out := call(http.MethodPost, queued+"/cancel", "", 202); out.Status != "canceled" || out.StartedAt != nil {
		t.Fatalf("queued cancellation: %+v", out)
	}

	running := submit("printf keep > result; while :; do /bin/busybox sleep 1; done", 30)
	finished := make(chan error, 1)
	go func() { finished <- runOnce() }()
	for {
		out = call(http.MethodGet, running, "", 200)
		_, fileErr := os.Stat(filepath.Join(alloc.Path, "result"))
		if out.Status == "running" && fileErr == nil {
			break
		}
		select {
		case err := <-finished:
			t.Fatalf("worker ended before cancellation: %+v %v", out, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	if out := call(http.MethodPost, running+"/cancel", "", 202); !out.CancelRequested {
		t.Fatalf("running cancellation was not recorded: %+v", out)
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	out = call(http.MethodGet, running, "", 200)
	if out.Status != "canceled" || out.Reason != "canceled" || out.FinishedAt == nil {
		t.Fatalf("cancellation outcome: %+v", out)
	}
	replayed := call(http.MethodPost, running+"/cancel", "", 202)
	if replayed.Status != "canceled" || !replayed.FinishedAt.Equal(*out.FinishedAt) {
		t.Fatalf("terminal cancellation was overwritten: %+v", replayed)
	}

	reuse := submit("test \"$(/bin/busybox cat result)\" = keep", 30)
	if err := runOnce(); err != nil {
		t.Fatal(err)
	}
	if out := call(http.MethodGet, reuse, "", 200); out.Status != "succeeded" || out.ExitCode == nil || *out.ExitCode != 0 {
		t.Fatalf("workspace reuse: %+v", out)
	}

	timed := submit("while :; do /bin/busybox sleep 1; done", 3)
	if err := runOnce(); err != nil {
		t.Fatal(err)
	}
	if out := call(http.MethodGet, timed, "", 200); out.Status != "timed_out" || out.Reason != "timeout" || out.StartedAt == nil || out.FinishedAt == nil {
		t.Fatalf("active timeout: %+v", out)
	}

	var used int
	err = db.QueryRowContext(ctx, "SELECT used FROM project_quota_limits WHERE project_id=$1 AND resource='queued_operations'", project).Scan(&used)
	if err != nil || used != 0 {
		t.Fatalf("queue quota: %d %v", used, err)
	}
	engine := runtime.NewLifecycle(socket, 10*time.Second)
	if listed, err := engine.ListManaged(ctx, node); err != nil || len(listed) != 0 {
		t.Fatalf("leftover containers: %+v %v", listed, err)
	}
	t.Log("confirmed exit 17, separate stdout/stderr, queued and running cancellation, workspace reuse, active timeout and zero remaining containers")
}
