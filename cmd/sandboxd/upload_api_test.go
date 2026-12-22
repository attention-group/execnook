package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/artifact"
	sandboxFiles "github.com/attention-group/execnook/internal/files"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/objectstore"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/upload"
	"github.com/attention-group/execnook/internal/worker"
	"github.com/attention-group/execnook/internal/workspace"
)

func TestUploadAPIWithPostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated PostgreSQL database")
	}
	timeout := 15 * time.Second
	if os.Getenv("EXECNOOK_TEST_IMPORT_NODE") != "" {
		timeout = 90 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	project := fmt.Sprintf("upload-%d", time.Now().UnixNano())
	other := project + "-other"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{project, other} {
		exec("INSERT INTO projects (id,name) VALUES ($1,$1)", id)
		exec("INSERT INTO project_members (project_id,principal_id,role) VALUES ($1,'owner','owner')", id)
	}
	issue := func(id string, scope identity.ServiceTokenScope) string {
		t.Helper()
		_, token, err := postgres.IssueProjectServiceToken(ctx, db, id, "owner",
			[]identity.ServiceTokenScope{scope}, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	files := issue(project, identity.ServiceTokenFiles)
	execute := issue(project, identity.ServiceTokenExecute)
	otherFiles := issue(other, identity.ServiceTokenFiles)
	exec(`INSERT INTO template_versions (project_id,id,name,version,image_ref)
		VALUES ($1,'v1','example','1','example/base@sha256:' || repeat('a',64))`, project)
	exec(`INSERT INTO sandboxes (project_id,id,template_version_id,state,cpu_millicores,memory_bytes,workspace_bytes,pids_limit,idle_expires_at,hard_expires_at)
		VALUES ($1,'one','v1','ready',1,1,128,1,clock_timestamp()+interval '5 minutes',clock_timestamp()+interval '1 hour'),
		       ($1,'two','v1','ready',1,1,128,1,clock_timestamp()+interval '5 minutes',clock_timestamp()+interval '1 hour')`, project)
	exec(`INSERT INTO project_quota_limits (project_id,resource,maximum)
		VALUES ($1,'object_bytes',9),($1,'queued_operations',0)`, project)

	handler := httpapi.NewSandboxHandler(sandboxDBService{db: db})
	call := func(project, sandbox, token, key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/v1/projects/"+project+"/sandboxes/"+sandbox+"/uploads", strings.NewReader(body)).WithContext(ctx)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w
	}
	expect := func(w *httptest.ResponseRecorder, status int) {
		t.Helper()
		if w.Code != status {
			t.Fatalf("got HTTP %d, want %d: %s", w.Code, status, w.Body)
		}
	}
	assertUsage := func(bytes, slots, sessions int) {
		t.Helper()
		var actualBytes, actualSlots, actualSessions int
		err := db.QueryRowContext(ctx, `SELECT
			(SELECT used FROM project_quota_limits WHERE project_id=$1 AND resource='object_bytes'),
			(SELECT used FROM project_quota_limits WHERE project_id=$1 AND resource='queued_operations'),
			(SELECT count(*) FROM uploads WHERE project_id=$1 AND status='reserved')`, project).
			Scan(&actualBytes, &actualSlots, &actualSessions)
		if err != nil || actualBytes != bytes || actualSlots != slots || actualSessions != sessions {
			t.Fatalf("usage = %d/%d/%d, want %d/%d/%d: %v", actualBytes, actualSlots, actualSessions, bytes, slots, sessions, err)
		}
	}
	input := func(path string, size int) string {
		return fmt.Sprintf(`{"path":%q,"kind":"file","size_bytes":%d,"sha256":"%s"}`, path, size, strings.Repeat("a", 64))
	}
	body := input("src/test.txt", 9)
	expect(call(project, "one", "", "", body), 401)
	expect(call(project, "one", execute, "", body), 403)
	expect(call(project, "one", otherFiles, "", body), 401)
	expect(call(other, "one", otherFiles, "", body), 404)
	expect(call(project, "one", files, "", input("src/../test.txt", 0)), 400)
	expect(call(project, "one", files, "", strings.Replace(body, "\"size_bytes\":9", "\"size_bytes\":null", 1)), 400)
	expect(call(project, "one", files, "", input("src/test.txt", 129)), 422)
	expect(call(project, "one", files, "rollback", body), 429)
	assertUsage(0, 0, 0)
	exec(`UPDATE project_quota_limits SET maximum=2 WHERE project_id=$1 AND resource='queued_operations'`, project)

	// Requests on different sandboxes contend for the same project byte budget.
	results := make(chan *httptest.ResponseRecorder, 2)
	for _, sandbox := range []string{"one", "two"} {
		go func() { results <- call(project, sandbox, files, sandbox, body) }()
	}
	first, second := <-results, <-results
	if first.Code == http.StatusTooManyRequests {
		first, second = second, first
	}
	expect(first, 201)
	expect(second, 429)
	assertUsage(9, 1, 1)

	var reserved upload.Session
	if err := json.Unmarshal(first.Body.Bytes(), &reserved); err != nil {
		t.Fatal(err)
	}
	var sandboxID string
	var deadline time.Time
	if err := db.QueryRowContext(ctx, `SELECT u.sandbox_id,s.idle_expires_at FROM uploads u
		JOIN sandboxes s ON (s.project_id,s.id)=(u.project_id,u.sandbox_id) WHERE u.project_id=$1 AND u.id=$2`,
		project, reserved.ID).Scan(&sandboxID, &deadline); err != nil {
		t.Fatal(err)
	}
	if reserved.Status != "reserved" || !reserved.ExpiresAt.Equal(deadline) {
		t.Fatalf("unexpected reservation: %+v, sandbox deadline %v", reserved, deadline)
	}
	replay := call(project, sandboxID, files, sandboxID, input("./src/test.txt", 9))
	expect(replay, 201)
	if replay.Body.String() != first.Body.String() {
		t.Fatalf("replay changed response: %s", replay.Body)
	}
	expect(call(project, sandboxID, files, sandboxID, input("different", 9)), 409)
	empty := input("empty", 0)
	expect(call(project, "one", files, "", empty), 201)
	assertUsage(9, 2, 2)
	expect(call(project, "one", files, "another-empty", empty), 429)

	exec("UPDATE uploads SET expires_at=clock_timestamp() - interval '1 second' WHERE project_id=$1", project)
	for range 2 {
		if err := postgres.ExpireUploadReservations(ctx, db, 32); err != nil {
			t.Fatal(err)
		}
	}
	assertUsage(0, 0, 0)
	expired := call(project, sandboxID, files, sandboxID, body)
	expect(expired, 201)
	var replayed upload.Session
	if err := json.Unmarshal(expired.Body.Bytes(), &replayed); err != nil || replayed.ID != reserved.ID || replayed.Status != "expired" {
		t.Fatalf("expired replay: %+v, %v", replayed, err)
	}
	receipt := call(project, "one", files, "rollback", body)
	expect(receipt, 201)
	var ready upload.Session
	if err := json.Unmarshal(receipt.Body.Bytes(), &ready); err != nil {
		t.Fatal(err)
	}

	t.Run("completion", func(t *testing.T) {
		request := func(method, project, path, token string) *httptest.ResponseRecorder {
			req := httptest.NewRequest(method, "/v1/projects/"+project+path, nil).WithContext(ctx)
			req.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			return w
		}
		path := "/sandboxes/one/uploads/" + ready.ID + "/complete"
		expect(request("POST", project, path, files), 409)
		expect(request("POST", project, path, execute), 403)
		expect(request("POST", other, path, otherFiles), 404)
		expect(request("POST", project, "/sandboxes/two/uploads/"+ready.ID+"/complete", files), 404)
		expiredPath := "/sandboxes/" + sandboxID + "/uploads/" + reserved.ID + "/complete"
		expect(request("POST", project, expiredPath, files), 410)

		exec("UPDATE uploads SET status='received',object_key=$2 WHERE project_id=$1 AND id=$3",
			project, "staging/"+ready.ID, ready.ID)
		results := make(chan *httptest.ResponseRecorder, 8)
		for range cap(results) {
			go func() { results <- request("POST", project, path, files) }()
		}
		var operation upload.Operation
		for range cap(results) {
			w := <-results
			expect(w, 202)
			var got upload.Operation
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if operation.ID == "" {
				operation = got
			}
			if got != operation || got.ID == "" || got.SandboxID != "one" || got.Kind != "import" || got.Status != "queued" {
				t.Fatalf("unexpected completion: %+v, first %+v", got, operation)
			}
		}
		assertUsage(9, 1, 0)
		var count int
		err := db.QueryRowContext(ctx, `
			SELECT count(*) FROM sandbox_operations o
			JOIN usage_reservations q ON (q.project_id,q.id)=(o.project_id,o.id)
			WHERE o.project_id=$1 AND o.kind='import' AND q.resource='queued_operations'
		`, project).Scan(&count)
		if err != nil || count != 1 {
			t.Fatalf("operations with queue reservations: %d, %v", count, err)
		}

		get := "/operations/" + operation.ID
		expect(request("GET", other, get, otherFiles), 404)
		expect(request("GET", project, get, execute), 403)
		expect(request("GET", project, get, files), 200)
		node := project + "-node"
		exec("INSERT INTO worker_nodes (id,disk_id,accepting,lease_until,cpu_millicores,memory_bytes,workspace_bytes,pids_limit) VALUES ($1,$1,true,clock_timestamp()+interval '1 hour',1000,1024,1024,8)", node)
		exec("UPDATE sandboxes SET worker_id=$2 WHERE project_id=$1 AND id='one'", project, node)
		journal, err := sandboxFiles.NewRecoveryJournal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		runner := worker.ImportRunner{
			DB: db, NodeID: node, Engine: emptyImportEngine{}, Journal: journal,
			Publish: func(_ context.Context, req sandboxFiles.ImportRequest) (sandboxFiles.ImportResult, error) {
				w := request("GET", project, get, files)
				expect(w, 200)
				if err := json.Unmarshal(w.Body.Bytes(), &operation); err != nil || operation.Status != "running" {
					t.Fatalf("running query: %+v, %v", operation, err)
				}
				if req.TaskID != operation.ID || req.Object.Key != "staging/"+ready.ID || req.Object.SizeBytes != 9 || req.Target != "src/test.txt" {
					t.Fatalf("unexpected worker request: %+v", req)
				}
				return sandboxFiles.ImportResult{Published: true}, nil
			},
			LookupWorkspace: func(id string) (workspace.Allocation, error) {
				if id != "one" {
					t.Fatalf("unexpected workspace: %q", id)
				}
				return workspace.Allocation{Path: t.TempDir()}, nil
			},
		}
		if ran, err := runner.RunOnce(ctx); !ran || err != nil {
			t.Fatalf("worker did not process confirmed import: ran=%v err=%v", ran, err)
		}
		assertUsage(9, 0, 0)
		exec("UPDATE uploads SET expires_at=clock_timestamp()-interval '1 second' WHERE project_id=$1 AND id=$2",
			project, ready.ID)
		w := request("POST", project, path, files)
		expect(w, 202)
		var completed upload.Operation
		if err := json.Unmarshal(w.Body.Bytes(), &completed); err != nil ||
			completed.ID != operation.ID || completed.Status != "succeeded" {
			t.Fatalf("completion replay: %+v, %v", completed, err)
		}
		w = request("GET", project, get, files)
		expect(w, 200)
		if err := json.Unmarshal(w.Body.Bytes(), &operation); err != nil || operation != completed {
			t.Fatalf("finished query: %+v, %v", operation, err)
		}

		pending := call(project, "one", files, "", input("later", 0))
		expect(pending, 201)
		var session upload.Session
		if err := json.Unmarshal(pending.Body.Bytes(), &session); err != nil {
			t.Fatal(err)
		}
		exec("UPDATE uploads SET status='received',object_key=$2 WHERE project_id=$1 AND id=$3", project, "staging/"+session.ID, session.ID)
		expect(request("POST", project, "/sandboxes/one/uploads/"+session.ID+"/complete", files), 202)
		job, err := postgres.ClaimImportJob(ctx, db, node, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := postgres.FinishRecoveredImport(ctx, db, project, job.ID, node, job.Version, postgres.OperationInterrupted); !errors.Is(err, postgres.ErrOperationLeaseConflict) {
			t.Fatalf("recovery accepted an active lease: %v", err)
		}
		exec("UPDATE operation_attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE project_id=$1 AND operation_id=$2", project, job.ID)
		runner.Publish = func(context.Context, sandboxFiles.ImportRequest) (sandboxFiles.ImportResult, error) {
			t.Fatal("recovery must not start a second import")
			return sandboxFiles.ImportResult{}, nil
		}
		if ran, err := runner.RunOnce(ctx); !ran || err != nil {
			t.Fatalf("expired recovery: ran=%v err=%v", ran, err)
		}
		recovered, err := postgres.GetFileOperation(ctx, db, project, job.ID)
		if err != nil || recovered.Status != "interrupted" {
			t.Fatalf("recovered import: %+v %v", recovered, err)
		}
		assertUsage(9, 0, 0)
	})
	t.Run("content", func(t *testing.T) {
		if os.Getenv("EXECNOOK_TEST_UPLOAD_S3") == "" {
			t.Skip("set EXECNOOK_TEST_UPLOAD_S3 and point S3 settings to a disposable existing bucket")
		}
		region := os.Getenv("EXECNOOK_S3_REGION")
		if region == "" {
			region = "us-east-1"
		}
		store, err := objectstore.New(objectstore.Config{
			Endpoint: os.Getenv("EXECNOOK_S3_ENDPOINT"), Region: region, Bucket: os.Getenv("EXECNOOK_S3_BUCKET"),
			AccessKey: os.Getenv("EXECNOOK_S3_ACCESS_KEY"), SecretKey: os.Getenv("EXECNOOK_S3_SECRET_KEY"),
			SessionToken: os.Getenv("EXECNOOK_S3_SESSION_TOKEN"), Prefix: project, PathStyle: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		handler = httpapi.NewSandboxHandler(sandboxDBService{db: db, uploads: store})
		exec(`UPDATE project_quota_limits SET maximum=16777216 WHERE project_id=$1 AND resource='object_bytes'`, project)
		exec("UPDATE sandboxes SET workspace_bytes=16777216 WHERE project_id=$1", project)
		data := bytes.Repeat([]byte("abcdef"), 1<<20)
		digest := fmt.Sprintf("%x", sha256.Sum256(data))
		w := call(project, "one", files, "content",
			fmt.Sprintf(`{"path":"src/content","kind":"file","size_bytes":%d,"sha256":%q}`, len(data), digest))
		expect(w, 201)
		var session upload.Session
		if err := json.Unmarshal(w.Body.Bytes(), &session); err != nil {
			t.Fatal(err)
		}
		put := func(sandbox, token string, body io.Reader) *httptest.ResponseRecorder {
			req := httptest.NewRequest("PUT", "/v1/projects/"+project+"/sandboxes/"+sandbox+"/uploads/"+session.ID+"/content", body).WithContext(ctx)
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("Content-Type", "application/octet-stream")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			return w
		}
		object := func() (status string, key sql.NullString) {
			t.Helper()
			if err := db.QueryRowContext(ctx, "SELECT status,object_key FROM uploads WHERE project_id=$1 AND id=$2",
				project, session.ID).Scan(&status, &key); err != nil {
				t.Fatal(err)
			}
			return status, key
		}
		expect(put("one", execute, bytes.NewReader(data)), 403)
		expect(put("two", files, bytes.NewReader(data)), 404)
		expect(put("one", files, bytes.NewReader(append(bytes.Clone(data), '!'))), 413)
		expect(put("one", files, io.MultiReader(bytes.NewReader(data), strings.NewReader("!"))), 413)
		expect(put("one", files, bytes.NewReader(data[:10])), 400)
		var abortedKey string
		interrupted := readFunc(func([]byte) (int, error) {
			_, key := object()
			abortedKey = key.String
			expect(put("one", files, bytes.NewReader(data)), 409)
			return 0, io.ErrUnexpectedEOF
		})
		expect(put("one", files, io.MultiReader(bytes.NewReader(data), interrupted)), 400)
		if _, err := store.Stat(ctx, abortedKey); !errors.Is(err, objectstore.ErrObjectNotFound) {
			t.Fatalf("interrupted object published: %v", err)
		}
		if open, err := store.ListIncompleteUploads(ctx, abortedKey); err != nil || len(open) != 0 {
			t.Fatalf("multipart abort: %v, %v", open, err)
		}
		wrong := bytes.Clone(data)
		wrong[len(wrong)-1] ^= 1
		expect(put("one", files, bytes.NewReader(wrong)), 400)
		expect(put("one", files, bytes.NewReader(data)), 204)
		expect(put("one", files, bytes.NewReader(data)), 409)
		status, key := object()
		if status != "received" || !key.Valid {
			t.Fatalf("received upload = %s, %v", status, key)
		}
		t.Cleanup(func() {
			if _, err := store.Delete(context.Background(), key.String); err != nil {
				t.Error(err)
			}
		})
		result, err := store.Download(ctx, key.String, io.Discard, objectstore.DownloadOptions{ExpectedSHA256: digest})
		if err != nil || !result.Verified || result.Size != int64(len(data)) {
			t.Fatalf("stored object = %+v, %v", result, err)
		}
		if os.Getenv("EXECNOOK_TEST_IMPORT_NODE") != "" {
			root := os.Getenv("EXECNOOK_XFS_ROOT")
			state := t.TempDir()
			quota, err := workspace.NewXFSQuota(root)
			if err != nil {
				t.Fatal(err)
			}
			provisioner, err := workspace.NewProvisioner(root, state, quota)
			if err != nil {
				t.Fatal(err)
			}
			alloc, err := provisioner.Provision(ctx, workspace.Spec{
				SandboxID: "one", Quota: workspace.Quota{Bytes: 16 << 20, Inodes: 20000}, Owner: runtime.SandboxUID, Group: runtime.SandboxGID,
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
			source := filepath.Join(alloc.Path, "src")
			if err := os.Mkdir(source, 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.Chown(source, runtime.SandboxUID, runtime.SandboxGID); err != nil {
				t.Fatal(err)
			}

			req := httptest.NewRequest("POST", "/v1/projects/"+project+"/sandboxes/one/uploads/"+session.ID+"/complete", nil).WithContext(ctx)
			req.Header.Set("Authorization", "Bearer "+files)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			expect(w, 202)
			var op upload.Operation
			if err := json.Unmarshal(w.Body.Bytes(), &op); err != nil {
				t.Fatal(err)
			}
			t.Setenv("EXECNOOK_POSTGRES_DSN", dsn)
			t.Setenv("EXECNOOK_S3_PREFIX", project)
			var stderr bytes.Buffer
			if code := runImportWorker(ctx, []string{"-once", "-node", project + "-node", "-workspace-root", root,
				"-state-dir", state, "-socket", os.Getenv("EXECNOOK_NODE_SOCKET")}, io.Discard, &stderr); code != 0 {
				t.Fatalf("import worker exited %d: %s", code, stderr.String())
			}
			published, err := os.ReadFile(filepath.Join(source, "content"))
			if err != nil || !bytes.Equal(published, data) {
				t.Fatalf("published workspace content: bytes=%d err=%v", len(published), err)
			}
			actual, err := postgres.GetFileOperation(ctx, db, project, op.ID)
			if err != nil || actual.Status != "succeeded" {
				t.Fatalf("real worker outcome: %+v %v", actual, err)
			}
			assertUsage(9+len(data), 0, 0)
			t.Logf("real worker published %d bytes through Docker Engine + runsc and released its queue slot", len(published))

			artifactRead := issue(project, identity.ServiceTokenArtifactsRead)
			otherArtifactRead := issue(other, identity.ServiceTokenArtifactsRead)
			fileRequest := func(method, owner, route, token, operationKey, body string, status int) *httptest.ResponseRecorder {
				t.Helper()
				req := httptest.NewRequest(method, "/v1/projects/"+owner+route, strings.NewReader(body)).WithContext(ctx)
				req.Header.Set("Authorization", "Bearer "+token)
				if operationKey != "" {
					req.Header.Set("Idempotency-Key", operationKey)
				}
				if body != "" {
					req.Header.Set("Content-Type", "application/json")
				}
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, req)
				expect(w, status)
				return w
			}
			readOperation := func(w *httptest.ResponseRecorder) upload.Operation {
				t.Helper()
				var op upload.Operation
				if err := json.Unmarshal(w.Body.Bytes(), &op); err != nil {
					t.Fatal(err)
				}
				return op
			}
			exportRoute := "/sandboxes/one/exports"
			const exportBody = `{"kind":"file","path":"src/content"}`
			fileRequest(http.MethodPost, project, exportRoute, artifactRead, "", exportBody, 403)
			fileRequest(http.MethodPost, project, exportRoute, files, "", `{"kind":"file","path":"../content"}`, 400)
			fileRequest(http.MethodPost, project, exportRoute, files, "", `{"kind":"archive","path":"."}`, 400)
			fileRequest(http.MethodPost, project, exportRoute, files, "content", exportBody, 409)
			exported := readOperation(fileRequest(http.MethodPost, project, exportRoute, files, "out", exportBody, 202))
			replay := readOperation(fileRequest(http.MethodPost, project, exportRoute, files, "out", exportBody, 202))
			if exported.ID != replay.ID || exported.Kind != "export" || exported.Status != "queued" {
				t.Fatalf("export queue and replay: %+v %+v", exported, replay)
			}
			fileRequest(http.MethodPost, project, exportRoute, files, "out", `{"kind":"archive","path":"src"}`, 409)
			if code := runImportWorker(ctx, []string{"-once", "-node", project + "-node", "-workspace-root", root, "-state-dir", state,
				"-socket", os.Getenv("EXECNOOK_NODE_SOCKET")}, io.Discard, &stderr); code != 0 {
				t.Fatalf("export worker exited %d: %s", code, stderr.String())
			}
			finished := readOperation(fileRequest(http.MethodGet, project, "/operations/"+exported.ID, files, "", "", 200))
			if finished.Status != "succeeded" || finished.ArtifactID == "" {
				t.Fatalf("export outcome: %+v", finished)
			}
			artifactPath := "/artifacts/" + finished.ArtifactID
			fileRequest(http.MethodGet, project, artifactPath, files, "", "", 403)
			fileRequest(http.MethodGet, other, artifactPath, otherArtifactRead, "", "", 404)
			w = fileRequest(http.MethodGet, project, artifactPath, artifactRead, "", "", 200)
			var metadata artifact.Metadata
			if err := json.Unmarshal(w.Body.Bytes(), &metadata); err != nil || metadata.ID != finished.ArtifactID ||
				metadata.SourceSandboxID != "one" || metadata.SourceOperationID != exported.ID || metadata.SourcePath != "src/content" ||
				metadata.Kind != "file" || metadata.SHA256 != digest || metadata.SizeBytes != int64(len(data)) {
				t.Fatalf("artifact provenance: %+v %v", metadata, err)
			}
			object, err := postgres.GetArtifact(ctx, db, project, metadata.ID)
			if err != nil || strings.Contains(w.Body.String(), object.ObjectKey) {
				t.Fatalf("artifact object key unavailable or exposed: %v", err)
			}
			t.Cleanup(func() {
				if _, err := store.Delete(context.Background(), object.ObjectKey); err != nil {
					t.Error(err)
				}
			})
			var downloaded bytes.Buffer
			download, err := store.Download(ctx, object.ObjectKey, &downloaded, objectstore.DownloadOptions{ExpectedSHA256: digest})
			if err != nil || !download.Verified || !bytes.Equal(downloaded.Bytes(), data) {
				t.Fatalf("published object validation: %+v %v", download, err)
			}
			assertUsage(9+2*len(data), 0, 0)

			exhausted := readOperation(fileRequest(http.MethodPost, project, exportRoute, files, "quota", exportBody, 202))
			if code := runImportWorker(ctx, []string{"-once", "-node", project + "-node", "-workspace-root", root, "-state-dir", state,
				"-socket", os.Getenv("EXECNOOK_NODE_SOCKET")}, io.Discard, &stderr); code != 0 {
				t.Fatalf("quota worker exited %d: %s", code, stderr.String())
			}
			exhausted = readOperation(fileRequest(http.MethodGet, project, "/operations/"+exhausted.ID, files, "", "", 200))
			if exhausted.Status != "failed" || exhausted.ArtifactID != "" {
				t.Fatalf("quota did not stop publication: %+v", exhausted)
			}
			assertUsage(9+2*len(data), 0, 0)
			t.Log("artifact provenance, cross-project isolation, artifact scope, object digest and exhausted quota verified")

			contentPath := artifactPath + "/content"
			fileRequest(http.MethodGet, project, contentPath, files, "", "", 403)
			fileRequest(http.MethodGet, other, contentPath, otherArtifactRead, "", "", 404)
			fileRequest(http.MethodDelete, project, "/sandboxes/one", execute, "", "", 202)
			node := project + "-node"
			engine, err := runtime.NewLifecycleForNode(runtime.Options{SocketPath: os.Getenv("EXECNOOK_NODE_SOCKET")})
			if err != nil {
				t.Fatal(err)
			}
			deadlines, err := worker.NewDeadlineStore(filepath.Join(state, "cleanup-deadlines"))
			if err != nil {
				t.Fatal(err)
			}
			terminator, err := worker.NewSandboxTerminator(deadlines, engine, node, root, 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			reclaimer, err := workspace.NewReclaimer(provisioner, terminator, workspace.ProcMounts{}, quota)
			if err != nil {
				t.Fatal(err)
			}
			cleanup, err := worker.NewCleanupRunner(worker.CleanupRunnerOptions{
				Source: &worker.PostgresCleanupJobs{DB: db}, Terminator: terminator, Workspace: reclaimer, WorkerID: node,
			})
			if err != nil {
				t.Fatal(err)
			}
			if result, ran, err := cleanup.RunOnce(ctx); err != nil || !ran || !result.Succeeded() {
				t.Fatalf("sandbox cleanup: %+v, ran=%v, err=%v", result, ran, err)
			}
			if _, err := os.Stat(alloc.Path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("sandbox workspace still present: %v", err)
			}
			fileRequest(http.MethodDelete, project, "/sandboxes/one", execute, "", "", 200)
			w = fileRequest(http.MethodGet, project, contentPath, artifactRead, "", "", 200)
			if w.Header().Get("Content-Type") != "application/octet-stream" ||
				w.Header().Get("Content-Disposition") != "attachment; filename=content" ||
				w.Header().Get("Content-Length") != fmt.Sprint(len(data)) || fmt.Sprintf("%x", sha256.Sum256(w.Body.Bytes())) != digest {
				t.Fatal("artifact headers or downloaded digest differ after sandbox cleanup")
			}
			downloadRequest := w.Header().Get("X-Request-ID")
			exec("UPDATE export_requests SET object_key=$3 WHERE project_id=$1 AND id=$2", project, exported.ID, object.ObjectKey+"-missing")
			failedDownload := fileRequest(http.MethodGet, project, contentPath, artifactRead, "", "", 503).Header().Get("X-Request-ID")
			exec("UPDATE export_requests SET object_key=$3 WHERE project_id=$1 AND id=$2", project, exported.ID, object.ObjectKey)
			for _, event := range []struct {
				action, operation, artifact, result, actor, request string
			}{
				{"import", op.ID, "", "succeeded", "worker", ""},
				{"export", exported.ID, metadata.ID, "succeeded", "worker", ""},
				{"export", exhausted.ID, "", "failed", "worker", ""},
				{"download", exported.ID, metadata.ID, "succeeded", "service_token", downloadRequest},
				{"download", exported.ID, metadata.ID, "failed", "service_token", failedDownload},
			} {
				var count int
				err := db.QueryRowContext(ctx, `
					SELECT count(*) FROM file_audit_events
					WHERE project_id=$1 AND sandbox_id='one' AND action=$2 AND operation_id=$3 AND result=$4
					  AND actor_kind=$5 AND COALESCE(request_id,'')=$6 AND ($7='' OR artifact_id=$7)
				`, project, event.action, event.operation, event.result, event.actor, event.request, event.artifact).Scan(&count)
				if err != nil || count != 1 {
					t.Fatalf("audit for %s %s: matched %d, err=%v", event.action, event.result, count, err)
				}
			}
			exec("UPDATE artifacts SET expires_at=clock_timestamp() WHERE project_id=$1 AND id=$2", project, metadata.ID)
			fileRequest(http.MethodGet, project, contentPath, artifactRead, "", "", 410)
			fileRequest(http.MethodGet, other, contentPath, otherArtifactRead, "", "", 404)
			t.Log("download and digest verified after real workspace teardown; expired artifact rejected")
		}
	})
}

type emptyImportEngine struct{ worker.CleanupEngine }

func (emptyImportEngine) ListManaged(context.Context, string) ([]runtime.ContainerSummary, error) {
	return nil, nil
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }
