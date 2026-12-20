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
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/objectstore"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/upload"
)

func TestUploadAPIWithPostgres(t *testing.T) {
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
	expect(call(project, "one", files, "empty", empty), 201)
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
	expect(call(project, "one", files, "rollback", body), 201)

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
	})
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }
