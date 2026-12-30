package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/objectstore"
	"github.com/attention-group/execnook/internal/postgres"
)

func TestRevocationWithPostgres(t *testing.T) {
	f := newSandboxFixture(t, 90*time.Second)
	issue := func(project string) (int64, string) {
		t.Helper()
		id, secret, err := postgres.IssueProjectServiceToken(f.ctx, f.db, project, "owner", []identity.ServiceTokenScope{identity.ServiceTokenArtifactsRead}, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return id, secret
	}
	id, token := issue(f.project)
	_, other := issue(f.other)
	data := bytes.Repeat([]byte("payload!"), 8192)
	f.exec(`INSERT INTO sandboxes(project_id,id,template_version_id,state,cpu_millicores,memory_bytes,workspace_bytes,pids_limit)
 VALUES ($1,'ready','v1','ready',1,1,100,1)`, f.project)
	f.exec(`INSERT INTO sandbox_operations(project_id,sandbox_id,id,kind,sequence,attempt_version,result)
 VALUES ($1,'ready','export','export',1,1,'succeeded')`, f.project)
	f.exec(`INSERT INTO export_requests(project_id,id,artifact_id,path,kind,object_key,size_bytes,sha256)
 VALUES ($1,'export',$1||'-out','result.txt','file',$1||'/out',$2,$3)`, f.project, len(data), fmt.Sprintf("%x", sha256.Sum256(data)))
	f.exec(`INSERT INTO artifacts(project_id,id,operation_id,expires_at)
 VALUES ($1,$1||'-out','export',statement_timestamp()+interval '1 hour')`, f.project)

	// Stall the object source after the first chunk. No further writes can trigger a permission check.
	stopped := make(chan struct{})
	resume := make(chan struct{})
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Write(data[:16384])
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			close(stopped)
		case <-resume:
			w.Write(data[16384:])
		case <-f.ctx.Done():
		}
	}))
	defer source.Close()
	store, err := objectstore.New(objectstore.Config{Endpoint: source.URL, Region: "test", Bucket: "artifacts", AccessKey: "test", SecretKey: "test", PathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(httpapi.NewSandboxHandler(sandboxDBService{db: f.db, uploads: store}))
	defer api.Close()
	defer api.CloseClientConnections()
	get := func(project, secret string, status int) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(f.ctx, http.MethodGet, api.URL+"/v1/projects/"+project+"/artifacts/"+f.project+"-out/content", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+secret)
		resp, err := api.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != status {
			resp.Body.Close()
			t.Fatalf("status %d, want %d", resp.StatusCode, status)
		}
		return resp
	}
	get(f.project, f.token, 403).Body.Close()
	get(f.other, token, 401).Body.Close()
	get(f.project, other, 401).Body.Close()
	get(f.other, other, 404).Body.Close()
	resp := get(f.project, token, 200)
	defer resp.Body.Close()
	prefix := make([]byte, 4096)
	if _, err := io.ReadFull(resp.Body, prefix); err != nil || !bytes.Equal(prefix, data[:len(prefix)]) {
		t.Fatalf("initial download: %v", err)
	}
	if err := postgres.RevokeProjectServiceToken(f.ctx, f.db, f.project, "owner", id); err != nil {
		t.Fatal(err)
	}
	get(f.project, token, 401).Body.Close()
	get(f.other, other, 404).Body.Close()
	select {
	case <-stopped:
	case <-time.After(30 * time.Second):
		t.Fatal("revoked download still connected to object source")
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != io.ErrUnexpectedEOF {
		t.Fatalf("expected truncated download, got %v", err)
	}
	var result, actor string
	err = f.db.QueryRowContext(f.ctx, `SELECT result,actor_id FROM file_audit_events WHERE project_id=$1 AND request_id=$2 AND action='download' AND actor_kind='service_token'`, f.project, resp.Header.Get("X-Request-ID")).Scan(&result, &actor)
	if err != nil || result != "interrupted" || actor != strconv.FormatInt(id, 10) {
		t.Fatalf("download audit: %s %s %v", result, actor, err)
	}

	close(resume)
	_, replacement := issue(f.project)
	retry := get(f.project, replacement, 200)
	defer retry.Body.Close()
	body, err := io.ReadAll(retry.Body)
	if err != nil || !bytes.Equal(body, data) {
		t.Fatalf("replacement token download: %d bytes, %v", len(body), err)
	}
}
