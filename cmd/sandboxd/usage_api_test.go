package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/quota"
)

func TestProjectUsageAPIWithPostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated PostgreSQL database")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	project := fmt.Sprintf("usage-%d", time.Now().UnixNano())
	other := project + "-other"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	issue := func(owner string, scope identity.ServiceTokenScope) (int64, string) {
		t.Helper()
		id, bearer, err := postgres.IssueProjectServiceToken(ctx, db, owner, "owner", []identity.ServiceTokenScope{scope}, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return id, bearer
	}
	exec(`INSERT INTO projects (id,name) VALUES ($1,'usage'),($2,'other usage')`, project, other)
	exec(`INSERT INTO project_members (project_id,principal_id,role) VALUES ($1,'owner','owner'),($2,'owner','owner')`, project, other)
	tokenID, token := issue(project, identity.ServiceTokenUsageRead)
	_, executeToken := issue(project, identity.ServiceTokenExecute)
	_, otherToken := issue(other, identity.ServiceTokenUsageRead)
	handler := httpapi.NewSandboxHandler(sandboxDBService{db: db})
	get := func(owner, bearer string, status int) quota.Usage {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/v1/projects/"+owner+"/usage", nil).WithContext(ctx)
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("GET usage = %d, want %d: %s", w.Code, status, w.Body.String())
		}
		var result quota.Usage
		if status == 200 {
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if w.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("expected a private, non-cacheable usage snapshot")
			}
		}
		return result
	}
	get(project, "", 401)
	get(project, otherToken, 401)
	get(project, executeToken, 403)
	if got := get(project, token, 200); got != (quota.Usage{}) {
		t.Fatalf("empty project: %+v", got)
	}
	exec(`INSERT INTO template_versions(project_id,id,name,version,image_ref)
		VALUES ($1,'v1','template','1','example/alpine@sha256:'||repeat('a',64)),
		       ($2,'v1','template','1','example/alpine@sha256:'||repeat('a',64))`, project, other)
	exec(`INSERT INTO sandboxes(project_id,id,template_version_id,state,cpu_millicores,memory_bytes,workspace_bytes,pids_limit,hard_expires_at)
		VALUES ($1,'ready','v1','ready',1,1,100,1,NULL),($1,'creating','v1','creating',1,1,200,1,NULL),
		       ($1,'deleting','v1','deleting',1,1,300,1,NULL),($1,'deleted','v1','deleted',1,1,400,1,NULL),
		       ($1,'expired','v1','ready',1,1,500,1,statement_timestamp()-interval '1 hour'),
		       ($2,'ready','v1','ready',1,1,900,1,NULL)`, project, other)
	exec(`INSERT INTO sandbox_operations(project_id,sandbox_id,id,kind,sequence,attempt_version,result)
		VALUES ($1,'ready','run','execute',1,1,NULL),($1,'ready','wait','execute',2,0,NULL),
		       ($1,'deleting','cleanup','cleanup',1,0,NULL),($1,'ready','import','import',3,1,'succeeded'),
		       ($1,'ready','export','export',4,1,'succeeded'),($1,'ready','old-export','export',5,1,'succeeded'),
		       ($1,'ready','new-export','export',6,1,NULL)`, project)
	exec(`INSERT INTO execution_requests(project_id,id,input,timeout_seconds,deadline,started_at)
		VALUES ($1,'run','{}',60,statement_timestamp()+interval '1 minute',statement_timestamp()),
		       ($1,'wait','{}',60,statement_timestamp()+interval '1 minute',NULL)`, project)
	exec(`INSERT INTO uploads(project_id,sandbox_id,id,path,kind,size_bytes,sha256,status,expires_at,object_key,operation_id)
		VALUES ($1,'ready','upload','file','file',10,repeat('a',64),'reserved',statement_timestamp()+interval '1 hour',NULL,NULL),
		       ($1,'ready','received','file','file',20,repeat('a',64),'received',statement_timestamp()-interval '1 hour',$1||'/recv',NULL),
		       ($1,'ready','imported','file','file',30,repeat('a',64),'completed',statement_timestamp()+interval '1 hour',$1||'/imp','import')`, project)
	exec(`INSERT INTO export_requests(project_id,id,artifact_id,path,kind,object_key,size_bytes,sha256)
		VALUES ($1,'export',$1||'-new','file','file',$1||'/new',40,repeat('a',64)),
		       ($1,'old-export',$1||'-old','file','file',$1||'/old',50,repeat('a',64)),
		       ($1,'new-export',$1||'-pending','file','file',$1||'/pending',60,repeat('a',64))`, project)
	exec(`INSERT INTO artifacts(project_id,id,operation_id,expires_at)
		VALUES ($1,$1||'-new','export',statement_timestamp()+interval '1 hour'),
		       ($1,$1||'-old','old-export',statement_timestamp()-interval '1 hour')`, project)
	exec(`INSERT INTO project_quota_limits(project_id,resource,maximum,used)
		VALUES ($1,'object_bytes',1000,210),($1,'queued_operations',5,3)`, project)
	exec(`INSERT INTO usage_reservations(project_id,resource,id,amount)
		VALUES ($1,'object_bytes','upload',10),($1,'object_bytes','received',20),($1,'object_bytes','imported',30),
		       ($1,'object_bytes',$1||'-new',40),($1,'object_bytes',$1||'-old',50),($1,'object_bytes',$1||'-pending',60),
		       ($1,'queued_operations','upload',1),($1,'queued_operations','received',1),($1,'queued_operations','wait',1)`, project)
	want := quota.Usage{
		Sandboxes: 1, ActiveExecutions: 1, QueuedOperations: 1, WorkspaceBytes: 100, ObjectBytes: 40,
		Reserved:       quota.Reserved{Sandboxes: 1, WorkspaceBytes: 200, QueueSlots: 2, ObjectBytes: 70},
		PendingReclaim: quota.PendingReclaim{Sandboxes: 2, WorkspaceBytes: 800, ObjectBytes: 100},
	}
	if got := get(project, token, 200); got != want {
		t.Fatalf("usage = %+v, want %+v", got, want)
	}
	if got := get(other, otherToken, 200); got != (quota.Usage{Sandboxes: 1, WorkspaceBytes: 900}) {
		t.Fatalf("other project's usage: %+v", got)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if released, err := postgres.ReleaseProjectQuota(ctx, tx, project, "object_bytes", project+"-old"); err != nil || !released {
		t.Fatalf("release reclaimed artifact bytes: %t, %v", released, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	want.PendingReclaim.ObjectBytes = 50
	if got := get(project, token, 200); got != want {
		t.Fatalf("usage after release = %+v, want %+v", got, want)
	}
	if err := postgres.RevokeProjectServiceToken(ctx, db, project, "owner", tokenID); err != nil {
		t.Fatal(err)
	}
	get(project, token, 401)
}
