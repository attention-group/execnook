package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/audit"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/postgres"
)

func TestProjectAuditAPIWithPostgres(t *testing.T) {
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
	project := fmt.Sprintf("audit-%d", time.Now().UnixNano())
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
	tokenID, token := issue(project, identity.ServiceTokenAuditRead)
	_, wrong := issue(other, identity.ServiceTokenAuditRead)
	_, weak := issue(project, identity.ServiceTokenUsageRead)
	handler := httpapi.NewSandboxHandler(sandboxDBService{db: db})
	get := func(p, bearer, q string, status int) audit.Page {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/v1/projects/"+p+"/audit-events?"+q, nil).WithContext(ctx)
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("got %d want %d: %s", w.Code, status, w.Body.String())
		}
		var page audit.Page
		if status == 200 {
			if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || page.Items == nil || w.Header().Get("Cache-Control") != "no-store" || strings.Contains(w.Body.String(), "private-marker") {
				t.Fatal(err, w.Body.String())
			}
		}
		return page
	}
	get(project, "", "", 401)
	get(project, wrong, "", 401)
	get(project, weak, "", 403)
	get(project, token, "cursor=bad!", 400)
	get(project, token, "cursor=YWJj", 400)
	get(project, token, "limit=0", 400)
	if page := get(project, token, "", 200); len(page.Items) != 0 || page.NextCursor != "" {
		t.Fatal(page)
	}
	exec(`INSERT INTO template_versions(project_id,id,name,version,image_ref)
 VALUES ($1,'v1','template','1','example/alpine@sha256:'||repeat('a',64))`, project)
	exec(`INSERT INTO template_approval_events(project_id,version_id,principal_id,action,prior_state,reason,at)
 VALUES ($1,'v1','reviewer','approve','pending','private-marker',date_trunc('hour',now())-interval '2 hours')`, project)
	exec(`INSERT INTO file_audit_events(project_id,occurred_at,action,result,actor_kind,actor_id,sandbox_id,operation_id,artifact_id,request_id)
 VALUES ($1,date_trunc('hour',now())-interval '2 hours','download','failed','user','alex','box','op','art','req'),
 ($1,now()-interval '3 days','import','interrupted','system','control_plane','box','old',NULL,NULL),
 ($1,now()-interval '31 days','export','succeeded','worker','worker','box','private-marker',NULL,NULL),
 ($2,now(),'download','succeeded','user','private-marker','box','other',NULL,NULL)`, project, other)
	full := get(project, token, "", 200)
	if len(full.Items) != 3 || full.Items[0].Action != "template.approve" || full.Items[1].ResourceID != "art" || full.Items[1].RequestID != "req" || full.Items[2].Outcome != "failed" {
		t.Fatal(full)
	}
	first := get(project, token, "limit=1", 200)
	if len(first.Items) != 1 || first.NextCursor == "" {
		t.Fatal(first)
	}
	query := "cursor=" + url.QueryEscape(first.NextCursor)
	get(other, wrong, query, 400)
	exec("UPDATE projects SET audit_window_days=1 WHERE id=$1", project)
	second := get(project, token, query, 200)
	if len(second.Items) != 1 || second.Items[0].ID != full.Items[1].ID || second.NextCursor != "" {
		t.Fatal(second)
	}
	if err := postgres.RevokeProjectServiceToken(ctx, db, project, "owner", tokenID); err != nil {
		t.Fatal(err)
	}
	get(project, token, query, 401)
}
