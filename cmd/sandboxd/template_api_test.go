package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/template"
)

func TestTemplateApprovalAPIWithPostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("requires a disposable, migrated PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	project := fmt.Sprintf("template-%d", time.Now().UnixNano())
	other := project + "-other"
	versionID := project + "-version"
	image := "example/base@sha256:" + strings.Repeat("a", 64)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{project, other} {
		exec("INSERT INTO projects(id,name) VALUES($1,$1)", id)
		exec("INSERT INTO project_members(project_id,principal_id,role) VALUES($1,'owner','owner')", id)
		exec("INSERT INTO template_versions(project_id,id,name,version,image_ref) VALUES($1,$2,'example','1',$3)", id, versionID, image)
	}
	_, token, err := postgres.IssueProjectServiceToken(ctx, db, project, "owner", []identity.ServiceTokenScope{identity.ServiceTokenExecute}, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	_, otherToken, err := postgres.IssueProjectServiceToken(ctx, db, other, "owner", []identity.ServiceTokenScope{identity.ServiceTokenExecute}, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		t.Fatal(err)
	}
	operator := hex.EncodeToString(secret[:])
	digest := sha256.Sum256([]byte(operator))
	exec("INSERT INTO template_operator_credentials(digest,principal_id,expires_at) VALUES($1,'ops',clock_timestamp()+interval '1 hour')", digest[:])

	handler := httpapi.NewSandboxHandler(sandboxDBService{db: db})
	call := func(method, path, bearer, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+bearer)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s %s = %d, want %d: %s", method, path, w.Code, status, w.Body)
		}
		return w
	}
	catalogue := "/v1/projects/" + project + "/templates"
	sandboxes := "/v1/projects/" + project + "/sandboxes"
	admin := "/v1/admin/template-versions/" + versionID + "/approval"
	target := admin + "?project_id=" + project
	add := fmt.Sprintf(`{"template_version_id":%q}`, versionID)
	call(http.MethodGet, catalogue+"/"+versionID, token, "", 404)
	call(http.MethodPost, sandboxes, token, add, 404)
	call(http.MethodPut, target, token, `{"approved":true}`, 401)
	call(http.MethodPut, admin, operator, `{"approved":true}`, 409)
	call(http.MethodPut, target, operator, `{"approved":true}`, 422)

	exec("INSERT INTO template_admissions(project_id,version_id,image_ref,verifier,evidence_sha256) VALUES($1,$2,$3,'registry-policy',$4)", project, versionID, "example/base@sha256:"+strings.Repeat("b", 64), strings.Repeat("c", 64))
	call(http.MethodPut, target, operator, `{"action":"approve"}`, 422)
	exec("UPDATE template_admissions SET image_ref=$3 WHERE project_id=$1 AND version_id=$2", project, versionID, image)
	call(http.MethodPut, target, operator, `{"approved":true}`, 200)
	call(http.MethodGet, catalogue+"/"+versionID, token, "", 200)
	call(http.MethodGet, "/v1/projects/"+other+"/templates/"+versionID, otherToken, "", 404)
	w := call(http.MethodGet, catalogue+"?limit=1", token, "", 200)
	var page struct{ Items []template.Version }
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || len(page.Items) != 1 || page.Items[0].State != "approved" {
		t.Fatalf("template list: %+v %v", page, err)
	}

	exec(`INSERT INTO sandboxes(project_id,id,template_version_id,state,cpu_millicores,memory_bytes,workspace_bytes,pids_limit)
		VALUES($1,'retained',$2,'ready',1,1,128,1)`, project, versionID)
	call(http.MethodPut, target, operator, `{"action":"disable","reason":"maintenance"}`, 200)
	call(http.MethodPost, sandboxes, token, add, 404)
	var state string
	if err := db.QueryRowContext(ctx, "SELECT state FROM sandboxes WHERE project_id=$1 AND id='retained'", project).Scan(&state); err != nil || state != "ready" {
		t.Fatalf("disable altered existing sandbox: %s %v", state, err)
	}
	call(http.MethodPut, target, operator, `{"action":"revoke"}`, 400)
	call(http.MethodPut, target, operator, `{"action":"revoke","reason":"emergency"}`, 200)
	call(http.MethodPut, target, operator, `{"action":"revoke","reason":"emergency"}`, 200)
	call(http.MethodPut, target, operator, `{"action":"approve"}`, 409)
	if err := db.QueryRowContext(ctx, "SELECT state FROM sandboxes WHERE project_id=$1 AND id='retained'", project).Scan(&state); err != nil || state != "deleting" {
		t.Fatalf("revoke did not close sandbox: %s %v", state, err)
	}
	var cleanup int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM sandbox_operations WHERE project_id=$1 AND sandbox_id='retained' AND kind='cleanup'", project).Scan(&cleanup); err != nil || cleanup != 1 {
		t.Fatalf("cleanup operations: %d %v", cleanup, err)
	}
	w = call(http.MethodGet, target, operator, "", 200)
	var result template.Approval
	err = json.Unmarshal(w.Body.Bytes(), &result)
	if err != nil || result.ProjectID != project || result.Version.State != "revoked" || len(result.Events) != 3 {
		t.Fatalf("approval history: %+v %v", result, err)
	}
	for i, action := range []string{"revoke", "disable", "approve"} {
		if result.Events[i].Action != action || result.Events[i].PrincipalID != "ops" {
			t.Fatalf("audit event: %+v", result.Events[i])
		}
	}
	exec("UPDATE template_operator_credentials SET revoked_at=clock_timestamp() WHERE digest=$1", digest[:])
	call(http.MethodGet, target, operator, "", 401)
}
