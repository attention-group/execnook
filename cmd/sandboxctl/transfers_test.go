package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/template"
)

type approvals struct{ service }

func (*approvals) TemplateOperator(_ context.Context, token string) (string, error) {
	if token != "operator" {
		return "", httpapi.ErrPermissionDenied
	}
	return "owner", nil
}
func (*approvals) ListTemplates(context.Context, string, string, int) ([]template.Version, error) {
	return nil, nil
}
func (*approvals) GetTemplate(context.Context, string, string) (template.Version, error) {
	return template.Version{}, nil
}
func (*approvals) GetTemplateApproval(_ context.Context, project, id string) (template.Approval, error) {
	return template.Approval{ProjectID: project, Version: template.Version{ID: id, State: "approved"}}, nil
}
func (*approvals) SetTemplateApproval(_ context.Context, p, id, actor, action, reason string) (template.Version, error) {
	if p != "ci" || actor != "owner" || action != "revoke" || reason != "retired" {
		return template.Version{}, httpapi.ErrInvalidRequest
	}
	return template.Version{ID: id, State: "revoked"}, nil
}

func cli(t *testing.T, h http.Handler) func(int, ...string) string {
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	t.Setenv("EXECNOOK_API_URL", server.URL)
	t.Setenv("EXECNOOK_PROJECT", "ci")
	t.Setenv("EXECNOOK_PROJECT_TOKEN", "test-token")
	return func(want int, args ...string) string {
		t.Helper()
		var out, diag bytes.Buffer
		if got := run(t.Context(), args, &out, &diag); got != want {
			t.Fatalf("%v: %d %s %s", args, got, out.String(), diag.String())
		}
		return out.String()
	}
}

func TestOperatorScope(t *testing.T) {
	check := cli(t, httpapi.NewSandboxHandler(&approvals{}))
	t.Setenv("EXECNOOK_OPERATOR_TOKEN", "test-token")
	check(125, "admin", "status", "v")
	t.Setenv("EXECNOOK_OPERATOR_TOKEN", "operator")
	if got := check(0, "admin", "status", "v"); got != "v approved\n" {
		t.Fatal(got)
	}
	check(125, "admin", "revoke", "v")
	check(0, "admin", "revoke", "v", "--reason", "retired")
	check(0, "sandbox", "get", "box")
}

func TestTransfers(t *testing.T) {
	check := cli(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			w.WriteHeader(403)
			return
		}
		switch r.URL.Path {
		case "/v1/projects/ci/sandboxes/box/uploads":
			fmt.Fprint(w, `{"id":"up","status":"received"}`)
		case "/v1/projects/ci/sandboxes/box/uploads/up/complete", "/v1/projects/ci/sandboxes/box/exports":
			fmt.Fprint(w, `{"id":"op","status":"queued"}`)
		case "/v1/projects/ci/operations/op":
			fmt.Fprint(w, `{"id":"op","status":"succeeded","artifact_id":"a"}`)
		case "/v1/projects/ci/artifacts/a":
			fmt.Fprintf(w, `{"id":"a","size_bytes":3,"sha256":"%x"}`, sha256.Sum256([]byte("abc")))
		case "/v1/projects/ci/artifacts/a/content":
			fmt.Fprint(w, "abc")
		default:
			http.NotFound(w, r)
		}
	}))
	path := filepath.Join(t.TempDir(), "result")
	check(0, "artifact", "export", "box", "result", "--download", path)
	check(125, "artifact", "download", "a", path)
	if data, err := os.ReadFile(path); err != nil || string(data) != "abc" {
		t.Fatal(data, err)
	}
	check(0, "files", "upload", "box", path, "--to", "input", "--wait")
	check(125, "files", "upload", "box", path)
	check(125, "artifact", "get", "a", "--project", "other")
	check(0, "operation", "wait", "op")
}
