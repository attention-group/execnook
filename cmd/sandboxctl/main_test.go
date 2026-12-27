package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/sdk"
)

type service struct {
	httpapi.SandboxService
	polls int
}

func (*service) Authorize(_ context.Context, project, token string) error {
	if project != "ci" || token != "test-token" {
		return httpapi.ErrPermissionDenied
	}
	return nil
}

func (*service) Create(_ context.Context, _, key string, r httpapi.CreateRequest) (httpapi.Sandbox, error) {
	if key != "build-1" || r.TemplateVersionID != "go-ci-1" || r.TTLSeconds != 1800 {
		return httpapi.Sandbox{}, httpapi.ErrInvalidRequest
	}
	return httpapi.Sandbox{ID: "box", Status: "creating"}, nil
}

func (*service) Get(_ context.Context, _, id string) (httpapi.Sandbox, error) {
	if id == "bad" {
		return httpapi.Sandbox{ID: id, Status: "failed"}, nil
	}
	return httpapi.Sandbox{ID: id, Status: "ready"}, nil
}

func (*service) List(_ context.Context, _, after string, limit int) ([]httpapi.Sandbox, error) {
	if after != "prev" || limit != 3 {
		return nil, httpapi.ErrInvalidRequest
	}
	return []httpapi.Sandbox{{ID: "box", Status: "ready"}}, nil
}

func (*service) Renew(_ context.Context, _, id, key string, ttl int64) (httpapi.Sandbox, error) {
	if key == "" || ttl != 60 {
		return httpapi.Sandbox{}, httpapi.ErrInvalidRequest
	}
	return httpapi.Sandbox{ID: id, Status: "ready"}, nil
}

func (*service) Delete(_ context.Context, _, id string) (httpapi.Sandbox, error) {
	return httpapi.Sandbox{ID: id, Status: "deleting"}, nil
}

func (*service) SubmitExecution(_ context.Context, _, id, key string, r execution.Request) (httpapi.Execution, error) {
	if id != "box" || key != "job" || r.TimeoutSeconds != 120 || r.CWD != "src" || !slices.Equal(r.Argv, []string{"test", "a b", "--wait"}) {
		return httpapi.Execution{}, httpapi.ErrInvalidRequest
	}
	return httpapi.Execution{ID: "run", SandboxID: id, Status: "queued"}, nil
}

func (s *service) GetExecution(_ context.Context, _, id string) (httpapi.Execution, error) {
	s.polls++
	if s.polls == 1 {
		return httpapi.Execution{ID: id, Status: "running"}, nil
	}
	code := 17
	return httpapi.Execution{ID: id, Status: "failed", Reason: "user_exit", ExitCode: &code}, nil
}

func (*service) CancelExecution(_ context.Context, _, id string) (httpapi.Execution, error) {
	return httpapi.Execution{ID: id, Status: "running", CancelRequested: true}, nil
}

func TestWorkflow(t *testing.T) {
	server := httptest.NewServer(httpapi.NewSandboxHandler(&service{}))
	defer server.Close()
	t.Setenv("EXECNOOK_API_URL", server.URL)
	t.Setenv("EXECNOOK_PROJECT", "ci")
	t.Setenv("EXECNOOK_PROJECT_TOKEN", "test-token")
	check := func(want int, args ...string) string {
		t.Helper()
		var out, diag bytes.Buffer
		code := run(t.Context(), args, &out, &diag)
		if code != want || strings.Contains(diag.String(), "test-token") || (want == 125 && diag.Len() == 0) {
			t.Fatalf("%v: exit %d stdout %q stderr %q", args, code, out.String(), diag.String())
		}
		return out.String()
	}
	if got := check(0, "sandbox", "create", "--project", "ci", "--key", "build-1", "--template", "go-ci-1", "--ttl", "30m", "--wait", "--output", "id"); got != "box\n" {
		t.Fatal(got)
	}
	if got := check(0, "sandbox", "get", "box"); got != "box ready\n" {
		t.Fatal(got)
	}
	var page sdk.SandboxPage
	if err := json.Unmarshal([]byte(check(0, "sandbox", "list", "--cursor", "cHJldg", "--limit", "2", "--output", "json")), &page); err != nil || len(page.Items) != 1 || page.Items[0].ID != "box" {
		t.Fatal(page, err)
	}
	check(0, "sandbox", "renew", "box", "--ttl", "1m")
	cmd := []string{"exec", "box", "--cwd", "src", "--timeout", "2m", "--key", "job"}
	argv := []string{"--", "test", "a b", "--wait"}
	if got := check(0, append(slices.Clone(cmd), argv...)...); got != "run queued\n" {
		t.Fatal(got)
	}
	var job sdk.Execution
	got := check(17, append(append(cmd, "--wait", "--output", "json"), argv...)...)
	if err := json.Unmarshal([]byte(got), &job); err != nil || job.ID != "run" || job.ExitCode == nil || *job.ExitCode != 17 {
		t.Fatal(got, err)
	}
	check(0, "execution", "get", "run")
	check(17, "execution", "wait", "run")
	check(0, "execution", "cancel", "run")
	check(0, "sandbox", "delete", "box")
	if got := check(125, "sandbox", "wait", "bad"); got != "bad failed\n" {
		t.Fatal(got)
	}
	if got := check(125, "sandbox", "get", "box", "--project", "other"); got != "" {
		t.Fatal(got)
	}
	check(125, "sandbox", "delete", "box", "--output", "bad")
	check(125, "sandbox", "renew", "box", "--ttl", "500ms")
	check(125, "exec", "box", "--timeout", "-1s", "--", "x")
	check(125, "exec", "box", "--")
	check(125, "execution", "wait")
}

func TestExitCodes(t *testing.T) {
	code := 42
	for _, tc := range []struct {
		status, reason string
		want           int
	}{
		{"succeeded", "", 0}, {"timed_out", "timeout", 124}, {"canceled", "canceled", 130},
		{"failed", "user_exit", 42}, {"failed", "platform_error", 125}, {"interrupted", "result_unknown", 125},
	} {
		if got := exitCode(sdk.Execution{Status: tc.status, Reason: tc.reason, ExitCode: &code}); got != tc.want {
			t.Errorf("%v: got %d", tc, got)
		}
	}
}
