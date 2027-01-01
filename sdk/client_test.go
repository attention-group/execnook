package sdk_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/sdk"
)

type service struct {
	httpapi.SandboxService
}

func (service) Authorize(_ context.Context, project, token string) error {
	if project != "build" || token != "valid" {
		return httpapi.ErrPermissionDenied
	}
	return nil
}

func (service) Create(_ context.Context, _, key string, r httpapi.CreateRequest) (httpapi.Sandbox, error) {
	if key != "create" || r.TemplateVersionID != "go" || r.TTLSeconds != 60 || r.ResourceProfile != "default" {
		return httpapi.Sandbox{}, httpapi.ErrInvalidRequest
	}
	return httpapi.Sandbox{ID: "box", Status: "creating"}, nil
}

func (service) Get(_ context.Context, _, id string) (httpapi.Sandbox, error) {
	return httpapi.Sandbox{ID: id, Status: "ready"}, nil
}

func (service) List(_ context.Context, _, after string, limit int) ([]httpapi.Sandbox, error) {
	if after != "" {
		return []httpapi.Sandbox{{ID: after + "2"}}, nil
	}
	if limit != 2 {
		return nil, httpapi.ErrInvalidRequest
	}
	return []httpapi.Sandbox{{ID: "box"}, {ID: "box2"}}, nil
}

func (service) Renew(_ context.Context, _, id, key string, ttl int64) (httpapi.Sandbox, error) {
	if key != "renew" || ttl != 120 {
		return httpapi.Sandbox{}, httpapi.ErrInvalidRequest
	}
	return httpapi.Sandbox{ID: id, ExpiresAt: time.Unix(120, 0)}, nil
}

func (service) Delete(_ context.Context, _, id string) (httpapi.Sandbox, error) {
	return httpapi.Sandbox{ID: id, Status: "deleting", CleanupStatus: "pending"}, nil
}

func (service) SubmitExecution(_ context.Context, _, box, key string, r execution.Request) (httpapi.Execution, error) {
	if box != "box" || key != "job" || len(r.Argv) != 2 || r.Argv[1] != "a b" || r.CWD != "src" || r.Env["LANG"] != "C" || r.TimeoutSeconds != 10 {
		return httpapi.Execution{}, httpapi.ErrInvalidRequest
	}
	return httpapi.Execution{ID: "run", SandboxID: box, Status: "queued"}, nil
}

func (service) GetExecution(_ context.Context, _, id string) (httpapi.Execution, error) {
	if id == "run" {
		code := 0
		return httpapi.Execution{ID: id, Status: "succeeded", ExitCode: &code, LogStatus: "complete"}, nil
	}
	return httpapi.Execution{ID: id, Status: "canceled", Reason: "canceled"}, nil
}

func (service) CancelExecution(_ context.Context, _, id string) (httpapi.Execution, error) {
	return httpapi.Execution{ID: id, Status: "running", CancelRequested: true}, nil
}

func newClient(t *testing.T, handler http.Handler) *sdk.Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := sdk.NewClient(server.URL+"/", "build", "valid", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestProjectWorkflow(t *testing.T) {
	c := newClient(t, httpapi.NewSandboxHandler(service{}))
	ctx := t.Context()
	box, err := c.CreateSandbox(ctx, "create", sdk.CreateRequest{TemplateVersionID: "go", ResourceProfile: "default", TTLSeconds: 60})
	if err != nil || box.Status != "creating" {
		t.Fatal(box, err)
	}
	ready, err := c.WaitSandbox(ctx, box.ID)
	if err != nil || ready.Status != "ready" {
		t.Fatal(ready, err)
	}
	page, err := c.ListSandboxes(ctx, "", 1)
	if err != nil || len(page.Items) != 1 || page.NextCursor == "" {
		t.Fatal(page, err)
	}
	next, err := c.ListSandboxes(ctx, page.NextCursor, 1)
	if err != nil || len(next.Items) != 1 || next.Items[0].ID != "box2" {
		t.Fatal(next, err)
	}
	renewed, err := c.RenewSandbox(ctx, box.ID, "renew", 120)
	if err != nil || renewed.ExpiresAt.Unix() != 120 {
		t.Fatal(renewed, err)
	}
	job, err := c.SubmitExecution(ctx, box.ID, "job", sdk.ExecutionRequest{Argv: []string{"echo", "a b"}, CWD: "src", Env: map[string]string{"LANG": "C"}, TimeoutSeconds: 10})
	if err != nil || job.Status != "queued" || job.ID != "run" {
		t.Fatal(job, err)
	}
	result, err := c.WaitExecution(ctx, job.ID)
	if err != nil || result.Status != "succeeded" || result.ExitCode == nil || *result.ExitCode != 0 || result.LogStatus != "complete" {
		t.Fatal(result, err)
	}
	pending, err := c.CancelExecution(ctx, "other")
	if err != nil || !pending.CancelRequested {
		t.Fatal(pending, err)
	}
	final, err := c.WaitExecution(ctx, pending.ID)
	if err != nil || final.Status != "canceled" {
		t.Fatal(final, err)
	}
	deleted, err := c.DeleteSandbox(ctx, box.ID)
	if err != nil || deleted.CleanupStatus != "pending" {
		t.Fatal(deleted, err)
	}
}

func TestResumeAfterLocalCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/v1/projects/build/executions/run" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		attempt := calls.Add(1)
		if attempt == 2 {
			cancel()
			<-r.Context().Done()
			return
		}
		if attempt == 1 {
			w.Write([]byte(`{"id":"run","status":"running"}`))
			return
		}
		w.Write([]byte(`{"id":"run","status":"failed","exit_code":7,"reason":"user_exit"}`))
	}))

	_, err := c.WaitExecution(ctx, "run")
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	result, err := c.WaitExecution(t.Context(), "run")
	if err != nil || result.Status != "failed" || result.ExitCode == nil || *result.ExitCode != 7 || calls.Load() != 3 {
		t.Fatal(result, err)
	}
}

func TestAPIErrorAndProjectScope(t *testing.T) {
	server := httptest.NewServer(httpapi.NewSandboxHandler(service{}))
	defer server.Close()
	client, err := sdk.NewClient(server.URL, "other", "valid", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.WaitExecution(t.Context(), "run")
	var problem *sdk.APIError
	if !errors.As(err, &problem) || problem.StatusCode != 403 || problem.Code == "" || problem.RequestID == "" || problem.Message == "" {
		t.Fatal(err)
	}
	for _, id := range []string{"", ".", "..", "a/b"} {
		if _, err := client.GetSandbox(t.Context(), id); err == nil || errors.As(err, &problem) {
			t.Fatalf("invalid ID %q reached server", id)
		}
	}
}

// A gateway can supply the correlation ID only in the header. A body
// carrying a nonempty request_id remains authoritative.
func TestRequestIDFallback(t *testing.T) {
	for _, tc := range []struct{ body, expected string }{
		{`{"code":"service_unavailable","message":"busy","request_id":""}`, "header-id"},
		{`{"code":"service_unavailable","message":"busy","request_id":"api-id"}`, "api-id"},
		{"temporarily unavailable", "header-id"},
	} {
		c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Request-ID", "header-id")
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte(tc.body))
		}))
		_, err := c.GetSandbox(t.Context(), "box")
		var problem *sdk.APIError
		if !errors.As(err, &problem) || problem.StatusCode != 503 || problem.RequestID != tc.expected || problem.Message == "" {
			t.Fatalf("got %v for %q", err, tc.body)
		}
	}
}
