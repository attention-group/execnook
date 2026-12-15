package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type stubSandboxService struct {
	SandboxService
	sandbox Sandbox
}

func (s stubSandboxService) Ready(context.Context) error { return nil }

func (s stubSandboxService) Authorize(_ context.Context, projectID, bearer string) error {
	if projectID != "demo" || bearer != "valid" {
		return ErrPermissionDenied
	}
	return nil
}

func (s stubSandboxService) Create(_ context.Context, projectID, key string, request CreateRequest) (Sandbox, error) {
	if projectID != "demo" || request.TemplateVersionID != "go-ci-1" || request.ResourceProfile != "small" || request.TTLSeconds != 30 {
		return Sandbox{}, errors.New("unexpected creation arguments")
	}
	if key != "key" {
		return Sandbox{}, ErrIdempotencyConflict
	}
	return s.sandbox, nil
}

func (s stubSandboxService) Get(_ context.Context, projectID, id string) (Sandbox, error) {
	if projectID != "demo" || id != s.sandbox.ID {
		return Sandbox{}, ErrNotFound
	}
	return s.sandbox, nil
}

func (s stubSandboxService) List(_ context.Context, projectID, after string, limit int) ([]Sandbox, error) {
	if projectID != "demo" || (after != "" && after != s.sandbox.ID) || limit != 2 {
		return nil, errors.New("unexpected pagination arguments")
	}
	next := s.sandbox
	next.ID = "sbx_2"
	if after != "" {
		return []Sandbox{next}, nil
	}
	return []Sandbox{s.sandbox, next}, nil
}

func (s stubSandboxService) Renew(_ context.Context, projectID, id, key string, ttlSeconds int64) (Sandbox, error) {
	if projectID != "demo" || id != s.sandbox.ID || key != "key" || ttlSeconds != 60 {
		return Sandbox{}, ErrInvalidRequest
	}
	return s.sandbox, nil
}

func (s stubSandboxService) Delete(_ context.Context, projectID, id string) (Sandbox, error) {
	if projectID != "demo" {
		return Sandbox{}, ErrPermissionDenied
	}
	deleted := s.sandbox
	deleted.ID = id
	deleted.Status = "deleted"
	deleted.CleanupStatus = "complete"
	if id == s.sandbox.ID {
		deleted.Status = "deleting"
		deleted.CleanupStatus = "pending"
	}
	return deleted, nil
}

func TestSandboxHTTPContract(t *testing.T) {
	const base = "/v1/projects/demo/sandboxes"
	const validCreate = `{"template_version_id":"go-ci-1","resource_profile":"small","ttl_seconds":30}`
	svc := stubSandboxService{sandbox: Sandbox{
		ID: "sbx_1", TemplateVersionID: "go-ci-1", Status: "creating",
		ExpiresAt: time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC), CleanupStatus: "pending",
	}}
	handler := NewSandboxHandler(svc)
	for _, test := range []struct {
		name, method, path, bearer, key, mediaType, body string
		status                                           int
		code                                             string
	}{
		{"create", "POST", base, "valid", "key", "application/json; charset=utf-8", validCreate, 202, ""},
		{"key conflict", "POST", base, "valid", "other", "application/json", validCreate, 409, "idempotency_conflict"},
		{"missing bearer", "GET", base, "", "", "", "", 401, "unauthenticated"},
		{"cross project denied", "GET", "/v1/projects/other/sandboxes", "valid", "", "", "", 403, "permission_denied"},
		{"get", "GET", base + "/sbx_1", "valid", "", "", "", 200, ""},
		{"not found", "GET", base + "/missing", "valid", "", "", "", 404, "not_found"},
		{"first page", "GET", base + "?limit=1", "valid", "", "", "", 200, ""},
		{"next page", "GET", base + "?limit=1&cursor=c2J4XzE", "valid", "", "", "", 200, ""},
		{"invalid cursor", "GET", base + "?cursor=*bad", "valid", "", "", "", 400, "invalid_request"},
		{"invalid limit", "GET", base + "?limit=0", "valid", "", "", "", 400, "invalid_request"},
		{"invalid query encoding", "GET", base + "?cursor=%Zz", "valid", "", "", "", 400, "invalid_request"},
		{"renew", "POST", base + "/sbx_1/renew", "valid", "key", "application/json", `{"ttl_seconds":60}`, 200, ""},
		{"zero renew", "POST", base + "/sbx_1/renew", "valid", "key", "application/json", `{"ttl_seconds":0}`, 400, "invalid_request"},
		{"zero explicit create ttl", "POST", base, "valid", "key", "application/json", `{"template_version_id":"go-ci-1","ttl_seconds":0}`, 400, "invalid_request"},
		{"null explicit create ttl", "POST", base, "valid", "key", "application/json", `{"template_version_id":"go-ci-1","ttl_seconds":null}`, 400, "invalid_request"},
		{"missing template", "POST", base, "valid", "key", "application/json", `{}`, 400, "invalid_request"},
		{"unknown field", "POST", base, "valid", "key", "application/json", `{"template_version_id":"go-ci-1","bad":true}`, 400, "invalid_request"},
		{"trailing value", "POST", base, "valid", "key", "application/json", validCreate + `{}`, 400, "invalid_request"},
		{"unsupported media type", "POST", base, "valid", "key", "text/plain", validCreate, 415, "unsupported_media_type"},
		{"body limit", "POST", base, "valid", "key", "application/json", validCreate + strings.Repeat(" ", 64<<10), 413, "body_too_large"},
		{"delete pending", "DELETE", base + "/sbx_1", "valid", "", "", "", 202, ""},
		{"delete complete", "DELETE", base + "/sbx_2", "valid", "", "", "", 200, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
			if test.bearer != "" {
				request.Header.Set("Authorization", "Bearer "+test.bearer)
			}
			if test.key != "" {
				request.Header.Set("Idempotency-Key", test.key)
			}
			if test.mediaType != "" {
				request.Header.Set("Content-Type", test.mediaType)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != test.status {
				t.Fatalf("status = %d, want %d: %s", response.Code, test.status, response.Body)
			}
			if test.code != "" {
				var result struct {
					Code      string `json:"code"`
					RequestID string `json:"request_id"`
					Message   string `json:"message"`
				}
				if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil || result.Code != test.code || result.RequestID == "" || result.Message == "" {
					t.Fatalf("response = %q, parsed %+v (%v)", response.Body, result, err)
				}
				if test.status == 401 && response.Header().Get("WWW-Authenticate") == "" {
					t.Error("missing authentication challenge")
				}
			}
			if test.name == "first page" || test.name == "next page" {
				var page struct {
					Items      []Sandbox `json:"items"`
					NextCursor string    `json:"next_cursor"`
				}
				wantID, wantCursor := "sbx_1", "c2J4XzE"
				if test.name == "next page" {
					wantID, wantCursor = "sbx_2", ""
				}
				if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil || len(page.Items) != 1 || page.Items[0].ID != wantID || page.NextCursor != wantCursor {
					t.Fatalf("page = %s, parsed %+v (%v)", response.Body, page, err)
				}
			}
		})
	}
}

func TestSandboxHTTPProbes(t *testing.T) {
	for _, test := range []struct {
		handler http.Handler
		path    string
		want    int
	}{
		{NewHandler(), "/healthz", 200},
		{NewHandler(), "/readyz", 503},
		{NewSandboxHandler(stubSandboxService{}), "/healthz", 200},
		{NewSandboxHandler(stubSandboxService{}), "/readyz", 200},
	} {
		response := httptest.NewRecorder()
		test.handler.ServeHTTP(response, httptest.NewRequest("GET", test.path, nil))
		if response.Code != test.want {
			t.Errorf("%s = %d, want %d", test.path, response.Code, test.want)
		}
	}
}
