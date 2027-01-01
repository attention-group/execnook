package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/artifact"
	"github.com/attention-group/execnook/internal/audit"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/template"
	"github.com/attention-group/execnook/internal/upload"
	"github.com/attention-group/execnook/sdk"
	"go.yaml.in/yaml/v3"
)

// Read the published document, including operation-specific error responses.
// This checks the client-facing subset, not arbitrary JSON Schema keywords.
type contractSchema struct {
	Ref        string `yaml:"$ref"`
	Required   []string
	Enum       []string
	AllOf      []contractSchema `yaml:"allOf"`
	Properties map[string]contractSchema
}
type contractResponse struct {
	Ref     string `yaml:"$ref"`
	Content map[string]struct {
		Schema   contractSchema
		Examples map[string]struct{ Value map[string]string }
	}
}
type contractOperation struct {
	Parameters []contractSchema
	ID         string `yaml:"operationId"`
	Responses  map[string]contractResponse
}
type contract struct {
	Paths      map[string]map[string]yaml.Node
	Components struct {
		Responses map[string]contractResponse
		Schemas   map[string]contractSchema
	}
}

func loadContract(t *testing.T) contract {
	t.Helper()
	raw, err := os.ReadFile("../../api/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var spec contract
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	if len(spec.Components.Schemas["ErrorCode"].Enum) == 0 || len(spec.Paths) == 0 {
		t.Fatal("incomplete OpenAPI contract")
	}
	return spec
}

func (spec contract) response(t *testing.T, route string, status int) (contractOperation, contractResponse) {
	t.Helper()
	method, path, ok := strings.Cut(route, " ")
	node := spec.Paths[path][strings.ToLower(method)]
	var op contractOperation
	if !ok || node.Kind == 0 || node.Decode(&op) != nil || op.ID == "" {
		t.Fatalf("undocumented route %q", route)
	}
	resp, ok := op.Responses[strconv.Itoa(status)]
	if !ok {
		t.Fatalf("%s: undocumented HTTP %d", op.ID, status)
	}
	if resp.Ref != "" {
		resp, ok = spec.Components.Responses[strings.TrimPrefix(resp.Ref, "#/components/responses/")]
		if !ok {
			t.Fatalf("%s: unresolved response for %d", op.ID, status)
		}
	}
	return op, resp
}

func (spec contract) checkJSON(t *testing.T, name string, payload []byte) map[string]json.RawMessage {
	t.Helper()
	schema, ok := spec.Components.Schemas[name]
	if !ok || len(schema.Required) == 0 {
		t.Fatalf("missing required fields in schema %q", name)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(payload, &body); err != nil {
		t.Fatal(name, err, string(payload))
	}
	for _, field := range schema.Required {
		if len(body[field]) == 0 || string(body[field]) == "null" {
			t.Errorf("missing %s.%s: %s", name, field, payload)
		}
	}
	for field, value := range body {
		prop, exists := schema.Properties[field]
		if !exists {
			t.Errorf("undocumented response field %s.%s", name, field)
			continue
		}
		if prop.Ref != "" {
			prop = spec.Components.Schemas[strings.TrimPrefix(prop.Ref, "#/components/schemas/")]
		}
		if len(prop.Enum) > 0 {
			var got string
			if json.Unmarshal(value, &got) != nil || !slices.Contains(prop.Enum, got) {
				t.Errorf("%s.%s: unexpected %s", name, field, value)
			}
		}
	}
	return body
}

// Use sandboxctl's normal parser, the SDK transport and the production mux.
// Only the backing service is supplied by the test.
type releaseService struct{ approvals }

func (s *releaseService) Create(ctx context.Context, p, key string, r httpapi.CreateRequest) (httpapi.Sandbox, error) {
	box, err := s.service.Create(ctx, p, key, r)
	box.CleanupStatus = "pending"
	return box, err
}
func (s *releaseService) Renew(ctx context.Context, p, id, key string, ttl int64) (httpapi.Sandbox, error) {
	box, err := s.service.Renew(ctx, p, id, key, ttl)
	box.CleanupStatus = "pending"
	return box, err
}
func (s *releaseService) Delete(ctx context.Context, p, id string) (httpapi.Sandbox, error) {
	box, err := s.service.Delete(ctx, p, id)
	box.CleanupStatus = "running"
	return box, err
}

func (*releaseService) AuthorizeAudit(context.Context, string, string) error { return nil }
func (*releaseService) ListAuditEvents(context.Context, string, audit.Event, int) ([]audit.Event, error) {
	return []audit.Event{}, nil
}
func (*releaseService) AuthorizeFiles(context.Context, string, string) error     { return nil }
func (*releaseService) AuthorizeArtifacts(context.Context, string, string) error { return nil }
func (*releaseService) ReserveUpload(context.Context, string, string, string, upload.Request) (upload.Session, error) {
	return upload.Session{ID: "file", Status: "reserved"}, nil
}
func (*releaseService) PutUploadContent(_ context.Context, _, _, _ string, size int64, body io.Reader) error {
	n, err := io.Copy(io.Discard, body)
	if err != nil || n != size {
		return httpapi.ErrInvalidRequest
	}
	return nil
}
func (*releaseService) CompleteUpload(context.Context, string, string, string) (upload.Operation, error) {
	return upload.Operation{ID: "in", SandboxID: "box", Kind: "import", Status: "queued"}, nil
}
func (*releaseService) GetFileOperation(context.Context, string, string) (upload.Operation, error) {
	return upload.Operation{ID: "in", SandboxID: "box", Kind: "import", Status: "succeeded"}, nil
}
func (*releaseService) ExportWorkspace(context.Context, string, string, string, artifact.ExportRequest) (upload.Operation, error) {
	return upload.Operation{ID: "out", SandboxID: "box", Kind: "export", Status: "queued"}, nil
}
func (*releaseService) GetArtifact(context.Context, string, string) (artifact.Metadata, error) {
	return artifact.Metadata{ID: "a", SourceSandboxID: "box", SourceOperationID: "out", SourcePath: "result", Kind: "file", SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("ok"))), SizeBytes: 2, ExpiresAt: time.Now().Add(time.Hour)}, nil
}
func (*releaseService) DownloadArtifact(_ context.Context, _, _, _ string, _ artifact.Metadata, w io.Writer) error {
	_, err := io.WriteString(w, "ok")
	return err
}
func (*releaseService) GetTemplateApproval(_ context.Context, project, id string) (template.Approval, error) {
	return template.Approval{ProjectID: project, Version: template.Version{ID: id, State: "approved", Profiles: []template.Profile{}}, Events: []template.ApprovalEvent{}}, nil
}

func (*releaseService) SetTemplateApproval(_ context.Context, _, _, _, action, _ string) (template.Version, error) {
	if action == "approve" {
		return template.Version{}, httpapi.ErrTemplateAdmissionRequired
	}
	return template.Version{ID: "ver", State: "revoked", Profiles: []template.Profile{}}, nil
}
func (*releaseService) Get(_ context.Context, _, id string) (httpapi.Sandbox, error) {
	if id == "expired" {
		return httpapi.Sandbox{}, httpapi.ErrResourceExpired
	}
	return httpapi.Sandbox{ID: id, TemplateVersionID: "go-ci-1", Status: "ready", CleanupStatus: "pending"}, nil
}

func TestReleaseOperations(t *testing.T) {
	spec := loadContract(t)
	handler := httpapi.NewSandboxHandler(&releaseService{})
	type exchange struct {
		route  string
		status int
		body   []byte
		key    string
	}
	seen := make(chan exchange, 6)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)
		select {
		case seen <- exchange{r.Pattern, rec.Code, rec.Body.Bytes(), r.Header.Get("Idempotency-Key")}:
		default:
			t.Error("unexpected extra request")
		}
		for name, values := range rec.Header() {
			w.Header()[name] = values
		}
		w.WriteHeader(rec.Code)
		w.Write(rec.Body.Bytes())
	}))
	defer server.Close()
	t.Setenv("EXECNOOK_API_URL", server.URL)
	t.Setenv("EXECNOOK_PROJECT", "ci")
	t.Setenv("EXECNOOK_PROJECT_TOKEN", "test-token")
	t.Setenv("EXECNOOK_OPERATOR_TOKEN", "operator")
	dst := filepath.Join(t.TempDir(), "download")
	for _, tc := range []struct{ calls, command string }{
		{"createSandbox", "sandbox create --template go-ci-1 --ttl 30m --key build-1"},
		{"listSandboxes", "sandbox list --cursor cHJldg --limit 2"},
		{"getSandbox", "sandbox get box"},
		{"renewSandbox", "sandbox renew box --ttl 1m"},
		{"submitExecution", "exec box --key job --cwd src --timeout 2m"},
		{"getExecution", "execution get run"},
		{"cancelExecution", "execution cancel run"},
		{"reserveUpload putUploadContent completeUpload", "files upload box main.go --to input.txt"},
		{"getOperation", "operation get in"},
		{"exportWorkspace", "artifact export box result"},
		{"getArtifact", "artifact get a"},
		{"getArtifact downloadArtifact", "artifact download a DEST"},
		{"listAuditEvents", "audit list"},
		{"getTemplateApproval", "admin status ver"},
		{"setTemplateApproval", "admin revoke ver --reason retired"},
		{"deleteSandbox", "sandbox delete box"},
	} {
		t.Run(tc.calls, func(t *testing.T) {
			args := strings.Fields(tc.command)
			if args[0] == "exec" {
				args = append(args, "--output", "json", "--", "test", "a b", "--wait")
			} else {
				if args[len(args)-1] == "DEST" {
					args[len(args)-1] = dst
				}
				args = append(args, "--output", "json")
			}
			var out, diag bytes.Buffer
			code := run(t.Context(), args, &out, &diag)
			if code != 0 || !json.Valid(out.Bytes()) || diag.Len() != 0 {
				t.Fatalf("%v: %d %s %s", args, code, out.String(), diag.String())
			}
			var calls []string
			for len(seen) > 0 {
				x := <-seen
				op, response := spec.response(t, x.route, x.status)
				id := op.ID
				calls = append(calls, id)
				// Completing a reservation is already idempotent by upload ID.
				keys := slices.ContainsFunc(op.Parameters, func(p contractSchema) bool { return p.Ref == "#/components/parameters/IdempotencyKey" })
				if (keys && id != "completeUpload" && x.key == "") || (!keys && x.key != "") {
					t.Errorf("idempotency header for %s: declared=%t sent=%t", id, keys, x.key != "")
				}
				if x.status == http.StatusNoContent && len(x.body) != 0 {
					t.Errorf("%s: unexpected payload on 204", id)
				}
				if x.status != http.StatusNoContent && id != "downloadArtifact" && response.Content["application/json"].Schema.Ref == "" {
					t.Fatalf("%s: expected a JSON response schema", id)
				}
				if schema := response.Content["application/json"].Schema.Ref; schema != "" {
					name := strings.TrimPrefix(schema, "#/components/schemas/")
					wire := spec.checkJSON(t, name, x.body)
					if len(seen) == 0 {
						client := spec.checkJSON(t, name, out.Bytes())
						for key, value := range wire {
							if !bytes.Equal(value, client[key]) {
								t.Errorf("%s.%s changed in SDK or CLI: %s to %s", name, key, value, client[key])
							}
						}
					}
				}
			}
			if strings.Join(calls, " ") != tc.calls {
				t.Fatalf("operations %v, want %s", calls, tc.calls)
			}
		})
	}
}

func TestReleaseErrors(t *testing.T) {
	spec := loadContract(t)
	h := httpapi.NewSandboxHandler(&releaseService{})
	server := httptest.NewServer(h)
	defer server.Close()
	t.Setenv("EXECNOOK_API_URL", server.URL)
	t.Setenv("EXECNOOK_PROJECT", "ci")
	t.Setenv("EXECNOOK_PROJECT_TOKEN", "test-token")
	t.Setenv("EXECNOOK_OPERATOR_TOKEN", "operator")
	client, err := sdk.NewClient(server.URL, "ci", "test-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		command string
		code    string
		status  int
	}{
		{"expired", "sandbox wait expired", "resource_expired", 410},
		{"access", "sandbox get box --project other", "permission_denied", 403},
		{"approval", "admin approve ver", "invalid_request", 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diag bytes.Buffer
			args := append(strings.Fields(tc.command), "--output", "json")
			if code := run(t.Context(), args, &out, &diag); code != 125 || out.Len() != 0 {
				t.Fatalf("exit %d: %q %q", code, out.String(), diag.String())
			}
			spec.checkJSON(t, "Error", diag.Bytes())
			var problem sdk.APIError
			if err := json.Unmarshal(diag.Bytes(), &problem); err != nil || problem.Code != tc.code || problem.RequestID == "" || problem.Message == "" {
				t.Fatal(diag.String(), err)
			}
			var sdkErr error
			switch tc.name {
			case "expired":
				_, sdkErr = client.WaitSandbox(t.Context(), "expired")
			case "access":
				other, err := sdk.NewClient(server.URL, "other", "test-token", server.Client())
				if err != nil {
					t.Fatal(err)
				}
				_, sdkErr = other.GetSandbox(t.Context(), "box")
			case "approval":
				operator, err := sdk.NewClient(server.URL, "ci", "operator", server.Client())
				if err != nil {
					t.Fatal(err)
				}
				_, sdkErr = operator.TemplateApproval(t.Context(), "ver", "approve", "")
			}
			var typed *sdk.APIError
			if !errors.As(sdkErr, &typed) || typed.StatusCode != tc.status || typed.Code != problem.Code || typed.Message != problem.Message || typed.RequestID == "" {
				t.Fatal(sdkErr, problem)
			}
			route := "GET /v1/projects/{projectID}/sandboxes/{id}"
			if tc.name == "approval" {
				route = "PUT /v1/admin/template-versions/{versionID}/approval"
			}
			_, ref := spec.response(t, route, typed.StatusCode)
			spec.checkError(t, ref, problem.Code)
		})
	}
}

func (spec contract) checkError(t *testing.T, resp contractResponse, code string) {
	t.Helper()
	if !slices.Contains(spec.Components.Schemas["ErrorCode"].Enum, code) {
		t.Fatalf("undocumented error %q", code)
	}
	schema := resp.Content["application/json"].Schema
	var common, allowed bool
	for _, part := range schema.AllOf {
		if part.Ref == "#/components/schemas/Error" {
			common = true
		}
		if slices.Contains(part.Properties["code"].Enum, code) {
			allowed = true
		}
	}
	if !common || !allowed {
		t.Fatalf("error %q not allowed by this operation and status", code)
	}
}

// Replay the published examples at the transport boundary, including codes
// which share one HTTP status. The real-handler cases above check routing.
func TestReleaseErrorExamples(t *testing.T) {
	spec := loadContract(t)
	covered := map[string]bool{}
	for name, response := range spec.Components.Responses {
		if !strings.HasPrefix(name, "Error") {
			continue
		}
		status, err := strconv.Atoi(strings.TrimPrefix(name, "Error"))
		if err != nil {
			t.Fatal(err)
		}
		for label, sample := range response.Content["application/json"].Examples {
			t.Run(name+"/"+label, func(t *testing.T) {
				body, err := json.Marshal(sample.Value)
				if err != nil {
					t.Fatal(err)
				}
				spec.checkJSON(t, "Error", body)
				var want sdk.APIError
				if err := json.Unmarshal(body, &want); err != nil {
					t.Fatal(err)
				}
				spec.checkError(t, response, want.Code)
				covered[want.Code] = true
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(status)
					w.Write(body)
				}))
				defer server.Close()
				t.Setenv("EXECNOOK_API_URL", server.URL)
				t.Setenv("EXECNOOK_PROJECT", "ci")
				t.Setenv("EXECNOOK_PROJECT_TOKEN", "test-token")
				client, err := sdk.NewClient(server.URL, "ci", "test-token", server.Client())
				if err != nil {
					t.Fatal(err)
				}
				_, err = client.GetSandbox(t.Context(), "box")
				var failure *sdk.APIError
				if !errors.As(err, &failure) || failure.StatusCode != status || failure.Code != want.Code || failure.Message != want.Message || failure.RequestID != want.RequestID {
					t.Fatalf("%s: %v", label, err)
				}
				var stdout, stderr bytes.Buffer
				code := run(t.Context(), []string{"sandbox", "get", "box", "--output", "json"}, &stdout, &stderr)
				var got sdk.APIError
				if code != 125 || stdout.Len() != 0 || json.Unmarshal(stderr.Bytes(), &got) != nil || got.Code != want.Code || got.Message != want.Message || got.RequestID != want.RequestID {
					t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
				}
			})
		}
	}
	for _, code := range spec.Components.Schemas["ErrorCode"].Enum {
		if !covered[code] {
			t.Errorf("%s has no tested OpenAPI example", code)
		}
	}
}

// A remote failure is a valid HTTP result. Scripts need its JSON even when
// the process returns a timeout, cancellation or user-program exit code.
func TestReleaseExitStatus(t *testing.T) {
	spec := loadContract(t)
	for _, tc := range []struct {
		status, reason string
		exit           int
		want           int
	}{
		{"succeeded", "", 0, 0}, {"failed", "user_exit", 17, 17}, {"timed_out", "timeout", 0, 124},
		{"canceled", "canceled", 0, 130}, {"interrupted", "result_unknown", 0, 125},
	} {
		t.Run(tc.status, func(t *testing.T) {
			h := httpapi.NewSandboxHandler(&terminalService{status: tc.status, reason: tc.reason, exit: tc.exit})
			server := httptest.NewServer(h)
			defer server.Close()
			t.Setenv("EXECNOOK_API_URL", server.URL)
			t.Setenv("EXECNOOK_PROJECT_TOKEN", "test-token")
			t.Setenv("EXECNOOK_PROJECT", "ci")
			var out, diag bytes.Buffer
			if code := run(t.Context(), []string{"execution", "wait", "run", "--output", "json"}, &out, &diag); code != tc.want || diag.Len() != 0 {
				t.Fatalf("exit=%d stderr=%s", code, diag.String())
			}
			spec.checkJSON(t, "Execution", out.Bytes())
			var result sdk.Execution
			if err := json.Unmarshal(out.Bytes(), &result); err != nil || result.Status != tc.status || result.Reason != tc.reason || result.ID != "run" {
				t.Fatal(err, result)
			}
			if tc.reason == "user_exit" && (result.ExitCode == nil || *result.ExitCode != tc.exit) {
				t.Fatal(result.ExitCode)
			}
		})
	}
}

type terminalService struct {
	service
	status, reason string
	exit           int
}

func (s *terminalService) GetExecution(_ context.Context, _, id string) (httpapi.Execution, error) {
	v := httpapi.Execution{ID: id, SandboxID: "box", Status: s.status, Reason: s.reason}
	if s.status == "succeeded" || s.reason == "user_exit" {
		v.ExitCode = &s.exit
	}
	return v, nil
}
