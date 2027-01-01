package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/artifact"
	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/upload"
	"github.com/attention-group/execnook/sdk"
)

// Test the clients and the real HTTP routes without requiring node credentials.
// The fixture accepts only the example's fixed command and uses a temporary
// directory for its two files.
type batchService struct {
	httpapi.SandboxService
	dir, failure        string
	result              []byte
	deleted, downloaded bool
}

func (b *batchService) Authorize(_ context.Context, project, token string) error {
	if project != "demo" || token != "fixture" {
		return httpapi.ErrPermissionDenied
	}
	return nil
}

func (b *batchService) AuthorizeFiles(ctx context.Context, p, t string) error {
	return b.Authorize(ctx, p, t)
}

func (b *batchService) AuthorizeArtifacts(ctx context.Context, p, t string) error {
	return b.Authorize(ctx, p, t)
}

func (b *batchService) Create(_ context.Context, _, key string, req httpapi.CreateRequest) (httpapi.Sandbox, error) {
	if key == "" || req.TemplateVersionID != "sh-ci-1" || req.TTLSeconds != 900 {
		return httpapi.Sandbox{}, httpapi.ErrInvalidRequest
	}
	return httpapi.Sandbox{ID: "box", Status: "creating"}, nil
}

func (b *batchService) Get(_ context.Context, _, id string) (httpapi.Sandbox, error) {
	status := "ready"
	if b.failure == "prepare" {
		status = "failed"
	}
	return httpapi.Sandbox{ID: id, Status: status}, nil
}

func (b *batchService) Delete(_ context.Context, _, id string) (httpapi.Sandbox, error) {
	b.deleted = id == "box"
	if b.failure == "cleanup" {
		return httpapi.Sandbox{}, httpapi.ErrServiceUnavailable
	}
	return httpapi.Sandbox{ID: id, Status: "deleting"}, nil
}

func (b *batchService) ReserveUpload(_ context.Context, _, box, key string, r upload.Request) (upload.Session, error) {
	if box != "box" || key == "" || r.Path != "targets.txt" || r.Kind != "file" {
		return upload.Session{}, httpapi.ErrInvalidRequest
	}
	return upload.Session{ID: "session", Status: "reserved"}, nil
}

func (b *batchService) PutUploadContent(_ context.Context, _, _, _ string, _ int64, src io.Reader) error {
	data, err := io.ReadAll(src)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(b.dir, "targets.txt"), data, 0600)
}

func (b *batchService) CompleteUpload(_ context.Context, _, box, _ string) (upload.Operation, error) {
	return upload.Operation{ID: "import", Kind: "import", SandboxID: box, Status: "queued"}, nil
}

func (b *batchService) GetFileOperation(_ context.Context, _, id string) (upload.Operation, error) {
	op := upload.Operation{ID: id, Kind: id, SandboxID: "box", Status: "succeeded"}
	if id == "export" {
		op.ArtifactID = "plan"
	}
	if b.failure == id {
		op.Status = "failed"
	}
	return op, nil
}

func (b *batchService) SubmitExecution(ctx context.Context, _, box, key string, r execution.Request) (httpapi.Execution, error) {
	if box != "box" || key == "" || r.TimeoutSeconds != 120 || !slices.Equal(r.Argv, []string{"/bin/sh", "-ec", "LC_ALL=C sort -u targets.txt > plan.txt"}) {
		return httpapi.Execution{}, httpapi.ErrInvalidRequest
	}
	cmd := exec.CommandContext(ctx, "sh", r.Argv[1:]...)
	cmd.Dir = b.dir
	if output, err := cmd.CombinedOutput(); err != nil {
		return httpapi.Execution{}, fmt.Errorf("sort: %w: %s", err, output)
	}
	var err error
	b.result, err = os.ReadFile(filepath.Join(b.dir, "plan.txt"))
	return httpapi.Execution{ID: "job", SandboxID: box, Status: "queued"}, err
}

func (b *batchService) GetExecution(_ context.Context, _, id string) (httpapi.Execution, error) {
	code := 0
	result := httpapi.Execution{ID: id, Status: "succeeded", ExitCode: &code}
	if b.failure == "exec" {
		code = 7
		result.Status = "failed"
		result.Reason = "user_exit"
	}
	return result, nil
}

func (b *batchService) CancelExecution(context.Context, string, string) (httpapi.Execution, error) {
	return httpapi.Execution{}, httpapi.ErrInvalidRequest
}

func (b *batchService) ExportWorkspace(_ context.Context, _, box, key string, r artifact.ExportRequest) (upload.Operation, error) {
	if r.Path != "plan.txt" || r.Kind != "file" || key == "" || b.result == nil {
		return upload.Operation{}, httpapi.ErrInvalidRequest
	}
	return upload.Operation{ID: "export", Kind: "export", SandboxID: box, Status: "queued"}, nil
}

func (b *batchService) GetArtifact(_ context.Context, _, id string) (artifact.Metadata, error) {
	if id != "plan" {
		return artifact.Metadata{}, httpapi.ErrInvalidRequest
	}
	return artifact.Metadata{ID: id, Kind: "file", SizeBytes: int64(len(b.result)), SHA256: fmt.Sprintf("%x", sha256.Sum256(b.result)), ExpiresAt: time.Now().Add(time.Hour)}, nil
}

func (b *batchService) DownloadArtifact(_ context.Context, _, _, _ string, _ artifact.Metadata, dst io.Writer) error {
	b.downloaded = true
	if b.failure == "digest" {
		_, err := dst.Write(bytes.Repeat([]byte("x"), len(b.result)))
		return err
	}
	_, err := dst.Write(b.result)
	return err
}

//go:embed targets.txt
var targets []byte

func TestBatch(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("requires sh and sort")
	}
	input := filepath.Join(t.TempDir(), "build targets.txt")
	if err := os.WriteFile(input, targets, 0600); err != nil {
		t.Fatal(err)
	}
	for _, failure := range []string{"success", "prepare", "import", "exec", "export", "digest", "cleanup"} {
		t.Run("workflow-"+failure, func(t *testing.T) {
			b := &batchService{dir: t.TempDir(), failure: failure}
			server := httptest.NewServer(httpapi.NewSandboxHandler(b))
			defer server.Close()
			client, err := sdk.NewClient(server.URL, "demo", "fixture", server.Client())
			if err != nil {
				t.Fatal(err)
			}
			var report bytes.Buffer
			err = run(t.Context(), client, "sh-ci-1", input, &report)
			if !b.deleted || (err != nil) != (failure != "success") {
				t.Fatalf("delete=%t err=%v", b.deleted, err)
			}
			if failure == "digest" && !b.downloaded {
				t.Fatalf("did not reach the digest check: %v", err)
			}
			if failure == "success" || failure == "cleanup" {
				if report.String() != "api\ncli\nsdk\n" {
					t.Fatal(report.String())
				}
			} else if report.Len() != 0 {
				t.Fatal("unexpected output", report.String())
			}
		})
	}
}

// Run on the build host. A cross-compiled test VM may lack the Go toolchain.
func TestCIScript(t *testing.T) {
	if os.Getenv("EXECNOOK_TEST_BATCH_CLI") != "1" {
		t.Skip("set EXECNOOK_TEST_BATCH_CLI=1 on a host with Go, sh and sort")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "sandboxctl")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "./cmd/sandboxctl")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, tc := range []struct {
		failure string
		code    int
	}{{"success", 0}, {"prepare", 125}, {"exec", 7}, {"digest", 125}, {"cleanup", 125}} {
		t.Run("workflow-"+tc.failure, func(t *testing.T) {
			b := &batchService{dir: t.TempDir(), failure: tc.failure}
			server := httptest.NewServer(httpapi.NewSandboxHandler(b))
			defer server.Close()
			t.Setenv("EXECNOOK_API_URL", server.URL)
			t.Setenv("EXECNOOK_PROJECT", "demo")
			t.Setenv("EXECNOOK_PROJECT_TOKEN", "fixture")
			dst := filepath.Join(t.TempDir(), "plan.txt")
			cmd := exec.CommandContext(t.Context(), "sh", "ci.sh", "sh-ci-1", "targets.txt", dst)
			log, err := cmd.CombinedOutput()
			if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != tc.code || !b.deleted {
				t.Fatalf("%v: %s", err, log)
			}
			if b.downloaded != (tc.failure == "success" || tc.failure == "digest" || tc.failure == "cleanup") {
				t.Fatalf("download=%t: %s", b.downloaded, log)
			}
			if tc.code == 0 {
				got, err := os.ReadFile(dst)
				if err != nil || string(got) != "api\ncli\nsdk\n" {
					t.Fatal(err, string(got))
				}
			}
		})
	}
}
