package sdk_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/artifact"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/upload"
	"github.com/attention-group/execnook/sdk"
)

type fileService struct {
	service
	status  string
	data    string
	content string
}

func (s *fileService) AuthorizeFiles(ctx context.Context, project, token string) error {
	return s.Authorize(ctx, project, token)
}

func (s *fileService) AuthorizeArtifacts(ctx context.Context, project, token string) error {
	return s.Authorize(ctx, project, token)
}

func (s *fileService) ReserveUpload(_ context.Context, _, box, key string, r upload.Request) (upload.Session, error) {
	if box != "box" || key != "in" || r.Path != "input" || r.Kind != "file" || r.SizeBytes != int64(len(s.data)) || r.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(s.data))) {
		return upload.Session{}, httpapi.ErrInvalidRequest
	}
	return upload.Session{ID: "session", Status: s.status}, nil
}

func (s *fileService) PutUploadContent(_ context.Context, _, box, id string, length int64, body io.Reader) error {
	data, err := io.ReadAll(body)
	if err != nil || box != "box" || id != "session" || length != int64(len(s.data)) || string(data) != s.data || s.status != "reserved" {
		return httpapi.ErrInvalidRequest
	}
	s.status = "received"
	return nil
}

func (s *fileService) CompleteUpload(_ context.Context, _, box, id string) (upload.Operation, error) {
	if box != "box" || id != "session" || (s.status != "received" && s.status != "completed") {
		return upload.Operation{}, httpapi.ErrInvalidRequest
	}
	s.status = "completed"
	return upload.Operation{ID: "import", Kind: "import", SandboxID: box, Status: "queued"}, nil
}

func (s *fileService) ExportWorkspace(_ context.Context, _, box, key string, r artifact.ExportRequest) (upload.Operation, error) {
	if box != "box" || key != "out" || r.Path != "result" || r.Kind != "file" || s.status != "completed" {
		return upload.Operation{}, httpapi.ErrInvalidRequest
	}
	return upload.Operation{ID: "export", Kind: "export", SandboxID: box, Status: "running"}, nil
}

func (s *fileService) GetFileOperation(_ context.Context, _, id string) (upload.Operation, error) {
	op := upload.Operation{ID: id, Kind: id, SandboxID: "box", Status: "succeeded"}
	if id == "export" {
		op.ArtifactID = "product"
	}
	return op, nil
}

func (s *fileService) GetArtifact(_ context.Context, _, id string) (artifact.Metadata, error) {
	if id != "product" {
		return artifact.Metadata{}, httpapi.ErrInvalidRequest
	}
	return artifact.Metadata{ID: id, SourceSandboxID: "box", SourceOperationID: "export", SourcePath: "result", Kind: "file", SizeBytes: int64(len(s.data)), SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(s.data))), ExpiresAt: time.Now().Add(time.Hour)}, nil
}

func (s *fileService) DownloadArtifact(_ context.Context, _, _, _ string, _ artifact.Metadata, dst io.Writer) error {
	_, err := io.WriteString(dst, s.content)
	return err
}

func TestFileWorkflow(t *testing.T) {
	for _, data := range []string{"", "abc\x00def"} {
		s := &fileService{data: data, content: data, status: "reserved"}
		client := newClient(t, httpapi.NewSandboxHandler(s))
		ctx := context.Background()
		for range 2 {
			src := strings.NewReader("prefix" + data)
			src.Seek(6, io.SeekStart)
			op, err := client.Upload(ctx, "box", "in", sdk.WorkspacePath{Path: "input", Kind: "file"}, src)
			if err != nil || op.ID != "import" {
				t.Fatalf("upload: %+v %v", op, err)
			}
			done, err := client.WaitOperation(ctx, op.ID)
			if err != nil || done.Status != "succeeded" {
				t.Fatalf("import: %+v %v", done, err)
			}
		}
		op, err := client.Export(ctx, "box", "out", sdk.WorkspacePath{Path: "result", Kind: "file"})
		if err != nil || op.ID != "export" {
			t.Fatalf("export: %+v %v", op, err)
		}
		done, err := client.WaitOperation(ctx, op.ID)
		if err != nil || done.Status != "succeeded" || done.ArtifactID != "product" {
			t.Fatalf("export: %+v %v", done, err)
		}
		var buf bytes.Buffer
		if err := client.Download(ctx, done.ArtifactID, &buf); err != nil || buf.String() != data {
			t.Fatalf("download: %q %v", buf.String(), err)
		}
	}
}

func TestDownloadIntegrity(t *testing.T) {
	for _, content := range []string{"abcd", "abc", "abcde"} {
		t.Run(content, func(t *testing.T) {
			client := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/content") {
					io.WriteString(w, content)
					return
				}
				fmt.Fprintf(w, `{"id":"item","size_bytes":4,"sha256":"%x"}`, sha256.Sum256([]byte("data")))
			}))
			var dst bytes.Buffer
			if err := client.Download(context.Background(), "item", &dst); err == nil || dst.Len() > 4 {
				t.Fatalf("corrupt content: %q %v", dst.String(), err)
			}
		})
	}
}

func TestUploadFailure(t *testing.T) {
	client := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			if strings.HasSuffix(r.URL.Path, "/complete") {
				t.Error("completed failed upload")
			}
			io.WriteString(w, `{"id":"up","status":"reserved"}`)
		case http.MethodPut:
			w.Header().Set("X-Request-ID", "request")
			http.Error(w, `{"code":"invalid_content","message":"digest mismatch"}`, 422)
		}
	}))
	_, err := client.Upload(context.Background(), "box", "key", sdk.WorkspacePath{Path: "file", Kind: "file"}, strings.NewReader("abc"))
	var problem *sdk.APIError
	if !errors.As(err, &problem) || problem.Code != "invalid_content" || problem.RequestID != "request" {
		t.Fatal(err)
	}
}
