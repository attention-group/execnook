package httpapi

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/artifact"
)

type failingArtifactDownload struct {
	artifactService
	payload []byte
}

func (s failingArtifactDownload) AuthorizeArtifacts(context.Context, string, string) error {
	return nil
}

func (s failingArtifactDownload) GetArtifact(context.Context, string, string) (artifact.Metadata, error) {
	return artifact.Metadata{
		SourcePath: "content", SizeBytes: int64(len(s.payload)), ExpiresAt: time.Now().Add(time.Hour),
	}, nil
}

func (s failingArtifactDownload) DownloadArtifact(_ context.Context, _, _, _ string, _ artifact.Metadata, dst io.Writer) error {
	_, _ = dst.Write(s.payload)
	return ErrServiceUnavailable
}

func TestArtifactDownloadAbortsOnFailedVerification(t *testing.T) {
	payload := bytes.Repeat([]byte("a"), 8192)
	mux := http.NewServeMux()
	mountArtifacts(mux, failingArtifactDownload{payload: payload})
	w := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/projects/one/artifacts/id/content", nil)
	request.Header.Set("Authorization", "Bearer credential")
	defer func() {
		if got := recover(); got != http.ErrAbortHandler {
			t.Fatalf("handler must abort the partial response, got %v", got)
		}
		if got := w.Body.Bytes(); !bytes.Equal(got, payload[:len(payload)-1]) {
			t.Fatalf("verification failure exposed %d of %d bytes", len(got), len(payload))
		}
	}()
	mux.ServeHTTP(w, request)
}
