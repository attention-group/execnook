package httpapi

import (
	"context"
	"io"
	"mime"
	"net/http"
	"path"
	"strconv"
	"time"

	"github.com/attention-group/execnook/internal/artifact"
	"github.com/attention-group/execnook/internal/upload"
)

type artifactService interface {
	AuthorizeFiles(context.Context, string, string) error
	AuthorizeArtifacts(context.Context, string, string) error
	ExportWorkspace(context.Context, string, string, string, artifact.ExportRequest) (upload.Operation, error)
	GetArtifact(context.Context, string, string) (artifact.Metadata, error)
	DownloadArtifact(context.Context, string, string, string, artifact.Metadata, io.Writer) error
}

func mountArtifacts(mux *http.ServeMux, s artifactService) {
	mux.HandleFunc("POST /v1/projects/{projectID}/sandboxes/{id}/exports", authorizeProject(s.AuthorizeFiles, func(w http.ResponseWriter, r *http.Request) {
		key, err := sandboxIdempotencyKey(r)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		var body artifact.ExportRequest
		if err := decodeJSONBody(w, r, &body); err != nil {
			writeAPIError(w, err)
			return
		}
		if err := body.Normalize(); err != nil {
			writeAPIError(w, ErrInvalidRequest)
			return
		}
		op, err := s.ExportWorkspace(r.Context(), r.PathValue("projectID"), r.PathValue("id"), key, body)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, op)
	}))
	mux.HandleFunc("GET /v1/projects/{projectID}/artifacts/{id}", authorizeProject(s.AuthorizeArtifacts, func(w http.ResponseWriter, r *http.Request) {
		result, err := s.GetArtifact(r.Context(), r.PathValue("projectID"), r.PathValue("id"))
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	}))
	mux.HandleFunc("GET /v1/projects/{projectID}/artifacts/{id}/content", authorizeProject(s.AuthorizeArtifacts, func(w http.ResponseWriter, r *http.Request) {
		metadata, err := s.GetArtifact(r.Context(), r.PathValue("projectID"), r.PathValue("id"))
		if err != nil {
			writeAPIError(w, err)
			return
		}
		filename := path.Base(metadata.SourcePath)
		if metadata.Kind == "archive" {
			filename += ".tar"
		}
		dst := artifactResponse{ResponseWriter: w, remaining: metadata.SizeBytes, filename: filename}
		if r.Method == http.MethodHead {
			dst.start(metadata.SizeBytes)
			return
		}
		ctx, cancel := context.WithDeadline(r.Context(), metadata.ExpiresAt)
		bearer, _ := bearerCredential(r)
		id := requestID()
		w.Header().Set("X-Request-ID", id)
		stop := watchArtifactAccess(ctx, cancel, w, func(check context.Context) error {
			return s.AuthorizeArtifacts(check, r.PathValue("projectID"), bearer)
		})
		defer stop()
		dst.authorize = ctx.Err
		err = s.DownloadArtifact(ctx, r.PathValue("projectID"), bearer, id, metadata, &dst)
		if err == nil && dst.remaining == 0 {
			err = dst.authorize()
		} else if err == nil {
			err = ErrServiceUnavailable
		}
		if err != nil {
			if dst.started {
				panic(http.ErrAbortHandler)
			}
			writeAPIError(w, err)
			return
		}
		if !dst.started {
			dst.start(metadata.SizeBytes)
		}
		if metadata.SizeBytes != 0 {
			_, _ = w.Write([]byte{dst.last})
		}
	}))
}

// Recheck independently of Write: the source can be idle or the client
// can stop reading. Reserve five seconds of the 30-second window for the query.
func watchArtifactAccess(ctx context.Context, cancel context.CancelFunc, w http.ResponseWriter, authorize func(context.Context) error) func() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(25 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				check, finish := context.WithTimeout(ctx, 5*time.Second)
				err := authorize(check)
				finish()
				if err != nil {
					cancel()
					_ = http.NewResponseController(w).SetWriteDeadline(time.Now())
					return
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done // Release the response writer before the handler returns.
	}
}

// Hold back the last byte until verification succeeds. A client reading the
// declared Content-Length sees an incomplete body if streaming failed.
type artifactResponse struct {
	http.ResponseWriter
	remaining int64
	filename  string
	started   bool
	last      byte
	authorize func() error
}

func (w *artifactResponse) start(size int64) {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": w.filename}))
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	w.started = true
}

func (w *artifactResponse) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if int64(len(p)) > w.remaining {
		return 0, ErrServiceUnavailable
	}
	if err := w.authorize(); err != nil {
		return 0, err
	}
	n := len(p)
	w.remaining -= int64(n)
	if w.remaining == 0 {
		w.last = p[n-1]
		p = p[:n-1]
	}
	if len(p) != 0 {
		if !w.started {
			w.start(w.remaining + int64(n))
		}
		if written, err := w.ResponseWriter.Write(p); written != len(p) || err != nil {
			if err == nil {
				err = io.ErrShortWrite
			}
			return written, err
		}
	}
	return n, nil
}
