package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"strings"
	"time"
)

// Exports stream workspace files out of a sandbox through the same isolated
// file helper that runs imports (design §12.12). The helper container uses the
// identical runtime profile (runsc, no network, the fixed non-root identity, a
// read-only root filesystem) and differs in one field only: the workspace is
// bind-mounted read-only, so an export can never change workspace content.
//
// The worker never touches workspace bytes itself. It starts the helper
// (`read` for a single file, `pack` for a directory archive), forwards the
// helper's stdout into the caller's writer and bounds that stream:
//
//   - size: no more than MaxBytes (default DefaultExportMaxBytes) leave the
//     workspace. When the next chunk would cross the bound the operation
//     context is cancelled, the helper container is stopped and removed, and
//     ErrExportLimitExceeded is returned. The helper's own pack limits (file
//     count, single-file length, nesting depth) are reported the same way.
//   - time: the whole run is bounded by Timeout (default DefaultExportTimeout).
//     A run that exceeds it is stopped and removed and reported as
//     ErrExportTimeout.
//
// The result carries the exact size and SHA-256 of the bytes handed to the
// caller, computed while streaming, so the caller can stage the object and
// publish an artifact only after the object store confirmed the same values.
// A failed export returns an error; whatever bytes reached the caller's writer
// before the failure must be discarded by the caller and never published.

const (
	// DefaultExportMaxBytes bounds one exported stream: a single file or a
	// directory archive, mirroring the 512 MiB single-transfer budget.
	DefaultExportMaxBytes int64 = 512 << 20
	// DefaultExportTimeout bounds one export run end to end.
	DefaultExportTimeout = DefaultTimeout
)

// Export errors. Every classified outcome wraps one of these so the export
// operation can record why no artifact was published without parsing helper
// diagnostics.
var (
	// ErrExportInvalidRequest is a request that cannot be executed: missing
	// identity, unsafe path, unknown kind, negative limit or missing writer.
	// Nothing reached the workspace.
	ErrExportInvalidRequest = errors.New("files: invalid export request")
	// ErrExportRejected means the path cannot be exported: an invalid or
	// escaping path, a symbolic link, a non-regular file or a directory that
	// holds an unsupported entry. Nothing was exported.
	ErrExportRejected = errors.New("files: workspace path cannot be exported")
	// ErrExportNotFound means the requested workspace path does not exist.
	ErrExportNotFound = errors.New("files: export path not found")
	// ErrExportLimitExceeded means the export stream crossed its size bound or
	// one of the helper's pack limits. The helper was stopped and removed and
	// the partial stream must not be published.
	ErrExportLimitExceeded = errors.New("files: export exceeds its size limit")
	// ErrExportTimeout means the export exceeded its time limit. The helper
	// was stopped and removed and the partial stream must not be published.
	ErrExportTimeout = errors.New("files: export exceeded its time limit")
)

// ExportKind is what an export produces on stdout.
type ExportKind string

const (
	// ExportFile is the raw bytes of one regular file.
	ExportFile ExportKind = "file"
	// ExportArchive is an uncompressed tar stream of a directory tree.
	ExportArchive ExportKind = "archive"
)

// ExportRequest is one workspace export. Path is workspace-relative and
// Workspace is the host path of the sandbox workspace bind-mounted at
// /workspace.
type ExportRequest struct {
	// TaskID identifies the operation's helper container and Attempt is the
	// attempt counter used in its deterministic name.
	TaskID  string
	Attempt int
	// Workspace is the host path of the sandbox workspace.
	Workspace string
	// Path is the file or directory to export, relative to /workspace.
	Path string
	// Kind selects raw file bytes or a directory tar stream.
	Kind ExportKind
	// MaxBytes bounds the streamed output. Zero means DefaultExportMaxBytes.
	MaxBytes int64
	// Timeout bounds the whole run. Zero means DefaultExportTimeout.
	Timeout time.Duration
}

// normalize validates the request and fills its defaults.
func (r ExportRequest) normalize() (ExportRequest, error) {
	if r.TaskID == "" {
		return r, fmt.Errorf("%w: a task id is required", ErrExportInvalidRequest)
	}
	if r.Workspace == "" {
		return r, fmt.Errorf("%w: a workspace path is required", ErrExportInvalidRequest)
	}
	if r.Attempt < 1 {
		return r, fmt.Errorf("%w: attempt %d must be at least 1", ErrExportInvalidRequest, r.Attempt)
	}
	cleaned, err := normalizeImportPath(r.Path)
	if err != nil {
		return r, fmt.Errorf("%w: path: %v", ErrExportInvalidRequest, err)
	}
	r.Path = cleaned
	switch r.Kind {
	case ExportFile, ExportArchive:
	default:
		return r, fmt.Errorf("%w: unknown export kind %q", ErrExportInvalidRequest, r.Kind)
	}
	if r.MaxBytes < 0 {
		return r, fmt.Errorf("%w: max bytes %d cannot be negative", ErrExportInvalidRequest, r.MaxBytes)
	}
	if r.MaxBytes == 0 {
		r.MaxBytes = DefaultExportMaxBytes
	}
	if r.Timeout < 0 {
		return r, fmt.Errorf("%w: timeout %s cannot be negative", ErrExportInvalidRequest, r.Timeout)
	}
	if r.Timeout == 0 {
		r.Timeout = DefaultExportTimeout
	}
	return r, nil
}

// ExportResult reports what a successful export streamed. SizeBytes and
// SHA256 describe exactly the bytes written to the caller's writer.
type ExportResult struct {
	Path      string
	Kind      ExportKind
	SizeBytes int64
	SHA256    string
}

// Exporter streams workspace files and directories out through the file
// helper.
type Exporter struct {
	helper *Helper
}

// NewExporter builds an exporter around a configured file helper.
func NewExporter(helper *Helper) (*Exporter, error) {
	if helper == nil {
		return nil, errors.New("files: a file helper is required")
	}
	return &Exporter{helper: helper}, nil
}

// Helper returns the file helper the exporter runs on.
func (e *Exporter) Helper() *Helper { return e.helper }

// Export streams req.Path into dst under the read-only mount profile, bounded
// by req.MaxBytes and req.Timeout. On success the returned result describes
// the complete stream. On any error the helper container has been stopped and
// removed before Export returns, and the bytes already written to dst are a
// partial stream the caller must discard.
func (e *Exporter) Export(ctx context.Context, req ExportRequest, dst io.Writer) (ExportResult, error) {
	normalized, err := req.normalize()
	if err != nil {
		return ExportResult{}, err
	}
	req = normalized
	result := ExportResult{Path: req.Path, Kind: req.Kind}
	if dst == nil {
		return result, fmt.Errorf("%w: an output writer is required", ErrExportInvalidRequest)
	}

	opCtx, cancel := context.WithTimeout(ctx, req.Timeout)
	defer cancel()

	sink := &exportSink{dst: dst, hasher: sha256.New(), limit: req.MaxBytes, cancel: cancel}
	command := "read"
	if req.Kind == ExportArchive {
		command = "pack"
	}

	var stderr bytes.Buffer
	runResult, runErr := e.helper.RunReadOnly(opCtx, req.TaskID, req.Attempt, req.Workspace, []string{command, req.Path}, nil, sink, &stderr)

	// A size overflow cancelled the operation context on purpose; report the
	// bound rather than the resulting cancellation error.
	if sink.overflow {
		return result, fmt.Errorf("%w: %s is larger than %d bytes", ErrExportLimitExceeded, req.Path, req.MaxBytes)
	}
	if sink.err != nil {
		return result, fmt.Errorf("files: export %s: deliver the stream: %w", req.Path, sink.err)
	}
	if runErr != nil {
		if errors.Is(runErr, ErrHelperTimeout) {
			return result, fmt.Errorf("%w: helper exceeded %s", ErrExportTimeout, req.Timeout)
		}
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		if errors.Is(opCtx.Err(), context.DeadlineExceeded) {
			return result, fmt.Errorf("%w: export exceeded %s", ErrExportTimeout, req.Timeout)
		}
		return result, fmt.Errorf("files: export %s: %w", req.Path, runErr)
	}
	if runResult.ExitCode != 0 {
		return result, classifyExportExit(runResult.ExitCode, runResult.Stderr)
	}
	result.SizeBytes = sink.written
	result.SHA256 = hex.EncodeToString(sink.hasher.Sum(nil))
	return result, nil
}

// exportSink forwards the helper's stdout to the caller's writer, hashing and
// counting every byte, and cancels the operation as soon as a write would cross
// the size bound or the writer fails.
type exportSink struct {
	dst      io.Writer
	hasher   hash.Hash
	limit    int64
	written  int64
	overflow bool
	err      error
	cancel   context.CancelFunc
}

func (s *exportSink) Write(p []byte) (int, error) {
	if int64(len(p)) > s.limit-s.written {
		s.overflow = true
		s.cancel()
		return 0, ErrExportLimitExceeded
	}
	n, err := s.dst.Write(p)
	if n > 0 {
		_, _ = s.hasher.Write(p[:n])
		s.written += int64(n)
	}
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		s.err = err
		s.cancel()
		return n, err
	}
	return n, nil
}

// classifyExportExit maps the helper's exit codes (see cmd/sandbox-fs) onto
// the export error classes. The helper's diagnostics are kept in the message.
func classifyExportExit(code int, detail string) error {
	suffix := ""
	if trimmed := strings.TrimSpace(detail); trimmed != "" {
		suffix = ": " + trimmed
	}
	switch code {
	case 2:
		return fmt.Errorf("files: file helper rejected the export arguments (exit %d)%s", code, suffix)
	case 3, 4:
		return fmt.Errorf("%w (exit %d)%s", ErrExportRejected, code, suffix)
	case 5:
		return fmt.Errorf("%w (exit %d)%s", ErrExportLimitExceeded, code, suffix)
	case 9:
		return fmt.Errorf("%w (exit %d)%s", ErrExportNotFound, code, suffix)
	default:
		return fmt.Errorf("files: file helper failed the export (exit %d)%s", code, suffix)
	}
}
