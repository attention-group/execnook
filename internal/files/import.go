package files

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/attention-group/execnook/internal/objectstore"
)

// Imports publish a verified staged upload into a sandbox workspace (design §7
// "导入与下载"). The worker never writes workspace bytes itself: the file
// helper (cmd/sandbox-fs) receives the staged stream over stdin, writes it to
// a random staging path the service assigned to this operation, compares the
// received length and SHA-256 with the declaration, and only then renames the
// staging path onto the target inside the workspace:
//
//   - a single file is written to a sibling staging file and atomically
//     replaces an existing regular file;
//   - a directory archive is unpacked into a fresh staging directory (same
//     workspace quota) and published only at a target path that does not exist
//     yet, so the client learns it must pick another path;
//   - a full workspace quota or disk is reported as resource exhaustion, and
//     no partial target or staging path survives;
//   - bytes that do not match the declared size and digest are never
//     published.
//
// Failed attempts are removed by the helper itself. When the helper cannot
// finish on its own (timeout, cancellation, engine failure) the importer runs
// a best-effort discard on a detached context; anything that still remains is
// the input of import recovery (a later work item), which finds the staging
// path recorded in ImportResult.

const (
	// maxImportPathBytes and maxImportComponentBytes mirror the helper's path
	// bounds so a request is rejected before a container is created.
	maxImportPathBytes      = 1024
	maxImportComponentBytes = 255
	// DefaultDiscardTimeout bounds the best-effort cleanup of a staging path
	// after a helper run failed without a classified outcome.
	DefaultDiscardTimeout = 15 * time.Second

	importStagingPrefix        = ".execnook-import-"
	importFileStagingSuffix    = ".tmp"
	importArchiveStagingSuffix = ".d"
)

// Import errors. Every classified workspace outcome wraps one of these so a
// caller (the import operation) can record why nothing was published without
// parsing diagnostics.
var (
	// ErrImportInvalidRequest is a request that cannot be executed: missing
	// identity, unsafe target path, unknown kind, negative size or malformed
	// digest. Nothing reached the workspace.
	ErrImportInvalidRequest = errors.New("files: invalid import request")
	// ErrImportConflict means the target path already holds something the
	// import may not replace: a directory or symbolic link for a file import,
	// anything at all for a directory import, or an archive whose own entries
	// collide (duplicate path, file-versus-directory).
	ErrImportConflict = errors.New("files: import conflicts with existing workspace content")
	// ErrImportResourceExhausted means the workspace quota or the disk is
	// full. Nothing was published and the staging data was removed.
	ErrImportResourceExhausted = errors.New("files: workspace quota or disk is full")
	// ErrImportDigestMismatch means the stream in the workspace did not have
	// the declared length and SHA-256. Nothing was published.
	ErrImportDigestMismatch = errors.New("files: staged content does not match its declared size and digest")
	// ErrImportRejected means the stream was refused before publication: an
	// invalid path, an unreadable archive, an unsupported entry type or an
	// archive that exceeds the unpack limits. Nothing was published.
	ErrImportRejected = errors.New("files: staged content was rejected")
)

// ImportKind is what a staged upload carries.
type ImportKind string

const (
	// ImportFile is raw file bytes that replace (or create) one regular file.
	ImportFile ImportKind = "file"
	// ImportArchive is an uncompressed tar stream published as a new directory.
	ImportArchive ImportKind = "archive"
)

// importDigestPattern is the declared SHA-256: 64 lowercase hex digits.
var importDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// StagedObject describes the verified object a staged upload left in the
// object store.
type StagedObject struct {
	// Key is the object-store key of the staged bytes. It is required by
	// ImportFromStore and unused by Import.
	Key string
	// SizeBytes and SHA256 are the declared length and digest of the staged
	// object; the helper verifies both against what reached the workspace.
	SizeBytes int64
	SHA256    string
}

// StagedDownloader streams a staged object into w and verifies it against
// ExpectedSHA256. *objectstore.Client implements it unchanged, so the import
// path uses the bounded S3 transfer adapter of the object storage package.
type StagedDownloader interface {
	Download(ctx context.Context, key string, w io.Writer, opts objectstore.DownloadOptions) (objectstore.DownloadResult, error)
}

// ImportRequest is one workspace import. Target and StagingPath are
// workspace-relative paths; Workspace is the host path of the sandbox
// workspace bind-mounted at /workspace.
type ImportRequest struct {
	// TaskID identifies the operation's helper containers and Attempt is the
	// attempt counter used in their deterministic names.
	TaskID  string
	Attempt int
	// Workspace is the host path of the sandbox workspace.
	Workspace string
	// Target is where the object is published, relative to /workspace.
	Target string
	// Kind selects file replacement or new-directory publication.
	Kind ImportKind
	// Object is the staged object and its declared size and digest.
	Object StagedObject
	// StagingPath overrides the random staging path assigned to this
	// operation. It is for recovery of an interrupted import that recorded
	// the path it staged into; empty means a fresh random path.
	StagingPath string
	// RetainJournal lets the worker acknowledge the record after its database commit.
	RetainJournal bool
}

// normalize validates the request and returns its canonical form.
func (r ImportRequest) normalize() (ImportRequest, error) {
	if r.TaskID == "" {
		return r, fmt.Errorf("%w: a task id is required", ErrImportInvalidRequest)
	}
	if r.Workspace == "" {
		return r, fmt.Errorf("%w: a workspace path is required", ErrImportInvalidRequest)
	}
	if r.Attempt < 1 {
		return r, fmt.Errorf("%w: attempt %d must be at least 1", ErrImportInvalidRequest, r.Attempt)
	}
	target, err := normalizeImportPath(r.Target)
	if err != nil {
		return r, fmt.Errorf("%w: target: %v", ErrImportInvalidRequest, err)
	}
	r.Target = target
	switch r.Kind {
	case ImportFile, ImportArchive:
	default:
		return r, fmt.Errorf("%w: unknown import kind %q", ErrImportInvalidRequest, r.Kind)
	}
	if r.Object.SizeBytes < 0 {
		return r, fmt.Errorf("%w: size %d cannot be negative", ErrImportInvalidRequest, r.Object.SizeBytes)
	}
	if !importDigestPattern.MatchString(r.Object.SHA256) {
		return r, fmt.Errorf("%w: %q is not a lowercase SHA-256 digest", ErrImportInvalidRequest, r.Object.SHA256)
	}
	if r.StagingPath != "" {
		staging, err := normalizeImportPath(r.StagingPath)
		if err != nil {
			return r, fmt.Errorf("%w: staging path: %v", ErrImportInvalidRequest, err)
		}
		if staging == r.Target {
			return r, fmt.Errorf("%w: staging path %s is the target", ErrImportInvalidRequest, staging)
		}
		r.StagingPath = staging
	}
	return r, nil
}

// normalizeImportPath mirrors the helper's workspace-relative path rules:
// POSIX separators, no absolute path, no parent reference, no backslash, NUL
// or control characters, each component within NAME_MAX and the whole path
// within maxImportPathBytes. "." components are dropped and the workspace root
// itself is not a file path.
func normalizeImportPath(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("the path is empty")
	}
	if !utf8.ValidString(raw) {
		return "", errors.New("the path is not valid UTF-8")
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", errors.New("the path contains a backslash or NUL byte")
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%q is absolute; paths are relative to /workspace", raw)
	}
	parts := strings.Split(raw, "/")
	cleaned := make([]string, 0, len(parts))
	for _, part := range parts {
		switch part {
		case "":
			return "", fmt.Errorf("%q has an empty path component", raw)
		case ".":
			continue
		case "..":
			return "", fmt.Errorf("%q escapes the workspace", raw)
		}
		if len(part) > maxImportComponentBytes {
			return "", fmt.Errorf("%q has a component longer than %d bytes", raw, maxImportComponentBytes)
		}
		for i := 0; i < len(part); i++ {
			if part[i] < 0x20 || part[i] == 0x7f {
				return "", fmt.Errorf("%q contains a control character", raw)
			}
		}
		cleaned = append(cleaned, part)
	}
	joined := strings.Join(cleaned, "/")
	if joined == "" {
		return "", errors.New("the workspace root is not a file path")
	}
	if len(joined) > maxImportPathBytes {
		return "", fmt.Errorf("the path is longer than %d bytes", maxImportPathBytes)
	}
	return joined, nil
}

// ImportResult reports what an import attempt did. On a classified failure the
// result still carries the request's identity and the staging path, so the
// caller can log or reconcile it; Published is true only when the helper
// verified the stream and renamed it onto Target.
type ImportResult struct {
	Target      string
	Kind        ImportKind
	StagingPath string
	SizeBytes   int64
	SHA256      string
	Published   bool
}

// Importer publishes verified staged objects into workspaces through the file
// helper.
type Importer struct {
	helper *Helper
	// random generates staging names; nil means crypto/rand.Reader. Tests
	// replace it to obtain deterministic paths.
	random io.Reader
	// journal, when set, records each attempt with its staging path before the
	// helper starts so a worker crash leaves enough behind for recovery.
	journal *RecoveryJournal
}

// NewImporter builds an importer around a configured file helper.
func NewImporter(helper *Helper) (*Importer, error) {
	if helper == nil {
		return nil, errors.New("files: a file helper is required")
	}
	return &Importer{helper: helper}, nil
}

// NewImporterWithJournal builds an importer that records every attempt in the
// journal before its helper container is created and forgets it once the
// attempt reached a conclusive outcome. An attempt whose record cannot be made
// durable does not start.
func NewImporterWithJournal(helper *Helper, journal *RecoveryJournal) (*Importer, error) {
	if journal == nil {
		return nil, errors.New("files: a recovery journal is required")
	}
	importer, err := NewImporter(helper)
	if err != nil {
		return nil, err
	}
	importer.journal = journal
	return importer, nil
}

// Helper returns the file helper the importer runs on.
func (im *Importer) Helper() *Helper { return im.helper }

// Journal returns the recovery journal of the importer, or nil.
func (im *Importer) Journal() *RecoveryJournal { return im.journal }

// forget removes the attempt's journal record once its outcome is conclusive.
// A failure is not fatal: a stale record only makes recovery re-classify the
// same attempt, which is idempotent.
func (im *Importer) forget(taskID string, attempt int) {
	if im.journal == nil {
		return
	}
	_ = im.journal.Remove(taskID, attempt)
}

// stagingPathFor assigns the random workspace path of one operation. The
// path is a sibling of the target (same directory, so the publish is a rename
// inside one directory) unless the target path is too long for the sibling
// name to fit the helper's path bound, in which case it is placed at the
// workspace root.
func (im *Importer) stagingPathFor(target string, kind ImportKind) (string, error) {
	var raw [16]byte
	source := im.random
	if source == nil {
		source = rand.Reader
	}
	if _, err := io.ReadFull(source, raw[:]); err != nil {
		return "", fmt.Errorf("files: generate staging path: %w", err)
	}
	name := importStagingPrefix + hex.EncodeToString(raw[:])
	switch kind {
	case ImportFile:
		name += importFileStagingSuffix
	case ImportArchive:
		name += importArchiveStagingSuffix
	}
	parent := path.Dir(target)
	if parent != "." && len(parent)+1+len(name) <= maxImportPathBytes {
		return parent + "/" + name, nil
	}
	return name, nil
}

// Import streams body into the helper, which verifies the declared length and
// SHA-256 in the workspace and publishes it atomically at req.Target.
func (im *Importer) Import(ctx context.Context, req ImportRequest, body io.Reader) (ImportResult, error) {
	normalized, err := req.normalize()
	if err != nil {
		return ImportResult{}, err
	}
	req = normalized
	result := ImportResult{
		Target:    req.Target,
		Kind:      req.Kind,
		SizeBytes: req.Object.SizeBytes,
		SHA256:    req.Object.SHA256,
	}
	if body == nil {
		return result, fmt.Errorf("%w: a staged content reader is required", ErrImportInvalidRequest)
	}
	staging := req.StagingPath
	if staging == "" {
		staging, err = im.stagingPathFor(req.Target, req.Kind)
		if err != nil {
			return result, err
		}
	}
	result.StagingPath = staging

	// The staging path and the attempt identity must be durable before the
	// helper can touch the workspace; otherwise a crash would leave staged
	// data no one could attribute or reclaim.
	if im.journal != nil {
		record := req
		record.StagingPath = staging
		if err := im.journal.Record(record); err != nil {
			return result, fmt.Errorf("files: import %s: cannot record the attempt before starting: %w", req.Target, err)
		}
	}

	command := "import-file"
	if req.Kind == ImportArchive {
		command = "import-archive"
	}
	args := []string{command, req.Target, staging, req.Object.SHA256, strconv.FormatInt(req.Object.SizeBytes, 10)}

	var stderr bytes.Buffer
	runResult, runErr := im.helper.Run(ctx, req.TaskID, req.Attempt, req.Workspace, args, body, nil, &stderr)
	if runErr != nil {
		// The helper did not report a classified outcome: it timed out, the
		// operation was cancelled, or the engine failed around it. Its
		// container is gone, but a partially staged path may remain, so try to
		// discard it on a context detached from the failed operation. Any
		// leftover is reconciled by import recovery.
		if discardErr := im.discardStaging(req, staging); discardErr == nil && !req.RetainJournal {
			im.forget(req.TaskID, req.Attempt)
		}
		return result, fmt.Errorf("files: import %s: %w", req.Target, runErr)
	}
	if runResult.ExitCode == 0 {
		result.Published = true
		if !req.RetainJournal {
			im.forget(req.TaskID, req.Attempt)
		}
		return result, nil
	}
	// The helper removed its staging path and reported a classified failure, so
	// nothing remains for recovery.
	if !req.RetainJournal {
		im.forget(req.TaskID, req.Attempt)
	}
	return result, classifyImportExit(runResult.ExitCode, runResult.Stderr)
}

// ImportFromStore streams the staged object req.Object.Key from source
// through Import. The download runs on its own goroutine into an unbuffered
// pipe, so bytes reach the helper as they arrive instead of being buffered in
// worker memory; when the helper stops reading early (a conflict, for
// example) the pipe is closed and the download is aborted.
func (im *Importer) ImportFromStore(ctx context.Context, req ImportRequest, source StagedDownloader) (ImportResult, error) {
	normalized, err := req.normalize()
	if err != nil {
		return ImportResult{}, err
	}
	req = normalized
	if source == nil {
		return ImportResult{}, fmt.Errorf("%w: a staged object source is required", ErrImportInvalidRequest)
	}
	if req.Object.Key == "" {
		return ImportResult{}, fmt.Errorf("%w: a staged object key is required", ErrImportInvalidRequest)
	}

	reader, writer := io.Pipe()
	type downloadOutcome struct {
		result objectstore.DownloadResult
		err    error
	}
	done := make(chan downloadOutcome, 1)
	go func() {
		res, err := source.Download(ctx, req.Object.Key, writer, objectstore.DownloadOptions{ExpectedSHA256: req.Object.SHA256})
		if err != nil {
			_ = writer.CloseWithError(err)
		} else {
			_ = writer.Close()
		}
		done <- downloadOutcome{result: res, err: err}
	}()

	result, importErr := im.Import(ctx, req, reader)
	// Release a download that is still blocked writing to the pipe because the
	// helper already stopped reading. The writer observes io.ErrClosedPipe,
	// which marks the abort as our own consequence rather than a store fault.
	_ = reader.CloseWithError(io.ErrClosedPipe)
	outcome := <-done

	if importErr == nil {
		// The helper verified the declared length and SHA-256 inside the
		// workspace and published it, so the publication stands even if the
		// store's post-stream check complained after the stream ended.
		return result, nil
	}
	if outcome.err != nil && !errors.Is(outcome.err, io.ErrClosedPipe) {
		if errors.Is(outcome.err, objectstore.ErrChecksumMismatch) {
			return result, fmt.Errorf("%w: staging object %s: %w", ErrImportDigestMismatch, req.Object.Key, outcome.err)
		}
		return result, fmt.Errorf("files: import %s: read staging object %s: %w", req.Target, req.Object.Key, outcome.err)
	}
	return result, importErr
}

// classifyImportExit maps the helper's exit codes (see cmd/sandbox-fs) onto
// the import error classes. The helper's diagnostics are kept in the message.
func classifyImportExit(code int, detail string) error {
	suffix := ""
	if trimmed := strings.TrimSpace(detail); trimmed != "" {
		suffix = ": " + trimmed
	}
	switch code {
	case 2:
		return fmt.Errorf("files: file helper rejected the import arguments (exit %d)%s", code, suffix)
	case 3, 4, 5, 9:
		return fmt.Errorf("%w (exit %d)%s", ErrImportRejected, code, suffix)
	case 6:
		return fmt.Errorf("%w (exit %d)%s", ErrImportConflict, code, suffix)
	case 7:
		return fmt.Errorf("%w (exit %d)%s", ErrImportResourceExhausted, code, suffix)
	case 10:
		return fmt.Errorf("%w (exit %d)%s", ErrImportDigestMismatch, code, suffix)
	default:
		return fmt.Errorf("files: file helper failed the import (exit %d)%s", code, suffix)
	}
}

// discardStaging removes a staging path after a helper run that did not end
// with a classified outcome. The helper's discard command is idempotent, and
// the run uses a fresh context so it also works after a cancellation. Failures
// are returned for callers that care; Import treats the attempt as best
// effort because the persisted operation still names the staging path for
// recovery.
func (im *Importer) discardStaging(req ImportRequest, staging string) error {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), DefaultDiscardTimeout)
	defer cancel()
	var stderr bytes.Buffer
	result, err := im.helper.Run(cleanupCtx, req.TaskID+"-discard", 1, req.Workspace, []string{"discard", staging}, nil, nil, &stderr)
	if err != nil {
		return err
	}
	if result.ExitCode != 0 {
		return fmt.Errorf("files: discard %s: helper exit %d: %s", staging, result.ExitCode, strings.TrimSpace(result.Stderr))
	}
	return nil
}

var _ StagedDownloader = (*objectstore.Client)(nil)
