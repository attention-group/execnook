package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
)

// Import recovery (design §7 "导入恢复"). A worker that dies while an import
// helper is running leaves two facts behind:
//
//   - the staging path assigned to the operation, written to the recovery
//     journal before the helper container was created; and
//   - whatever the helper had time to do in the workspace: nothing yet, a
//     half-written staging path, or the atomically published target.
//
// Recovery runs after the worker restarts. It holds a workspace-scoped lock so
// no new operation of that workspace interleaves with the reconciliation, asks
// the file helper (inside the same isolated container profile) what the target
// path currently holds, and classifies the attempt:
//
//   - published: for a file import the target is a regular file whose size and
//     SHA-256 equal the declared staged object, so the publish certainly
//     happened;
//   - not_published: the target does not exist, so nothing was published and
//     the operation may be retried;
//   - unknown: the target exists but cannot be confirmed as this import's
//     result (content differs, it is not a regular file, or it is a directory
//     whose manifest the v1 helper image cannot compute). The operation ends
//     interrupted and the user inspects the target path.
//
// In every conclusive case the operation's own staging path is discarded (the
// helper's discard command is idempotent), reclaiming any partial staged data.
// An inconclusive helper failure returns an error and keeps the journal record
// so the next recovery run retries.

var (
	// ErrRecoveryBusy means another process holds the workspace's recovery
	// lock. Recovery refuses instead of interleaving with concurrent writes.
	ErrRecoveryBusy = errors.New("files: the workspace is locked by another operation")
	// ErrImportJournalCorrupt means a journal file cannot be decoded. The file
	// is left in place for inspection rather than silently discarded.
	ErrImportJournalCorrupt = errors.New("files: import journal record is corrupt")
)

// stagingNamePattern is the exact shape of a service-assigned staging path:
// ".execnook-import-" + 32 lowercase hex digits + ".tmp" (file) or ".d"
// (archive). Recovery only ever discards paths of this shape, so a corrupted
// or tampered record can never name a user file for removal.
var stagingNamePattern = regexp.MustCompile(`^\.execnook-import-[0-9a-f]{32}\.(tmp|d)$`)

// validStagingPath reports whether staging has the service-assigned shape for
// kind. The path is expected to be normalised already.
func validStagingPath(staging string, kind ImportKind) bool {
	match := stagingNamePattern.FindStringSubmatch(path.Base(staging))
	if match == nil {
		return false
	}
	switch kind {
	case ImportFile:
		return match[1] == "tmp"
	case ImportArchive:
		return match[1] == "d"
	default:
		return false
	}
}

// prepareRecoveryRecord validates a record for recovery: the request must be
// valid, name the recorded staging path, and that path must be one the service
// assigns for the import kind.
func prepareRecoveryRecord(rec ImportRequest) (ImportRequest, error) {
	normalized, err := rec.normalize()
	if err != nil {
		return rec, err
	}
	if normalized.StagingPath == "" {
		return rec, fmt.Errorf("%w: recovery needs the recorded staging path", ErrImportInvalidRequest)
	}
	if !validStagingPath(normalized.StagingPath, normalized.Kind) {
		return rec, fmt.Errorf("%w: %q is not a service-assigned %s staging path", ErrImportInvalidRequest, normalized.StagingPath, normalized.Kind)
	}
	return normalized, nil
}

// journalRecord is the persisted form of one in-flight import attempt. The
// fields mirror the ImportRequest that was started.
type journalRecord struct {
	TaskID      string       `json:"task_id"`
	Attempt     int          `json:"attempt"`
	Workspace   string       `json:"workspace"`
	Target      string       `json:"target"`
	Kind        ImportKind   `json:"kind"`
	StagingPath string       `json:"staging_path"`
	Object      StagedObject `json:"object"`
}

func (r journalRecord) request() ImportRequest {
	return ImportRequest{
		TaskID:      r.TaskID,
		Attempt:     r.Attempt,
		Workspace:   r.Workspace,
		Target:      r.Target,
		Kind:        r.Kind,
		Object:      r.Object,
		StagingPath: r.StagingPath,
	}
}

// RecoveryJournal is the node-local journal of imports that have started but
// not finished. A record is written and made durable before the helper
// container is created and removed once the attempt reached a conclusive
// outcome, so whatever remains after a worker crash is exactly the set of
// imports that need recovery.
//
// Each record is one file named after a digest of (task id, attempt) and is
// replaced atomically (write, fsync, rename, fsync directory), so a crash never
// leaves a half-written record behind.
type RecoveryJournal struct {
	dir string
}

// NewRecoveryJournal opens (creating if needed) the journal directory.
func NewRecoveryJournal(dir string) (*RecoveryJournal, error) {
	if dir == "" {
		return nil, errors.New("files: a recovery journal directory is required")
	}
	clean := filepath.Clean(dir)
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return nil, fmt.Errorf("files: cannot create the import journal directory: %w", err)
	}
	return &RecoveryJournal{dir: clean}, nil
}

// Dir reports the journal directory.
func (j *RecoveryJournal) Dir() string { return j.dir }

// journalKey names the record of one attempt. The task id is hashed so any
// valid identifier shape maps to a fixed safe file name.
func journalKey(taskID string, attempt int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d", taskID, attempt)))
	return hex.EncodeToString(sum[:]) + ".json"
}

func (j *RecoveryJournal) path(taskID string, attempt int) string {
	return filepath.Join(j.dir, journalKey(taskID, attempt))
}

// Record persists the attempt before its helper starts. The request must carry
// the service-assigned staging path; the stored form is the normalised request.
func (j *RecoveryJournal) Record(req ImportRequest) error {
	normalized, err := prepareRecoveryRecord(req)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(journalRecord{
		TaskID:      normalized.TaskID,
		Attempt:     normalized.Attempt,
		Workspace:   normalized.Workspace,
		Target:      normalized.Target,
		Kind:        normalized.Kind,
		StagingPath: normalized.StagingPath,
		Object:      normalized.Object,
	})
	if err != nil {
		return fmt.Errorf("files: encode import journal record: %w", err)
	}
	tmp, err := os.CreateTemp(j.dir, ".journal-*.tmp")
	if err != nil {
		return fmt.Errorf("files: create import journal record: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("files: write import journal record: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("files: flush import journal record: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("files: close import journal record: %w", err)
	}
	if err := os.Rename(tmpName, j.path(normalized.TaskID, normalized.Attempt)); err != nil {
		cleanup()
		return fmt.Errorf("files: publish import journal record: %w", err)
	}
	if err := syncJournalDir(j.dir); err != nil {
		return err
	}
	return nil
}

// Pending lists every recorded attempt in a stable order. A record that cannot
// be decoded is reported as ErrImportJournalCorrupt instead of being skipped.
func (j *RecoveryJournal) Pending() ([]ImportRequest, error) {
	entries, err := os.ReadDir(j.dir)
	if err != nil {
		return nil, fmt.Errorf("files: cannot list the import journal: %w", err)
	}
	records := make([]ImportRequest, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || filepath.Ext(name) != ".json" {
			continue
		}
		payload, err := os.ReadFile(filepath.Join(j.dir, name))
		if err != nil {
			return nil, fmt.Errorf("files: read import journal record %s: %w", name, err)
		}
		var stored journalRecord
		if err := json.Unmarshal(payload, &stored); err != nil {
			return nil, fmt.Errorf("%w: %s: %v", ErrImportJournalCorrupt, name, err)
		}
		normalized, err := prepareRecoveryRecord(stored.request())
		if err != nil {
			return nil, fmt.Errorf("%w: %s: %v", ErrImportJournalCorrupt, name, err)
		}
		records = append(records, normalized)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].TaskID != records[j].TaskID {
			return records[i].TaskID < records[j].TaskID
		}
		return records[i].Attempt < records[j].Attempt
	})
	return records, nil
}

// Remove forgets the attempt's record. Removing an absent record succeeds.
func (j *RecoveryJournal) Remove(taskID string, attempt int) error {
	path := j.path(taskID, attempt)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("files: remove import journal record: %w", err)
	}
	return syncJournalDir(j.dir)
}

// syncJournalDir flushes a directory entry change to disk.
func syncJournalDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("files: cannot open the import journal directory: %w", err)
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	if syncErr != nil {
		return fmt.Errorf("files: cannot flush the import journal directory: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("files: cannot close the import journal directory: %w", closeErr)
	}
	return nil
}

// RecoveryOutcome is what recovery established about an interrupted import.
type RecoveryOutcome string

const (
	// RecoveryPublished means the target is demonstrably this import's result.
	RecoveryPublished RecoveryOutcome = "published"
	// RecoveryNotPublished means the target is absent: nothing was published
	// and the operation may be retried.
	RecoveryNotPublished RecoveryOutcome = "not_published"
	// RecoveryUnknown means the target exists but cannot be confirmed as this
	// import's result; the operation ends interrupted for the user to inspect.
	RecoveryUnknown RecoveryOutcome = "unknown"
)

// RecoveryResult is the outcome of reconciling one interrupted import. It
// carries the recorded identity of the attempt even when the outcome is
// unknown, so the caller can report which operation ended interrupted.
type RecoveryResult struct {
	TaskID      string
	Attempt     int
	Workspace   string
	Target      string
	Kind        ImportKind
	StagingPath string
	Outcome     RecoveryOutcome
	// StagingRemoved is true when the discard of the staging path completed,
	// so no partial staged data of this attempt remains in the workspace.
	StagingRemoved bool
	// ObservedSize and ObservedDigest describe the target when it was read as
	// a regular file (for a file import whose target matched or differed).
	ObservedSize   int64
	ObservedDigest string
	// Detail is a short human-readable reason for the outcome.
	Detail string
}

// Recoverer reconciles imports interrupted by a worker crash or restart.
type Recoverer struct {
	helper  *Helper
	lockDir string
	journal *RecoveryJournal
}

// NewRecoverer builds a recoverer around a configured file helper. lockDir is
// the node-local directory holding workspace recovery locks; it is shared with
// the worker so recovery holds the workspace exclusively. journal may be nil
// when the caller tracks records itself.
func NewRecoverer(helper *Helper, lockDir string, journal *RecoveryJournal) (*Recoverer, error) {
	if helper == nil {
		return nil, errors.New("files: a file helper is required for recovery")
	}
	if lockDir == "" {
		return nil, errors.New("files: a lock directory is required for recovery")
	}
	clean := filepath.Clean(lockDir)
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return nil, fmt.Errorf("files: cannot create the recovery lock directory: %w", err)
	}
	return &Recoverer{helper: helper, lockDir: clean, journal: journal}, nil
}

// workspaceLock is the held exclusive lock of one workspace.
type workspaceLock struct {
	file *os.File
}

// Release unlocks the workspace. Releasing twice is safe.
func (l *workspaceLock) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	unlockErr := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	closeErr := l.file.Close()
	l.file = nil
	return errors.Join(unlockErr, closeErr)
}

// acquireWorkspaceLock takes the workspace's exclusive flock without blocking.
// flock is used because recovery and the worker are separate processes on the
// node, and the kernel drops the lock when a process dies.
func acquireWorkspaceLock(lockDir, workspace string) (*workspaceLock, error) {
	sum := sha256.Sum256([]byte(workspace))
	name := "import-" + hex.EncodeToString(sum[:16]) + ".lock"
	file, err := os.OpenFile(filepath.Join(lockDir, name), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("files: cannot open the workspace lock: %w", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%w: %s", ErrRecoveryBusy, workspace)
		}
		return nil, fmt.Errorf("files: cannot lock the workspace: %w", err)
	}
	return &workspaceLock{file: file}, nil
}

// Recover reconciles one recorded import attempt. It takes the workspace lock,
// inspects the target through the file helper, classifies the attempt, and
// discards the attempt's staging path when the classification is conclusive.
// On success the journal record (if a journal is configured) is removed.
func (r *Recoverer) Recover(ctx context.Context, rec ImportRequest) (RecoveryResult, error) {
	normalized, err := prepareRecoveryRecord(rec)
	if err != nil {
		return RecoveryResult{}, err
	}
	rec = normalized
	res := RecoveryResult{
		TaskID:      rec.TaskID,
		Attempt:     rec.Attempt,
		Workspace:   rec.Workspace,
		Target:      rec.Target,
		Kind:        rec.Kind,
		StagingPath: rec.StagingPath,
	}

	lock, err := acquireWorkspaceLock(r.lockDir, rec.Workspace)
	if err != nil {
		return res, err
	}
	defer func() { _ = lock.Release() }()

	// Inspect the target with the helper's read command. Output is hashed on
	// the fly and never buffered; reading stops as soon as the target proves
	// larger than the declared object, because a published file has exactly
	// the declared size.
	sink := &targetHasher{hash: sha256.New(), limit: rec.Object.SizeBytes}
	readRes, readErr := r.helper.Run(ctx, rec.TaskID+"-recover", 1, rec.Workspace, []string{"read", rec.Target}, nil, sink, nil)

	switch {
	case readErr != nil && sink.overflow:
		// The target grew beyond the declared size before the stream was cut
		// off, so it cannot be this import's published file.
		res.Outcome = RecoveryUnknown
		res.Detail = fmt.Sprintf("target %s is larger than the declared %d bytes", rec.Target, rec.Object.SizeBytes)
	case readErr != nil:
		return res, fmt.Errorf("files: recovery inspect %s: %w", rec.Target, readErr)
	default:
		classifyRecoveryRead(&res, rec, int(readRes.ExitCode), sink, readRes.Stderr)
	}

	if err := r.clearStaging(ctx, rec, &res); err != nil {
		return res, err
	}
	if r.journal != nil {
		if err := r.journal.Remove(rec.TaskID, rec.Attempt); err != nil {
			return res, err
		}
	}
	return res, nil
}

// classifyRecoveryRead turns the helper's read outcome into the recovery
// classification. It never touches the target: recovery only observes it.
func classifyRecoveryRead(res *RecoveryResult, rec ImportRequest, exitCode int, sink *targetHasher, stderr string) {
	switch exitCode {
	case 0:
		res.ObservedSize = sink.n
		res.ObservedDigest = sink.sum()
		if rec.Kind == ImportFile && sink.n == rec.Object.SizeBytes && res.ObservedDigest == rec.Object.SHA256 {
			res.Outcome = RecoveryPublished
			res.Detail = "the target is a regular file matching the declared size and SHA-256"
			return
		}
		res.Outcome = RecoveryUnknown
		if rec.Kind == ImportFile {
			res.Detail = fmt.Sprintf("the target is a regular file of %d bytes with sha256 %s, which differs from the declared %d bytes with sha256 %s",
				sink.n, res.ObservedDigest, rec.Object.SizeBytes, rec.Object.SHA256)
		} else {
			res.Detail = "the target exists as a regular file, which is not an archive publication; inspect the target path"
		}
	case 9:
		res.Outcome = RecoveryNotPublished
		res.Detail = "the target does not exist; nothing was published"
	case 4:
		if rec.Kind == ImportArchive {
			res.Outcome = RecoveryUnknown
			res.Detail = "the target exists and is not a regular file; archive content cannot be confirmed by digest with the v1 helper image, inspect the target path"
		} else {
			res.Outcome = RecoveryUnknown
			res.Detail = "the target exists but is not a regular file; inspect the target path"
		}
	case 3:
		res.Outcome = RecoveryUnknown
		res.Detail = fmt.Sprintf("the target path cannot be inspected safely: %s", firstNonEmptyLine(stderr, "invalid path"))
	default:
		// Exit 2 (usage), 5, 7 and 8 describe a failure to inspect rather than
		// a state of the target. The attempt stays inconclusive.
		res.Outcome = ""
		res.Detail = fmt.Sprintf("the file helper could not inspect the target (exit %d): %s", exitCode, firstNonEmptyLine(stderr, "no diagnostics"))
	}
}

// clearStaging discards the attempt's own staging path. Inconclusive
// inspections leave the workspace untouched and are reported as an error.
func (r *Recoverer) clearStaging(ctx context.Context, rec ImportRequest, res *RecoveryResult) error {
	if res.Outcome == "" {
		return fmt.Errorf("files: recovery of %s is inconclusive: %s", rec.Target, res.Detail)
	}
	var stderr bytes.Buffer
	discardRes, err := r.helper.Run(ctx, rec.TaskID+"-discard", 1, rec.Workspace, []string{"discard", rec.StagingPath}, nil, nil, &stderr)
	if err != nil {
		return fmt.Errorf("files: recovery discard %s: %w", rec.StagingPath, err)
	}
	if discardRes.ExitCode != 0 {
		return fmt.Errorf("files: recovery discard %s: helper exit %d: %s", rec.StagingPath, discardRes.ExitCode, firstNonEmptyLine(stderr.String(), "no diagnostics"))
	}
	res.StagingRemoved = true
	return nil
}

// RecoverPending recovers every record in the journal, in record order. Each
// record is independent: an inconclusive one is reported in the joined error
// and stays in the journal while the others still complete.
func (r *Recoverer) RecoverPending(ctx context.Context) ([]RecoveryResult, error) {
	if r.journal == nil {
		return nil, errors.New("files: recovery without a journal cannot list pending imports")
	}
	records, err := r.journal.Pending()
	if err != nil {
		return nil, err
	}
	results := make([]RecoveryResult, 0, len(records))
	var errs []error
	for _, rec := range records {
		res, err := r.Recover(ctx, rec)
		if err != nil {
			errs = append(errs, fmt.Errorf("import %s attempt %d: %w", rec.TaskID, rec.Attempt, err))
			continue
		}
		results = append(results, res)
	}
	return results, errors.Join(errs...)
}

// targetHasher counts and hashes the inspected target without keeping its
// bytes. Once more bytes arrive than the declared object size, further writes
// fail with errTargetOverflow so the attach stream stops instead of streaming
// an arbitrarily large file.
type targetHasher struct {
	hash     hash.Hash
	n        int64
	limit    int64
	overflow bool
}

var errTargetOverflow = errors.New("files: target is larger than the declared size")

func (t *targetHasher) Write(p []byte) (int, error) {
	remaining := t.limit - t.n
	if int64(len(p)) > remaining {
		if remaining > 0 {
			_, _ = t.hash.Write(p[:remaining])
			t.n += remaining
		}
		t.overflow = true
		return len(p), errTargetOverflow
	}
	_, _ = t.hash.Write(p)
	t.n += int64(len(p))
	return len(p), nil
}

func (t *targetHasher) sum() string { return hex.EncodeToString(t.hash.Sum(nil)) }

// firstNonEmptyLine returns the first non-blank line of the helper's
// diagnostics, or fallback when there is none.
func firstNonEmptyLine(text, fallback string) string {
	for _, line := range strings.Split(text, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			return trimmed
		}
	}
	return fallback
}
