package objectstore

// An object write crosses two systems: the S3-compatible service that holds
// the bytes and the control-plane database that records which operations may
// read them. Either side can be interrupted between the other's commit, so the
// node keeps a durable local intent for every write it starts: which key the
// object goes to, what size and SHA-256 it is expected to have, and the time
// after which an unconfirmed write is no longer useful. The intent is what
// lets reconcile.go settle a crash without guessing:
//
//   - the record exists before the upload starts, so a commit whose database
//     acknowledgement never landed is still found;
//   - the measured digest is sealed onto the record before the commit is
//     trusted, so "confirm" always compares against a recorded value;
//   - the record outlives the service-side cleanup, so an abort that failed is
//     retried on the next pass instead of being forgotten.
//
// The store follows the node's deadline store: one JSON file per record, a
// temporary file flushed and renamed into place, a directory flush, and a
// read-back before success is reported. A per-record flock serializes the
// reconciler with the writer that is still sealing or settling the same record;
// the kernel releases it if the process dies.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"time"
)

const (
	// writeRecordVersion is the on-disk format of a write record.
	writeRecordVersion = 1
	// writeRecordSuffix is the extension of a record file. Temporary files do
	// not carry it, so a crash mid-write can never be read as a record.
	writeRecordSuffix = ".json"
	// writeLockSuffix is the extension of a per-record lock file.
	writeLockSuffix = ".lock"
)

// Errors callers branch on. Everything else is wrapped with record context.
var (
	// ErrWriteNotFound means no record exists for the identifier.
	ErrWriteNotFound = errors.New("objectstore: write record not found")
	// ErrWriteExists means a record already exists for the identifier. A retry
	// of a crashed write reuses the existing record instead of creating a
	// second intent for the same key.
	ErrWriteExists = errors.New("objectstore: write record already exists")
	// ErrWriteLocked means another process is sealing or settling this record.
	ErrWriteLocked = errors.New("objectstore: write record is locked by another process")
	// ErrWriteConflict means a sealed digest differs from the value already
	// recorded for the same write.
	ErrWriteConflict = errors.New("objectstore: write record conflicts with the recorded value")
	// ErrWriteState means the record is not in a state from which the requested
	// transition is legal (for example, confirming a reclaimed write).
	ErrWriteState = errors.New("objectstore: write record is not in a state for this transition")
	// ErrInvalidWrite means the record is malformed or describes a key outside
	// the object families the adapter manages.
	ErrInvalidWrite = errors.New("objectstore: invalid write record")
)

// writeIDPattern bounds the identifier that also becomes a file name.
var writeIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// WriteState is where one write intent is in its life.
type WriteState string

const (
	// WritePending means the write has been started but not settled: the
	// object may or may not exist and the database has not confirmed it.
	WritePending WriteState = "pending"
	// WriteConfirmed means the object was read back and matched the recorded
	// size and digest. It is a fact about the bytes, recorded for the caller
	// that still has to persist the confirmation.
	WriteConfirmed WriteState = "confirmed"
	// WriteReclaimed means the write expired unconfirmed, was unreferenced, and
	// its leftover uploads and object were removed from the service.
	WriteReclaimed WriteState = "reclaimed"
)

// WriteRecord is one durable write intent.
type WriteRecord struct {
	// Version is the record format, written by Create.
	Version int `json:"version"`
	// ID identifies the write. It is chosen by the application and is also
	// the file name, so it is restricted to path-safe characters.
	ID string `json:"id"`
	// Namespace is the object family the key belongs to.
	Namespace Namespace `json:"namespace"`
	// Key is the immutable object key allocated for this write. It is stored
	// rather than recomputed so a changed prefix cannot redirect a reconcile.
	Key string `json:"key"`
	// Size is the expected object size in bytes, or -1 when the writer has not
	// measured the stream yet. It is sealed before a commit is confirmed.
	Size int64 `json:"size"`
	// SHA256 is the lowercase hex digest the stream is expected to produce, or
	// empty while unmeasured. A multipart commit cannot store it as metadata,
	// so this record is what a verification compares against.
	SHA256 string `json:"sha256,omitempty"`
	// State is pending until settled.
	State WriteState `json:"state"`
	// Deadline is the time after which an unconfirmed, unreferenced write may
	// be reclaimed.
	Deadline time.Time `json:"deadline"`
	// RecordedAt is when the intent was made durable.
	RecordedAt time.Time `json:"recorded_at"`
	// SettledAt is when the record was confirmed or reclaimed.
	SettledAt time.Time `json:"settled_at,omitempty"`
}

// Expired reports whether the write's reclaim window has passed at now.
func (r WriteRecord) Expired(now time.Time) bool {
	return !now.Before(r.Deadline)
}

// Measured reports whether a size and digest have been sealed onto the record.
func (r WriteRecord) Measured() bool {
	return r.SHA256 != "" && r.Size >= 0
}

func normalizeSHA256(value string) (string, error) {
	sha := strings.ToLower(strings.TrimSpace(value))
	if len(sha) != 64 {
		return "", fmt.Errorf("%w: sha256 must be 64 hex characters, got %d", ErrInvalidWrite, len(sha))
	}
	for i := 0; i < len(sha); i++ {
		c := sha[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return "", fmt.Errorf("%w: sha256 contains %q", ErrInvalidWrite, c)
		}
	}
	return sha, nil
}

func validNamespace(ns Namespace) bool {
	switch ns {
	case NamespaceStaging, NamespacePublished, NamespaceLogs:
		return true
	default:
		return false
	}
}

// validate checks a record describes a write the adapter could have started.
func (r WriteRecord) validate() error {
	if r.Version != writeRecordVersion {
		return fmt.Errorf("%w: version %d is not supported", ErrInvalidWrite, r.Version)
	}
	if !writeIDPattern.MatchString(r.ID) {
		return fmt.Errorf("%w: %q is not a valid write id", ErrInvalidWrite, r.ID)
	}
	if !validNamespace(r.Namespace) {
		return fmt.Errorf("%w: unknown namespace %q", ErrInvalidWrite, string(r.Namespace))
	}
	if err := validateKey(r.Key); err != nil {
		return fmt.Errorf("%w: key: %v", ErrInvalidWrite, err)
	}
	// The store does not know the client's prefix, so it checks the namespace
	// segment without pinning its position; the Reconciler re-checks the exact
	// prefix-aware shape before it touches the service.
	if !keyCarriesNamespace(r.Key, r.Namespace) {
		return fmt.Errorf("%w: key %q does not belong to namespace %q", ErrInvalidWrite, r.Key, r.Namespace)
	}
	if r.Size < -1 {
		return fmt.Errorf("%w: size %d is not valid", ErrInvalidWrite, r.Size)
	}
	if r.SHA256 != "" {
		sha, err := normalizeSHA256(r.SHA256)
		if err != nil {
			return err
		}
		if sha != r.SHA256 {
			return fmt.Errorf("%w: sha256 must be lowercase hex", ErrInvalidWrite)
		}
		if r.Size < 0 {
			return fmt.Errorf("%w: a measured digest needs a non-negative size", ErrInvalidWrite)
		}
	}
	switch r.State {
	case WritePending:
		if !r.SettledAt.IsZero() {
			return fmt.Errorf("%w: pending record carries a settled time", ErrInvalidWrite)
		}
	case WriteConfirmed, WriteReclaimed:
		if r.SettledAt.IsZero() {
			return fmt.Errorf("%w: %s record has no settled time", ErrInvalidWrite, r.State)
		}
	default:
		return fmt.Errorf("%w: unknown state %q", ErrInvalidWrite, string(r.State))
	}
	if r.Deadline.IsZero() {
		return fmt.Errorf("%w: record has no deadline", ErrInvalidWrite)
	}
	if r.RecordedAt.IsZero() {
		return fmt.Errorf("%w: record has no recorded time", ErrInvalidWrite)
	}
	return nil
}

// keyCarriesNamespace reports whether key contains the namespace as a whole
// path segment. It is deliberately loose about a prefix; the client-aware check
// lives in keyInNamespace.
func keyCarriesNamespace(key string, ns Namespace) bool {
	for _, segment := range strings.Split(key, "/") {
		if segment == string(ns) {
			return true
		}
	}
	return false
}

// WriteStore is the node's durable directory of write intents.
type WriteStore struct {
	dir string
}

// NewWriteStore opens (and creates) the record directory. The path must be
// absolute and not the filesystem root: it is node state, and a relative path
// would silently resolve against whatever directory the service started in.
func NewWriteStore(dir string) (*WriteStore, error) {
	if dir == "" {
		return nil, errors.New("objectstore: a write record directory is required")
	}
	if !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("objectstore: write record directory %q must be absolute", dir)
	}
	clean := filepath.Clean(dir)
	if clean == string(filepath.Separator) {
		return nil, fmt.Errorf("objectstore: write record directory %q must not be the filesystem root", dir)
	}
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return nil, fmt.Errorf("objectstore: cannot create write record directory %s: %w", clean, err)
	}
	return &WriteStore{dir: clean}, nil
}

// Dir is the directory the store writes to, for diagnostics.
func (s *WriteStore) Dir() string { return s.dir }

func (s *WriteStore) path(id string) (string, error) {
	if !writeIDPattern.MatchString(id) {
		return "", fmt.Errorf("%w: %q is not a valid write id", ErrInvalidWrite, id)
	}
	return filepath.Join(s.dir, id+writeRecordSuffix), nil
}

// Create durably records a new pending write intent and only returns once the
// record is readable again. The caller starts the upload only after this
// succeeds: an upload with no intent is what reconcile cannot settle.
func (s *WriteStore) Create(rec WriteRecord) (WriteRecord, error) {
	rec.Version = writeRecordVersion
	rec.State = WritePending
	rec.SettledAt = time.Time{}
	rec.Deadline = rec.Deadline.UTC()
	if rec.RecordedAt.IsZero() {
		rec.RecordedAt = time.Now().UTC()
	}
	rec.RecordedAt = rec.RecordedAt.UTC()
	if rec.SHA256 != "" {
		sha, err := normalizeSHA256(rec.SHA256)
		if err != nil {
			return WriteRecord{}, err
		}
		rec.SHA256 = sha
	}
	if err := rec.validate(); err != nil {
		return WriteRecord{}, err
	}
	path, err := s.path(rec.ID)
	if err != nil {
		return WriteRecord{}, err
	}
	var stored WriteRecord
	err = s.withRecordLock(rec.ID, func() error {
		if _, statErr := os.Stat(path); statErr == nil {
			return fmt.Errorf("%w: %s", ErrWriteExists, rec.ID)
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			return fmt.Errorf("objectstore: cannot check write record %s: %w", rec.ID, statErr)
		}
		if err := s.persist(path, rec); err != nil {
			return err
		}
		got, err := s.Load(rec.ID)
		if err != nil {
			return fmt.Errorf("objectstore: write record %s is not readable after the write: %w", rec.ID, err)
		}
		stored = got
		return nil
	})
	if err != nil {
		return WriteRecord{}, err
	}
	return stored, nil
}

// Load reads one record. A missing record is ErrWriteNotFound, never an empty
// record: callers must treat "no intent" as "nothing may be concluded".
func (s *WriteStore) Load(id string) (WriteRecord, error) {
	path, err := s.path(id)
	if err != nil {
		return WriteRecord{}, err
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return WriteRecord{}, fmt.Errorf("%w: %s", ErrWriteNotFound, id)
		}
		return WriteRecord{}, fmt.Errorf("objectstore: cannot read write record %s: %w", id, err)
	}
	var rec WriteRecord
	if err := json.Unmarshal(payload, &rec); err != nil {
		return WriteRecord{}, fmt.Errorf("objectstore: write record %s is not valid JSON: %w", id, err)
	}
	if rec.ID != id {
		return WriteRecord{}, fmt.Errorf("%w: file %s contains record for %q", ErrInvalidWrite, id, rec.ID)
	}
	if err := rec.validate(); err != nil {
		return WriteRecord{}, err
	}
	return rec, nil
}

// List returns every record in the store sorted by identifier. A record that
// cannot be parsed is an error rather than something to skip: it may be the
// only trace of an upload the service still holds.
func (s *WriteStore) List() ([]WriteRecord, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, fmt.Errorf("objectstore: cannot list write records: %w", err)
	}
	records := make([]WriteRecord, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || filepath.Ext(name) != writeRecordSuffix {
			continue
		}
		id := name[:len(name)-len(writeRecordSuffix)]
		rec, err := s.Load(id)
		if err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	return records, nil
}

// Seal attaches the measured size and digest to a pending record. The digest
// is the value computed while streaming; sealing it before the commit is
// trusted is what makes a later verification compare against a recorded value.
// Sealing the same measurement again is idempotent (a retried upload); a
// different digest for the same immutable key is a conflict and is refused.
func (s *WriteStore) Seal(id string, size int64, sha256 string) (WriteRecord, error) {
	if size < 0 {
		return WriteRecord{}, fmt.Errorf("%w: measured size %d is negative", ErrInvalidWrite, size)
	}
	sha, err := normalizeSHA256(sha256)
	if err != nil {
		return WriteRecord{}, err
	}
	var stored WriteRecord
	err = s.withRecordLock(id, func() error {
		rec, err := s.Load(id)
		if err != nil {
			return err
		}
		if rec.State != WritePending {
			return fmt.Errorf("%w: record %s is %s", ErrWriteState, id, rec.State)
		}
		if rec.Measured() {
			if rec.SHA256 == sha && rec.Size == size {
				stored = rec
				return nil
			}
			return fmt.Errorf("%w: record %s already sealed as %d bytes / %s", ErrWriteConflict, id, rec.Size, rec.SHA256)
		}
		rec.Size = size
		rec.SHA256 = sha
		if err := rec.validate(); err != nil {
			return err
		}
		if err := s.persist(s.mustPath(id), rec); err != nil {
			return err
		}
		got, err := s.Load(id)
		if err != nil {
			return err
		}
		stored = got
		return nil
	})
	if err != nil {
		return WriteRecord{}, err
	}
	return stored, nil
}

// Confirm marks a pending record as matched: the object at its key was read
// back and matched the sealed size and digest. Confirming a record that is
// already confirmed is idempotent; confirming a reclaimed record is refused.
func (s *WriteStore) Confirm(id string, at time.Time) (WriteRecord, error) {
	return s.settle(id, WriteConfirmed, at)
}

// Reclaim marks a pending record as reclaimed: the write expired unconfirmed,
// was unreferenced, and its leftovers were removed from the service. Reclaiming
// an already reclaimed record is idempotent; reclaiming a confirmed one is
// refused, because the bytes are known to exist and must not be called gone.
func (s *WriteStore) Reclaim(id string, at time.Time) (WriteRecord, error) {
	return s.settle(id, WriteReclaimed, at)
}

func (s *WriteStore) settle(id string, state WriteState, at time.Time) (WriteRecord, error) {
	if state != WriteConfirmed && state != WriteReclaimed {
		return WriteRecord{}, fmt.Errorf("%w: %q is not a settled state", ErrInvalidWrite, state)
	}
	if at.IsZero() {
		at = time.Now()
	}
	at = at.UTC()
	var stored WriteRecord
	err := s.withRecordLock(id, func() error {
		rec, err := s.Load(id)
		if err != nil {
			return err
		}
		if rec.State == state {
			stored = rec
			return nil
		}
		if rec.State != WritePending {
			return fmt.Errorf("%w: record %s is %s, cannot become %s", ErrWriteState, id, rec.State, state)
		}
		rec.State = state
		rec.SettledAt = at
		if err := rec.validate(); err != nil {
			return err
		}
		if err := s.persist(s.mustPath(id), rec); err != nil {
			return err
		}
		got, err := s.Load(id)
		if err != nil {
			return err
		}
		stored = got
		return nil
	})
	if err != nil {
		return WriteRecord{}, err
	}
	return stored, nil
}

func (s *WriteStore) mustPath(id string) string {
	path, err := s.path(id)
	if err != nil {
		return ""
	}
	return path
}

// persist replaces path with the encoded record and flushes both the file and
// the directory entry, then verifies the bytes can be read back.
func (s *WriteStore) persist(path string, rec WriteRecord) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("objectstore: cannot encode write record %s: %w", rec.ID, err)
	}
	temp, err := os.CreateTemp(s.dir, "."+rec.ID+".*")
	if err != nil {
		return fmt.Errorf("objectstore: cannot create a temporary write record: %w", err)
	}
	tempPath := temp.Name()
	cleanup := func() {
		_ = temp.Close()
		_ = os.Remove(tempPath)
	}
	if _, err := temp.Write(payload); err != nil {
		cleanup()
		return fmt.Errorf("objectstore: cannot write the write record: %w", err)
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("objectstore: cannot flush the write record: %w", err)
	}
	if err := temp.Close(); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("objectstore: cannot close the write record: %w", err)
	}
	if err := os.Chmod(tempPath, 0o600); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("objectstore: cannot restrict the write record: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("objectstore: cannot publish the write record: %w", err)
	}
	return syncWriteDir(s.dir)
}

// withRecordLock runs fn while holding the record's flock. The lock is
// non-blocking: a concurrent writer or reconciler on the same record is
// reported as ErrWriteLocked instead of stalling the caller.
func (s *WriteStore) withRecordLock(id string, fn func() error) error {
	if !writeIDPattern.MatchString(id) {
		return fmt.Errorf("%w: %q is not a valid write id", ErrInvalidWrite, id)
	}
	lockDir := filepath.Join(s.dir, "locks")
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		return fmt.Errorf("objectstore: cannot create the write lock directory: %w", err)
	}
	path := filepath.Join(lockDir, id+writeLockSuffix)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("objectstore: cannot open the write lock for %s: %w", id, err)
	}
	defer func() { _ = file.Close() }()
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return fmt.Errorf("%w: %s", ErrWriteLocked, id)
		}
		return fmt.Errorf("objectstore: cannot lock write record %s: %w", id, err)
	}
	defer func() { _ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN) }()
	return fn()
}

// syncWriteDir flushes a directory entry change to disk.
func syncWriteDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("objectstore: cannot open %s to flush it: %w", dir, err)
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	if syncErr != nil {
		return fmt.Errorf("objectstore: cannot flush %s: %w", dir, syncErr)
	}
	return closeErr
}
