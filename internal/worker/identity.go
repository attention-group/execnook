package worker

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// identityVersion is the on-disk format of the node identity record.
const identityVersion = 1

// identityFileName is the single file that names this node and its disk.
// It is separate from the deadline records so that losing or replacing the
// volume cannot silently rename a node: the control plane would still see a
// different disk_id and refuse the session.
const identityFileName = "worker-identity.json"

var (
	// ErrDifferentWorker means the state directory was recorded for another
	// worker ID. Two nodes must never share one state directory, because the
	// deadline records and the reaper would then act on each other's containers.
	ErrDifferentWorker = errors.New("worker: state directory belongs to a different worker node")
	// ErrDifferentDisk means the state directory expects another workspace
	// volume. Registering a changed disk is an operator decision; the worker
	// refuses to start instead of adopting it silently.
	ErrDifferentDisk = errors.New("worker: state directory was recorded on a different disk")
	// ErrInvalidIdentity is returned for identifiers the control plane would
	// reject (empty, too long, invalid UTF-8 or a NUL byte).
	ErrInvalidIdentity = errors.New("worker: invalid worker or disk identifier")
)

// WorkerIdentity is the stable local identity of a node. The worker ID and the
// disk ID survive restarts; the instance ID (one per process start) lives on
// the Registrar and is deliberately not persisted here.
type WorkerIdentity struct {
	Version    int       `json:"version"`
	WorkerID   string    `json:"worker_id"`
	DiskID     string    `json:"disk_id"`
	RecordedAt time.Time `json:"recorded_at"`
}

func (id WorkerIdentity) validate() error {
	if id.Version != identityVersion {
		return fmt.Errorf("worker: identity version %d is not supported", id.Version)
	}
	if err := ValidateWorkerID(id.WorkerID); err != nil {
		return err
	}
	if err := ValidateDiskID(id.DiskID); err != nil {
		return err
	}
	if id.RecordedAt.IsZero() {
		return errors.New("worker: identity record has no recorded time")
	}
	return nil
}

// ValidateWorkerID matches the control plane's worker identifier rule: a
// non-empty UTF-8 string of at most 128 characters without NUL. Path
// separators and query characters are rejected too, because the ID becomes a
// URL path segment in the registration requests.
func ValidateWorkerID(id string) error {
	if err := validateIdentifier("worker id", id); err != nil {
		return err
	}
	if strings.ContainsAny(id, "/?#%") {
		return fmt.Errorf("%w: worker id must not contain path or query characters", ErrInvalidIdentity)
	}
	return nil
}

// ValidateDiskID applies the same rules to the stable disk identifier.
func ValidateDiskID(id string) error {
	if err := validateIdentifier("disk id", id); err != nil {
		return err
	}
	if strings.ContainsAny(id, "/?#%") {
		return fmt.Errorf("%w: disk id must not contain path or query characters", ErrInvalidIdentity)
	}
	return nil
}

func validateIdentifier(kind, id string) error {
	if id == "" {
		return fmt.Errorf("%w: %s is empty", ErrInvalidIdentity, kind)
	}
	if !utf8.ValidString(id) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidIdentity, kind)
	}
	if utf8.RuneCountInString(id) > 128 {
		return fmt.Errorf("%w: %s exceeds 128 characters", ErrInvalidIdentity, kind)
	}
	for _, r := range id {
		if r == 0 || unicode.IsControl(r) || unicode.IsSpace(r) {
			return fmt.Errorf("%w: %s contains whitespace or control characters", ErrInvalidIdentity, kind)
		}
	}
	return nil
}

// ValidInstanceID reports whether s is a canonical lowercase UUID. The control
// plane normalizes to lowercase, so the client always sends lowercase.
func ValidInstanceID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, r := range s {
		switch i {
		case 8, 13, 18, 23:
			if r != '-' {
				return false
			}
		default:
			if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f') {
				return false
			}
		}
	}
	return true
}

// NewInstanceID returns a fresh random version-4 UUID for one process start or
// one new registration session. It never repeats, which is what lets the
// control plane tell a restarted process from a still-running one.
func NewInstanceID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("worker: cannot generate an instance id: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]), hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]), hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16])), nil
}

// IdentityStore persists the node identity in the node state directory.
type IdentityStore struct {
	dir string
}

// NewIdentityStore opens (and creates) the node state directory that holds the
// identity record. The rules mirror DeadlineStore: the path must be absolute,
// cleaned and not the filesystem root.
func NewIdentityStore(dir string) (*IdentityStore, error) {
	if dir == "" {
		return nil, errors.New("worker: an identity directory is required")
	}
	if !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("worker: identity directory %q must be absolute", dir)
	}
	clean := filepath.Clean(dir)
	if clean == string(filepath.Separator) {
		return nil, fmt.Errorf("worker: identity directory %q must not be the filesystem root", dir)
	}
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return nil, fmt.Errorf("worker: cannot create identity directory %s: %w", clean, err)
	}
	return &IdentityStore{dir: clean}, nil
}

// Dir is the state directory, for diagnostics.
func (s *IdentityStore) Dir() string { return s.dir }

func (s *IdentityStore) path() string { return filepath.Join(s.dir, identityFileName) }

// Ensure returns the recorded identity, writing it durably on first use.
//
// A restart with the same worker ID and disk ID is the normal case and returns
// the stored record unchanged. A different worker ID or a different disk ID is
// refused: adopting it would let a replacement node inherit another node's
// pending containers or another disk's records without an operator decision.
func (s *IdentityStore) Ensure(workerID, diskID string) (WorkerIdentity, error) {
	if err := ValidateWorkerID(workerID); err != nil {
		return WorkerIdentity{}, err
	}
	if err := ValidateDiskID(diskID); err != nil {
		return WorkerIdentity{}, err
	}
	recorded, found, err := s.Load()
	if err != nil {
		return WorkerIdentity{}, err
	}
	if found {
		return recorded, matchIdentity(recorded, workerID, diskID)
	}
	identity := WorkerIdentity{
		Version:    identityVersion,
		WorkerID:   workerID,
		DiskID:     diskID,
		RecordedAt: time.Now().UTC(),
	}
	payload, err := json.Marshal(identity)
	if err != nil {
		return WorkerIdentity{}, fmt.Errorf("worker: cannot encode the identity record: %w", err)
	}
	if err := writeIdentityAtomic(s.dir, s.path(), payload); err != nil {
		return WorkerIdentity{}, err
	}
	stored, readBack, err := s.Load()
	if err != nil {
		return WorkerIdentity{}, fmt.Errorf("worker: identity record is not readable after the write: %w", err)
	}
	if !readBack || stored.WorkerID != identity.WorkerID || stored.DiskID != identity.DiskID {
		return WorkerIdentity{}, errors.New("worker: identity record does not read back as written")
	}
	return stored, nil
}

// Load reads the identity record. A missing file is (zero, false, nil): the
// caller may then create it. A corrupted file is an error rather than a new
// identity, because silently replacing it would hide a damaged state directory.
func (s *IdentityStore) Load() (WorkerIdentity, bool, error) {
	payload, err := os.ReadFile(s.path())
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return WorkerIdentity{}, false, nil
		}
		return WorkerIdentity{}, false, fmt.Errorf("worker: cannot read the identity record: %w", err)
	}
	var identity WorkerIdentity
	if err := json.Unmarshal(payload, &identity); err != nil {
		return WorkerIdentity{}, false, fmt.Errorf("worker: identity record is not valid JSON: %w", err)
	}
	if err := identity.validate(); err != nil {
		return WorkerIdentity{}, false, err
	}
	return identity, true, nil
}

func matchIdentity(recorded WorkerIdentity, workerID, diskID string) error {
	if recorded.WorkerID != workerID {
		return fmt.Errorf("%w: recorded %q, got %q", ErrDifferentWorker, recorded.WorkerID, workerID)
	}
	if recorded.DiskID != diskID {
		return fmt.Errorf("%w: recorded %q, got %q", ErrDifferentDisk, recorded.DiskID, diskID)
	}
	return nil
}

// writeIdentityAtomic uses the same temp-file, fsync, rename and directory
// fsync sequence as DeadlineStore so the identity survives a node crash.
func writeIdentityAtomic(dir, path string, payload []byte) error {
	temp, err := os.CreateTemp(dir, "."+identityFileName+".*")
	if err != nil {
		return fmt.Errorf("worker: cannot create a temporary identity record: %w", err)
	}
	tempPath := temp.Name()
	cleanup := func() {
		temp.Close()
		os.Remove(tempPath)
	}
	if _, err := temp.Write(payload); err != nil {
		cleanup()
		return fmt.Errorf("worker: cannot write the identity record: %w", err)
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("worker: cannot flush the identity record: %w", err)
	}
	if err := temp.Close(); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("worker: cannot close the identity record: %w", err)
	}
	if err := os.Chmod(tempPath, 0o600); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("worker: cannot restrict the identity record: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("worker: cannot publish the identity record: %w", err)
	}
	return syncDir(dir)
}
