// Package worker runs the node-side half of an execution. Its first
// responsibility is the one the design makes a precondition of everything else:
// a container may only be started after the absolute deadline of that attempt
// has been durably recorded in the node's own state. The record is also what
// the independent reaper reads, so a worker crash or a short database outage
// cannot leave a container running past its deadline.
//
// The store therefore has to be durable, not merely written: every record is
// flushed to the filesystem and read back before the caller is told it is safe
// to start anything. The worker and the reaper coordinate through a per
// container lock file, which is why locking lives here rather than in either
// process.
package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// deadlineVersion is the on-disk format of a record. It is versioned because
// the reaper is a separate process that may be older or newer than a running
// worker during an upgrade.
const deadlineVersion = 1

// recordSuffix is the extension of a record file. Only files with this suffix
// are records; temporary files are excluded by construction.
const recordSuffix = ".json"

// lockSuffix is the extension of a per-container lock file.
const lockSuffix = ".lock"

// Errors callers classify instead of matching messages.
var (
	// ErrNoDeadline means no trusted deadline record exists for the container,
	// so nothing may be started or reaped on its behalf.
	ErrNoDeadline = errors.New("worker: no persisted deadline for this container")
	// ErrLocked means another process (usually the reaper) is already working on
	// this container. The caller retries later instead of queueing up behind it.
	ErrLocked = errors.New("worker: container is locked by another process")
	// ErrDeadlinePassed means the attempt's deadline is not in the future, so
	// starting it could only produce a container that has to be stopped at once.
	ErrDeadlinePassed = errors.New("worker: deadline has already passed")
)

// containerNamePattern mirrors the rule runtime.ContainerName enforces. A
// container name is used here as a path component, so it is re-checked before
// it becomes a file name.
var containerNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$`)

// DeadlineRecord is the trusted local state of one attempt: which container it
// is, what task it belongs to, and when it must be gone. Both the worker and the
// reaper read it, and neither may invent a container that has no record.
type DeadlineRecord struct {
	// Version is the record format, written by Persist.
	Version int `json:"version"`
	// Container is the deterministic container name of the attempt.
	Container string `json:"container"`
	// TaskID is the platform task identity.
	TaskID string `json:"task_id"`
	// Kind is "exec" or "files": the two roles that share one execution chain.
	Kind string `json:"kind"`
	// Attempt is the positive retry counter of the task.
	Attempt int `json:"attempt"`
	// NodeID is the worker node that owns the container.
	NodeID string `json:"node_id"`
	// Workspace is the host workspace path the container was given, when known.
	// It is recorded so a reaper can report an orphaned workspace alongside the
	// container instead of leaving it unaccounted for.
	Workspace string `json:"workspace,omitempty"`
	// Deadline is the absolute time by which the container must be stopped.
	Deadline time.Time `json:"deadline"`
	// RecordedAt is when the record was made durable.
	RecordedAt time.Time `json:"recorded_at"`
}

// validate checks that a record describes a container the worker could actually
// have created. The container name is recomputed from the task identity so a
// corrupted or hand-edited record cannot point the reaper at another task's
// container.
func (r DeadlineRecord) validate() error {
	if r.Version != deadlineVersion {
		return fmt.Errorf("worker: record version %d is not supported", r.Version)
	}
	if !containerNamePattern.MatchString(r.Container) {
		return fmt.Errorf("worker: %q is not a valid container name", r.Container)
	}
	kind := runtime.Kind(r.Kind)
	name, err := runtime.ContainerName(r.TaskID, kind, r.Attempt)
	if err != nil {
		return fmt.Errorf("worker: record does not describe a valid attempt: %w", err)
	}
	if name != r.Container {
		return fmt.Errorf("worker: container %q is not the deterministic name %q of this attempt", r.Container, name)
	}
	if r.NodeID == "" {
		return errors.New("worker: record has no node id")
	}
	if r.Deadline.IsZero() {
		return errors.New("worker: record has no deadline")
	}
	if r.RecordedAt.IsZero() {
		return errors.New("worker: record has no recorded time")
	}
	return nil
}

// DeadlineStore is the node's durable directory of deadline records.
//
// One file per container keeps the write path simple and makes a record
// independent of every other: a crash while writing one attempt can never
// corrupt another. Writes go to a temporary file in the same directory, are
// flushed, and are renamed into place, so a reader either sees the previous
// record or the new one and never a half-written file.
type DeadlineStore struct {
	dir string
}

// NewDeadlineStore opens (and creates) the record directory. The path must be
// absolute and cleaned: it is the node's own state, and a relative path would
// silently resolve against whatever directory the service happened to start in.
func NewDeadlineStore(dir string) (*DeadlineStore, error) {
	if dir == "" {
		return nil, errors.New("worker: a deadline directory is required")
	}
	if !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("worker: deadline directory %q must be absolute", dir)
	}
	clean := filepath.Clean(dir)
	if clean == string(filepath.Separator) {
		return nil, fmt.Errorf("worker: deadline directory %q must not be the filesystem root", dir)
	}
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return nil, fmt.Errorf("worker: cannot create deadline directory %s: %w", clean, err)
	}
	return &DeadlineStore{dir: clean}, nil
}

// Dir is the directory the store writes to, for diagnostics.
func (s *DeadlineStore) Dir() string { return s.dir }

// path returns the record path of one container.
func (s *DeadlineStore) path(container string) (string, error) {
	if !containerNamePattern.MatchString(container) {
		return "", fmt.Errorf("worker: %q is not a valid container name", container)
	}
	return filepath.Join(s.dir, container+recordSuffix), nil
}

// Persist durably records the deadline of one attempt and only returns once the
// record is known to be readable again.
//
// The read-back is the point of the whole function: the worker uses its success
// as the permission to start the container, so "the write call returned" is not
// enough. A record that cannot be read back is reported as a failure, and the
// caller must not start anything.
func (s *DeadlineStore) Persist(rec DeadlineRecord) error {
	rec.Version = deadlineVersion
	rec.Deadline = rec.Deadline.UTC()
	if rec.RecordedAt.IsZero() {
		rec.RecordedAt = time.Now().UTC()
	}
	rec.RecordedAt = rec.RecordedAt.UTC()
	if err := rec.validate(); err != nil {
		return err
	}
	path, err := s.path(rec.Container)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("worker: cannot encode the deadline record: %w", err)
	}
	if err := s.writeAtomic(path, payload); err != nil {
		return err
	}

	stored, err := s.Load(rec.Container)
	if err != nil {
		return fmt.Errorf("worker: deadline record for %s is not readable after the write: %w", rec.Container, err)
	}
	if stored.Container != rec.Container || !stored.Deadline.Equal(rec.Deadline) {
		return fmt.Errorf("worker: deadline record for %s does not read back as written", rec.Container)
	}
	return nil
}

// writeAtomic replaces path with payload and flushes both the file and the
// directory entry. The directory flush is what makes the rename survive a node
// crash; without it the file content may be durable while the name is not.
func (s *DeadlineStore) writeAtomic(path string, payload []byte) error {
	temp, err := os.CreateTemp(s.dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return fmt.Errorf("worker: cannot create a temporary deadline record: %w", err)
	}
	tempPath := temp.Name()
	cleanup := func() {
		temp.Close()
		os.Remove(tempPath)
	}
	if _, err := temp.Write(payload); err != nil {
		cleanup()
		return fmt.Errorf("worker: cannot write the deadline record: %w", err)
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("worker: cannot flush the deadline record: %w", err)
	}
	if err := temp.Close(); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("worker: cannot close the deadline record: %w", err)
	}
	if err := os.Chmod(tempPath, 0o600); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("worker: cannot restrict the deadline record: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("worker: cannot publish the deadline record: %w", err)
	}
	return syncDir(s.dir)
}

// Load reads the record of one container. A missing record is ErrNoDeadline:
// callers must treat "no record" as "not allowed to act", not as "nothing to
// do".
func (s *DeadlineStore) Load(container string) (DeadlineRecord, error) {
	path, err := s.path(container)
	if err != nil {
		return DeadlineRecord{}, err
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return DeadlineRecord{}, fmt.Errorf("%w: %s", ErrNoDeadline, container)
		}
		return DeadlineRecord{}, fmt.Errorf("worker: cannot read the deadline record for %s: %w", container, err)
	}
	var rec DeadlineRecord
	if err := json.Unmarshal(payload, &rec); err != nil {
		return DeadlineRecord{}, fmt.Errorf("worker: deadline record for %s is not valid JSON: %w", container, err)
	}
	if err := rec.validate(); err != nil {
		return DeadlineRecord{}, err
	}
	return rec, nil
}

// Remove deletes the record of one container and flushes the directory. It is
// how the reaper retires an attempt it has fully handled; removing a record
// that does not exist succeeds.
func (s *DeadlineStore) Remove(container string) error {
	path, err := s.path(container)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("worker: cannot remove the deadline record for %s: %w", container, err)
	}
	return syncDir(s.dir)
}

// List returns every record in the store. It is what the reaper scans at
// startup, so a record it cannot parse is an error rather than something to
// skip: an unreadable record may be the only trace of a container still
// running.
func (s *DeadlineStore) List() ([]DeadlineRecord, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, fmt.Errorf("worker: cannot list deadline records: %w", err)
	}
	records := make([]DeadlineRecord, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || filepath.Ext(name) != recordSuffix {
			continue
		}
		container := name[:len(name)-len(recordSuffix)]
		rec, err := s.Load(container)
		if err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	return records, nil
}

// Lock takes the per-container mutual exclusion shared by the worker and the
// reaper. It does not block: a lock held by another process is reported as
// ErrLocked so neither side stalls behind the other.
//
// flock is used because the two processes are independent systemd units on the
// same node, and the kernel releases the lock when a process dies, which is
// exactly the failure the lock protects against.
func (s *DeadlineStore) Lock(container string) (*Lock, error) {
	if !containerNamePattern.MatchString(container) {
		return nil, fmt.Errorf("worker: %q is not a valid container name", container)
	}
	lockDir := filepath.Join(s.dir, "locks")
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		return nil, fmt.Errorf("worker: cannot create the lock directory: %w", err)
	}
	path := filepath.Join(lockDir, container+lockSuffix)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("worker: cannot open the lock file for %s: %w", container, err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %s", ErrLocked, container)
		}
		return nil, fmt.Errorf("worker: cannot lock %s: %w", container, err)
	}
	return &Lock{file: file}, nil
}

// Lock is a held per-container lock. Release is safe to call once; the kernel
// also drops the lock if the process exits.
type Lock struct {
	file *os.File
}

// Release unlocks the container. A failure to release is reported, but the lock
// is dropped regardless when the process exits, so callers need not retry it.
func (l *Lock) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	closeErr := l.file.Close()
	l.file = nil
	return errors.Join(err, closeErr)
}

// syncDir flushes a directory entry change to disk.
func syncDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("worker: cannot open %s to flush it: %w", dir, err)
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	if syncErr != nil {
		return fmt.Errorf("worker: cannot flush %s: %w", dir, syncErr)
	}
	return closeErr
}
