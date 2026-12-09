package worker

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// newTestStore returns a store in a temporary directory.
func newTestStore(t *testing.T) *DeadlineStore {
	t.Helper()
	store, err := NewDeadlineStore(filepath.Join(t.TempDir(), "deadlines"))
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	return store
}

// testRecord builds a valid record for one exec attempt.
func testRecord(t *testing.T, taskID string, deadline time.Time) DeadlineRecord {
	t.Helper()
	name, err := runtime.ContainerName(taskID, runtime.KindExec, 1)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	return DeadlineRecord{
		Container:  name,
		TaskID:     taskID,
		Kind:       string(runtime.KindExec),
		Attempt:    1,
		NodeID:     "node-a",
		Workspace:  "/var/lib/execnook/workspaces/task-1",
		Deadline:   deadline,
		RecordedAt: time.Now().UTC(),
	}
}

func TestNewDeadlineStoreRejectsRelativePath(t *testing.T) {
	if _, err := NewDeadlineStore("deadlines"); err == nil {
		t.Fatal("a relative deadline directory must be rejected")
	}
	if _, err := NewDeadlineStore(""); err == nil {
		t.Fatal("an empty deadline directory must be rejected")
	}
	if _, err := NewDeadlineStore(string(filepath.Separator)); err == nil {
		t.Fatal("the filesystem root must be rejected")
	}
}

func TestPersistIsReadableAfterWrite(t *testing.T) {
	store := newTestStore(t)
	deadline := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Second)
	rec := testRecord(t, "task-1", deadline)

	if err := store.Persist(rec); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	stored, err := store.Load(rec.Container)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !stored.Deadline.Equal(deadline) {
		t.Fatalf("deadline = %s, want %s", stored.Deadline, deadline)
	}
	if stored.Version != deadlineVersion {
		t.Fatalf("version = %d, want %d", stored.Version, deadlineVersion)
	}
	if stored.TaskID != rec.TaskID || stored.NodeID != rec.NodeID || stored.Kind != rec.Kind {
		t.Fatalf("record identity was not preserved: %+v", stored)
	}
	if stored.RecordedAt.IsZero() {
		t.Fatal("record has no recorded time")
	}
}

func TestPersistReplacesRecordWithoutLeftovers(t *testing.T) {
	store := newTestStore(t)
	first := time.Now().UTC().Add(time.Minute).Truncate(time.Second)
	rec := testRecord(t, "task-1", first)
	if err := store.Persist(rec); err != nil {
		t.Fatalf("first Persist: %v", err)
	}

	second := first.Add(5 * time.Minute)
	rec.Deadline = second
	if err := store.Persist(rec); err != nil {
		t.Fatalf("second Persist: %v", err)
	}

	stored, err := store.Load(rec.Container)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !stored.Deadline.Equal(second) {
		t.Fatalf("deadline = %s, want the replacement %s", stored.Deadline, second)
	}

	entries, err := os.ReadDir(store.Dir())
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if entry.Name() != rec.Container+recordSuffix {
			t.Fatalf("unexpected leftover file %q in the deadline directory", entry.Name())
		}
	}
}

func TestPersistRejectsInconsistentRecords(t *testing.T) {
	store := newTestStore(t)
	base := testRecord(t, "task-1", time.Now().UTC().Add(time.Minute))

	cases := []struct {
		name   string
		mutate func(*DeadlineRecord)
	}{
		{"no deadline", func(r *DeadlineRecord) { r.Deadline = time.Time{} }},
		{"container of another attempt", func(r *DeadlineRecord) { r.Container = "exn-other-exec-2" }},
		{"invalid kind", func(r *DeadlineRecord) { r.Kind = "shell" }},
		{"zero attempt", func(r *DeadlineRecord) { r.Attempt = 0 }},
		{"no node", func(r *DeadlineRecord) { r.NodeID = "" }},
		{"unsafe task id", func(r *DeadlineRecord) { r.TaskID = "../escape" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := base
			tc.mutate(&rec)
			if err := store.Persist(rec); err == nil {
				t.Fatalf("Persist accepted %s", tc.name)
			}
			if _, err := store.Load(base.Container); !errors.Is(err, ErrNoDeadline) {
				t.Fatalf("a rejected record must not be written: Load returned %v", err)
			}
		})
	}
}

func TestLoadMissingRecordIsNoDeadline(t *testing.T) {
	store := newTestStore(t)
	if _, err := store.Load("exn-missing-exec-1"); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("Load of a missing record returned %v, want ErrNoDeadline", err)
	}
}

func TestLoadRejectsCorruptRecord(t *testing.T) {
	store := newTestStore(t)
	rec := testRecord(t, "task-1", time.Now().UTC().Add(time.Minute))
	if err := store.Persist(rec); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	path := filepath.Join(store.Dir(), rec.Container+recordSuffix)
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := store.Load(rec.Container); err == nil || errors.Is(err, ErrNoDeadline) {
		t.Fatalf("a corrupt record must be reported as an error, got %v", err)
	}
}

func TestRemoveIsIdempotent(t *testing.T) {
	store := newTestStore(t)
	rec := testRecord(t, "task-1", time.Now().UTC().Add(time.Minute))
	if err := store.Persist(rec); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	if err := store.Remove(rec.Container); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := store.Load(rec.Container); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("Load after Remove returned %v, want ErrNoDeadline", err)
	}
	if err := store.Remove(rec.Container); err != nil {
		t.Fatalf("repeated Remove: %v", err)
	}
}

func TestListReturnsEveryRecord(t *testing.T) {
	store := newTestStore(t)
	deadline := time.Now().UTC().Add(time.Minute)
	first := testRecord(t, "task-1", deadline)
	second := testRecord(t, "task-2", deadline.Add(time.Minute))
	for _, rec := range []DeadlineRecord{first, second} {
		if err := store.Persist(rec); err != nil {
			t.Fatalf("Persist: %v", err)
		}
	}

	records, err := store.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("List returned %d records, want 2", len(records))
	}
	seen := map[string]bool{}
	for _, rec := range records {
		seen[rec.Container] = true
	}
	if !seen[first.Container] || !seen[second.Container] {
		t.Fatalf("List missed a record: %v", seen)
	}
}

func TestListReportsUnreadableRecord(t *testing.T) {
	store := newTestStore(t)
	if err := os.WriteFile(filepath.Join(store.Dir(), "exn-broken-exec-1"+recordSuffix), []byte("{"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := store.List(); err == nil {
		t.Fatal("List must report a record it cannot read")
	}
}

func TestLockIsExclusiveAndReusable(t *testing.T) {
	store := newTestStore(t)
	name := "exn-task-exec-1"

	held, err := store.Lock(name)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	if _, err := store.Lock(name); !errors.Is(err, ErrLocked) {
		t.Fatalf("second Lock returned %v, want ErrLocked", err)
	}

	other, err := store.Lock("exn-other-exec-1")
	if err != nil {
		t.Fatalf("a lock on another container must not conflict: %v", err)
	}
	if err := other.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}

	if err := held.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := held.Release(); err != nil {
		t.Fatalf("a repeated Release must be a no-op: %v", err)
	}
	retaken, err := store.Lock(name)
	if err != nil {
		t.Fatalf("Lock after Release: %v", err)
	}
	if err := retaken.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

func TestLockRejectsUnsafeName(t *testing.T) {
	store := newTestStore(t)
	if _, err := store.Lock("../escape"); err == nil {
		t.Fatal("a lock name that is not a container name must be rejected")
	}
}
