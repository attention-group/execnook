package objectstore

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newTestWriteStore(t *testing.T) *WriteStore {
	t.Helper()
	store, err := NewWriteStore(filepath.Join(t.TempDir(), "writes"))
	if err != nil {
		t.Fatalf("NewWriteStore: %v", err)
	}
	return store
}

func testWriteRecord(t *testing.T, ns Namespace, key, id string) WriteRecord {
	t.Helper()
	base := time.Now().UTC()
	return WriteRecord{
		ID:         id,
		Namespace:  ns,
		Key:        key,
		Size:       -1,
		Deadline:   base.Add(time.Hour),
		RecordedAt: base,
	}
}

func TestWriteStoreCreatePersistsAndReadsBack(t *testing.T) {
	store := newTestWriteStore(t)
	rec := testWriteRecord(t, NamespaceStaging, "staging/up-1.bin", "op-1")
	rec.Size = 7
	rec.SHA256 = strings.Repeat("ab", 32)

	created, err := store.Create(rec)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Version != writeRecordVersion || created.State != WritePending || !created.Measured() {
		t.Fatalf("created = %+v, want a pending, measured v%d record", created, writeRecordVersion)
	}
	if created.Size != 7 || created.SHA256 != strings.Repeat("ab", 32) {
		t.Fatalf("created measurement = %d/%s, want the sealed values", created.Size, created.SHA256)
	}

	loaded, err := store.Load("op-1")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.Key != rec.Key || loaded.Namespace != NamespaceStaging || !loaded.Deadline.Equal(rec.Deadline) {
		t.Fatalf("loaded = %+v, want the record as created", loaded)
	}

	entries, err := os.ReadDir(store.Dir())
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if strings.HasPrefix(e.Name(), ".") {
			t.Fatalf("temporary file %q was left behind", e.Name())
		}
		info, err := e.Info()
		if err != nil {
			t.Fatalf("Info: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("record mode = %o, want 600", perm)
		}
	}

	// A fresh store over the same directory (process restart) sees the record.
	reopened, err := NewWriteStore(store.Dir())
	if err != nil {
		t.Fatalf("NewWriteStore reopen: %v", err)
	}
	again, err := reopened.Load("op-1")
	if err != nil || again.SHA256 != created.SHA256 || again.State != WritePending {
		t.Fatalf("Load after reopen = %+v, %v", again, err)
	}
}

func TestWriteStoreListSortsAndRefusesCorruption(t *testing.T) {
	store := newTestWriteStore(t)
	for _, id := range []string{"op-b", "op-a", "op-c"} {
		if _, err := store.Create(testWriteRecord(t, NamespaceStaging, "staging/"+id, id)); err != nil {
			t.Fatalf("Create %s: %v", id, err)
		}
	}
	list, err := store.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 3 || list[0].ID != "op-a" || list[1].ID != "op-b" || list[2].ID != "op-c" {
		t.Fatalf("List order = %+v, want op-a, op-b, op-c", list)
	}

	// A record that cannot be parsed is an error, never skipped: it may be the
	// only trace of an upload the service still holds.
	if err := os.WriteFile(filepath.Join(store.Dir(), "broken.json"), []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write corrupt record: %v", err)
	}
	if _, err := store.List(); err == nil {
		t.Fatal("List succeeded with a corrupt record on disk, want an error")
	}
}

func TestWriteStoreRejectsDuplicateID(t *testing.T) {
	store := newTestWriteStore(t)
	first := testWriteRecord(t, NamespaceStaging, "staging/one", "op-1")
	first.Size = 5
	first.SHA256 = strings.Repeat("11", 32)
	if _, err := store.Create(first); err != nil {
		t.Fatalf("Create: %v", err)
	}
	second := testWriteRecord(t, NamespaceStaging, "staging/other", "op-1")
	if _, err := store.Create(second); !errors.Is(err, ErrWriteExists) {
		t.Fatalf("second Create error = %v, want ErrWriteExists", err)
	}
	loaded, err := store.Load("op-1")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.Key != "staging/one" || loaded.SHA256 != first.SHA256 {
		t.Fatalf("record changed after refused duplicate: %+v", loaded)
	}
}

func TestWriteStoreRejectsInvalidRecords(t *testing.T) {
	base := time.Now().UTC()
	valid := func() WriteRecord {
		return WriteRecord{
			ID:         "op-1",
			Namespace:  NamespaceStaging,
			Key:        "staging/op-1",
			Size:       -1,
			Deadline:   base.Add(time.Hour),
			RecordedAt: base,
		}
	}
	cases := []struct {
		name string
		edit func(*WriteRecord)
	}{
		{"empty id", func(r *WriteRecord) { r.ID = "" }},
		{"path traversal id", func(r *WriteRecord) { r.ID = "../op" }},
		{"unknown namespace", func(r *WriteRecord) { r.Namespace = "elsewhere" }},
		{"empty key", func(r *WriteRecord) { r.Key = "" }},
		{"key missing namespace", func(r *WriteRecord) { r.Key = "stagingx/op-1" }},
		{"absolute key", func(r *WriteRecord) { r.Key = "/staging/op-1" }},
		{"size below unmeasured marker", func(r *WriteRecord) { r.Size = -2 }},
		{"digest without size", func(r *WriteRecord) { r.Size = -1; r.SHA256 = strings.Repeat("ab", 32) }},
		{"short digest", func(r *WriteRecord) { r.Size = 1; r.SHA256 = "abcd" }},
		{"non-hex digest", func(r *WriteRecord) { r.Size = 1; r.SHA256 = strings.Repeat("zz", 32) }},
		{"missing deadline", func(r *WriteRecord) { r.Deadline = time.Time{} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newTestWriteStore(t)
			rec := valid()
			rec.State = WritePending
			tc.edit(&rec)
			if _, err := store.Create(rec); !errors.Is(err, ErrInvalidWrite) {
				t.Fatalf("Create error = %v, want ErrInvalidWrite", err)
			}
			if _, err := store.Load("op-1"); !errors.Is(err, ErrWriteNotFound) {
				t.Fatalf("Load after refused Create = %v, want ErrWriteNotFound", err)
			}
		})
	}
}

func TestWriteStoreNormalizesDigestCase(t *testing.T) {
	store := newTestWriteStore(t)
	rec := testWriteRecord(t, NamespaceStaging, "staging/op-1", "op-1")
	rec.Size = 1
	rec.SHA256 = strings.Repeat("AB", 32)
	created, err := store.Create(rec)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.SHA256 != strings.Repeat("ab", 32) {
		t.Fatalf("SHA256 = %s, want lowercase", created.SHA256)
	}
}

func TestWriteStoreSealIsIdempotentAndRefusesConflict(t *testing.T) {
	store := newTestWriteStore(t)
	if _, err := store.Create(testWriteRecord(t, NamespaceStaging, "staging/op-1", "op-1")); err != nil {
		t.Fatalf("Create: %v", err)
	}
	sha := strings.Repeat("cd", 32)

	sealed, err := store.Seal("op-1", 42, sha)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if !sealed.Measured() || sealed.Size != 42 || sealed.SHA256 != sha {
		t.Fatalf("sealed = %+v, want measured 42/%s", sealed, sha)
	}
	again, err := store.Seal("op-1", 42, sha)
	if err != nil || again.Size != 42 || again.SHA256 != sha {
		t.Fatalf("idempotent Seal = %+v, %v", again, err)
	}
	if _, err := store.Seal("op-1", 42, strings.Repeat("ef", 32)); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("Seal with a different digest = %v, want ErrWriteConflict", err)
	}
	if _, err := store.Seal("op-1", 41, sha); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("Seal with a different size = %v, want ErrWriteConflict", err)
	}
	loaded, err := store.Load("op-1")
	if err != nil || loaded.SHA256 != sha || loaded.Size != 42 {
		t.Fatalf("record changed after refused seal: %+v, %v", loaded, err)
	}

	if _, err := store.Seal("op-1", -1, sha); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("Seal negative size = %v, want ErrInvalidWrite", err)
	}
	if _, err := store.Seal("op-1", 1, "short"); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("Seal invalid digest = %v, want ErrInvalidWrite", err)
	}
	if _, err := store.Seal("missing", 1, sha); !errors.Is(err, ErrWriteNotFound) {
		t.Fatalf("Seal missing record = %v, want ErrWriteNotFound", err)
	}

	// Sealing a settled record is refused: a reclaimed write cannot acquire a
	// digest that would make it confirmable later.
	if _, err := store.Create(testWriteRecord(t, NamespaceStaging, "staging/op-2", "op-2")); err != nil {
		t.Fatalf("Create op-2: %v", err)
	}
	if _, err := store.Reclaim("op-2", time.Now()); err != nil {
		t.Fatalf("Reclaim op-2: %v", err)
	}
	if _, err := store.Seal("op-2", 1, sha); !errors.Is(err, ErrWriteState) {
		t.Fatalf("Seal of reclaimed record = %v, want ErrWriteState", err)
	}
}

func TestWriteStoreSettleTransitions(t *testing.T) {
	store := newTestWriteStore(t)
	if _, err := store.Create(testWriteRecord(t, NamespaceStaging, "staging/op-1", "op-1")); err != nil {
		t.Fatalf("Create: %v", err)
	}
	at := time.Now().UTC().Truncate(time.Second)

	confirmed, err := store.Confirm("op-1", at)
	if err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if confirmed.State != WriteConfirmed || !confirmed.SettledAt.Equal(at) {
		t.Fatalf("confirmed = %+v, want state confirmed settled at %s", confirmed, at)
	}
	// Repeating the same settle is idempotent and keeps the first settled time.
	again, err := store.Confirm("op-1", at.Add(time.Minute))
	if err != nil {
		t.Fatalf("repeat Confirm: %v", err)
	}
	if !again.SettledAt.Equal(at) {
		t.Fatalf("repeat Confirm moved SettledAt to %s, want %s", again.SettledAt, at)
	}
	if _, err := store.Reclaim("op-1", at); !errors.Is(err, ErrWriteState) {
		t.Fatalf("Reclaim of confirmed record = %v, want ErrWriteState", err)
	}

	if _, err := store.Create(testWriteRecord(t, NamespaceStaging, "staging/op-2", "op-2")); err != nil {
		t.Fatalf("Create op-2: %v", err)
	}
	reclaimed, err := store.Reclaim("op-2", at)
	if err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	if reclaimed.State != WriteReclaimed || !reclaimed.SettledAt.Equal(at) {
		t.Fatalf("reclaimed = %+v, want state reclaimed settled at %s", reclaimed, at)
	}
	if _, err := store.Reclaim("op-2", at.Add(time.Minute)); err != nil {
		t.Fatalf("repeat Reclaim: %v", err)
	}
	if _, err := store.Confirm("op-2", at); !errors.Is(err, ErrWriteState) {
		t.Fatalf("Confirm of reclaimed record = %v, want ErrWriteState", err)
	}
	if _, err := store.Confirm("missing", at); !errors.Is(err, ErrWriteNotFound) {
		t.Fatalf("Confirm missing = %v, want ErrWriteNotFound", err)
	}
}

func TestWriteStoreRecordLockIsExclusive(t *testing.T) {
	store := newTestWriteStore(t)
	if _, err := store.Create(testWriteRecord(t, NamespaceStaging, "staging/op-1", "op-1")); err != nil {
		t.Fatalf("Create: %v", err)
	}
	err := store.withRecordLock("op-1", func() error {
		// Reading does not need the lock.
		if _, err := store.Load("op-1"); err != nil {
			t.Fatalf("Load inside lock: %v", err)
		}
		// A second writer on the same record is refused, not queued.
		if _, err := store.Seal("op-1", 1, strings.Repeat("aa", 32)); !errors.Is(err, ErrWriteLocked) {
			return errors.New("Seal inside held lock did not report ErrWriteLocked: " + err.Error())
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Once released the record can be sealed.
	if _, err := store.Seal("op-1", 1, strings.Repeat("aa", 32)); err != nil {
		t.Fatalf("Seal after unlock: %v", err)
	}
}

func TestNewWriteStoreRejectsUnsafeDirectories(t *testing.T) {
	if _, err := NewWriteStore(""); err == nil {
		t.Fatal("NewWriteStore with empty dir succeeded, want an error")
	}
	if _, err := NewWriteStore("relative/writes"); err == nil {
		t.Fatal("NewWriteStore with a relative dir succeeded, want an error")
	}
	if _, err := NewWriteStore("/"); err == nil {
		t.Fatal("NewWriteStore with the filesystem root succeeded, want an error")
	}
}

func TestWriteStoreRejectsPathTraversalOnEveryOperation(t *testing.T) {
	store := newTestWriteStore(t)
	for _, id := range []string{"../op", "a/b", "", ".hidden"} {
		if _, err := store.Load(id); !errors.Is(err, ErrInvalidWrite) {
			t.Fatalf("Load(%q) = %v, want ErrInvalidWrite", id, err)
		}
		if _, err := store.Confirm(id, time.Now()); !errors.Is(err, ErrInvalidWrite) {
			t.Fatalf("Confirm(%q) = %v, want ErrInvalidWrite", id, err)
		}
		if _, err := store.Seal(id, 1, strings.Repeat("aa", 32)); !errors.Is(err, ErrInvalidWrite) {
			t.Fatalf("Seal(%q) = %v, want ErrInvalidWrite", id, err)
		}
	}
}

func TestWriteRecordValidateRejectsInconsistentState(t *testing.T) {
	base := time.Now().UTC()
	valid := WriteRecord{
		Version:    writeRecordVersion,
		ID:         "op-1",
		Namespace:  NamespaceStaging,
		Key:        "staging/op-1",
		Size:       -1,
		State:      WritePending,
		Deadline:   base.Add(time.Hour),
		RecordedAt: base,
	}
	if err := valid.validate(); err != nil {
		t.Fatalf("valid record rejected: %v", err)
	}
	cases := map[string]func(*WriteRecord){
		"wrong version":           func(r *WriteRecord) { r.Version = 9 },
		"missing recorded time":   func(r *WriteRecord) { r.RecordedAt = time.Time{} },
		"pending with settled at": func(r *WriteRecord) { r.SettledAt = base },
		"confirmed without time":  func(r *WriteRecord) { r.State = WriteConfirmed },
		"reclaimed without time":  func(r *WriteRecord) { r.State = WriteReclaimed },
		"unknown state":           func(r *WriteRecord) { r.State = "weird" },
	}
	for name, edit := range cases {
		rec := valid
		edit(&rec)
		if err := rec.validate(); !errors.Is(err, ErrInvalidWrite) {
			t.Fatalf("%s: validate = %v, want ErrInvalidWrite", name, err)
		}
	}
}
