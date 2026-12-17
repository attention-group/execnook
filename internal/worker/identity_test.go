package worker

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestIdentityStoreRecordsAndReusesStableIdentity(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	store, err := NewIdentityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	identity, err := store.Ensure("worker-01", "xfs-volume-01")
	if err != nil {
		t.Fatal(err)
	}
	if identity.Version != identityVersion || identity.WorkerID != "worker-01" || identity.DiskID != "xfs-volume-01" {
		t.Fatalf("unexpected identity %+v", identity)
	}
	if identity.RecordedAt.IsZero() || time.Since(identity.RecordedAt) > time.Minute {
		t.Fatalf("recorded time is not a recent UTC timestamp: %v", identity.RecordedAt)
	}
	info, err := os.Stat(filepath.Join(dir, identityFileName))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("identity file mode = %o, want 600", info.Mode().Perm())
	}

	// A restarted process opening the same directory must get the same record.
	reopened, err := NewIdentityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	again, err := reopened.Ensure("worker-01", "xfs-volume-01")
	if err != nil {
		t.Fatal(err)
	}
	if !again.RecordedAt.Equal(identity.RecordedAt) {
		t.Fatalf("recorded time changed across restarts: %v -> %v", identity.RecordedAt, again.RecordedAt)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if len(names) != 1 || names[0] != identityFileName {
		t.Fatalf("identity directory has leftovers: %v", names)
	}
}

func TestIdentityStoreRefusesDifferentWorkerOrDisk(t *testing.T) {
	store, err := NewIdentityStore(filepath.Join(t.TempDir(), "state"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Ensure("worker-01", "volume-a"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.Ensure("worker-02", "volume-a"); !errors.Is(err, ErrDifferentWorker) {
		t.Fatalf("different worker: got %v, want ErrDifferentWorker", err)
	}
	if _, err := store.Ensure("worker-01", "volume-b"); !errors.Is(err, ErrDifferentDisk) {
		t.Fatalf("different disk: got %v, want ErrDifferentDisk", err)
	}
	// Both mismatches leave the recorded identity untouched.
	recorded, found, err := store.Load()
	if err != nil || !found {
		t.Fatalf("load after refusals: found=%v err=%v", found, err)
	}
	if recorded.WorkerID != "worker-01" || recorded.DiskID != "volume-a" {
		t.Fatalf("identity changed after refused Ensure: %+v", recorded)
	}
}

func TestIdentityStoreRejectsCorruptRecordInsteadOfReplacingIt(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	store, err := NewIdentityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, identityFileName)
	cases := map[string]string{
		"invalid json":      "{not json",
		"unsupported":       `{"version":9,"worker_id":"w","disk_id":"d","recorded_at":"2026-01-01T00:00:00Z"}`,
		"missing worker":    `{"version":1,"worker_id":"","disk_id":"d","recorded_at":"2026-01-01T00:00:00Z"}`,
		"missing disk":      `{"version":1,"worker_id":"w","disk_id":"","recorded_at":"2026-01-01T00:00:00Z"}`,
		"missing timestamp": `{"version":1,"worker_id":"w","disk_id":"d"}`,
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := store.Load(); err == nil {
				t.Fatal("expected an error for a corrupt identity record")
			}
			if _, err := store.Ensure("w", "d"); err == nil {
				t.Fatal("Ensure must not replace a corrupt record")
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if string(raw) != content {
				t.Fatalf("corrupt record was rewritten: %s", raw)
			}
		})
	}
}

func TestValidateIdentityIdentifiers(t *testing.T) {
	valid := []string{"worker-01", "a", "node_1.x:y", strings.Repeat("a", 128)}
	for _, id := range valid {
		if err := ValidateWorkerID(id); err != nil {
			t.Errorf("worker id %q rejected: %v", id, err)
		}
		if err := ValidateDiskID(id); err != nil {
			t.Errorf("disk id %q rejected: %v", id, err)
		}
	}
	invalid := []string{"", strings.Repeat("a", 129), "bad\x00id", "bad\nid", "has space", "a/b", "a?b", "a#b", "a%b", string([]byte{0xff, 0xfe})}
	for _, id := range invalid {
		if err := ValidateWorkerID(id); !errors.Is(err, ErrInvalidIdentity) {
			t.Errorf("worker id %q: got %v, want ErrInvalidIdentity", id, err)
		}
		if err := ValidateDiskID(id); !errors.Is(err, ErrInvalidIdentity) {
			t.Errorf("disk id %q: got %v, want ErrInvalidIdentity", id, err)
		}
	}
}

func TestNewInstanceIDIsFreshLowercaseUUID(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 100; i++ {
		id, err := NewInstanceID()
		if err != nil {
			t.Fatal(err)
		}
		if !ValidInstanceID(id) {
			t.Fatalf("instance id %q is not a lowercase UUID", id)
		}
		if id != strings.ToLower(id) {
			t.Fatalf("instance id %q is not lowercase", id)
		}
		if id[14] != '4' {
			t.Fatalf("instance id %q is not version 4", id)
		}
		if seen[id] {
			t.Fatalf("instance id %q repeated", id)
		}
		seen[id] = true
	}
	for _, bad := range []string{"", "9f6ee009-99a3-4ef8-a255-55a3844d573", "9f6ee00999a34ef8a25555a3844d5732", "9F6EE009-99A3-4EF8-A255-55A3844D5732", "9f6ee009-99a3-4ef8-a255-55a3844d573z"} {
		if ValidInstanceID(bad) {
			t.Errorf("ValidInstanceID(%q) = true", bad)
		}
	}
}

func TestIdentityStoreValidationAndJSONShape(t *testing.T) {
	if _, err := NewIdentityStore(""); err == nil {
		t.Fatal("empty directory accepted")
	}
	if _, err := NewIdentityStore("relative/state"); err == nil {
		t.Fatal("relative directory accepted")
	}
	if _, err := NewIdentityStore("/"); err == nil {
		t.Fatal("filesystem root accepted")
	}
	dir := filepath.Join(t.TempDir(), "state")
	store, err := NewIdentityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Ensure("worker-01", "volume-a"); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, identityFileName))
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"version", "worker_id", "disk_id", "recorded_at"} {
		if _, ok := fields[key]; !ok {
			t.Errorf("identity JSON missing %q: %s", key, raw)
		}
	}
}
