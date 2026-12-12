package workspace

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// openTestLedger opens a ledger for a fresh volume and state directory.
func openTestLedger(t *testing.T) (*ledger, string, string) {
	t.Helper()
	root := t.TempDir()
	state := t.TempDir()
	l, err := openLedger(state, root)
	if err != nil {
		t.Fatalf("openLedger: %v", err)
	}
	return l, root, state
}

func TestLedgerStartsAtTheFirstManagedProjectID(t *testing.T) {
	l, root, state := openTestLedger(t)

	if l.doc.Version != ledgerVersion {
		t.Fatalf("version = %d, want %d", l.doc.Version, ledgerVersion)
	}
	if l.doc.Root != root {
		t.Fatalf("root = %q, want %q", l.doc.Root, root)
	}
	if l.doc.NextProjectID != firstProjectID {
		t.Fatalf("next project id = %d, want %d", l.doc.NextProjectID, firstProjectID)
	}

	path := filepath.Join(state, ledgerFileName)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("the ledger file was not created: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("ledger mode = %#o, want 0600", perm)
	}
}

func TestLedgerReservesIDsDurably(t *testing.T) {
	l, root, state := openTestLedger(t)

	first, err := l.reserveProjectID()
	if err != nil {
		t.Fatalf("reserveProjectID: %v", err)
	}
	if first != firstProjectID {
		t.Fatalf("first reserved id = %d, want %d", first, firstProjectID)
	}

	// The counter has to survive a restart, otherwise the next process hands the
	// same ID to another sandbox and the two share a quota.
	reopened, err := openLedger(state, root)
	if err != nil {
		t.Fatalf("openLedger after restart: %v", err)
	}
	second, err := reopened.reserveProjectID()
	if err != nil {
		t.Fatalf("reserveProjectID after restart: %v", err)
	}
	if second != first+1 {
		t.Fatalf("second reserved id = %d, want %d", second, first+1)
	}
}

func TestLedgerReadsBackACommittedAllocation(t *testing.T) {
	l, root, state := openTestLedger(t)

	id, err := l.reserveProjectID()
	if err != nil {
		t.Fatalf("reserveProjectID: %v", err)
	}
	entry := ledgerProject{
		ProjectID: id,
		Path:      filepath.Join(root, "sbx-1"),
		Bytes:     8 << 20,
		Inodes:    2048,
		CreatedAt: time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC),
	}
	if err := l.commit("sbx-1", entry); err != nil {
		t.Fatalf("commit: %v", err)
	}

	reopened, err := openLedger(state, root)
	if err != nil {
		t.Fatalf("openLedger after restart: %v", err)
	}
	stored, ok := reopened.lookup("sbx-1")
	if !ok {
		t.Fatal("the committed allocation was not read back")
	}
	if stored.ProjectID != id || stored.Bytes != entry.Bytes || stored.Inodes != entry.Inodes {
		t.Fatalf("stored entry = %+v, want %+v", stored, entry)
	}
	if !stored.CreatedAt.Equal(entry.CreatedAt) {
		t.Fatalf("stored creation time = %s, want %s", stored.CreatedAt, entry.CreatedAt)
	}
	if _, ok := reopened.lookup("sbx-2"); ok {
		t.Fatal("the ledger invented an allocation for a sandbox it never saw")
	}
}

func TestLedgerRefusesToServeAnotherVolume(t *testing.T) {
	_, _, state := openTestLedger(t)

	other := t.TempDir()
	_, err := openLedger(state, other)
	if err == nil {
		t.Fatal("a ledger written for one volume was opened against another")
	}
	if !errors.Is(err, ErrVolumeChanged) {
		t.Fatalf("error = %v, want ErrVolumeChanged", err)
	}
}

func TestLedgerRefusesADocumentItCannotAct(t *testing.T) {
	cases := []struct {
		name string
		doc  func(root string, state string) ledgerDocument
		want string
	}{
		{
			name: "unknown version",
			doc: func(string, string) ledgerDocument {
				return ledgerDocument{Version: 99, NextProjectID: firstProjectID, Projects: map[string]ledgerProject{}}
			},
			want: "version 99 is not supported",
		},
		{
			name: "counter out of range",
			doc: func(root, _ string) ledgerDocument {
				return ledgerDocument{Version: ledgerVersion, Root: root, NextProjectID: 1, Projects: map[string]ledgerProject{}}
			},
			want: "is out of range",
		},
		{
			name: "project below the reserved range",
			doc: func(root, _ string) ledgerDocument {
				return ledgerDocument{
					Version:       ledgerVersion,
					Root:          root,
					NextProjectID: firstProjectID,
					Projects: map[string]ledgerProject{
						"sbx-1": {ProjectID: 7, Path: filepath.Join(root, "sbx-1"), Bytes: 1, Inodes: 1},
					},
				}
			},
			want: "below the reserved range",
		},
		{
			name: "path on another volume",
			doc: func(root, _ string) ledgerDocument {
				return ledgerDocument{
					Version:       ledgerVersion,
					Root:          root,
					NextProjectID: firstProjectID,
					Projects: map[string]ledgerProject{
						"sbx-1": {ProjectID: firstProjectID, Path: "/elsewhere/sbx-1", Bytes: 1, Inodes: 1},
					},
				}
			},
			want: "does not match its volume",
		},
		{
			name: "unusable sandbox id",
			doc: func(root, _ string) ledgerDocument {
				return ledgerDocument{
					Version:       ledgerVersion,
					Root:          root,
					NextProjectID: firstProjectID,
					Projects: map[string]ledgerProject{
						"../escape": {ProjectID: firstProjectID, Path: filepath.Join(root, "../escape"), Bytes: 1, Inodes: 1},
					},
				}
			},
			want: "not a usable sandbox id",
		},
		{
			name: "unenforceable quota",
			doc: func(root, _ string) ledgerDocument {
				return ledgerDocument{
					Version:       ledgerVersion,
					Root:          root,
					NextProjectID: firstProjectID,
					Projects: map[string]ledgerProject{
						"sbx-1": {ProjectID: firstProjectID, Path: filepath.Join(root, "sbx-1"), Bytes: -1, Inodes: 1},
					},
				}
			},
			want: "cannot be negative",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			state := t.TempDir()
			payload, err := json.Marshal(tc.doc(root, state))
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if err := os.WriteFile(filepath.Join(state, ledgerFileName), payload, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			_, err = openLedger(state, root)
			if err == nil {
				t.Fatal("the document was accepted")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

func TestLedgerReportsACorruptFile(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	if err := os.WriteFile(filepath.Join(state, ledgerFileName), []byte("{not json"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	_, err := openLedger(state, root)
	if err == nil {
		t.Fatal("a corrupt ledger was accepted")
	}
	if !strings.Contains(err.Error(), "not valid JSON") {
		t.Fatalf("error %q does not explain the corruption", err)
	}
}

func TestLedgerLeavesNoTemporaryFiles(t *testing.T) {
	l, _, state := openTestLedger(t)
	for i := 0; i < 3; i++ {
		if _, err := l.reserveProjectID(); err != nil {
			t.Fatalf("reserveProjectID: %v", err)
		}
	}
	entries, err := os.ReadDir(state)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != ledgerFileName {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("state directory holds %v, want only %s", names, ledgerFileName)
	}
}

func TestLedgerReportsAMissingStateDirectoryAsCreated(t *testing.T) {
	root := t.TempDir()
	state := filepath.Join(t.TempDir(), "nested", "state")
	if _, err := openLedger(state, root); err != nil {
		t.Fatalf("openLedger: %v", err)
	}
	info, err := os.Stat(state)
	if err != nil {
		t.Fatalf("the state directory was not created: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", state)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		t.Fatalf("state directory mode = %#o, want 0700", perm)
	}
	if _, err := os.Stat(filepath.Join(state, ledgerFileName)); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			t.Fatal("the ledger file was not written")
		}
		t.Fatalf("Stat: %v", err)
	}
}
