package workspace

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// The ledger is the node's durable record of which XFS project belongs to which
// sandbox. It exists because a project ID is not derivable from a sandbox ID:
// IDs are handed out by the volume and must survive a worker restart, otherwise
// a retried create would attach a second project to the same directory and
// leave the first one's limits accounted to nothing.
//
// It also carries the next ID to hand out, and that counter is written before
// the ID is used. An ID is therefore never reused, not even after a crash
// between setting the limits and recording the allocation: a reused ID would
// merge a dead probe's accounting into a live workspace and enforce whichever
// limit was set last.
const (
	ledgerVersion  = 1
	ledgerFileName = "workspaces.json"
	ledgerTempGlob = ".workspaces.json.*"
	ledgerFilePerm = os.FileMode(0o600)
	ledgerDirPerm  = os.FileMode(0o700)
)

// ErrVolumeChanged means the ledger was written for a different workspace
// volume than the one it is being opened against. It is a refusal, not a
// warning: attaching a sandbox's limits to another volume's project IDs would
// silently enforce nothing.
var ErrVolumeChanged = errors.New("workspace: the ledger was written for a different volume")

// ledgerProject is one recorded allocation.
type ledgerProject struct {
	ProjectID uint32    `json:"project_id"`
	Path      string    `json:"path"`
	Bytes     int64     `json:"bytes"`
	Inodes    int64     `json:"inodes"`
	CreatedAt time.Time `json:"created_at"`
}

// quota is the limit the entry records.
func (p ledgerProject) quota() Quota {
	return Quota{Bytes: p.Bytes, Inodes: p.Inodes}
}

// ledgerDocument is the file format. It is versioned because the file outlives
// a release: a downgraded worker may meet a file a newer one wrote.
type ledgerDocument struct {
	Version       int                      `json:"version"`
	Root          string                   `json:"root"`
	NextProjectID uint32                   `json:"next_project_id"`
	Projects      map[string]ledgerProject `json:"projects"`
}

// ledger is the in-memory view of the document. The Provisioner serialises
// access to it, so it has no lock of its own.
type ledger struct {
	dir  string
	path string
	doc  ledgerDocument
}

// openLedger reads the ledger in dir, or starts one for root. The directory is
// the node's own state and must not live on the volume it describes: a volume
// that is wiped or remounted must not take the record of its projects with it.
func openLedger(dir, root string) (*ledger, error) {
	if err := os.MkdirAll(dir, ledgerDirPerm); err != nil {
		return nil, fmt.Errorf("workspace: cannot create the ledger directory %s: %w", dir, err)
	}
	l := &ledger{dir: dir, path: filepath.Join(dir, ledgerFileName)}
	payload, err := os.ReadFile(l.path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("workspace: cannot read the ledger %s: %w", l.path, err)
		}
		// The first write records the volume and the first ID, so the file a
		// later process reads is never a guess.
		l.doc = ledgerDocument{
			Version:       ledgerVersion,
			Root:          root,
			NextProjectID: firstProjectID,
			Projects:      map[string]ledgerProject{},
		}
		if err := l.persist(); err != nil {
			return nil, err
		}
		return l, nil
	}
	if err := json.Unmarshal(payload, &l.doc); err != nil {
		return nil, fmt.Errorf("workspace: the ledger %s is not valid JSON: %w", l.path, err)
	}
	if err := l.validate(root); err != nil {
		return nil, err
	}
	return l, nil
}

// validate rejects a document this node cannot act on.
func (l *ledger) validate(root string) error {
	if l.doc.Version != ledgerVersion {
		return fmt.Errorf("workspace: ledger version %d is not supported", l.doc.Version)
	}
	if l.doc.Root != root {
		return fmt.Errorf("%w: ledger %s is for %q, this node's volume is %q",
			ErrVolumeChanged, l.path, l.doc.Root, root)
	}
	if l.doc.NextProjectID < firstProjectID || l.doc.NextProjectID > maxProjectID {
		return fmt.Errorf("workspace: ledger next project id %d is out of range", l.doc.NextProjectID)
	}
	if l.doc.Projects == nil {
		return errors.New("workspace: ledger has no project table")
	}
	for id, entry := range l.doc.Projects {
		if !sandboxIDPattern.MatchString(id) {
			return fmt.Errorf("workspace: ledger holds %q, which is not a usable sandbox id", id)
		}
		if entry.ProjectID < firstProjectID {
			return fmt.Errorf("workspace: ledger gives sandbox %s project id %d, below the reserved range",
				id, entry.ProjectID)
		}
		if entry.Path != filepath.Join(root, id) {
			return fmt.Errorf("workspace: ledger path %q for sandbox %s does not match its volume",
				entry.Path, id)
		}
		if err := entry.quota().validate(); err != nil {
			return fmt.Errorf("workspace: ledger quota for sandbox %s: %w", id, err)
		}
	}
	return nil
}

// lookup returns the allocation recorded for a sandbox.
func (l *ledger) lookup(sandboxID string) (ledgerProject, bool) {
	entry, ok := l.doc.Projects[sandboxID]
	return entry, ok
}

// reserveProjectID hands out the next project ID and makes the new counter
// durable before the caller uses the ID. A failure here leaves the ID unused
// and the counter unchanged on disk.
func (l *ledger) reserveProjectID() (uint32, error) {
	if l.doc.NextProjectID >= maxProjectID {
		return 0, errors.New("workspace: the volume has no project ids left")
	}
	id := l.doc.NextProjectID
	l.doc.NextProjectID = id + 1
	if err := l.persist(); err != nil {
		l.doc.NextProjectID = id
		return 0, err
	}
	return id, nil
}

// commit records an allocation and reads it back. Only a record that can be
// read again is reported as committed, because the next process to start will
// trust exactly this file.
func (l *ledger) commit(sandboxID string, entry ledgerProject) error {
	previous, existed := l.doc.Projects[sandboxID]
	l.doc.Projects[sandboxID] = entry
	if err := l.persist(); err != nil {
		if existed {
			l.doc.Projects[sandboxID] = previous
		} else {
			delete(l.doc.Projects, sandboxID)
		}
		return err
	}
	reloaded, err := loadDocument(l.path)
	if err != nil {
		return fmt.Errorf("workspace: the ledger is not readable after the write: %w", err)
	}
	stored, ok := reloaded.Projects[sandboxID]
	if !ok {
		return fmt.Errorf("workspace: the ledger lost the allocation of sandbox %s", sandboxID)
	}
	if stored.ProjectID != entry.ProjectID || stored.Bytes != entry.Bytes || stored.Inodes != entry.Inodes {
		return fmt.Errorf("workspace: the ledger does not read back the allocation of sandbox %s", sandboxID)
	}
	return nil
}

// forget removes an allocation and reads the file back to confirm the sandbox is
// gone from it. Dropping the record is the first step that makes a retried
// teardown look unreclaimable, so it is reported as done only when a fresh read
// agrees: the next process trusts exactly this file.
//
// Forgetting an unknown sandbox is not an error. A teardown that was interrupted
// after the record was removed has nothing left to do, and reporting "unknown"
// there would turn a finished reclaim into a failure.
func (l *ledger) forget(sandboxID string) error {
	entry, existed := l.doc.Projects[sandboxID]
	if !existed {
		return nil
	}
	delete(l.doc.Projects, sandboxID)
	if err := l.persist(); err != nil {
		l.doc.Projects[sandboxID] = entry
		return err
	}
	reloaded, err := loadDocument(l.path)
	if err != nil {
		return fmt.Errorf("workspace: the ledger is not readable after the release: %w", err)
	}
	if _, still := reloaded.Projects[sandboxID]; still {
		return fmt.Errorf("workspace: the ledger still records sandbox %s after the release", sandboxID)
	}
	return nil
}

// persist replaces the ledger file and flushes both the file and the directory
// entry, so the counter and the allocations survive a node crash.
func (l *ledger) persist() error {
	payload, err := json.Marshal(l.doc)
	if err != nil {
		return fmt.Errorf("workspace: cannot encode the ledger: %w", err)
	}
	temp, err := os.CreateTemp(l.dir, ledgerTempGlob)
	if err != nil {
		return fmt.Errorf("workspace: cannot create a temporary ledger: %w", err)
	}
	tempPath := temp.Name()
	cleanup := func() {
		temp.Close()
		os.Remove(tempPath)
	}
	if _, err := temp.Write(payload); err != nil {
		cleanup()
		return fmt.Errorf("workspace: cannot write the ledger: %w", err)
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("workspace: cannot flush the ledger: %w", err)
	}
	if err := temp.Close(); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("workspace: cannot close the ledger: %w", err)
	}
	if err := os.Chmod(tempPath, ledgerFilePerm); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("workspace: cannot restrict the ledger: %w", err)
	}
	if err := os.Rename(tempPath, l.path); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("workspace: cannot publish the ledger: %w", err)
	}
	return syncDir(l.dir)
}

// loadDocument reads a ledger file without touching the in-memory state.
func loadDocument(path string) (ledgerDocument, error) {
	payload, err := os.ReadFile(path)
	if err != nil {
		return ledgerDocument{}, err
	}
	var doc ledgerDocument
	if err := json.Unmarshal(payload, &doc); err != nil {
		return ledgerDocument{}, fmt.Errorf("workspace: %s is not valid JSON: %w", path, err)
	}
	return doc, nil
}

// syncDir flushes a directory entry change to disk.
func syncDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("workspace: cannot open %s to flush it: %w", dir, err)
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	if syncErr != nil {
		return fmt.Errorf("workspace: cannot flush %s: %w", dir, syncErr)
	}
	return closeErr
}
