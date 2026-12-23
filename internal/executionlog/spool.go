package executionlog

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Spool is the bounded node-local store that holds log chunks until the object
// store has accepted them. One directory per execution holds one file per
// chunk, named "<seq>-<stream>.chunk" with a zero-padded sequence so directory
// order matches sequence order.
//
// The cap counts the exact bytes of the encoded chunk files on disk, including
// markers, so the spool's disk footprint cannot exceed maxBytes because of
// record overhead. A chunk that does not fit is rejected with ErrSpoolFull and
// nothing partial is left behind.
type Spool struct {
	dir      string
	maxBytes int64

	mu   sync.Mutex
	used int64
}

const chunkFileSuffix = ".chunk"

// OpenSpool opens or creates the spool directory and recovers its usage from
// the files already present. Temporary files left by an interrupted write are
// removed (they were never acknowledged). Existing chunk files are decoded and
// validated so a torn or edited entry is reported instead of counted.
func OpenSpool(dir string, maxBytes int64) (*Spool, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("%w: empty spool directory", ErrInvalidLimits)
	}
	if maxBytes <= 0 {
		return nil, fmt.Errorf("%w: spool bytes %d must be positive", ErrInvalidLimits, maxBytes)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("executionlog: resolve spool directory: %w", err)
	}
	if err := os.MkdirAll(abs, 0o700); err != nil {
		return nil, fmt.Errorf("executionlog: create spool directory: %w", err)
	}
	entries, err := os.ReadDir(abs)
	if err != nil {
		return nil, fmt.Errorf("executionlog: read spool directory: %w", err)
	}
	var used int64
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() {
			return nil, fmt.Errorf("%w: unexpected file %q in spool root", ErrCorruptSpool, name)
		}
		if !ValidExecutionID(name) {
			return nil, fmt.Errorf("%w: invalid execution directory %q", ErrCorruptSpool, name)
		}
		execDir := filepath.Join(abs, name)
		files, err := os.ReadDir(execDir)
		if err != nil {
			return nil, fmt.Errorf("executionlog: read spool directory %s: %w", name, err)
		}
		for _, f := range files {
			fname := f.Name()
			path := filepath.Join(execDir, fname)
			if strings.HasPrefix(fname, ".tmp-") {
				// Never acknowledged: safe to drop on recovery.
				if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
					return nil, fmt.Errorf("executionlog: remove stale temp file: %w", err)
				}
				continue
			}
			if f.IsDir() || !strings.HasSuffix(fname, chunkFileSuffix) {
				return nil, fmt.Errorf("%w: unexpected entry %q in execution %q", ErrCorruptSpool, fname, name)
			}
			info, err := f.Info()
			if err != nil {
				return nil, fmt.Errorf("executionlog: stat spool entry %s/%s: %w", name, fname, err)
			}
			b, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("executionlog: read spool entry %s/%s: %w", name, fname, err)
			}
			c, err := decodeChunk(b)
			if err != nil {
				return nil, fmt.Errorf("%w: %s: %v", ErrCorruptSpool, filepath.Join(name, fname), err)
			}
			if want := chunkFileName(c.Seq, c.Stream); want != fname {
				return nil, fmt.Errorf("%w: entry %q holds seq %d stream %s", ErrCorruptSpool, fname, c.Seq, c.Stream)
			}
			if info.Size() != int64(len(b)) {
				return nil, fmt.Errorf("executionlog: spool entry %s/%s changed size while reading", name, fname)
			}
			used += int64(len(b))
		}
	}
	if used > maxBytes {
		return nil, fmt.Errorf("%w: spool holds %d bytes above cap %d", ErrCorruptSpool, used, maxBytes)
	}
	return &Spool{dir: abs, maxBytes: maxBytes, used: used}, nil
}

// Dir returns the spool root directory.
func (s *Spool) Dir() string { return s.dir }

// MaxBytes returns the hard cap of the spool in bytes.
func (s *Spool) MaxBytes() int64 { return s.maxBytes }

// UsedBytes returns the current encoded size of all spooled chunks.
func (s *Spool) UsedBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.used
}

func chunkFileName(seq uint64, stream Stream) string {
	return fmt.Sprintf("%012d-%s%s", seq, stream, chunkFileSuffix)
}

func (s *Spool) execDir(executionID string) string {
	return filepath.Join(s.dir, executionID)
}

// Append durably stores one chunk for an execution. The sequence number is
// immutable: if any chunk already exists at that number Append returns
// ErrChunkExists, even when the payload is identical. The file is written to a
// temporary name, flushed, renamed into place, its directory flushed, and read
// back before success is reported.
//
// On success the returned count is the number of spool bytes the chunk
// occupies. ErrSpoolFull means the hard cap would be exceeded; nothing is
// written in that case.
func (s *Spool) Append(executionID string, c Chunk) (int64, error) {
	if !ValidExecutionID(executionID) {
		return 0, fmt.Errorf("%w: %q", ErrInvalidExecution, executionID)
	}
	b, err := encodeChunk(c)
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendLocked(executionID, b, c)
}

// appendLocked writes one encoded chunk while the caller holds s.mu.
func (s *Spool) appendLocked(executionID string, b []byte, c Chunk) (int64, error) {
	dir := s.execDir(executionID)
	finalPath := filepath.Join(dir, chunkFileName(c.Seq, c.Stream))
	if _, err := os.Stat(finalPath); err == nil {
		return 0, fmt.Errorf("%w: %s seq %d", ErrChunkExists, executionID, c.Seq)
	} else if !errors.Is(err, os.ErrNotExist) {
		return 0, fmt.Errorf("executionlog: stat chunk: %w", err)
	}
	if s.used+int64(len(b)) > s.maxBytes {
		return 0, fmt.Errorf("%w: need %d bytes, %d of %d remain", ErrSpoolFull, len(b), s.maxBytes-s.used, s.maxBytes)
	}
	createdDir, err := ensureDir(dir)
	if err != nil {
		return 0, err
	}
	added := int64(len(b))
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return 0, fmt.Errorf("executionlog: create temp chunk: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if _, err := tmp.Write(b); err != nil {
		cleanup()
		return 0, fmt.Errorf("executionlog: write chunk: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return 0, fmt.Errorf("executionlog: sync chunk: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return 0, fmt.Errorf("executionlog: close chunk: %w", err)
	}
	if err := os.Rename(tmpName, finalPath); err != nil {
		_ = os.Remove(tmpName)
		return 0, fmt.Errorf("executionlog: publish chunk: %w", err)
	}
	if err := syncDir(dir); err != nil {
		_ = os.Remove(finalPath)
		return 0, err
	}
	if createdDir {
		if err := syncDir(s.dir); err != nil {
			_ = os.Remove(finalPath)
			return 0, err
		}
	}
	got, err := os.ReadFile(finalPath)
	if err != nil {
		_ = os.Remove(finalPath)
		return 0, fmt.Errorf("executionlog: read back chunk: %w", err)
	}
	if !bytes.Equal(got, b) {
		_ = os.Remove(finalPath)
		return 0, fmt.Errorf("%w: read-back of %s differs from written bytes", ErrCorruptSpool, finalPath)
	}
	s.used += added
	return added, nil
}

// List returns the spooled chunks of one execution in ascending sequence
// order. A missing execution directory is an empty list, not an error. Files
// are decoded and digest-verified on every read.
func (s *Spool) List(executionID string) ([]Chunk, error) {
	if !ValidExecutionID(executionID) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidExecution, executionID)
	}
	dir := s.execDir(executionID)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("executionlog: read execution spool: %w", err)
	}
	chunks := make([]Chunk, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".tmp-") {
			continue
		}
		if entry.IsDir() || !strings.HasSuffix(name, chunkFileSuffix) {
			return nil, fmt.Errorf("%w: unexpected entry %q in execution %q", ErrCorruptSpool, name, executionID)
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("executionlog: read spool entry: %w", err)
		}
		c, err := decodeChunk(b)
		if err != nil {
			return nil, fmt.Errorf("%w: %s/%s: %v", ErrCorruptSpool, executionID, name, err)
		}
		if want := chunkFileName(c.Seq, c.Stream); want != name {
			return nil, fmt.Errorf("%w: entry %q holds seq %d stream %s", ErrCorruptSpool, name, c.Seq, c.Stream)
		}
		chunks = append(chunks, c)
	}
	sort.Slice(chunks, func(i, j int) bool { return chunks[i].Seq < chunks[j].Seq })
	for i := 1; i < len(chunks); i++ {
		if chunks[i].Seq == chunks[i-1].Seq {
			return nil, fmt.Errorf("%w: duplicate sequence %d in %s", ErrCorruptSpool, chunks[i].Seq, executionID)
		}
	}
	return chunks, nil
}

// Remove deletes one spooled chunk after the object store accepted it. The
// execution directory is removed once it is empty. Removing a missing chunk is
// not an error.
func (s *Spool) Remove(executionID string, seq uint64, stream Stream) error {
	if !ValidExecutionID(executionID) {
		return fmt.Errorf("%w: %q", ErrInvalidExecution, executionID)
	}
	if seq == 0 || !ValidStream(stream) {
		return fmt.Errorf("%w: seq %d stream %q", ErrInvalidChunk, seq, stream)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.removeLocked(executionID, seq, stream)
}

// removeLocked deletes one spooled chunk while the caller holds s.mu.
func (s *Spool) removeLocked(executionID string, seq uint64, stream Stream) error {
	dir := s.execDir(executionID)
	path := filepath.Join(dir, chunkFileName(seq, stream))
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("executionlog: stat chunk for removal: %w", err)
	}
	if info.Size() < 0 || info.Size() > s.used {
		return fmt.Errorf("%w: spool accounting mismatch for %s", ErrCorruptSpool, path)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("executionlog: remove uploaded chunk: %w", err)
	}
	s.used -= info.Size()
	if err := syncDir(dir); err != nil {
		return err
	}
	if err := os.Remove(dir); err == nil {
		_ = syncDir(s.dir)
	} else if !errors.Is(err, os.ErrNotExist) {
		// Non-empty directory is expected while more chunks remain; any other
		// error is ignored here because the chunk itself was removed.
		var pathErr *os.PathError
		if !errors.As(err, &pathErr) {
			return fmt.Errorf("executionlog: tidy execution spool: %w", err)
		}
	}
	return nil
}

func ensureDir(dir string) (bool, error) {
	if _, err := os.Stat(dir); err == nil {
		return false, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("executionlog: stat spool directory: %w", err)
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		if errors.Is(err, os.ErrExist) {
			return false, nil
		}
		return false, fmt.Errorf("executionlog: create execution spool: %w", err)
	}
	return true, nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("executionlog: open directory for sync: %w", err)
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("executionlog: sync directory: %w", err)
	}
	return nil
}

// parseChunkFileName is used by tests and diagnostics to recover the sequence
// and stream from a spool entry name.
func parseChunkFileName(name string) (uint64, Stream, error) {
	base := strings.TrimSuffix(name, chunkFileSuffix)
	if base == name {
		return 0, "", fmt.Errorf("%w: %q is not a chunk file", ErrCorruptSpool, name)
	}
	parts := strings.SplitN(base, "-", 2)
	if len(parts) != 2 {
		return 0, "", fmt.Errorf("%w: %q", ErrCorruptSpool, name)
	}
	seq, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil || seq == 0 {
		return 0, "", fmt.Errorf("%w: %q has invalid sequence", ErrCorruptSpool, name)
	}
	stream := Stream(parts[1])
	if !ValidStream(stream) {
		return 0, "", fmt.Errorf("%w: %q has invalid stream", ErrCorruptSpool, name)
	}
	return seq, stream, nil
}
