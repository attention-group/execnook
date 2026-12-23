package executionlog

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// LostRange names a contiguous byte range of one stream whose output is gone
// and can no longer be recovered. Bytes is 0 when the lost length is unknown
// (for example when the worker disappeared while output was in flight).
type LostRange struct {
	Stream Stream    `json:"stream"`
	Offset int64     `json:"offset"`
	Bytes  int64     `json:"bytes"`
	Reason GapReason `json:"reason"`
}

// RecoveryReport describes what recovering one execution's spool changed.
//
// LostSequences lists every sequence number between the lowest and highest
// persisted chunk that has no valid chunk on disk (a torn file is removed and
// counted as lost). UnattributedSequences is the subset that could not be tied
// to a stream byte range, so no gap marker was written for it; the control
// plane can still surface it as a log-integrity failure. Annotated lists the
// gap markers that were written.
type RecoveryReport struct {
	ExecutionID           string      `json:"execution_id"`
	CorruptEntriesRemoved []string    `json:"corrupt_entries_removed,omitempty"`
	TempFilesRemoved      int         `json:"temp_files_removed"`
	LostSequences         []uint64    `json:"lost_sequences,omitempty"`
	UnattributedSequences []uint64    `json:"unattributed_sequences,omitempty"`
	Annotated             []LostRange `json:"annotated,omitempty"`
	GapChunksWritten      int         `json:"gap_chunks_written"`
	GapBytesAnnotated     int64       `json:"gap_bytes_annotated"`
}

// OpenSpoolRecovering opens the spool like OpenSpool but tolerates corrupt or
// torn chunk entries so a node can start after a crash, disk fault or an
// interrupted rotation. Temporary files and unreadable entries are removed;
// every execution directory is then scanned for lost segments and missing
// sequence numbers, and lost segments are annotated with gap markers using
// reason (GapRetentionGap when empty). Existing gap markers make the scan
// idempotent: running it again writes nothing.
//
// An execution directory whose entries are valid after recovery keeps its
// chunks; bytes rejected by the spool cap abort the call with ErrSpoolFull
// after the reports collected so far are returned.
func OpenSpoolRecovering(dir string, maxBytes int64, reason GapReason) (*Spool, []RecoveryReport, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, nil, fmt.Errorf("%w: empty spool directory", ErrInvalidLimits)
	}
	if maxBytes <= 0 {
		return nil, nil, fmt.Errorf("%w: spool bytes %d must be positive", ErrInvalidLimits, maxBytes)
	}
	if reason == "" {
		reason = GapRetentionGap
	}
	if !ValidGapReason(reason) {
		return nil, nil, fmt.Errorf("%w: gap reason %q", ErrInvalidChunk, reason)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("executionlog: resolve spool directory: %w", err)
	}
	if err := os.MkdirAll(abs, 0o700); err != nil {
		return nil, nil, fmt.Errorf("executionlog: create spool directory: %w", err)
	}
	entries, err := os.ReadDir(abs)
	if err != nil {
		return nil, nil, fmt.Errorf("executionlog: read spool directory: %w", err)
	}
	s := &Spool{dir: abs, maxBytes: maxBytes}
	var executionIDs []string
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || !ValidExecutionID(name) {
			return nil, nil, fmt.Errorf("%w: invalid entry %q in spool root", ErrCorruptSpool, name)
		}
		executionIDs = append(executionIDs, name)
		files, err := os.ReadDir(filepath.Join(abs, name))
		if err != nil {
			return nil, nil, fmt.Errorf("executionlog: read spool directory %s: %w", name, err)
		}
		for _, f := range files {
			if f.IsDir() {
				return nil, nil, fmt.Errorf("%w: unexpected directory %q in execution %q", ErrCorruptSpool, f.Name(), name)
			}
			if strings.HasPrefix(f.Name(), ".tmp-") {
				// Removed by the recovery pass and never part of the accounted
				// chunk bytes.
				continue
			}
			info, err := f.Info()
			if err != nil {
				return nil, nil, fmt.Errorf("executionlog: stat spool entry %s/%s: %w", name, f.Name(), err)
			}
			s.used += info.Size()
		}
	}
	sort.Strings(executionIDs)
	reports := make([]RecoveryReport, 0, len(executionIDs))
	for _, executionID := range executionIDs {
		rep, err := s.Recover(executionID, reason)
		reports = append(reports, rep)
		if err != nil {
			return nil, reports, err
		}
	}
	if s.used > maxBytes {
		return nil, reports, fmt.Errorf("%w: spool holds %d bytes above cap %d", ErrCorruptSpool, s.used, maxBytes)
	}
	return s, reports, nil
}

// Recover scans one execution's spool for lost segments and annotates them
// with gap markers. It is safe to run repeatedly: already annotated ranges
// are not marked twice.
//
// Two kinds of loss are detected from the spool alone:
//
//   - payload holes: the chunks of a stream cover offsets 0..a and b.. while
//     nothing covers [a,b), for example because the spool was full while
//     recording or because a chunk file disappeared. The hole becomes a gap
//     marker carrying the exact missing range.
//   - unreadable entries: a torn or edited chunk file is removed and counted
//     as lost. When its stream can be derived from the file name and no payload
//     hole already covers it (for example the lost chunk was the tail of its
//     stream), one gap marker with unknown length is written at the end of that
//     stream.
//
// Missing sequence numbers without any byte-range evidence cannot be tied to a
// stream; they are reported in UnattributedSequences instead of being guessed.
// reason selects the marker reason (GapRetentionGap when empty); a node that
// restarts after lost output can pass GapWorkerLost, and a caller flushing a
// recorder that closed with pending spool-full gaps passes
// GapStorageUnavailable.
func (s *Spool) Recover(executionID string, reason GapReason) (RecoveryReport, error) {
	if !ValidExecutionID(executionID) {
		return RecoveryReport{}, fmt.Errorf("%w: %q", ErrInvalidExecution, executionID)
	}
	if reason == "" {
		reason = GapRetentionGap
	}
	if !ValidGapReason(reason) {
		return RecoveryReport{}, fmt.Errorf("%w: gap reason %q", ErrInvalidChunk, reason)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recoverLocked(executionID, reason)
}

type corruptChunk struct {
	seq    uint64
	stream Stream
}

func (s *Spool) recoverLocked(executionID string, reason GapReason) (RecoveryReport, error) {
	rep := RecoveryReport{ExecutionID: executionID}
	dir := s.execDir(executionID)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return rep, nil
	}
	if err != nil {
		return rep, fmt.Errorf("executionlog: read execution spool: %w", err)
	}
	var chunks []Chunk
	var corrupt []corruptChunk
	removedFromDir := false
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(dir, name)
		if strings.HasPrefix(name, ".tmp-") {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return rep, fmt.Errorf("executionlog: remove stale temp file: %w", err)
			}
			rep.TempFilesRemoved++
			removedFromDir = true
			continue
		}
		if entry.IsDir() || !strings.HasSuffix(name, chunkFileSuffix) {
			return rep, fmt.Errorf("%w: unexpected entry %q in execution %q", ErrCorruptSpool, name, executionID)
		}
		info, err := entry.Info()
		if err != nil {
			return rep, fmt.Errorf("executionlog: stat spool entry %s/%s: %w", executionID, name, err)
		}
		seq, stream, nameErr := parseChunkFileName(name)
		raw, readErr := os.ReadFile(path)
		valid := false
		var c Chunk
		if nameErr == nil && readErr == nil {
			c, err = decodeChunk(raw)
			valid = err == nil && c.Seq == seq && c.Stream == stream
		}
		if valid {
			chunks = append(chunks, c)
			continue
		}
		// Torn, edited or misnamed entry: the output it held cannot be
		// trusted, so remove it and record the loss.
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return rep, fmt.Errorf("executionlog: remove corrupt spool entry: %w", err)
		}
		s.used -= info.Size()
		if s.used < 0 {
			s.used = 0
		}
		removedFromDir = true
		rep.CorruptEntriesRemoved = append(rep.CorruptEntriesRemoved, name)
		if nameErr == nil {
			corrupt = append(corrupt, corruptChunk{seq: seq, stream: stream})
		}
	}
	if removedFromDir {
		if err := syncDir(dir); err != nil {
			return rep, err
		}
	}
	sort.Slice(chunks, func(i, j int) bool { return chunks[i].Seq < chunks[j].Seq })

	// Sequence accounting: a missing number between the lowest and highest
	// persisted chunk is a lost chunk. Missing numbers below the lowest chunk
	// are indistinguishable from chunks a flush already removed.
	seen := map[uint64]bool{}
	var minSeq, maxSeq uint64
	for i, c := range chunks {
		seen[c.Seq] = true
		if i == 0 || c.Seq < minSeq {
			minSeq = c.Seq
		}
		if c.Seq > maxSeq {
			maxSeq = c.Seq
		}
	}
	for _, cf := range corrupt {
		seen[cf.seq] = true
		if minSeq == 0 || cf.seq < minSeq {
			minSeq = cf.seq
		}
		if cf.seq > maxSeq {
			maxSeq = cf.seq
		}
	}
	if minSeq == 0 {
		return rep, nil
	}

	existingGaps := map[Stream][]Chunk{}
	dataByStream := map[Stream][]Chunk{}
	for _, c := range chunks {
		switch c.Kind {
		case ChunkData:
			dataByStream[c.Stream] = append(dataByStream[c.Stream], c)
		case ChunkGap:
			existingGaps[c.Stream] = append(existingGaps[c.Stream], c)
		}
	}

	type hole struct {
		stream         Stream
		start, end     int64
		fromSeq, toSeq uint64
	}
	var holes []hole
	seqsExplained := map[uint64]bool{}
	var observed []uint64
	for s := minSeq; s <= maxSeq; s++ {
		if !seen[s] {
			observed = append(observed, s)
		}
	}
	rep.LostSequences = append(rep.LostSequences, observed...)
	for _, cf := range corrupt {
		// A corrupt entry is lost output even though its number is "seen".
		rep.LostSequences = append(rep.LostSequences, cf.seq)
	}
	sort.Slice(rep.LostSequences, func(i, j int) bool { return rep.LostSequences[i] < rep.LostSequences[j] })

	for _, stream := range []Stream{StreamStdout, StreamStderr} {
		ds := dataByStream[stream]
		for i := 1; i < len(ds); i++ {
			prevEnd := ds[i-1].Offset + int64(len(ds[i-1].Data))
			if ds[i].Offset < prevEnd {
				return rep, fmt.Errorf("%w: overlapping chunks in execution %q stream %s", ErrCorruptSpool, executionID, stream)
			}
			if ds[i].Offset <= prevEnd {
				continue
			}
			for s := ds[i-1].Seq + 1; s < ds[i].Seq; s++ {
				seqsExplained[s] = true
			}
			covered := false
			for _, g := range existingGaps[stream] {
				if g.DroppedBytes > 0 && g.Offset <= prevEnd && g.Offset+g.DroppedBytes >= ds[i].Offset {
					covered = true
					break
				}
			}
			if covered {
				for s := ds[i-1].Seq + 1; s < ds[i].Seq; s++ {
					seqsExplained[s] = true
				}
				continue
			}
			holes = append(holes, hole{stream: stream, start: prevEnd, end: ds[i].Offset, fromSeq: ds[i-1].Seq, toSeq: ds[i].Seq})
		}
	}

	// Corrupt entries whose stream is known but that no payload hole covers,
	// for example a torn tail chunk, become one unknown-length gap per stream
	// at the stream's recovered end.
	type tailLoss struct {
		stream Stream
		offset int64
	}
	var tails []tailLoss
	for _, stream := range []Stream{StreamStdout, StreamStderr} {
		var end int64
		for _, c := range dataByStream[stream] {
			if e := c.Offset + int64(len(c.Data)); e > end {
				end = e
			}
		}
		for _, g := range existingGaps[stream] {
			if e := g.Offset + g.DroppedBytes; e > end {
				end = e
			}
		}
		any := false
		for _, cf := range corrupt {
			if cf.stream != stream {
				continue
			}
			covered := false
			for _, h := range holes {
				if h.stream == stream && h.fromSeq < cf.seq && cf.seq < h.toSeq {
					covered = true
					break
				}
			}
			if covered {
				// The payload hole around this entry already names the loss.
				continue
			}
			any = true
		}
		if any {
			tails = append(tails, tailLoss{stream: stream, offset: end})
		}
	}

	nextSeq := maxSeq
	writeGap := func(stream Stream, offset, bytes int64) error {
		nextSeq++
		marker, err := NewGapChunk(nextSeq, stream, offset, bytes, reason)
		if err != nil {
			return err
		}
		encoded, err := encodeChunk(marker)
		if err != nil {
			return err
		}
		added, err := s.appendLocked(executionID, encoded, marker)
		if err != nil {
			return err
		}
		_ = added
		rep.GapChunksWritten++
		rep.GapBytesAnnotated += bytes
		rep.Annotated = append(rep.Annotated, LostRange{Stream: stream, Offset: offset, Bytes: bytes, Reason: reason})
		return nil
	}
	for _, h := range holes {
		if err := writeGap(h.stream, h.start, h.end-h.start); err != nil {
			return rep, err
		}
		for s := h.fromSeq + 1; s < h.toSeq; s++ {
			seqsExplained[s] = true
		}
	}
	for _, t := range tails {
		if err := writeGap(t.stream, t.offset, 0); err != nil {
			return rep, err
		}
		for _, cf := range corrupt {
			if cf.stream == t.stream {
				seqsExplained[cf.seq] = true
			}
		}
	}
	for _, cf := range corrupt {
		if !seqsExplained[cf.seq] {
			rep.UnattributedSequences = append(rep.UnattributedSequences, cf.seq)
		}
	}
	for _, s := range observed {
		if !seqsExplained[s] {
			rep.UnattributedSequences = append(rep.UnattributedSequences, s)
		}
	}
	sort.Slice(rep.UnattributedSequences, func(i, j int) bool {
		return rep.UnattributedSequences[i] < rep.UnattributedSequences[j]
	})
	sort.Slice(rep.LostSequences, func(i, j int) bool { return rep.LostSequences[i] < rep.LostSequences[j] })
	return rep, nil
}

// RotationReport describes what one spool rotation pass evicted and which
// lost ranges it annotated.
type RotationReport struct {
	ExecutionID       string      `json:"execution_id"`
	EvictedChunks     int         `json:"evicted_chunks"`
	EvictedBytes      int64       `json:"evicted_bytes"`
	GapChunksWritten  int         `json:"gap_chunks_written"`
	GapBytesAnnotated int64       `json:"gap_bytes_annotated"`
	RemainingChunks   int         `json:"remaining_chunks"`
	RemainingBytes    int64       `json:"remaining_bytes"`
	Lost              []LostRange `json:"lost,omitempty"`
}

// Rotate reclaims spool space for one execution: it evicts the oldest data
// chunks until the execution's remaining spool bytes fit within keepBytes
// (capped at the spool's hard limit) and annotates every evicted range with a
// GapRetentionGap marker so the lost segments stay visible instead of silently
// disappearing. Markers are never evicted. Evicting a chunk that cannot reduce
// the total once its marker is accounted for is skipped.
//
// keepBytes below the size of the markers that describe the evicted ranges is
// best effort: all data chunks are evicted and the remaining markers still
// count toward the spool cap.
func (s *Spool) Rotate(executionID string, keepBytes int64) (RotationReport, error) {
	if !ValidExecutionID(executionID) {
		return RotationReport{}, fmt.Errorf("%w: %q", ErrInvalidExecution, executionID)
	}
	if keepBytes < 0 {
		return RotationReport{}, fmt.Errorf("%w: keep bytes %d must not be negative", ErrInvalidLimits, keepBytes)
	}
	rep := RotationReport{ExecutionID: executionID}
	s.mu.Lock()
	defer s.mu.Unlock()
	chunks, err := s.List(executionID)
	if err != nil {
		return rep, err
	}
	if len(chunks) == 0 {
		return rep, nil
	}
	target := keepBytes
	if target > s.maxBytes {
		target = s.maxBytes
	}
	dir := s.execDir(executionID)
	sizes := make(map[uint64]int64, len(chunks))
	var total int64
	for _, c := range chunks {
		info, err := os.Stat(filepath.Join(dir, chunkFileName(c.Seq, c.Stream)))
		if err != nil {
			return rep, fmt.Errorf("executionlog: stat spool chunk for rotation: %w", err)
		}
		sizes[c.Seq] = info.Size()
		total += info.Size()
	}
	if total <= target {
		rep.RemainingChunks = len(chunks)
		rep.RemainingBytes = total
		return rep, nil
	}
	type lostAcc struct {
		offset int64
		bytes  int64
	}
	accs := map[Stream]*lostAcc{}
	nextSeq := chunks[len(chunks)-1].Seq
	markerBytes := func() int64 {
		var n int64
		seq := nextSeq
		for _, stream := range []Stream{StreamStdout, StreamStderr} {
			acc := accs[stream]
			if acc == nil {
				continue
			}
			seq++
			m, err := NewGapChunk(seq, stream, acc.offset, acc.bytes, GapRetentionGap)
			if err != nil {
				continue
			}
			encoded, err := encodeChunk(m)
			if err != nil {
				continue
			}
			n += int64(len(encoded))
		}
		return n
	}
	var evicted []Chunk
	var freed int64
	for _, c := range chunks {
		if c.Kind != ChunkData {
			continue
		}
		if total-freed+markerBytes() <= target {
			break
		}
		// Tentatively evict.
		before := total - freed + markerBytes()
		old := accs[c.Stream]
		var oldCopy lostAcc
		hadOld := old != nil
		if hadOld {
			oldCopy = *old
		}
		if !hadOld {
			accs[c.Stream] = &lostAcc{offset: c.Offset, bytes: int64(len(c.Data))}
		} else {
			old.bytes = c.Offset + int64(len(c.Data)) - old.offset
		}
		after := total - (freed + sizes[c.Seq]) + markerBytes()
		if after >= before {
			// Evicting this chunk does not reduce the footprint.
			if hadOld {
				*accs[c.Stream] = oldCopy
			} else {
				delete(accs, c.Stream)
			}
			continue
		}
		freed += sizes[c.Seq]
		evicted = append(evicted, c)
	}
	if len(evicted) == 0 {
		rep.RemainingChunks = len(chunks)
		rep.RemainingBytes = total
		return rep, nil
	}
	for _, c := range evicted {
		if err := os.Remove(filepath.Join(dir, chunkFileName(c.Seq, c.Stream))); err != nil && !errors.Is(err, os.ErrNotExist) {
			return rep, fmt.Errorf("executionlog: evict spool chunk: %w", err)
		}
		s.used -= sizes[c.Seq]
		if s.used < 0 {
			s.used = 0
		}
		rep.EvictedChunks++
		rep.EvictedBytes += sizes[c.Seq]
		if err := syncDir(dir); err != nil {
			return rep, err
		}
	}
	written := int64(0)
	for _, stream := range []Stream{StreamStdout, StreamStderr} {
		acc := accs[stream]
		if acc == nil {
			continue
		}
		nextSeq++
		marker, err := NewGapChunk(nextSeq, stream, acc.offset, acc.bytes, GapRetentionGap)
		if err != nil {
			return rep, err
		}
		encoded, err := encodeChunk(marker)
		if err != nil {
			return rep, err
		}
		added, err := s.appendLocked(executionID, encoded, marker)
		if err != nil {
			return rep, err
		}
		written += added
		rep.GapChunksWritten++
		rep.GapBytesAnnotated += acc.bytes
		rep.Lost = append(rep.Lost, LostRange{Stream: stream, Offset: acc.offset, Bytes: acc.bytes, Reason: GapRetentionGap})
	}
	rep.RemainingChunks = len(chunks) - len(evicted) + rep.GapChunksWritten
	rep.RemainingBytes = total - freed + written
	return rep, nil
}
