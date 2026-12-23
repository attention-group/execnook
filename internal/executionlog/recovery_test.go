package executionlog

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// chunkFileSize returns the encoded size of a probe data chunk so a test can
// size the spool cap to an exact number of chunks.
func dataChunkSize(t *testing.T, seq uint64, stream Stream, offset int64, data string) int64 {
	t.Helper()
	c, err := NewDataChunk(seq, stream, offset, []byte(data))
	if err != nil {
		t.Fatalf("NewDataChunk: %v", err)
	}
	b, err := encodeChunk(c)
	if err != nil {
		t.Fatalf("encodeChunk: %v", err)
	}
	return int64(len(b))
}

func TestRecorderAnnotatesSpoolFullGaps(t *testing.T) {
	dir := t.TempDir()
	one := dataChunkSize(t, 1, StreamStdout, 0, "abcd")
	spool := mustSpool(t, dir, 2*one)
	r := mustRecorder(t, spool, "exe-gap", 4, 1<<20)

	writeAll(t, r, StreamStdout, "abcdefgh")
	writeAll(t, r, StreamStdout, "ijkl") // rejected: spool full, pending gap [8,12)
	writeAll(t, r, StreamStdout, "mnop") // rejected: pending gap extends to [8,16)
	sum := r.Summary()
	if sum.GapChunks != 0 || sum.PendingGapChunks != 1 || sum.UnmarkedGapBytes != 8 || sum.SpoolRejectedChunks != 2 {
		t.Fatalf("summary before space frees = %+v", sum)
	}

	// Freeing one chunk lets the pending gap marker be stored before the next
	// write is attempted, so the marker takes the next sequence number.
	if err := spool.Remove("exe-gap", 1, StreamStdout); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	writeAll(t, r, StreamStdout, "qrst")
	chunks := mustList(t, spool, "exe-gap")
	if len(chunks) != 2 {
		t.Fatalf("chunks after freed space = %+v, want data seq 2 and gap marker", chunks)
	}
	if chunks[0].Seq != 2 || chunks[0].Kind != ChunkData || chunks[0].Offset != 4 || string(chunks[0].Data) != "efgh" {
		t.Fatalf("remaining data chunk = %+v", chunks[0])
	}
	gap := chunks[1]
	if gap.Kind != ChunkGap || gap.Seq != 3 || gap.Stream != StreamStdout || gap.Offset != 8 ||
		gap.DroppedBytes != 8 || gap.Reason != GapStorageUnavailable || len(gap.Data) != 0 {
		t.Fatalf("gap marker = %+v", gap)
	}
	sum = r.Summary()
	if sum.GapChunks != 1 || sum.GapBytes != 8 {
		t.Fatalf("summary after materializing gap = %+v", sum)
	}
	// The new data chunk did not fit after the marker was stored.
	if sum.PendingGapChunks != 1 || sum.UnmarkedGapBytes != 4 {
		t.Fatalf("pending gap after rejected write = %+v", sum)
	}
	final := r.Close()
	if final.PendingGapChunks != 1 || final.UnmarkedGapBytes != 4 || final.GapChunks != 1 {
		t.Fatalf("close summary with spool still full = %+v", final)
	}
}

func TestRecorderCloseStoresDeferredGapAndTruncationMarkers(t *testing.T) {
	// Deferred truncation marker: the budget is exhausted and the marker did
	// not fit; freeing space before Close lets Close store it.
	t.Run("truncation", func(t *testing.T) {
		dir := t.TempDir()
		one := dataChunkSize(t, 1, StreamStdout, 0, "abcd")
		spool := mustSpool(t, dir, one)
		r := mustRecorder(t, spool, "exe-defer-trunc", 4, 4)
		writeAll(t, r, StreamStdout, "abcd")
		writeAll(t, r, StreamStdout, "ef")
		sum := r.Summary()
		if !sum.Truncated || sum.TruncatedAtSeq != 0 || sum.SpoolRejectedChunks != 1 {
			t.Fatalf("summary = %+v, want truncated without marker yet", sum)
		}
		if err := spool.Remove("exe-defer-trunc", 1, StreamStdout); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		final := r.Close()
		if !final.Truncated || final.TruncatedAtSeq != 2 {
			t.Fatalf("close summary = %+v, want marker at seq 2", final)
		}
		chunks := mustList(t, spool, "exe-defer-trunc")
		if len(chunks) != 1 || chunks[0].Kind != ChunkTruncated || chunks[0].Seq != 2 ||
			chunks[0].Offset != 4 || chunks[0].DroppedBytes != 2 || chunks[0].Stream != StreamStdout {
			t.Fatalf("chunks = %+v, want deferred truncation marker", chunks)
		}
	})

	// Deferred gap marker: Close retries the pending spool-full gap after
	// space was freed by a flush/removal.
	t.Run("gap", func(t *testing.T) {
		dir := t.TempDir()
		one := dataChunkSize(t, 1, StreamStdout, 0, "abcd")
		spool := mustSpool(t, dir, 2*one)
		r := mustRecorder(t, spool, "exe-defer-gap", 4, 1<<20)
		writeAll(t, r, StreamStdout, "abcdefgh")
		writeAll(t, r, StreamStdout, "ijkl")
		sum := r.Summary()
		if sum.PendingGapChunks != 1 || sum.UnmarkedGapBytes != 4 || sum.GapChunks != 0 {
			t.Fatalf("summary before freeing space = %+v", sum)
		}
		if err := spool.Remove("exe-defer-gap", 1, StreamStdout); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		final := r.Close()
		if final.PendingGapChunks != 0 || final.UnmarkedGapBytes != 0 || final.GapChunks != 1 || final.GapBytes != 4 {
			t.Fatalf("close summary = %+v", final)
		}
		chunks := mustList(t, spool, "exe-defer-gap")
		if len(chunks) != 2 {
			t.Fatalf("chunks = %+v, want data seq 2 and gap marker", chunks)
		}
		gap := chunks[1]
		if gap.Kind != ChunkGap || gap.Seq != 3 || gap.Offset != 8 || gap.DroppedBytes != 4 ||
			gap.Reason != GapStorageUnavailable {
			t.Fatalf("gap marker = %+v", gap)
		}
	})
}

func TestRecoverAnnotatesOffsetHoleAndMissingChunk(t *testing.T) {
	dir := t.TempDir()
	spool := mustSpool(t, dir, 1<<20)
	// Simulate recording that hit a full spool: chunk offsets jump from 4 to
	// 12 because the bytes in between were rejected and no marker was stored
	// before the process stopped.
	first, _ := NewDataChunk(1, StreamStdout, 0, []byte("abcd"))
	second, _ := NewDataChunk(2, StreamStdout, 12, []byte("wxyz"))
	if _, err := spool.Append("exe-hole", first); err != nil {
		t.Fatalf("Append first: %v", err)
	}
	if _, err := spool.Append("exe-hole", second); err != nil {
		t.Fatalf("Append second: %v", err)
	}

	rep, err := spool.Recover("exe-hole", GapStorageUnavailable)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if rep.GapChunksWritten != 1 || rep.GapBytesAnnotated != 8 || len(rep.Annotated) != 1 {
		t.Fatalf("report = %+v", rep)
	}
	if len(rep.LostSequences) != 0 || len(rep.UnattributedSequences) != 0 {
		t.Fatalf("unexpected lost sequences in report = %+v", rep)
	}
	if got := rep.Annotated[0]; got.Stream != StreamStdout || got.Offset != 4 || got.Bytes != 8 || got.Reason != GapStorageUnavailable {
		t.Fatalf("annotated range = %+v", got)
	}
	chunks := mustList(t, spool, "exe-hole")
	if len(chunks) != 3 {
		t.Fatalf("chunks after recovery = %+v", chunks)
	}
	gap := chunks[2]
	if gap.Kind != ChunkGap || gap.Seq != 3 || gap.Offset != 4 || gap.DroppedBytes != 8 {
		t.Fatalf("gap marker = %+v", gap)
	}

	// The scan is idempotent: a second pass writes nothing.
	again, err := spool.Recover("exe-hole", GapStorageUnavailable)
	if err != nil {
		t.Fatalf("second Recover: %v", err)
	}
	if again.GapChunksWritten != 0 {
		t.Fatalf("second pass wrote markers: %+v", again)
	}
	if got := mustList(t, spool, "exe-hole"); len(got) != 3 {
		t.Fatalf("second pass changed chunks: %+v", got)
	}

	// A chunk file lost from the middle: deleting the first data chunk turns
	// the hole start into the recovered stream start (the marker still covers
	// [4,12)); deleting the second data chunk leaves a pure sequence hole with
	// no byte evidence, which is reported rather than guessed.
	if err := os.Remove(filepath.Join(dir, "exe-hole", chunkFileName(2, StreamStdout))); err != nil {
		t.Fatalf("remove chunk: %v", err)
	}
	third, err := spool.Recover("exe-hole", "")
	if err != nil {
		t.Fatalf("Recover after losing a chunk: %v", err)
	}
	if len(third.LostSequences) != 1 || third.LostSequences[0] != 2 {
		t.Fatalf("lost sequences = %v, want [2]", third.LostSequences)
	}
	if len(third.UnattributedSequences) != 1 || third.UnattributedSequences[0] != 2 {
		t.Fatalf("unattributed = %v, want [2]", third.UnattributedSequences)
	}
	if third.GapChunksWritten != 0 {
		t.Fatalf("unexpected marker for unattributable loss: %+v", third)
	}
}

func TestOpenSpoolRecoveringRemovesTornEntryAndMarksTailGap(t *testing.T) {
	dir := t.TempDir()
	spool := mustSpool(t, dir, 1<<20)
	first, _ := NewDataChunk(1, StreamStdout, 0, []byte("abcd"))
	tail, _ := NewDataChunk(2, StreamStdout, 4, []byte("efgh"))
	if _, err := spool.Append("exe-torn", first); err != nil {
		t.Fatalf("Append first: %v", err)
	}
	if _, err := spool.Append("exe-torn", tail); err != nil {
		t.Fatalf("Append tail: %v", err)
	}
	// Tear the tail chunk and leave a temp file from an interrupted write.
	tailPath := filepath.Join(dir, "exe-torn", chunkFileName(2, StreamStdout))
	raw, err := os.ReadFile(tailPath)
	if err != nil {
		t.Fatalf("read tail chunk: %v", err)
	}
	if err := os.WriteFile(tailPath, raw[:len(raw)/2], 0o600); err != nil {
		t.Fatalf("tear tail chunk: %v", err)
	}
	// Opening strictly must still refuse the damaged spool.
	if _, err := OpenSpool(dir, 1<<20); !errors.Is(err, ErrCorruptSpool) {
		t.Fatalf("OpenSpool on torn spool = %v, want ErrCorruptSpool", err)
	}
	stale := filepath.Join(dir, "exe-torn", ".tmp-interrupted")
	if err := os.WriteFile(stale, []byte("partial"), 0o600); err != nil {
		t.Fatalf("write stale temp: %v", err)
	}

	reopened, reports, err := OpenSpoolRecovering(dir, 1<<20, GapWorkerLost)
	if err != nil {
		t.Fatalf("OpenSpoolRecovering: %v", err)
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale temp file not removed: %v", err)
	}
	if len(reports) != 1 {
		t.Fatalf("reports = %+v, want one execution", reports)
	}
	rep := reports[0]
	if len(rep.CorruptEntriesRemoved) != 1 || rep.CorruptEntriesRemoved[0] != chunkFileName(2, StreamStdout) {
		t.Fatalf("corrupt entries = %v", rep.CorruptEntriesRemoved)
	}
	if rep.TempFilesRemoved != 1 || len(rep.LostSequences) != 1 || rep.LostSequences[0] != 2 {
		t.Fatalf("report = %+v", rep)
	}
	if len(rep.UnattributedSequences) != 0 || rep.GapChunksWritten != 1 || rep.GapBytesAnnotated != 0 {
		t.Fatalf("report annotation = %+v", rep)
	}
	chunks := mustList(t, reopened, "exe-torn")
	if len(chunks) != 2 {
		t.Fatalf("chunks after recovery = %+v", chunks)
	}
	gap := chunks[1]
	if gap.Kind != ChunkGap || gap.Seq != 3 || gap.Stream != StreamStdout || gap.Offset != 4 ||
		gap.DroppedBytes != 0 || gap.Reason != GapWorkerLost {
		t.Fatalf("tail gap marker = %+v", gap)
	}
	var disk int64
	entries, err := os.ReadDir(filepath.Join(dir, "exe-torn"))
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatalf("stat: %v", err)
		}
		disk += info.Size()
	}
	if disk != reopened.UsedBytes() {
		t.Fatalf("disk bytes %d != accounted %d", disk, reopened.UsedBytes())
	}

	// Recovering the healthy spool again writes nothing new.
	_, reports, err = OpenSpoolRecovering(dir, 1<<20, GapWorkerLost)
	if err != nil {
		t.Fatalf("second OpenSpoolRecovering: %v", err)
	}
	if reports[0].GapChunksWritten != 0 {
		t.Fatalf("second recovery wrote markers: %+v", reports[0])
	}
}

func TestRotateEvictsOldestChunksAndAnnotatesLostRanges(t *testing.T) {
	dir := t.TempDir()
	spool := mustSpool(t, dir, 1<<20)
	r := mustRecorder(t, spool, "exe-rotate", 4, 1<<20)
	writeAll(t, r, StreamStdout, "abcdefgh") // seq 1,2 stdout
	writeAll(t, r, StreamStderr, "XY")       // seq 3 stderr
	writeAll(t, r, StreamStdout, "ijkl")     // seq 4 stdout
	r.Close()
	before := mustList(t, spool, "exe-rotate")
	if len(before) != 4 {
		t.Fatalf("fixture chunks = %+v", before)
	}
	total := spool.UsedBytes()

	// Keep 350 bytes: the oldest data chunks must be evicted and their lost
	// ranges annotated while the newest data chunk survives.
	rep, err := spool.Rotate("exe-rotate", 350)
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if rep.EvictedChunks == 0 || rep.GapChunksWritten == 0 || len(rep.Lost) == 0 {
		t.Fatalf("rotation report = %+v", rep)
	}
	if rep.RemainingBytes > 350 || spool.UsedBytes() > 350 {
		t.Fatalf("rotation left %d/%d bytes above target 350", rep.RemainingBytes, spool.UsedBytes())
	}
	if rep.EvictedBytes >= total {
		t.Fatalf("rotation evicted %d of %d bytes", rep.EvictedBytes, total)
	}
	after := mustList(t, spool, "exe-rotate")
	if len(after) != rep.RemainingChunks {
		t.Fatalf("remaining chunks %d != reported %d", len(after), rep.RemainingChunks)
	}
	// Evicted prefix covered stdout [0,8) and stderr [0,2).
	lostByStream := map[Stream]LostRange{}
	for _, l := range rep.Lost {
		lostByStream[l.Stream] = l
	}
	if l := lostByStream[StreamStdout]; l.Offset != 0 || l.Bytes != 8 || l.Reason != GapRetentionGap {
		t.Fatalf("stdout lost range = %+v", l)
	}
	if l := lostByStream[StreamStderr]; l.Offset != 0 || l.Bytes != 2 || l.Reason != GapRetentionGap {
		t.Fatalf("stderr lost range = %+v", l)
	}
	// The gap markers are the last chunks and carry the lost ranges.
	var gaps []Chunk
	for _, c := range after {
		if c.Kind == ChunkGap {
			gaps = append(gaps, c)
		}
	}
	if len(gaps) != rep.GapChunksWritten {
		t.Fatalf("gap markers in spool = %d, reported %d", len(gaps), rep.GapChunksWritten)
	}
	for _, g := range gaps {
		if g.Reason != GapRetentionGap {
			t.Fatalf("rotation gap reason = %q", g.Reason)
		}
	}
	// Recovery after a rotation finds nothing new to annotate.
	rec, err := spool.Recover("exe-rotate", "")
	if err != nil {
		t.Fatalf("Recover after rotation: %v", err)
	}
	if rec.GapChunksWritten != 0 || len(rec.LostSequences) != 0 {
		t.Fatalf("recovery after rotation = %+v", rec)
	}
	// Flush still uploads the remaining data and the markers in order.
	putter := &fakePutter{}
	res, err := spool.Flush(context.Background(), "exe-rotate", putter)
	if err != nil {
		t.Fatalf("Flush after rotation: %v", err)
	}
	if res.Uploaded != len(after) || spool.UsedBytes() != 0 {
		t.Fatalf("flush result = %+v, used %d", res, spool.UsedBytes())
	}

	// A generous target evicts nothing.
	r2 := mustRecorder(t, spool, "exe-keep", 4, 1<<20)
	writeAll(t, r2, StreamStdout, "abcd")
	r2.Close()
	kept, err := spool.Rotate("exe-keep", 1<<20)
	if err != nil {
		t.Fatalf("Rotate generous: %v", err)
	}
	if kept.EvictedChunks != 0 || kept.GapChunksWritten != 0 || kept.RemainingChunks != 1 {
		t.Fatalf("generous rotation = %+v", kept)
	}
}

func TestGapChunkValidationAndInputs(t *testing.T) {
	if _, err := NewGapChunk(1, StreamStdout, 0, 4, "bogus"); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("NewGapChunk bad reason = %v, want ErrInvalidChunk", err)
	}
	if _, err := NewGapChunk(1, Stream("stdin"), 0, 4, GapRetentionGap); !errors.Is(err, ErrInvalidStream) {
		t.Fatalf("NewGapChunk bad stream = %v, want ErrInvalidStream", err)
	}
	if _, err := NewGapChunk(0, StreamStdout, 0, 4, GapRetentionGap); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("NewGapChunk zero seq = %v, want ErrInvalidChunk", err)
	}
	bad := Chunk{Seq: 1, Stream: StreamStdout, Kind: ChunkGap, Offset: 0, DroppedBytes: 1, Reason: GapRetentionGap, Data: []byte("x")}
	if err := bad.Validate(); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("gap with payload = %v, want ErrInvalidChunk", err)
	}
	dataWithReason := Chunk{Seq: 1, Stream: StreamStdout, Kind: ChunkData, Offset: 0, Data: []byte("x"), SHA256: digestHex([]byte("x")), Reason: GapRetentionGap}
	if err := dataWithReason.Validate(); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("data with reason = %v, want ErrInvalidChunk", err)
	}
	spool := mustSpool(t, t.TempDir(), 1<<20)
	if _, err := spool.Recover("../escape", ""); !errors.Is(err, ErrInvalidExecution) {
		t.Fatalf("Recover traversal = %v, want ErrInvalidExecution", err)
	}
	if _, err := spool.Recover("exe-x", "bogus"); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("Recover bad reason = %v, want ErrInvalidChunk", err)
	}
	if _, err := spool.Rotate("exe-x", -1); !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("Rotate negative keep = %v, want ErrInvalidLimits", err)
	}
	empty, err := spool.Recover("exe-missing", "")
	if err != nil || empty.GapChunksWritten != 0 || len(empty.LostSequences) != 0 {
		t.Fatalf("Recover missing execution = %+v, %v", empty, err)
	}
	if _, _, err := OpenSpoolRecovering("", 1, ""); !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("OpenSpoolRecovering empty dir = %v, want ErrInvalidLimits", err)
	}
	if _, _, err := OpenSpoolRecovering(t.TempDir(), 0, ""); !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("OpenSpoolRecovering zero cap = %v, want ErrInvalidLimits", err)
	}
	if _, _, err := OpenSpoolRecovering(t.TempDir(), 1<<20, "bogus"); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("OpenSpoolRecovering bad reason = %v, want ErrInvalidChunk", err)
	}
	// Unexpected entries in an execution directory are still refused, never
	// deleted.
	dir := t.TempDir()
	spool2 := mustSpool(t, dir, 1<<20)
	r := mustRecorder(t, spool2, "exe-stray", 4, 100)
	writeAll(t, r, StreamStdout, "abcd")
	r.Close()
	if err := os.WriteFile(filepath.Join(dir, "exe-stray", "notes.txt"), []byte("x"), 0o600); err != nil {
		t.Fatalf("write stray: %v", err)
	}
	if _, err := spool2.Recover("exe-stray", ""); !errors.Is(err, ErrCorruptSpool) {
		t.Fatalf("Recover with stray entry = %v, want ErrCorruptSpool", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "exe-stray", "notes.txt")); err != nil {
		t.Fatalf("stray entry was removed: %v", err)
	}
	if !strings.Contains(ErrCorruptSpool.Error(), "corrupt spool") {
		t.Fatalf("unexpected error text %q", ErrCorruptSpool.Error())
	}
}
