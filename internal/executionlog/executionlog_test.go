package executionlog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/attention-group/execnook/internal/objectstore"
)

func mustSpool(t *testing.T, dir string, maxBytes int64) *Spool {
	t.Helper()
	s, err := OpenSpool(dir, maxBytes)
	if err != nil {
		t.Fatalf("OpenSpool: %v", err)
	}
	return s
}

func mustRecorder(t *testing.T, s *Spool, execID string, chunkBytes, execBytes int64) *Recorder {
	t.Helper()
	r, err := NewRecorder(s, execID, chunkBytes, execBytes)
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	return r
}

func writeAll(t *testing.T, r *Recorder, stream Stream, data string) {
	t.Helper()
	n, err := r.Write(stream, []byte(data))
	if err != nil {
		t.Fatalf("Write(%s, %d bytes): %v", stream, len(data), err)
	}
	if n != len(data) {
		t.Fatalf("Write(%s) consumed %d of %d bytes", stream, n, len(data))
	}
}

func mustList(t *testing.T, s *Spool, execID string) []Chunk {
	t.Helper()
	chunks, err := s.List(execID)
	if err != nil {
		t.Fatalf("List(%s): %v", execID, err)
	}
	return chunks
}

func digestHex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestWriteSplitsStreamsWithStableSequenceNumbers(t *testing.T) {
	spool := mustSpool(t, t.TempDir(), 1<<20)
	r := mustRecorder(t, spool, "exe-split", 4, 100)

	writeAll(t, r, StreamStdout, "abcdefghij")
	writeAll(t, r, StreamStderr, "XYZ")
	writeAll(t, r, StreamStdout, "k")

	sum := r.Summary()
	if sum.Chunks != 5 || sum.LastSeq != 5 || sum.StoredBytes != 14 {
		t.Fatalf("summary chunks/seq/stored = %d/%d/%d, want 5/5/14", sum.Chunks, sum.LastSeq, sum.StoredBytes)
	}
	if sum.StdoutBytes != 11 || sum.StderrBytes != 3 {
		t.Fatalf("stream bytes = %d/%d, want 11/3", sum.StdoutBytes, sum.StderrBytes)
	}
	if sum.Truncated || sum.DroppedBytes != 0 {
		t.Fatalf("unexpected truncation: %+v", sum)
	}

	chunks := mustList(t, spool, "exe-split")
	if len(chunks) != 5 {
		t.Fatalf("spool holds %d chunks, want 5", len(chunks))
	}
	want := []struct {
		seq    uint64
		stream Stream
		offset int64
		data   string
	}{
		{1, StreamStdout, 0, "abcd"},
		{2, StreamStdout, 4, "efgh"},
		{3, StreamStdout, 8, "ij"},
		{4, StreamStderr, 0, "XYZ"},
		{5, StreamStdout, 10, "k"},
	}
	stdout, stderr := "", ""
	for i, w := range want {
		c := chunks[i]
		if c.Seq != w.seq || c.Stream != w.stream || c.Offset != w.offset || string(c.Data) != w.data {
			t.Fatalf("chunk %d = {seq %d %s off %d %q}, want {seq %d %s off %d %q}",
				i, c.Seq, c.Stream, c.Offset, c.Data, w.seq, w.stream, w.offset, w.data)
		}
		if c.Kind != ChunkData {
			t.Fatalf("chunk %d kind = %s, want data", i, c.Kind)
		}
		if c.SHA256 != digestHex(c.Data) {
			t.Fatalf("chunk %d digest %s does not match payload", i, c.SHA256)
		}
		if w.stream == StreamStdout {
			stdout += string(c.Data)
		} else {
			stderr += string(c.Data)
		}
	}
	if stdout != "abcdefghijk" || stderr != "XYZ" {
		t.Fatalf("reassembled streams = %q/%q", stdout, stderr)
	}

	final := r.Close()
	if final.Chunks != 5 {
		t.Fatalf("Close summary = %+v", final)
	}
	if n, err := r.Write(StreamStdout, []byte("late")); !errors.Is(err, ErrClosed) || n != 0 {
		t.Fatalf("Write after Close = %d, %v; want 0, ErrClosed", n, err)
	}
	if again := r.Close(); again != final {
		t.Fatalf("second Close summary = %+v, want %+v", again, final)
	}
}

func TestExecutionBudgetTruncatesAndKeepsDraining(t *testing.T) {
	spool := mustSpool(t, t.TempDir(), 1<<20)
	r := mustRecorder(t, spool, "exe-trunc", 4, 10)

	writeAll(t, r, StreamStdout, "0123456789ABCDEF")
	sum := r.Summary()
	if sum.StoredBytes != 10 || sum.Chunks != 4 || sum.LastSeq != 4 {
		t.Fatalf("summary = %+v, want stored 10, 4 chunks (3 data + marker)", sum)
	}
	if !sum.Truncated || sum.TruncatedAtSeq != 4 || sum.DroppedBytes != 6 || sum.StdoutBytes != 16 {
		t.Fatalf("truncation fields = %+v", sum)
	}

	chunks := mustList(t, spool, "exe-trunc")
	if len(chunks) != 4 {
		t.Fatalf("spool holds %d chunks, want 4", len(chunks))
	}
	var stored string
	for _, c := range chunks[:3] {
		stored += string(c.Data)
	}
	if stored != "0123456789" {
		t.Fatalf("stored payload = %q, want first 10 bytes", stored)
	}
	marker := chunks[3]
	if marker.Kind != ChunkTruncated || marker.Seq != 4 || marker.Stream != StreamStdout ||
		marker.Offset != 10 || marker.DroppedBytes != 6 || len(marker.Data) != 0 || marker.SHA256 != "" {
		t.Fatalf("marker = %+v", marker)
	}

	// Further output is consumed (the container bridge must not block) and
	// counted as dropped; no second marker is stored.
	writeAll(t, r, StreamStdout, "more")
	writeAll(t, r, StreamStderr, "zz")
	sum = r.Summary()
	if sum.DroppedBytes != 12 || sum.StdoutBytes != 20 || sum.StderrBytes != 2 {
		t.Fatalf("post-truncation summary = %+v", sum)
	}
	if sum.Chunks != 4 || sum.LastSeq != 4 || sum.StoredBytes != 10 {
		t.Fatalf("post-truncation sequence/storage changed: %+v", sum)
	}
	if got := mustList(t, spool, "exe-trunc"); len(got) != 4 {
		t.Fatalf("marker count changed: %d chunks", len(got))
	}
}

func TestBudgetExactBoundaryHasNoMarker(t *testing.T) {
	spool := mustSpool(t, t.TempDir(), 1<<20)
	r := mustRecorder(t, spool, "exe-exact", 4, 8)

	writeAll(t, r, StreamStdout, "12345678")
	if sum := r.Summary(); sum.Truncated || sum.StoredBytes != 8 || sum.LastSeq != 2 {
		t.Fatalf("exact-fit summary = %+v", sum)
	}
	writeAll(t, r, StreamStderr, "x")
	sum := r.Summary()
	if !sum.Truncated || sum.TruncatedAtSeq != 3 || sum.DroppedBytes != 1 || sum.StderrBytes != 1 {
		t.Fatalf("overflow summary = %+v", sum)
	}
	chunks := mustList(t, spool, "exe-exact")
	if len(chunks) != 3 || chunks[2].Kind != ChunkTruncated || chunks[2].Stream != StreamStderr ||
		chunks[2].Offset != 0 || chunks[2].DroppedBytes != 1 {
		t.Fatalf("chunks = %+v", chunks)
	}
}

func TestPartialChunkAtBudgetBoundary(t *testing.T) {
	spool := mustSpool(t, t.TempDir(), 1<<20)
	r := mustRecorder(t, spool, "exe-partial", 8, 5)

	writeAll(t, r, StreamStdout, "abcdefgh")
	sum := r.Summary()
	if sum.StoredBytes != 5 || sum.DroppedBytes != 3 || !sum.Truncated || sum.TruncatedAtSeq != 2 {
		t.Fatalf("summary = %+v", sum)
	}
	chunks := mustList(t, spool, "exe-partial")
	if len(chunks) != 2 {
		t.Fatalf("chunks = %d, want 2", len(chunks))
	}
	if chunks[0].Kind != ChunkData || string(chunks[0].Data) != "abcde" || chunks[0].Offset != 0 {
		t.Fatalf("data chunk = %+v", chunks[0])
	}
	if chunks[1].Kind != ChunkTruncated || chunks[1].Offset != 5 || chunks[1].DroppedBytes != 3 {
		t.Fatalf("marker = %+v", chunks[1])
	}
}

func TestConcurrentStreamsKeepMonotonicSequence(t *testing.T) {
	spool := mustSpool(t, t.TempDir(), 1<<20)
	r := mustRecorder(t, spool, "exe-race", 3, 1000)

	const writes = 10
	payload := "abcde"
	var wg sync.WaitGroup
	for _, stream := range []Stream{StreamStdout, StreamStderr} {
		wg.Add(1)
		go func(stream Stream) {
			defer wg.Done()
			for i := 0; i < writes; i++ {
				if n, err := r.Write(stream, []byte(payload)); err != nil || n != len(payload) {
					t.Errorf("Write(%s) = %d, %v", stream, n, err)
					return
				}
			}
		}(stream)
	}
	wg.Wait()

	chunks := mustList(t, spool, "exe-race")
	// Each 5-byte write with a 3-byte chunk limit produces a 3-byte and a
	// 2-byte chunk, so 20 writes yield 40 chunks.
	if len(chunks) != 40 {
		t.Fatalf("chunks = %d, want 40", len(chunks))
	}
	out := map[Stream]string{}
	nextOffset := map[Stream]int64{}
	for i, c := range chunks {
		if c.Seq != uint64(i+1) {
			t.Fatalf("chunk %d has seq %d, want %d", i, c.Seq, i+1)
		}
		if c.Offset != nextOffset[c.Stream] {
			t.Fatalf("chunk seq %d stream %s offset %d, want %d", c.Seq, c.Stream, c.Offset, nextOffset[c.Stream])
		}
		nextOffset[c.Stream] = c.Offset + int64(len(c.Data))
		out[c.Stream] += string(c.Data)
	}
	if out[StreamStdout] != strings.Repeat(payload, writes) || out[StreamStderr] != strings.Repeat(payload, writes) {
		t.Fatalf("reassembled streams differ from written payloads")
	}
	sum := r.Summary()
	if sum.StoredBytes != 100 || sum.StdoutBytes != 50 || sum.StderrBytes != 50 || sum.Chunks != 40 {
		t.Fatalf("summary = %+v", sum)
	}
}

func TestResumeContinuesSequenceAndOffsets(t *testing.T) {
	dir := t.TempDir()
	spool := mustSpool(t, dir, 1<<20)
	r := mustRecorder(t, spool, "exe-resume", 4, 100)
	writeAll(t, r, StreamStdout, "abcdef")
	writeAll(t, r, StreamStderr, "xy")
	r.Close()

	reopened := mustSpool(t, dir, 1<<20)
	resumed := mustRecorder(t, reopened, "exe-resume", 4, 100)
	sum := resumed.Summary()
	if sum.Chunks != 3 || sum.LastSeq != 3 || sum.StoredBytes != 8 || sum.StdoutBytes != 6 || sum.StderrBytes != 2 {
		t.Fatalf("resumed summary = %+v", sum)
	}
	writeAll(t, resumed, StreamStdout, "ghij")

	chunks := mustList(t, reopened, "exe-resume")
	if len(chunks) != 4 {
		t.Fatalf("chunks after resume = %d, want 4", len(chunks))
	}
	last := chunks[3]
	if last.Seq != 4 || last.Stream != StreamStdout || last.Offset != 6 || string(last.Data) != "ghij" {
		t.Fatalf("resumed chunk = %+v", last)
	}
	stdout := ""
	for _, c := range chunks {
		if c.Stream == StreamStdout {
			stdout += string(c.Data)
		}
	}
	if stdout != "abcdefghij" {
		t.Fatalf("stdout after resume = %q", stdout)
	}
}

func TestResumeAfterTruncationDropsWithoutSecondMarker(t *testing.T) {
	dir := t.TempDir()
	spool := mustSpool(t, dir, 1<<20)
	r := mustRecorder(t, spool, "exe-resume-trunc", 4, 5)
	writeAll(t, r, StreamStdout, "abcdefgh")
	r.Close()

	reopened := mustSpool(t, dir, 1<<20)
	resumed := mustRecorder(t, reopened, "exe-resume-trunc", 4, 5)
	sum := resumed.Summary()
	if !sum.Truncated || sum.TruncatedAtSeq != 3 || sum.DroppedBytes != 3 || sum.StoredBytes != 5 {
		t.Fatalf("resumed truncated summary = %+v", sum)
	}
	writeAll(t, resumed, StreamStdout, "more")
	sum = resumed.Summary()
	if sum.DroppedBytes != 7 || sum.Chunks != 3 || sum.LastSeq != 3 {
		t.Fatalf("summary after resumed write = %+v", sum)
	}
	if got := mustList(t, reopened, "exe-resume-trunc"); len(got) != 3 {
		t.Fatalf("marker duplicated: %d chunks", len(got))
	}
}

func TestSpoolHardCapRejectsWithoutExceedingDiskLimit(t *testing.T) {
	dir := t.TempDir()
	const capBytes = 320
	spool := mustSpool(t, dir, capBytes)
	r := mustRecorder(t, spool, "exe-cap", 16, 1<<20)

	payload := strings.Repeat("a", 200)
	writeAll(t, r, StreamStdout, payload)

	sum := r.Summary()
	if sum.SpoolRejectedChunks == 0 || sum.SpoolRejectedBytes == 0 {
		t.Fatalf("expected spool rejections, summary = %+v", sum)
	}
	if used := spool.UsedBytes(); used > capBytes {
		t.Fatalf("spool used %d bytes above cap %d", used, capBytes)
	}
	if sum.StoredBytes+sum.SpoolRejectedBytes != int64(len(payload)) {
		t.Fatalf("stored %d + rejected %d != written %d", sum.StoredBytes, sum.SpoolRejectedBytes, len(payload))
	}
	if sum.StdoutBytes != int64(len(payload)) {
		t.Fatalf("received stdout = %d, want %d (output must still be drained)", sum.StdoutBytes, len(payload))
	}
	chunks := mustList(t, spool, "exe-cap")
	var onDisk int64
	for _, c := range chunks {
		if len(c.Data) > 16 {
			t.Fatalf("chunk payload %d above limit 16", len(c.Data))
		}
	}
	entries, err := os.ReadDir(filepath.Join(dir, "exe-cap"))
	if err != nil {
		t.Fatalf("read spool dir: %v", err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".tmp-") {
			t.Fatalf("temp file left behind: %s", e.Name())
		}
		info, err := e.Info()
		if err != nil {
			t.Fatalf("stat spool entry: %v", err)
		}
		onDisk += info.Size()
	}
	if onDisk != spool.UsedBytes() {
		t.Fatalf("on-disk bytes %d != accounted %d", onDisk, spool.UsedBytes())
	}
	if onDisk > capBytes {
		t.Fatalf("on-disk bytes %d exceed cap %d", onDisk, capBytes)
	}
	// Persisted sequence numbers stay contiguous even though rejected chunks
	// did not consume numbers.
	for i, c := range chunks {
		if c.Seq != uint64(i+1) {
			t.Fatalf("persisted seq %d at index %d", c.Seq, i)
		}
	}
	// A direct append at the cap is rejected without changing usage.
	before := spool.UsedBytes()
	extra, _ := NewDataChunk(uint64(len(chunks)+1), StreamStdout, 0, []byte("zzzz"))
	if _, err := spool.Append("exe-cap", extra); !errors.Is(err, ErrSpoolFull) {
		t.Fatalf("Append at cap = %v, want ErrSpoolFull", err)
	}
	if after := spool.UsedBytes(); after != before {
		t.Fatalf("usage changed from %d to %d after rejected append", before, after)
	}
}

func TestSpoolFullMarkerReportedAsRejected(t *testing.T) {
	dir := t.TempDir()
	// Size the spool to fit exactly one four-byte data chunk and nothing else.
	probe, err := NewDataChunk(1, StreamStdout, 0, []byte("abcd"))
	if err != nil {
		t.Fatalf("NewDataChunk: %v", err)
	}
	encoded, err := encodeChunk(probe)
	if err != nil {
		t.Fatalf("encodeChunk: %v", err)
	}
	spool := mustSpool(t, dir, int64(len(encoded)))
	r := mustRecorder(t, spool, "exe-marker", 4, 4)

	writeAll(t, r, StreamStdout, "abcd")
	writeAll(t, r, StreamStdout, "ef")
	sum := r.Summary()
	if !sum.Truncated || sum.TruncatedAtSeq != 0 || sum.DroppedBytes != 2 {
		t.Fatalf("summary = %+v, want truncated with missing marker", sum)
	}
	if sum.SpoolRejectedChunks != 1 {
		t.Fatalf("rejected chunks = %d, want 1 (the marker)", sum.SpoolRejectedChunks)
	}
	chunks := mustList(t, spool, "exe-marker")
	if len(chunks) != 1 || chunks[0].Kind != ChunkData || chunks[0].Seq != 1 {
		t.Fatalf("chunks = %+v, want only the data chunk", chunks)
	}
	if used, limit := spool.UsedBytes(), spool.MaxBytes(); used > limit {
		t.Fatalf("spool used %d above cap %d", used, limit)
	}
}

func TestSpoolOpenRecoversCleansAndDetectsCorruption(t *testing.T) {
	dir := t.TempDir()
	spool := mustSpool(t, dir, 1<<20)
	r := mustRecorder(t, spool, "exe-recover", 4, 100)
	writeAll(t, r, StreamStdout, "abcdef")
	r.Close()

	// Simulate a crash mid-write: a temporary file that was never renamed.
	stalePath := filepath.Join(dir, "exe-recover", ".tmp-crash")
	if err := os.WriteFile(stalePath, []byte("partial"), 0o600); err != nil {
		t.Fatalf("write stale temp: %v", err)
	}
	recovered := mustSpool(t, dir, 1<<20)
	if _, err := os.Stat(stalePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale temp file not removed: %v", err)
	}
	var fileBytes int64
	entries, err := os.ReadDir(filepath.Join(dir, "exe-recover"))
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatalf("stat: %v", err)
		}
		fileBytes += info.Size()
	}
	if recovered.UsedBytes() != fileBytes {
		t.Fatalf("recovered usage %d != file bytes %d", recovered.UsedBytes(), fileBytes)
	}
	if len(mustList(t, recovered, "exe-recover")) != 2 {
		t.Fatalf("recovered chunks = %d, want 2", len(mustList(t, recovered, "exe-recover")))
	}

	// Reopening with a cap below the stored bytes is a corrupt-spool error.
	if _, err := OpenSpool(dir, 10); !errors.Is(err, ErrCorruptSpool) {
		t.Fatalf("OpenSpool with undersized cap = %v, want ErrCorruptSpool", err)
	}

	// A tampered chunk file fails the digest check on open and on list.
	chunks := mustList(t, recovered, "exe-recover")
	tampered := filepath.Join(dir, "exe-recover", chunkFileName(chunks[0].Seq, chunks[0].Stream))
	raw, err := os.ReadFile(tampered)
	if err != nil {
		t.Fatalf("read chunk: %v", err)
	}
	raw = []byte(strings.Replace(string(raw), "YWJjZA==", "eHl6eg==", 1))
	if err := os.WriteFile(tampered, raw, 0o600); err != nil {
		t.Fatalf("tamper chunk: %v", err)
	}
	if _, err := OpenSpool(dir, 1<<20); !errors.Is(err, ErrCorruptSpool) {
		t.Fatalf("OpenSpool on tampered chunk = %v, want ErrCorruptSpool", err)
	}
	if _, err := recovered.List("exe-recover"); !errors.Is(err, ErrCorruptSpool) {
		t.Fatalf("List on tampered chunk = %v, want ErrCorruptSpool", err)
	}
}

func TestSpoolRejectsDuplicateSequenceAndInvalidInput(t *testing.T) {
	spool := mustSpool(t, t.TempDir(), 1<<20)
	first, _ := NewDataChunk(1, StreamStdout, 0, []byte("abcd"))
	if _, err := spool.Append("exe-dup", first); err != nil {
		t.Fatalf("Append: %v", err)
	}
	before := spool.UsedBytes()
	if _, err := spool.Append("exe-dup", first); !errors.Is(err, ErrChunkExists) {
		t.Fatalf("duplicate Append = %v, want ErrChunkExists", err)
	}
	if spool.UsedBytes() != before {
		t.Fatalf("usage changed on duplicate append")
	}

	if _, err := spool.Append("../escape", first); !errors.Is(err, ErrInvalidExecution) {
		t.Fatalf("traversal execution id = %v, want ErrInvalidExecution", err)
	}
	if _, err := NewRecorder(spool, "bad/id", 4, 8); !errors.Is(err, ErrInvalidExecution) {
		t.Fatalf("invalid execution id = %v, want ErrInvalidExecution", err)
	}
	if _, err := NewRecorder(spool, "exe-limits", 0, 8); err != nil {
		t.Fatalf("zero chunk bytes should select default: %v", err)
	}
	if _, err := NewRecorder(spool, "exe-limits", -1, 8); !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("negative chunk bytes = %v, want ErrInvalidLimits", err)
	}
	if _, err := NewRecorder(spool, "exe-limits", MaxChunkBytes+1, 8); !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("oversized chunk bytes = %v, want ErrInvalidLimits", err)
	}
	bad, _ := NewDataChunk(1, StreamStdout, 0, []byte("abcd"))
	bad.SHA256 = strings.Repeat("0", 64)
	if _, err := spool.Append("exe-bad", bad); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("Append with wrong digest = %v, want ErrInvalidChunk", err)
	}
	if _, err := OpenSpool("", 10); !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("empty spool dir = %v, want ErrInvalidLimits", err)
	}
	if _, err := OpenSpool(t.TempDir(), 0); !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("zero spool cap = %v, want ErrInvalidLimits", err)
	}
}

type putCall struct {
	key  string
	data string
}

type fakePutter struct {
	mu       sync.Mutex
	calls    []putCall
	store    map[string][]byte
	failAt   int // 1-based call number that fails, 0 means never
	attempts int
}

func (p *fakePutter) Key(executionID string, seq uint64, stream Stream) (string, error) {
	return ChunkKey(executionID, seq, stream)
}

func (p *fakePutter) Put(ctx context.Context, key string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.attempts++
	p.calls = append(p.calls, putCall{key: key, data: string(data)})
	if p.failAt != 0 && p.attempts == p.failAt {
		return errors.New("injected upload failure")
	}
	if p.store == nil {
		p.store = map[string][]byte{}
	}
	p.store[key] = append([]byte(nil), data...)
	return nil
}

func TestFlushUploadsInOrderAndRetriesFromSpool(t *testing.T) {
	dir := t.TempDir()
	spool := mustSpool(t, dir, 1<<20)
	r := mustRecorder(t, spool, "exe-flush", 3, 8)
	writeAll(t, r, StreamStdout, "abcdefghij")
	r.Close()

	chunks := mustList(t, spool, "exe-flush")
	if len(chunks) != 4 || chunks[3].Kind != ChunkTruncated {
		t.Fatalf("fixture chunks = %+v", chunks)
	}

	putter := &fakePutter{failAt: 2}
	res, err := spool.Flush(context.Background(), "exe-flush", putter)
	if err == nil {
		t.Fatal("Flush succeeded despite injected failure")
	}
	if res.Uploaded != 1 || res.Bytes != 3 || res.Remaining != 3 {
		t.Fatalf("failed flush result = %+v, want uploaded 1, bytes 3, remaining 3", res)
	}
	left := mustList(t, spool, "exe-flush")
	if len(left) != 3 || left[0].Seq != 2 {
		t.Fatalf("spool after failed flush = %+v", left)
	}
	if putter.calls[0].key != "logs/exe-flush/000000000001-stdout.log" || putter.calls[0].data != "abc" {
		t.Fatalf("first call = %+v", putter.calls[0])
	}

	// Retry: the failed chunk is retried under the same key, then the rest
	// follow in ascending sequence order.
	res, err = spool.Flush(context.Background(), "exe-flush", putter)
	if err != nil {
		t.Fatalf("retry Flush: %v", err)
	}
	if res.Uploaded != 3 || res.Bytes != 5 || res.Remaining != 0 {
		t.Fatalf("retry result = %+v, want uploaded 3, bytes 5, remaining 0", res)
	}
	wantKeys := []string{
		"logs/exe-flush/000000000001-stdout.log",
		"logs/exe-flush/000000000002-stdout.log",
		"logs/exe-flush/000000000003-stdout.log",
		"logs/exe-flush/000000000004-stdout.log",
	}
	// Four calls total: call 1 uploaded, call 2 failed, call 3 retried seq 2,
	// call 4 seq 3, call 5 seq 4. The failed attempt and the retry share a key.
	if len(putter.calls) != 5 {
		t.Fatalf("put attempts = %d, want 5: %+v", len(putter.calls), putter.calls)
	}
	if putter.calls[1].key != wantKeys[1] || putter.calls[2].key != wantKeys[1] {
		t.Fatalf("retry key changed: %+v", putter.calls)
	}
	if putter.calls[3].key != wantKeys[2] || putter.calls[4].key != wantKeys[3] {
		t.Fatalf("flush order = %+v", putter.calls)
	}
	if string(putter.store[wantKeys[0]])+string(putter.store[wantKeys[1]])+string(putter.store[wantKeys[2]]) != "abcdefgh" {
		t.Fatalf("stored payload concatenation mismatch")
	}
	if data, ok := putter.store[wantKeys[3]]; !ok || len(data) != 0 {
		t.Fatalf("truncation marker object = %q (present %v), want empty object", data, ok)
	}
	if spool.UsedBytes() != 0 {
		t.Fatalf("spool usage after flush = %d, want 0", spool.UsedBytes())
	}
	if got := mustList(t, spool, "exe-flush"); len(got) != 0 {
		t.Fatalf("spool still holds chunks after flush: %+v", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "exe-flush")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("execution spool directory not removed: %v", err)
	}
}

func TestFlushHonoursCancelledContext(t *testing.T) {
	spool := mustSpool(t, t.TempDir(), 1<<20)
	r := mustRecorder(t, spool, "exe-cancel", 3, 100)
	writeAll(t, r, StreamStdout, "abcdef")
	r.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	putter := &fakePutter{}
	res, err := spool.Flush(ctx, "exe-cancel", putter)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Flush with cancelled context = %v, want context.Canceled", err)
	}
	if res.Uploaded != 0 || res.Remaining != 2 || len(putter.calls) != 0 {
		t.Fatalf("cancelled flush result = %+v, calls %d", res, len(putter.calls))
	}
	if len(mustList(t, spool, "exe-cancel")) != 2 {
		t.Fatal("cancelled flush removed spooled chunks")
	}
	if _, err := spool.Flush(context.Background(), "exe-cancel", nil); err == nil {
		t.Fatal("Flush with nil putter succeeded")
	}
}

func TestChunkKeyAndObjectStorePutterKey(t *testing.T) {
	key, err := ChunkKey("exe-1", 7, StreamStderr)
	if err != nil {
		t.Fatalf("ChunkKey: %v", err)
	}
	if key != "logs/exe-1/000000000007-stderr.log" {
		t.Fatalf("ChunkKey = %q", key)
	}
	if _, err := ChunkKey("../escape", 1, StreamStdout); !errors.Is(err, ErrInvalidExecution) {
		t.Fatalf("traversal key = %v, want ErrInvalidExecution", err)
	}
	if _, err := ChunkKey("exe-1", 0, StreamStdout); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("zero seq key = %v, want ErrInvalidChunk", err)
	}
	if _, err := ChunkKey("exe-1", 1, Stream("stdin")); !errors.Is(err, ErrInvalidStream) {
		t.Fatalf("bad stream key = %v, want ErrInvalidStream", err)
	}

	client, err := objectstore.New(objectstore.Config{
		Endpoint:  "http://127.0.0.1:1",
		Region:    "us-east-1",
		Bucket:    "execnook-integration",
		AccessKey: "test-access",
		SecretKey: "test-secret",
		PathStyle: true,
		Prefix:    "env1",
	})
	if err != nil {
		t.Fatalf("objectstore.NewClient: %v", err)
	}
	putter := ObjectStorePutter{Client: client}
	got, err := putter.Key("exe-1", 7, StreamStdout)
	if err != nil {
		t.Fatalf("ObjectStorePutter.Key: %v", err)
	}
	if got != "env1/logs/exe-1/000000000007-stdout.log" {
		t.Fatalf("ObjectStorePutter.Key = %q", got)
	}
	if _, err := putter.Key("../escape", 1, StreamStdout); !errors.Is(err, ErrInvalidExecution) {
		t.Fatalf("putter traversal key = %v, want ErrInvalidExecution", err)
	}
	if _, err := (ObjectStorePutter{}).Key("exe-1", 1, StreamStdout); err == nil {
		t.Fatal("nil client Key succeeded")
	}
	if err := (ObjectStorePutter{}).Put(context.Background(), key, nil); err == nil {
		t.Fatal("nil client Put succeeded")
	}
}

func TestSpoolChunkFileNameRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		seq    uint64
		stream Stream
		name   string
	}{
		{1, StreamStdout, "000000000001-stdout.chunk"},
		{42, StreamStderr, "000000000042-stderr.chunk"},
	} {
		if got := chunkFileName(tc.seq, tc.stream); got != tc.name {
			t.Fatalf("chunkFileName(%d, %s) = %q, want %q", tc.seq, tc.stream, got, tc.name)
		}
		seq, stream, err := parseChunkFileName(tc.name)
		if err != nil || seq != tc.seq || stream != tc.stream {
			t.Fatalf("parseChunkFileName(%q) = %d, %s, %v", tc.name, seq, stream, err)
		}
	}
	if _, _, err := parseChunkFileName("not-a-chunk"); !errors.Is(err, ErrCorruptSpool) {
		t.Fatalf("parse invalid name = %v, want ErrCorruptSpool", err)
	}
	if _, _, err := parseChunkFileName("000000000001-stdin.chunk"); !errors.Is(err, ErrCorruptSpool) {
		t.Fatalf("parse invalid stream = %v, want ErrCorruptSpool", err)
	}
}
