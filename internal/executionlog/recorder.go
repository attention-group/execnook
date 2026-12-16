package executionlog

import (
	"errors"
	"fmt"
	"sync"
)

// Summary is a snapshot of what a recorder has persisted and what it had to
// drop. TruncatedAtSeq is zero when truncation happened but the marker chunk
// could not be stored because the node spool was full; SpoolRejectedChunks
// then includes the marker.
type Summary struct {
	ExecutionID         string `json:"execution_id"`
	Chunks              int    `json:"chunks"`
	StoredBytes         int64  `json:"stored_bytes"`
	StdoutBytes         int64  `json:"stdout_bytes"`
	StderrBytes         int64  `json:"stderr_bytes"`
	DroppedBytes        int64  `json:"dropped_bytes"`
	Truncated           bool   `json:"truncated"`
	TruncatedAtSeq      uint64 `json:"truncated_at_seq,omitempty"`
	SpoolRejectedBytes  int64  `json:"spool_rejected_bytes"`
	SpoolRejectedChunks int    `json:"spool_rejected_chunks"`
	LastSeq             uint64 `json:"last_seq"`
}

// Recorder splits one execution's stdout and stderr into chunks, assigns their
// sequence numbers and stores them in the node spool under the execution byte
// budget.
//
// A sequence number is assigned only when a chunk is about to be appended, and
// it advances only when the append succeeds. A chunk rejected by a full spool
// therefore never consumes a number, and persisted chunks keep the same number
// across retries and restarts.
type Recorder struct {
	spool          *Spool
	executionID    string
	chunkBytes     int64
	executionBytes int64

	mu             sync.Mutex
	closed         bool
	lastSeq        uint64
	storedBytes    int64
	stdoutOffset   int64
	stderrOffset   int64
	dropped        int64
	truncated      bool
	truncSeq       uint64
	chunks         int
	rejectedBytes  int64
	rejectedChunks int
}

// NewRecorder opens a recorder for one execution. A valid execution identifier
// is required. If the spool already holds chunks for the execution they are
// resumed: the next sequence number continues after the last stored chunk,
// stored bytes and stream offsets continue from the persisted values, and an
// existing truncation marker keeps the recorder in the truncated state.
//
// chunkBytes limits one chunk payload; executionBytes limits the data bytes
// kept for the execution. Zero values select the package defaults.
func NewRecorder(spool *Spool, executionID string, chunkBytes, executionBytes int64) (*Recorder, error) {
	if spool == nil {
		return nil, fmt.Errorf("%w: nil spool", ErrInvalidLimits)
	}
	if !ValidExecutionID(executionID) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidExecution, executionID)
	}
	if chunkBytes == 0 {
		chunkBytes = DefaultChunkBytes
	}
	if executionBytes == 0 {
		executionBytes = DefaultExecutionBytes
	}
	if err := validateLimits(chunkBytes, executionBytes); err != nil {
		return nil, err
	}
	r := &Recorder{
		spool:          spool,
		executionID:    executionID,
		chunkBytes:     chunkBytes,
		executionBytes: executionBytes,
	}
	existing, err := spool.List(executionID)
	if err != nil {
		return nil, err
	}
	for _, c := range existing {
		r.chunks++
		r.lastSeq = c.Seq
		switch c.Kind {
		case ChunkData:
			r.storedBytes += int64(len(c.Data))
			r.placeStreamOffset(c.Stream, c.Offset, int64(len(c.Data)))
		case ChunkTruncated:
			r.truncated = true
			r.truncSeq = c.Seq
			r.dropped += c.DroppedBytes
			r.placeStreamOffset(c.Stream, c.Offset, c.DroppedBytes)
		}
	}
	// The stored data cannot be larger than the budget the caller asks for;
	// that would mean the limits changed between restarts and the stored
	// prefix no longer fits.
	if r.storedBytes > executionBytes {
		return nil, fmt.Errorf("%w: execution %s already holds %d data bytes above budget %d", ErrInvalidLimits, executionID, r.storedBytes, executionBytes)
	}
	return r, nil
}

// placeStreamOffset moves a stream's logical end to at least offset+length.
// Persisted offsets can jump when earlier bytes were rejected by a full spool;
// the logical position follows what was received, not what was stored.
func (r *Recorder) placeStreamOffset(s Stream, offset, length int64) {
	end := offset + length
	if s == StreamStderr {
		if end > r.stderrOffset {
			r.stderrOffset = end
		}
		return
	}
	if end > r.stdoutOffset {
		r.stdoutOffset = end
	}
}

func (r *Recorder) streamOffsetFor(s Stream) int64 {
	if s == StreamStderr {
		return r.stderrOffset
	}
	return r.stdoutOffset
}

func (r *Recorder) advanceStreamOffset(s Stream, n int64) {
	if s == StreamStderr {
		r.stderrOffset += n
		return
	}
	r.stdoutOffset += n
}

// Write consumes output bytes for a stream and persists them as chunks.
//
// It always reports len(p) consumed for a valid stream while the recorder is
// open, even when bytes were dropped by the output budget or rejected by a
// full spool: the bridge that copies container output must never block because
// log persistence is full. Persistence failures other than a full spool are
// returned after the bytes already consumed.
func (r *Recorder) Write(stream Stream, p []byte) (int, error) {
	if !ValidStream(stream) {
		return 0, fmt.Errorf("%w: %q", ErrInvalidStream, string(stream))
	}
	if len(p) == 0 {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, ErrClosed
	}
	total := len(p)
	for len(p) > 0 {
		if r.truncated {
			r.advanceStreamOffset(stream, int64(len(p)))
			r.dropped += int64(len(p))
			p = nil
			break
		}
		offset := r.streamOffsetFor(stream)
		remain := r.executionBytes - r.storedBytes
		if remain <= 0 {
			// The budget was exhausted exactly at a chunk boundary and more
			// output arrived: store the explicit truncation marker and drop
			// the rest of this write.
			r.emitTruncationLocked(stream, offset, int64(len(p)))
			r.advanceStreamOffset(stream, int64(len(p)))
			r.dropped += int64(len(p))
			p = nil
			break
		}
		size := int64(len(p))
		if size > r.chunkBytes {
			size = r.chunkBytes
		}
		take := size
		if take > remain {
			take = remain
		}
		chunk, err := NewDataChunk(r.lastSeq+1, stream, offset, p[:take])
		if err != nil {
			return total - len(p), err
		}
		if _, err := r.spool.Append(r.executionID, chunk); err != nil {
			if errors.Is(err, ErrSpoolFull) {
				r.rejectedChunks++
				r.rejectedBytes += take
				r.advanceStreamOffset(stream, take)
				p = p[take:]
				continue
			}
			return total - len(p), err
		}
		r.lastSeq = chunk.Seq
		r.chunks++
		r.storedBytes += take
		r.advanceStreamOffset(stream, take)
		p = p[take:]
	}
	return total, nil
}

// emitTruncationLocked appends the single truncation marker. If the spool is
// full the marker is counted as rejected, the recorder still becomes
// truncated (the byte budget is already exhausted), and TruncatedAtSeq stays
// zero so the gap recovery can see the marker is missing.
func (r *Recorder) emitTruncationLocked(stream Stream, offset, dropped int64) {
	marker := Chunk{
		Seq:          r.lastSeq + 1,
		Stream:       stream,
		Kind:         ChunkTruncated,
		Offset:       offset,
		DroppedBytes: dropped,
	}
	if _, err := r.spool.Append(r.executionID, marker); err != nil {
		r.truncated = true
		r.truncSeq = 0
		r.rejectedChunks++
		return
	}
	r.truncated = true
	r.truncSeq = marker.Seq
	r.lastSeq = marker.Seq
	r.chunks++
}

// Close stops the recorder. Later writes return ErrClosed. Closing an already
// closed recorder is a no-op.
func (r *Recorder) Close() Summary {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	return r.summaryLocked()
}

// Summary returns a snapshot without closing the recorder.
func (r *Recorder) Summary() Summary {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.summaryLocked()
}

func (r *Recorder) summaryLocked() Summary {
	return Summary{
		ExecutionID:         r.executionID,
		Chunks:              r.chunks,
		StoredBytes:         r.storedBytes,
		StdoutBytes:         r.stdoutOffset,
		StderrBytes:         r.stderrOffset,
		DroppedBytes:        r.dropped,
		Truncated:           r.truncated,
		TruncatedAtSeq:      r.truncSeq,
		SpoolRejectedBytes:  r.rejectedBytes,
		SpoolRejectedChunks: r.rejectedChunks,
		LastSeq:             r.lastSeq,
	}
}
