// Package executionlog persists the ordered output of one execution as small,
// bounded chunks.
//
// One execution produces two independent byte streams (stdout and stderr) that
// are split into chunks in arrival order. Every chunk receives a monotonic
// sequence number that starts at 1 and never changes once it has been stored:
// the number is the cursor clients resume from and the ordering key the
// control-plane log index is built on. A chunk is written to a bounded local
// node spool before the bridge that copies container output treats it as
// stored, so a crash can lose at most the output that was never acknowledged.
//
// Two limits are enforced here and nowhere else:
//
//   - the per-execution byte budget bounds how much output is kept. Once the
//     budget is reached the recorder keeps consuming and discarding output so
//     the container never blocks on a full pipe, and it stores one explicit
//     truncated marker chunk that names the stream and how many bytes were
//     dropped;
//   - the node spool cap bounds how many bytes can wait on disk while the
//     object store is unavailable. Chunks that do not fit are rejected instead
//     of growing the spool; the caller can observe them in the summary and the
//     recovery task decides how to mark the gap.
//
// The spool only stores chunks. Upload, retry and deletion of uploaded chunks
// live in Flush: chunks are uploaded in sequence order under deterministic keys
// and removed from the spool only after the object store accepted them, so a
// retry reuses the same key and never renumbers a chunk.
package executionlog

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

const (
	// DefaultChunkBytes is the largest data payload of one chunk.
	DefaultChunkBytes int64 = 32 << 10
	// DefaultExecutionBytes is the output budget kept per execution.
	DefaultExecutionBytes int64 = 8 << 20
	// DefaultSpoolBytes is the default hard cap of the node-local spool.
	DefaultSpoolBytes int64 = 64 << 20
	// MaxChunkBytes bounds how large a single chunk can be configured. It keeps
	// every chunk small enough to be uploaded in one request and held in memory
	// during a flush.
	MaxChunkBytes int64 = 1 << 20
)

// Stream is one of the two output streams of a container.
type Stream string

const (
	StreamStdout Stream = "stdout"
	StreamStderr Stream = "stderr"
)

// ChunkKind distinguishes payload chunks from observable limit markers.
type ChunkKind string

const (
	// ChunkData carries stdout or stderr bytes.
	ChunkData ChunkKind = "data"
	// ChunkTruncated marks the point where the execution output budget was
	// exhausted. It is stored once per execution and carries no payload.
	ChunkTruncated ChunkKind = "truncated"
	// ChunkGap marks a contiguous range of one stream that was lost and can no
	// longer be recovered: the node spool was full while recording, the spool
	// was rotated, entries were lost on restart, or the worker went away while
	// output was in flight. It carries no payload; Offset is where the lost
	// range starts, DroppedBytes how many bytes are missing (0 when the length
	// is unknown) and Reason why they are gone.
	ChunkGap ChunkKind = "gap"
)

// GapReason names why a range of output was lost. The values mirror the
// log-event marker reasons of the public API so a gap marker can be published
// as an interrupted log event without translation.
type GapReason string

const (
	// GapStorageUnavailable means output arrived while the node spool was full
	// and the chunk did not fit; the byte count is exact.
	GapStorageUnavailable GapReason = "storage_unavailable"
	// GapRetentionGap means spooled chunks were rotated away or entries were
	// lost from the spool before they were uploaded.
	GapRetentionGap GapReason = "retention_gap"
	// GapWorkerLost means the worker stopped while output was in flight; the
	// lost length is usually unknown.
	GapWorkerLost GapReason = "worker_lost"
)

// ValidGapReason reports whether r can explain a gap marker.
func ValidGapReason(r GapReason) bool {
	switch r {
	case GapStorageUnavailable, GapRetentionGap, GapWorkerLost:
		return true
	}
	return false
}

// Errors callers branch on.
var (
	// ErrInvalidExecution means an execution identifier is not usable as a
	// spool directory name or object key segment.
	ErrInvalidExecution = errors.New("executionlog: invalid execution identifier")
	// ErrInvalidStream means the stream is neither stdout nor stderr.
	ErrInvalidStream = errors.New("executionlog: invalid stream")
	// ErrInvalidChunk means a chunk is malformed or its digest does not match.
	ErrInvalidChunk = errors.New("executionlog: invalid chunk")
	// ErrInvalidLimits means a limit is zero, negative or above its ceiling.
	ErrInvalidLimits = errors.New("executionlog: invalid limits")
	// ErrChunkExists means a different chunk was already stored at this
	// sequence number. A sequence number is immutable once stored.
	ErrChunkExists = errors.New("executionlog: chunk sequence already exists")
	// ErrSpoolFull means storing the chunk would exceed the node spool cap.
	ErrSpoolFull = errors.New("executionlog: node spool is full")
	// ErrCorruptSpool means a spool file cannot be decoded or violates the
	// chunk invariants. The caller must not silently skip it.
	ErrCorruptSpool = errors.New("executionlog: corrupt spool entry")
	// ErrClosed means writes arrived after the recorder was closed.
	ErrClosed = errors.New("executionlog: recorder is closed")
)

// executionIDPattern bounds the identifier that also becomes a directory name
// and an object key segment. No slash, dot-dot or empty segment can reach a
// path builder.
var executionIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// ValidExecutionID reports whether id can name an execution in the spool and
// in the logs object namespace.
func ValidExecutionID(id string) bool {
	return executionIDPattern.MatchString(id)
}

// ValidStream reports whether s is a stream this package persists.
func ValidStream(s Stream) bool {
	return s == StreamStdout || s == StreamStderr
}

// Chunk is the unit persisted for one execution.
//
// Offset is the logical byte offset of the chunk within its stream, counting
// bytes that were received even when they were dropped after the budget was
// exhausted. Seq is global to the execution across both streams. SHA256 is
// the digest of Data for data chunks; the spool verifies it on read-back so a
// torn or edited file cannot pass as a stored chunk.
type Chunk struct {
	Seq          uint64    `json:"seq"`
	Stream       Stream    `json:"stream"`
	Kind         ChunkKind `json:"kind"`
	Offset       int64     `json:"offset"`
	Data         []byte    `json:"data,omitempty"`
	SHA256       string    `json:"sha256,omitempty"`
	DroppedBytes int64     `json:"dropped_bytes,omitempty"`
	// Reason is set on gap markers only.
	Reason GapReason `json:"reason,omitempty"`
}

// Validate checks the chunk invariants. It is applied before a chunk is
// written and again when it is read from disk.
func (c Chunk) Validate() error {
	if c.Seq == 0 {
		return fmt.Errorf("%w: sequence must start at 1", ErrInvalidChunk)
	}
	if !ValidStream(c.Stream) {
		return fmt.Errorf("%w: %q", ErrInvalidStream, string(c.Stream))
	}
	if c.Offset < 0 {
		return fmt.Errorf("%w: negative offset %d", ErrInvalidChunk, c.Offset)
	}
	switch c.Kind {
	case ChunkData:
		if len(c.Data) == 0 {
			return fmt.Errorf("%w: data chunk without payload", ErrInvalidChunk)
		}
		if c.DroppedBytes != 0 {
			return fmt.Errorf("%w: data chunk carries dropped bytes", ErrInvalidChunk)
		}
		if c.Reason != "" {
			return fmt.Errorf("%w: data chunk carries gap reason %q", ErrInvalidChunk, c.Reason)
		}
		sum := sha256.Sum256(c.Data)
		want := hex.EncodeToString(sum[:])
		if c.SHA256 != want {
			return fmt.Errorf("%w: digest mismatch for seq %d", ErrInvalidChunk, c.Seq)
		}
	case ChunkTruncated:
		if len(c.Data) != 0 || c.SHA256 != "" {
			return fmt.Errorf("%w: truncated marker carries payload", ErrInvalidChunk)
		}
		if c.DroppedBytes < 0 {
			return fmt.Errorf("%w: negative dropped bytes", ErrInvalidChunk)
		}
		if c.Reason != "" {
			return fmt.Errorf("%w: truncated marker carries gap reason %q", ErrInvalidChunk, c.Reason)
		}
	case ChunkGap:
		if len(c.Data) != 0 || c.SHA256 != "" {
			return fmt.Errorf("%w: gap marker carries payload", ErrInvalidChunk)
		}
		if c.DroppedBytes < 0 {
			return fmt.Errorf("%w: negative lost bytes", ErrInvalidChunk)
		}
		if !ValidGapReason(c.Reason) {
			return fmt.Errorf("%w: gap reason %q", ErrInvalidChunk, c.Reason)
		}
	default:
		return fmt.Errorf("%w: unknown kind %q", ErrInvalidChunk, string(c.Kind))
	}
	return nil
}

// NewDataChunk builds a data chunk whose digest is computed from the bytes.
func NewDataChunk(seq uint64, stream Stream, offset int64, data []byte) (Chunk, error) {
	sum := sha256.Sum256(data)
	return Chunk{
		Seq:    seq,
		Stream: stream,
		Kind:   ChunkData,
		Offset: offset,
		Data:   append([]byte(nil), data...),
		SHA256: hex.EncodeToString(sum[:]),
	}, nil
}

// NewGapChunk builds a gap marker for lost bytes starting at offset of a
// stream. lostBytes is 0 when the lost length is unknown.
func NewGapChunk(seq uint64, stream Stream, offset, lostBytes int64, reason GapReason) (Chunk, error) {
	c := Chunk{
		Seq:          seq,
		Stream:       stream,
		Kind:         ChunkGap,
		Offset:       offset,
		DroppedBytes: lostBytes,
		Reason:       reason,
	}
	if err := c.Validate(); err != nil {
		return Chunk{}, err
	}
	return c, nil
}

// ChunkKey returns the deterministic object key of a chunk in the logs object
// namespace. It matches objectstore.NamespaceLogs ("logs/") and the key
// characters the adapter accepts, so the same chunk always maps to the same
// key across retries and restarts.
func ChunkKey(executionID string, seq uint64, stream Stream) (string, error) {
	if !ValidExecutionID(executionID) {
		return "", fmt.Errorf("%w: %q", ErrInvalidExecution, executionID)
	}
	if seq == 0 {
		return "", fmt.Errorf("%w: sequence must start at 1", ErrInvalidChunk)
	}
	if !ValidStream(stream) {
		return "", fmt.Errorf("%w: %q", ErrInvalidStream, string(stream))
	}
	return fmt.Sprintf("logs/%s/%012d-%s.log", executionID, seq, string(stream)), nil
}

// limits are validated before a recorder or spool is built.
func validateLimits(chunkBytes, executionBytes int64) error {
	if chunkBytes <= 0 || chunkBytes > MaxChunkBytes {
		return fmt.Errorf("%w: chunk bytes %d outside (0, %d]", ErrInvalidLimits, chunkBytes, MaxChunkBytes)
	}
	if executionBytes <= 0 {
		return fmt.Errorf("%w: execution bytes %d must be positive", ErrInvalidLimits, executionBytes)
	}
	// executionBytes may be smaller than chunkBytes: the recorder then stores
	// a final partial chunk and marks truncation instead of refusing.
	return nil
}

// encodeChunk is the single serialization used for spool files and digest
// verification. The bytes written to disk are exactly these bytes.
func encodeChunk(c Chunk) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	b, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("executionlog: encode chunk %d: %w", c.Seq, err)
	}
	return b, nil
}

// decodeChunk parses and validates one spool file.
func decodeChunk(b []byte) (Chunk, error) {
	var c Chunk
	dec := json.NewDecoder(strings.NewReader(string(b)))
	if err := dec.Decode(&c); err != nil {
		return Chunk{}, fmt.Errorf("%w: %v", ErrCorruptSpool, err)
	}
	if err := c.Validate(); err != nil {
		return Chunk{}, fmt.Errorf("%w: %v", ErrCorruptSpool, err)
	}
	return c, nil
}
