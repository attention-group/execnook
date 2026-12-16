package executionlog

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/attention-group/execnook/internal/objectstore"
)

// Putter is the object-store operation Flush needs. Key returns the
// deterministic object key of a chunk; Put stores its bytes under that key.
// Retrying Put with the same key must be safe (the object store overwrites the
// same immutable chunk).
type Putter interface {
	Key(executionID string, seq uint64, stream Stream) (string, error)
	Put(ctx context.Context, key string, data []byte) error
}

// FlushResult reports one Flush pass.
type FlushResult struct {
	Uploaded  int   `json:"uploaded"`
	Bytes     int64 `json:"bytes"`
	Remaining int   `json:"remaining"`
}

// Flush uploads the spooled chunks of one execution in ascending sequence
// order. A chunk is removed from the spool only after Put succeeded, so an
// interrupted or failed pass keeps the chunk under the same sequence number
// and object key for the next attempt. Flushing stops at the first error; the
// returned result describes what was already uploaded and what remains.
func (s *Spool) Flush(ctx context.Context, executionID string, putter Putter) (FlushResult, error) {
	if putter == nil {
		return FlushResult{}, fmt.Errorf("executionlog: nil putter")
	}
	chunks, err := s.List(executionID)
	if err != nil {
		return FlushResult{}, err
	}
	var res FlushResult
	res.Remaining = len(chunks)
	for i, c := range chunks {
		if err := ctx.Err(); err != nil {
			res.Remaining = len(chunks) - i
			return res, err
		}
		key, err := putter.Key(executionID, c.Seq, c.Stream)
		if err != nil {
			res.Remaining = len(chunks) - i
			return res, fmt.Errorf("executionlog: key for %s seq %d: %w", executionID, c.Seq, err)
		}
		if err := putter.Put(ctx, key, c.Data); err != nil {
			res.Remaining = len(chunks) - i
			return res, fmt.Errorf("executionlog: upload %s: %w", key, err)
		}
		if err := s.Remove(executionID, c.Seq, c.Stream); err != nil {
			res.Remaining = len(chunks) - i
			return res, err
		}
		res.Uploaded++
		res.Bytes += int64(len(c.Data))
		res.Remaining--
	}
	return res, nil
}

// ObjectStorePutter adapts an objectstore.Client to Putter. Keys live in the
// logs namespace with one nested segment per execution and a zero-padded
// sequence number followed by the stream name, so object listing order matches
// sequence order and the key is identical on every retry.
type ObjectStorePutter struct {
	Client *objectstore.Client
}

// Key returns the prefixed object key for one chunk through the adapter's key
// allocator, which also enforces the namespace and key character rules.
func (p ObjectStorePutter) Key(executionID string, seq uint64, stream Stream) (string, error) {
	if p.Client == nil {
		return "", errors.New("executionlog: nil object store client")
	}
	if !ValidExecutionID(executionID) {
		return "", fmt.Errorf("%w: %q", ErrInvalidExecution, executionID)
	}
	if seq == 0 {
		return "", fmt.Errorf("%w: sequence must start at 1", ErrInvalidChunk)
	}
	if !ValidStream(stream) {
		return "", fmt.Errorf("%w: %q", ErrInvalidStream, string(stream))
	}
	id := fmt.Sprintf("%s/%012d-%s.log", executionID, seq, string(stream))
	return p.Client.Key(objectstore.NamespaceLogs, id)
}

// Put stores one chunk as a single immutable object. The upload is bounded by
// the exact chunk length; the adapter returns the digest it measured and the
// stored size is checked against the chunk length so a short write is not
// mistaken for a stored chunk.
func (p ObjectStorePutter) Put(ctx context.Context, key string, data []byte) error {
	if p.Client == nil {
		return errors.New("executionlog: nil object store client")
	}
	res, err := p.Client.Upload(ctx, key, bytes.NewReader(data), objectstore.UploadOptions{
		MaxBytes:    int64(len(data)),
		ContentType: "application/octet-stream",
	})
	if err != nil {
		return err
	}
	if res.Size != int64(len(data)) {
		return fmt.Errorf("executionlog: uploaded %d bytes for %s, want %d", res.Size, key, len(data))
	}
	return nil
}
