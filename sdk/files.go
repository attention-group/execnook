package sdk

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

type WorkspacePath struct {
	Path string `json:"path"`
	Kind string `json:"kind"` // file or archive (uncompressed tar)
}

type Operation struct {
	ID         string `json:"id"`
	SandboxID  string `json:"sandbox_id"`
	Kind       string `json:"kind"`
	Status     string `json:"status"`
	ArtifactID string `json:"artifact_id,omitempty"`
}

type Artifact struct {
	ID                string    `json:"id"`
	Kind              string    `json:"kind"`
	SourceSandboxID   string    `json:"source_sandbox_id"`
	SourceOperationID string    `json:"source_operation_id"`
	SourcePath        string    `json:"source_path"`
	SizeBytes         int64     `json:"size_bytes"`
	SHA256            string    `json:"sha256"`
	ExpiresAt         time.Time `json:"expires_at"`
}

// Upload hashes the remaining input and streams it from the same offset.
// Reuse the key with identical input to resume a received or completed session.
func (c *Client) Upload(ctx context.Context, sandboxID, key string, target WorkspacePath, src io.ReadSeeker) (Operation, error) {
	if !validID(sandboxID) || src == nil {
		return Operation{}, errors.New("execnook: sandbox ID and upload source required")
	}
	if err := ctx.Err(); err != nil {
		return Operation{}, err
	}
	start, err := src.Seek(0, io.SeekCurrent)
	if err != nil {
		return Operation{}, err
	}
	hash := sha256.New()
	size, err := io.Copy(hash, src)
	if err != nil {
		return Operation{}, err
	}
	if _, err = src.Seek(start, io.SeekStart); err != nil {
		return Operation{}, err
	}
	reservation := struct {
		WorkspacePath
		SizeBytes int64  `json:"size_bytes"`
		SHA256    string `json:"sha256"`
	}{target, size, fmt.Sprintf("%x", hash.Sum(nil))}
	var session struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	path := "/sandboxes/" + url.PathEscape(sandboxID) + "/uploads"
	if err := c.do(ctx, http.MethodPost, path, key, reservation, &session); err != nil {
		return Operation{}, err
	}
	if !validID(session.ID) {
		return Operation{}, errors.New("execnook: invalid upload ID")
	}
	path += "/" + url.PathEscape(session.ID)
	switch session.Status {
	case "reserved":
		var body io.Reader = io.LimitReader(src, size)
		if size == 0 {
			body = http.NoBody
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.base+path+"/content", body)
		if err != nil {
			return Operation{}, err
		}
		req.ContentLength = size
		req.Header.Set("Content-Type", "application/octet-stream")
		resp, err := c.send(req, "application/json")
		if err != nil {
			return Operation{}, err
		}
		resp.Body.Close()
	case "received", "completed":
	case "expired":
		return Operation{}, errors.New("execnook: upload expired")
	default:
		return Operation{}, errors.New("execnook: unexpected upload status")
	}
	var op Operation
	err = c.do(ctx, http.MethodPost, path+"/complete", "", nil, &op)
	return op, err
}

func (c *Client) Export(ctx context.Context, sandboxID, key string, source WorkspacePath) (Operation, error) {
	if !validID(sandboxID) {
		return Operation{}, errors.New("execnook: invalid sandbox ID")
	}
	var op Operation
	err := c.do(ctx, http.MethodPost, "/sandboxes/"+url.PathEscape(sandboxID)+"/exports", key, source, &op)
	return op, err
}

func (c *Client) GetOperation(ctx context.Context, id string) (Operation, error) {
	if !validID(id) {
		return Operation{}, errors.New("execnook: invalid operation ID")
	}
	var op Operation
	err := c.do(ctx, http.MethodGet, "/operations/"+url.PathEscape(id), "", nil, &op)
	return op, err
}

// WaitOperation returns the terminal state, including failed or interrupted operations.
func (c *Client) WaitOperation(ctx context.Context, id string) (Operation, error) {
	return wait(ctx, c.GetOperation, id, func(op Operation) bool { return op.Status == "queued" || op.Status == "running" })
}

func (c *Client) GetArtifact(ctx context.Context, id string) (Artifact, error) {
	if !validID(id) {
		return Artifact{}, errors.New("execnook: invalid artifact ID")
	}
	var result Artifact
	err := c.do(ctx, http.MethodGet, "/artifacts/"+url.PathEscape(id), "", nil, &result)
	return result, err
}

// Download streams to dst and verifies size and SHA-256. Discard partial
// output on any error, including a digest mismatch after the final write.
func (c *Client) Download(ctx context.Context, id string, dst io.Writer) error {
	if dst == nil {
		return errors.New("execnook: download destination required")
	}
	meta, err := c.GetArtifact(ctx, id)
	if err != nil {
		return err
	}
	if meta.ID != id || meta.SizeBytes < 0 || len(meta.SHA256) != sha256.Size*2 {
		return errors.New("execnook: invalid artifact metadata")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/artifacts/"+url.PathEscape(id)+"/content", nil)
	if err != nil {
		return err
	}
	resp, err := c.send(req, "application/octet-stream")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	hash := sha256.New()
	body := &io.LimitedReader{R: resp.Body, N: meta.SizeBytes}
	n, err := io.Copy(io.MultiWriter(dst, hash), body)
	if err != nil {
		return err
	}
	if _, err = io.CopyN(io.Discard, resp.Body, 1); err != io.EOF {
		if err != nil {
			return err
		}
		return errors.New("execnook: oversized artifact")
	}
	if n != meta.SizeBytes || fmt.Sprintf("%x", hash.Sum(nil)) != meta.SHA256 {
		return errors.New("execnook: artifact size or SHA-256 mismatch")
	}
	return nil
}
