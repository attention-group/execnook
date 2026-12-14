package objectstore

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// do performs one S3 request with the retry policy of the client. payloadHash
// is the hex SHA-256 of the exact body; nil body means "empty body", which is
// still hashed rather than signed as UNSIGNED-PAYLOAD so a request cannot be
// replayed as a different one.
func (c *Client) do(ctx context.Context, method string, target *url.URL, payloadHash string, headers map[string]string, body []byte, op string) (*http.Response, error) {
	if payloadHash == "" {
		payloadHash = sha256Hex(body)
	}
	var lastErr error
	for attempt := 1; attempt <= c.cfg.Attempts; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(body))
		if err != nil {
			return nil, fmt.Errorf("objectstore: %s: %w", op, err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		if body != nil {
			req.ContentLength = int64(len(body))
		}
		c.sign(req, payloadHash)

		resp, err := c.http.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = fmt.Errorf("objectstore: %s: transport: %w", op, err)
			if attempt == c.cfg.Attempts {
				return nil, finalError(ctx, lastErr)
			}
			if !c.backoff(ctx, attempt) {
				return nil, finalError(ctx, lastErr)
			}
			continue
		}
		if resp.StatusCode < 400 {
			return resp, nil
		}
		apiErr := c.readAPIError(resp, op)
		if apiErr.Code == "NoSuchKey" || apiErr.Code == "NotFound" || resp.StatusCode == http.StatusNotFound {
			if !apiErr.Retryable() {
				return nil, fmt.Errorf("%w: %s %s", ErrObjectNotFound, op, target.Path)
			}
		}
		lastErr = apiErr
		if !apiErr.Retryable() || attempt == c.cfg.Attempts {
			return nil, lastErr
		}
		if !c.backoff(ctx, attempt) {
			return nil, finalError(ctx, lastErr)
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("objectstore: %s: no attempt ran", op)
	}
	return nil, lastErr
}

// doXML performs a request with the given headers and decodes the XML answer
// into out.
func (c *Client) doXML(ctx context.Context, method string, target *url.URL, headers map[string]string, out interface{}, op string) (int, error) {
	resp, err := c.do(ctx, method, target, "", headers, nil, op)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	decoder := xml.NewDecoder(io.LimitReader(resp.Body, 8<<20))
	if err := decoder.Decode(out); err != nil {
		return resp.StatusCode, fmt.Errorf("objectstore: %s: decode: %w", op, err)
	}
	return resp.StatusCode, nil
}

// finalError keeps the cancellation visible while preserving what failed.
func finalError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return errors.Join(ctxErr, err)
	}
	return err
}

// backoff waits before the next attempt. It returns false when the context is
// done, so a cancelled caller stops promptly instead of finishing the schedule.
func (c *Client) backoff(ctx context.Context, attempt int) bool {
	delay := defaultRetryBackoff << (attempt - 1)
	if delay > maxRetryBackoff {
		delay = maxRetryBackoff
	}
	return c.sleep(ctx, delay) == nil
}

func (c *Client) readAPIError(resp *http.Response, op string) *APIError {
	defer func() { _ = resp.Body.Close() }()
	apiErr := &APIError{Op: op, Status: resp.StatusCode, Message: resp.Status}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	var payload struct {
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	}
	if len(raw) > 0 && xml.Unmarshal(raw, &payload) == nil {
		apiErr.Code = strings.TrimSpace(payload.Code)
		if msg := strings.TrimSpace(payload.Message); msg != "" {
			apiErr.Message = msg
		}
	}
	return apiErr
}

// bucketPath builds the request URL for one object and query. The bucket is
// addressed in the path when the configuration asks for it, otherwise in the
// host; the canonical path and the wire path are the same string, which is what
// lets the signature verify.
func (c *Client) bucketPath(key string, query url.Values) *url.URL {
	u := *c.origin
	var path string
	if c.cfg.PathStyle {
		path = "/" + c.bucket
	} else {
		u.Host = c.bucket + "." + c.origin.Host
		path = ""
	}
	if key != "" {
		path += "/" + encodePath(key)
	} else if path == "" {
		path = "/"
	}
	u.Path = path
	u.RawPath = path
	u.RawQuery = canonicalQuery(query)
	return &u
}

// encodePath percent-encodes everything outside the unreserved set, leaving
// separators intact. Keys are validated to unreserved characters, so this is a
// guard for keys produced elsewhere rather than a transformation.
func encodePath(p string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(p))
	for i := 0; i < len(p); i++ {
		ch := p[i]
		switch {
		case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z', ch >= '0' && ch <= '9':
			b.WriteByte(ch)
		case ch == '-', ch == '_', ch == '.', ch == '~', ch == '/':
			b.WriteByte(ch)
		default:
			b.WriteByte('%')
			b.WriteByte(hex[ch>>4])
			b.WriteByte(hex[ch&0x0f])
		}
	}
	return b.String()
}

// canonicalQuery encodes query parameters the way SigV4 requires: sorted by
// name, space as %20 rather than '+'. url.Values.Encode would sign something
// the service reads differently.
func canonicalQuery(values url.Values) string {
	if len(values) == 0 {
		return ""
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sortStrings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(encodeQueryComponent(k))
		b.WriteByte('=')
		b.WriteString(encodeQueryComponent(values.Get(k)))
	}
	return b.String()
}

func encodeQueryComponent(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch {
		case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z', ch >= '0' && ch <= '9':
			b.WriteByte(ch)
		case ch == '-', ch == '_', ch == '.', ch == '~':
			b.WriteByte(ch)
		default:
			b.WriteByte('%')
			b.WriteByte(hex[ch>>4])
			b.WriteByte(hex[ch&0x0f])
		}
	}
	return b.String()
}

func sortStrings(v []string) {
	for i := 1; i < len(v); i++ {
		for j := i; j > 0 && v[j] < v[j-1]; j-- {
			v[j], v[j-1] = v[j-1], v[j]
		}
	}
}
