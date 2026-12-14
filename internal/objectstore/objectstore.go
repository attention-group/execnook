// Package objectstore is the node-side adapter for the S3-compatible object
// store that keeps uploads, exported artifacts and execution log chunks.
//
// The adapter is deliberately smaller than an SDK: it speaks the handful of
// S3 operations the design requires (bounded streaming upload with multipart
// parts, commit, abort, metadata query, download, delete, health and
// incomplete-upload listing) over plain net/http, so the node carries no
// third-party client dependency. SigV4 signing lives in sigv4.go, the transfer
// protocol in transfer.go.
//
// Two invariants matter for the rest of the node:
//
//   - Object keys are allocated by the application, never by a caller-supplied
//     path. Key rejects traversal and characters that would need escaping
//     (other than the separators of a nested identifier), so the signed
//     canonical path and the wire path can never disagree.
//   - A failed transfer never leaves a committed object behind. Parts that have
//     been accepted are aborted even when the caller's context is already
//     cancelled, and a failed abort is reported (ErrAbortFailed) instead of
//     being swallowed, so the reconcile task can find the leftover upload.
package objectstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// MinPartSize is the smallest part S3 accepts for every part but the last.
	// It is a protocol constant, not a tuning knob: smaller parts are rejected
	// by the service, so the adapter must not silently accept them.
	MinPartSize int64 = 5 << 20
	// MaxParts is the S3 limit for one multipart upload.
	MaxParts = 10000
	// MaxKeyLength bounds an allocated key so header and path limits are not
	// reached from inside the application.
	MaxKeyLength = 512

	defaultAttempts      = 4
	defaultAttemptTime   = 5 * time.Minute
	defaultRetryBackoff  = 200 * time.Millisecond
	maxRetryBackoff      = 5 * time.Second
	sha256MetadataHeader = "x-amz-meta-sha256"
)

// Namespace separates the object families the design keeps apart. Staging
// objects are never published; published objects are the only ones a download
// may resolve; log chunks are retained independently of execution metadata.
type Namespace string

const (
	NamespaceStaging   Namespace = "staging"
	NamespacePublished Namespace = "published"
	NamespaceLogs      Namespace = "logs"
)

// Errors callers branch on. Everything else is wrapped with operation context.
var (
	// ErrInvalidKey means the key is empty, too long, or not a safe object
	// path. It never means "the object is absent".
	ErrInvalidKey = errors.New("objectstore: invalid object key")
	// ErrObjectNotFound means the service answered 404 for a named object.
	ErrObjectNotFound = errors.New("objectstore: object not found")
	// ErrSizeExceeded means the stream passed the byte budget of the transfer.
	// The upload has been aborted before this is returned.
	ErrSizeExceeded = errors.New("objectstore: transfer exceeds the byte budget")
	// ErrChecksumMismatch means the bytes read back do not match the size or
	// the SHA-256 recorded when the object was written.
	ErrChecksumMismatch = errors.New("objectstore: checksum mismatch")
	// ErrAbortFailed means an interrupted upload could not be cancelled. The
	// upload id stays valid on the service, so a later reconcile pass must
	// finish the cleanup; it is joined with the original transfer error.
	ErrAbortFailed = errors.New("objectstore: multipart upload could not be aborted")
	// ErrNotConfigured means the adapter was built without an endpoint,
	// bucket or credentials.
	ErrNotConfigured = errors.New("objectstore: incomplete configuration")
)

// APIError is an error response from the object service.
type APIError struct {
	Op      string
	Status  int
	Code    string
	Message string
}

func (e *APIError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("objectstore: %s: status %d: %s", e.Op, e.Status, e.Message)
	}
	return fmt.Sprintf("objectstore: %s: status %d: %s: %s", e.Op, e.Status, e.Code, e.Message)
}

// Retryable reports whether the same request may succeed later. Only throttling
// and server faults are retried; a 403 or a 404 is a decision, not a hiccup.
func (e *APIError) Retryable() bool {
	return e.Status == http.StatusTooManyRequests || e.Status >= 500
}

// Config is the node's object store configuration.
type Config struct {
	// Endpoint is the service origin, e.g. https://s3.example.internal or
	// http://127.0.0.1:9000 for a loopback object store used by tests.
	Endpoint string
	// Region is the SigV4 region the bucket lives in.
	Region string
	Bucket string
	// AccessKey and SecretKey are the node service account. The node never
	// accepts them from a request.
	AccessKey string
	SecretKey string
	// SessionToken is optional; when set it is signed into every request.
	SessionToken string
	// Prefix is an optional namespace root inside the bucket so one bucket can
	// host several environments. It must be a plain key prefix.
	Prefix string
	// PathStyle addresses the bucket in the path (http://host/bucket/key).
	// Virtual-host addressing is the default.
	PathStyle bool
	// PartSize is the multipart part size. Zero means MinPartSize.
	PartSize int64
	// Attempts bounds the retries of one request. Zero means 4.
	Attempts int
	// AttemptTimeout bounds one HTTP attempt. Zero means 5 minutes.
	AttemptTimeout time.Duration
	// TransferBytesPerSecond limits upload and download throughput per
	// transfer. Zero means "no adapter limit"; the caller may still set a
	// per-transfer rate.
	TransferBytesPerSecond int64
	// Now is the clock used for signing and retry accounting. Zero means
	// time.Now; tests inject a fixed clock.
	Now func() time.Time
	// Transport replaces the HTTP transport (tests use a loopback transport).
	Transport http.RoundTripper
}

// ObjectInfo is the metadata HEAD returns for one object.
type ObjectInfo struct {
	Key          string
	Size         int64
	ETag         string
	SHA256       string
	ContentType  string
	LastModified time.Time
	VersionID    string
}

// MultipartUpload is one started but uncommitted upload. The reconcile task
// aborts these once they are past their deadline; the adapter only reports
// what the service says.
type MultipartUpload struct {
	Key       string
	UploadID  string
	Initiated time.Time
}

// Client talks to one bucket. It is safe for concurrent use.
type Client struct {
	cfg    Config
	bucket string
	origin *url.URL
	http   *http.Client
	now    func() time.Time
	sleep  func(context.Context, time.Duration) error
}

// New validates the configuration and builds the client.
func New(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" || strings.TrimSpace(cfg.Bucket) == "" {
		return nil, fmt.Errorf("%w: endpoint and bucket are required", ErrNotConfigured)
	}
	if cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, fmt.Errorf("%w: credentials are required", ErrNotConfigured)
	}
	if cfg.Region == "" {
		return nil, fmt.Errorf("%w: region is required", ErrNotConfigured)
	}
	origin, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("%w: endpoint: %v", ErrNotConfigured, err)
	}
	if origin.Scheme != "https" && !(origin.Scheme == "http" && isLoopbackHost(origin.Hostname())) {
		return nil, fmt.Errorf("%w: endpoint must use https (loopback http is allowed for a local object store)", ErrNotConfigured)
	}
	if origin.RawQuery != "" || origin.Fragment != "" || origin.Path != "" && origin.Path != "/" {
		return nil, fmt.Errorf("%w: endpoint must be an origin without path or query", ErrNotConfigured)
	}
	cfg.Endpoint = strings.TrimSuffix(cfg.Endpoint, "/")

	part := cfg.PartSize
	if part == 0 {
		part = MinPartSize
	}
	if part < MinPartSize {
		return nil, fmt.Errorf("%w: part size %d is below the S3 minimum of %d", ErrNotConfigured, part, MinPartSize)
	}
	cfg.PartSize = part
	if cfg.Attempts == 0 {
		cfg.Attempts = defaultAttempts
	}
	if cfg.Attempts < 1 {
		return nil, fmt.Errorf("%w: attempts must be at least 1", ErrNotConfigured)
	}
	if cfg.AttemptTimeout == 0 {
		cfg.AttemptTimeout = defaultAttemptTime
	}
	if cfg.TransferBytesPerSecond < 0 {
		return nil, fmt.Errorf("%w: transfer rate cannot be negative", ErrNotConfigured)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if err := validatePrefix(cfg.Prefix); err != nil {
		return nil, err
	}
	transport := cfg.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	return &Client{
		cfg:    cfg,
		bucket: cfg.Bucket,
		origin: origin,
		http:   &http.Client{Transport: transport},
		now:    cfg.Now,
		sleep:  sleepContext,
	}, nil
}

// Key allocates the key of one object inside a namespace. The application owns
// the identifier; the adapter owns the shape, so two object families can never
// collide and no caller can reach another namespace with a crafted path.
func (c *Client) Key(ns Namespace, id string) (string, error) {
	switch ns {
	case NamespaceStaging, NamespacePublished, NamespaceLogs:
	default:
		return "", fmt.Errorf("%w: unknown namespace %q", ErrInvalidKey, string(ns))
	}
	// The identifier may be nested (log chunks are grouped per execution), but
	// every segment goes through the same gate as a whole key.
	if err := validateKey(id); err != nil {
		return "", err
	}
	key := string(ns) + "/" + id
	if c.cfg.Prefix != "" {
		key = c.cfg.Prefix + "/" + key
	}
	if len(key) > MaxKeyLength {
		return "", fmt.Errorf("%w: key longer than %d bytes", ErrInvalidKey, MaxKeyLength)
	}
	return key, nil
}

// validateKey is the single gate every request path goes through. It keeps keys
// to the characters that need no re-encoding, which is what makes the signed
// canonical path and the wire path identical.
func validateKey(key string) error {
	if key == "" {
		return fmt.Errorf("%w: empty", ErrInvalidKey)
	}
	if len(key) > MaxKeyLength {
		return fmt.Errorf("%w: longer than %d bytes", ErrInvalidKey, MaxKeyLength)
	}
	if strings.HasPrefix(key, "/") {
		return fmt.Errorf("%w: must be relative", ErrInvalidKey)
	}
	for _, segment := range strings.Split(key, "/") {
		if err := validateKeySegment(segment); err != nil {
			return err
		}
	}
	return nil
}

func validateKeySegment(segment string) error {
	if segment == "" || segment == "." || segment == ".." {
		return fmt.Errorf("%w: empty or relative segment", ErrInvalidKey)
	}
	for i := 0; i < len(segment); i++ {
		b := segment[i]
		switch {
		case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9':
		case b == '-', b == '_', b == '.', b == '=':
		default:
			return fmt.Errorf("%w: character %q is not allowed", ErrInvalidKey, b)
		}
	}
	return nil
}

func validatePrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	trimmed := strings.TrimSuffix(prefix, "/")
	if trimmed == "" {
		return fmt.Errorf("%w: prefix must not be a bare slash", ErrInvalidKey)
	}
	return validateKey(trimmed)
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Health proves the bucket is readable with the node credentials. It is the
// check the node runs at startup; a permission problem is reported as an
// APIError so the operator sees "denied" rather than "unavailable".
func (c *Client) Health(ctx context.Context) error {
	resp, err := c.do(ctx, http.MethodHead, c.bucketPath("", nil), "", nil, nil, "health")
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

// Stat returns the metadata of one object without downloading it.
func (c *Client) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	if err := validateKey(key); err != nil {
		return ObjectInfo{}, err
	}
	resp, err := c.do(ctx, http.MethodHead, c.bucketPath(key, nil), "", nil, nil, "stat")
	if err != nil {
		return ObjectInfo{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	info := ObjectInfo{
		Key:          key,
		Size:         resp.ContentLength,
		ETag:         strings.Trim(resp.Header.Get("ETag"), `"`),
		SHA256:       resp.Header.Get(sha256MetadataHeader),
		ContentType:  resp.Header.Get("Content-Type"),
		VersionID:    resp.Header.Get("x-amz-version-id"),
		LastModified: c.now(),
	}
	if lm := resp.Header.Get("Last-Modified"); lm != "" {
		if parsed, err := http.ParseTime(lm); err == nil {
			info.LastModified = parsed
		}
	}
	return info, nil
}

// Delete removes one object. A missing object is not an error: the caller is
// reconciling, and "already gone" is the state it wanted.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	if err := validateKey(key); err != nil {
		return false, err
	}
	resp, err := c.do(ctx, http.MethodDelete, c.bucketPath(key, nil), "", nil, nil, "delete")
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return true, nil
}

// UploadResult records what was written. SHA256 is the digest computed while
// streaming, not a second pass over the bytes.
type UploadResult struct {
	Key       string
	Size      int64
	SHA256    string
	ETag      string
	Parts     int
	Multipart bool
}

// UploadOptions tunes one upload.
type UploadOptions struct {
	// MaxBytes is the hard byte budget of this upload. Zero means "no budget":
	// the transfer is then unbounded in size but still bounded in memory (one
	// part at a time). The caller derives the budget from the upload session.
	MaxBytes int64
	// BytesPerSecond overrides the configuration rate for this transfer.
	BytesPerSecond int64
	ContentType    string
	// Metadata is stored with the object. A caller-supplied sha256 value is
	// refused: the digest is the adapter's measurement, never an assertion it
	// has not checked.
	Metadata map[string]string
	// PartSize overrides the configuration part size.
	PartSize int64
}

// Upload streams body into key with bounded memory: at most one part is held in
// RAM, and the digest is computed from the same bytes that are sent.
//
// If the stream fails, the byte budget is exceeded, or the context is
// cancelled, the multipart upload is aborted with a fresh context so a
// cancelled caller cannot leave parts behind. A failed abort is joined into the
// returned error as ErrAbortFailed.
//
// The digest is always returned. It is also stored in the object metadata when
// it is known before the body is sent (an empty or single-PUT object); for a
// multipart object the digest is only known when the last part has been read,
// and S3 fixes metadata at create time, so the caller's operation record is
// where it belongs. Download takes that recorded digest as its expectation.
func (c *Client) Upload(ctx context.Context, key string, body io.Reader, opts UploadOptions) (UploadResult, error) {
	if err := validateKey(key); err != nil {
		return UploadResult{}, err
	}
	if body == nil {
		return UploadResult{}, fmt.Errorf("objectstore: upload %s: nil body", key)
	}
	partSize := opts.PartSize
	if partSize == 0 {
		partSize = c.cfg.PartSize
	}
	if partSize < MinPartSize {
		return UploadResult{}, fmt.Errorf("objectstore: upload %s: part size %d is below the S3 minimum of %d", key, partSize, MinPartSize)
	}
	maxBytes := opts.MaxBytes
	rate := opts.BytesPerSecond
	if rate == 0 {
		rate = c.cfg.TransferBytesPerSecond
	}
	meta, err := uploadMetadata(opts.Metadata)
	if err != nil {
		return UploadResult{}, err
	}

	lim := newByteLimiter(rate, c.now, c.sleep)
	digest := sha256.New()
	buf := make([]byte, partSize)

	first, readErr := readPart(body, buf)
	if readErr != nil && readErr != io.EOF {
		return UploadResult{}, fmt.Errorf("objectstore: upload %s: read: %w", key, readErr)
	}
	if first == 0 {
		return c.putEmpty(ctx, key, opts, meta)
	}
	if maxBytes > 0 && int64(first) > maxBytes {
		return UploadResult{}, fmt.Errorf("%w: %s: %d bytes read, budget %d", ErrSizeExceeded, key, first, maxBytes)
	}

	uploadID, err := c.createMultipart(ctx, key, opts.ContentType, meta)
	if err != nil {
		return UploadResult{}, err
	}

	parts := make([]completedPart, 0, 8)
	total := int64(0)
	chunk := buf[:first]
	for {
		total += int64(len(chunk))
		if maxBytes > 0 && total > maxBytes {
			return UploadResult{}, c.abortUpload(ctx, key, uploadID,
				fmt.Errorf("%w: %s: %d bytes read, budget %d", ErrSizeExceeded, key, total, maxBytes))
		}
		if _, err := digest.Write(chunk); err != nil {
			return UploadResult{}, c.abortUpload(ctx, key, uploadID, fmt.Errorf("objectstore: upload %s: digest: %w", key, err))
		}
		if len(parts) >= MaxParts {
			return UploadResult{}, c.abortUpload(ctx, key, uploadID,
				fmt.Errorf("objectstore: upload %s: more than %d parts", key, MaxParts))
		}
		if err := lim.wait(ctx, int64(len(chunk))); err != nil {
			return UploadResult{}, c.abortUpload(ctx, key, uploadID, err)
		}
		etag, err := c.uploadPart(ctx, key, uploadID, len(parts)+1, chunk)
		if err != nil {
			return UploadResult{}, c.abortUpload(ctx, key, uploadID, err)
		}
		parts = append(parts, completedPart{Number: len(parts) + 1, ETag: etag})
		chunk = chunk[:0]
		if readErr == io.EOF {
			break
		}
		n, err := readPart(body, buf)
		readErr = err
		if err != nil && err != io.EOF {
			return UploadResult{}, c.abortUpload(ctx, key, uploadID, fmt.Errorf("objectstore: upload %s: read: %w", key, err))
		}
		if n == 0 {
			break
		}
		chunk = buf[:n]
	}

	etag, err := c.completeMultipart(ctx, key, uploadID, parts)
	if err != nil {
		// The commit answer may have been lost; the abort is best effort and
		// the reconcile task treats a completed upload as success by digest.
		return UploadResult{}, c.abortUpload(ctx, key, uploadID, err)
	}
	return UploadResult{
		Key:       key,
		Size:      total,
		SHA256:    hex.EncodeToString(digest.Sum(nil)),
		ETag:      etag,
		Parts:     len(parts),
		Multipart: true,
	}, nil
}

func (c *Client) putEmpty(ctx context.Context, key string, opts UploadOptions, meta map[string]string) (UploadResult, error) {
	sum := sha256.Sum256(nil)
	headers := map[string]string{"Content-Type": contentType(opts.ContentType)}
	for k, v := range meta {
		headers[k] = v
	}
	headers[sha256MetadataHeader] = hex.EncodeToString(sum[:])
	// An empty body has no parts; S3 rejects a multipart commit without them,
	// so the adapter sends a single signed PUT instead.
	resp, err := c.do(ctx, http.MethodPut, c.bucketPath(key, nil), sha256Hex(nil), headers, []byte{}, "upload")
	if err != nil {
		return UploadResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return UploadResult{
		Key:    key,
		Size:   0,
		SHA256: hex.EncodeToString(sum[:]),
		ETag:   strings.Trim(resp.Header.Get("ETag"), `"`),
	}, nil
}

// DownloadOptions tunes one download.
type DownloadOptions struct {
	// BytesPerSecond overrides the configuration rate for this transfer.
	BytesPerSecond int64
	// ExpectedSHA256 is the digest the caller recorded when the object was
	// committed. It is the authoritative expectation for a multipart object,
	// whose digest cannot be known when the metadata is set.
	ExpectedSHA256 string
}

// DownloadResult records what was read back.
type DownloadResult struct {
	Key      string
	Size     int64
	SHA256   string
	Verified bool
}

// Download streams one object into w and verifies it before reporting success.
// The size is always checked against Content-Length. The digest is checked
// against opts.ExpectedSHA256 when the caller supplies the digest it recorded,
// otherwise against the SHA-256 stored in the object metadata; a mismatch
// returns ErrChecksumMismatch, so a caller never publishes bytes that were not
// the ones committed. Verified reports whether a digest comparison happened.
func (c *Client) Download(ctx context.Context, key string, w io.Writer, opts DownloadOptions) (DownloadResult, error) {
	if err := validateKey(key); err != nil {
		return DownloadResult{}, err
	}
	if w == nil {
		return DownloadResult{}, fmt.Errorf("objectstore: download %s: nil writer", key)
	}
	bytesPerSecond := opts.BytesPerSecond
	if bytesPerSecond == 0 {
		bytesPerSecond = c.cfg.TransferBytesPerSecond
	}
	resp, err := c.do(ctx, http.MethodGet, c.bucketPath(key, nil), "", nil, nil, "download")
	if err != nil {
		return DownloadResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	lim := newByteLimiter(bytesPerSecond, c.now, c.sleep)
	digest := sha256.New()
	buf := make([]byte, 64<<10)
	total := int64(0)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if err := lim.wait(ctx, int64(n)); err != nil {
				return DownloadResult{}, err
			}
			if _, err := digest.Write(buf[:n]); err != nil {
				return DownloadResult{}, fmt.Errorf("objectstore: download %s: digest: %w", key, err)
			}
			if _, err := w.Write(buf[:n]); err != nil {
				return DownloadResult{}, fmt.Errorf("objectstore: download %s: write: %w", key, err)
			}
			total += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return DownloadResult{}, fmt.Errorf("objectstore: download %s: read: %w", key, readErr)
		}
	}
	sum := hex.EncodeToString(digest.Sum(nil))
	result := DownloadResult{Key: key, Size: total, SHA256: sum}
	if resp.ContentLength >= 0 && resp.ContentLength != total {
		return result, fmt.Errorf("%w: %s: read %d bytes, object is %d", ErrChecksumMismatch, key, total, resp.ContentLength)
	}
	recorded := strings.ToLower(strings.TrimSpace(opts.ExpectedSHA256))
	if recorded == "" {
		recorded = strings.ToLower(strings.TrimSpace(resp.Header.Get(sha256MetadataHeader)))
	}
	if recorded != "" {
		if recorded != sum {
			return result, fmt.Errorf("%w: %s: read sha256 %s, expected %s", ErrChecksumMismatch, key, sum, recorded)
		}
		result.Verified = true
	}
	return result, nil
}

// AbortUpload cancels one multipart upload. It is exported so the reconcile
// task can retire uploads this process never finished.
func (c *Client) AbortUpload(ctx context.Context, key, uploadID string) error {
	if err := validateKey(key); err != nil {
		return err
	}
	if uploadID == "" {
		return fmt.Errorf("objectstore: abort %s: empty upload id", key)
	}
	return c.abortUpload(ctx, key, uploadID, nil)
}

// ListIncompleteUploads reports the parts-bearing uploads the service still
// holds under prefix. Reconcile compares them with live operations; the adapter
// itself never decides that an upload is stale.
func (c *Client) ListIncompleteUploads(ctx context.Context, prefix string) ([]MultipartUpload, error) {
	if prefix != "" {
		if err := validatePrefix(prefix); err != nil {
			return nil, err
		}
	}
	var out []MultipartUpload
	keyMarker, uploadMarker := "", ""
	for page := 0; page < 1000; page++ {
		query := url.Values{}
		query.Set("uploads", "")
		if prefix != "" {
			query.Set("prefix", prefix)
		}
		if keyMarker != "" {
			query.Set("key-marker", keyMarker)
		}
		if uploadMarker != "" {
			query.Set("upload-id-marker", uploadMarker)
		}
		var result listUploadsResult
		if _, err := c.doXML(ctx, http.MethodGet, c.bucketPath("", query), nil, &result, "list-uploads"); err != nil {
			return nil, err
		}
		for _, u := range result.Uploads {
			initiated, _ := time.Parse(time.RFC3339, u.Initiated)
			out = append(out, MultipartUpload{Key: u.Key, UploadID: u.UploadID, Initiated: initiated})
		}
		if !result.IsTruncated || result.NextKeyMarker == "" {
			return out, nil
		}
		keyMarker, uploadMarker = result.NextKeyMarker, result.NextUploadIDMarker
	}
	return nil, fmt.Errorf("objectstore: list-uploads: more than 1000 pages under %q", prefix)
}

func uploadMetadata(extra map[string]string) (map[string]string, error) {
	meta := make(map[string]string, len(extra)+1)
	for k, v := range extra {
		name := strings.ToLower(strings.TrimSpace(k))
		if name == "" {
			return nil, fmt.Errorf("objectstore: empty metadata name")
		}
		if name == "sha256" {
			// The digest is computed by the adapter; a caller value would make
			// verification trust the wrong number.
			return nil, fmt.Errorf("objectstore: metadata %q is reserved", k)
		}
		for i := 0; i < len(name); i++ {
			b := name[i]
			if !(b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '-') {
				return nil, fmt.Errorf("objectstore: metadata name %q is not allowed", k)
			}
		}
		meta["x-amz-meta-"+name] = v
	}
	return meta, nil
}

func contentType(v string) string {
	if v == "" {
		return "application/octet-stream"
	}
	return v
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// readPart fills buf from r, returning the number of bytes read. A short read
// with io.ErrUnexpectedEOF is reported as io.EOF: the stream simply ended
// between parts, which is a legal last part.
func readPart(r io.Reader, buf []byte) (int, error) {
	n, err := io.ReadFull(r, buf)
	if err == io.ErrUnexpectedEOF {
		return n, io.EOF
	}
	if err == nil {
		return n, nil
	}
	return n, err
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
