package objectstore

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// abortTimeout bounds the cleanup request. Cleanup runs on a context detached
// from the caller so a cancelled upload still releases its parts.
const abortTimeout = 30 * time.Second

type completedPart struct {
	Number int
	ETag   string
}

// S3-compatible services differ in the wrapping element name (AWS answers
// CompleteMultipartUploadResult, some gateways CompleteMultipartUploadOutput), so
// the response structs read the fields they need instead of pinning one vendor's
// envelope. The values themselves are still validated below.
type initiateResult struct {
	UploadID string `xml:"UploadId"`
}

type completeRequest struct {
	XMLName xml.Name              `xml:"CompleteMultipartUpload"`
	Parts   []completeRequestPart `xml:"Part"`
}

type completeRequestPart struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeResult struct {
	ETag string `xml:"ETag"`
	// The service can answer 200 with an error document; both are decoded so a
	// failed commit is never mistaken for a completed object.
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

type listUploadsResult struct {
	XMLName            xml.Name         `xml:"ListMultipartUploadsResult"`
	IsTruncated        bool             `xml:"IsTruncated"`
	NextKeyMarker      string           `xml:"NextKeyMarker"`
	NextUploadIDMarker string           `xml:"NextUploadIdMarker"`
	Uploads            []listUploadItem `xml:"Upload"`
}

type listUploadItem struct {
	Key       string `xml:"Key"`
	UploadID  string `xml:"UploadId"`
	Initiated string `xml:"Initiated"`
}

func (c *Client) createMultipart(ctx context.Context, key, contentTypeHint string, meta map[string]string) (string, error) {
	query := url.Values{}
	query.Set("uploads", "")
	headers := map[string]string{"Content-Type": contentType(contentTypeHint)}
	for k, v := range meta {
		headers[k] = v
	}
	var result initiateResult
	if _, err := c.doXML(ctx, http.MethodPost, c.bucketPath(key, query), headers, &result, "create-multipart"); err != nil {
		return "", err
	}
	if result.UploadID == "" {
		return "", fmt.Errorf("objectstore: create-multipart %s: response carried no upload id", key)
	}
	return result.UploadID, nil
}

func (c *Client) uploadPart(ctx context.Context, key, uploadID string, number int, chunk []byte) (string, error) {
	query := url.Values{}
	query.Set("partNumber", fmt.Sprintf("%d", number))
	query.Set("uploadId", uploadID)
	headers := map[string]string{"Content-Type": "application/octet-stream"}
	resp, err := c.do(ctx, http.MethodPut, c.bucketPath(key, query), sha256Hex(chunk), headers, chunk, fmt.Sprintf("upload-part-%d", number))
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	etag := resp.Header.Get("ETag")
	if etag == "" {
		return "", fmt.Errorf("objectstore: upload-part %d of %s: response carried no ETag", number, key)
	}
	return etag, nil
}

func (c *Client) completeMultipart(ctx context.Context, key, uploadID string, parts []completedPart) (string, error) {
	if len(parts) == 0 {
		return "", fmt.Errorf("objectstore: complete %s: no parts", key)
	}
	body := completeRequest{Parts: make([]completeRequestPart, 0, len(parts))}
	for _, p := range parts {
		body.Parts = append(body.Parts, completeRequestPart{PartNumber: p.Number, ETag: p.ETag})
	}
	payload, err := xml.Marshal(body)
	if err != nil {
		return "", fmt.Errorf("objectstore: complete %s: encode: %w", key, err)
	}
	query := url.Values{}
	query.Set("uploadId", uploadID)
	headers := map[string]string{"Content-Type": "application/xml"}
	resp, err := c.do(ctx, http.MethodPost, c.bucketPath(key, query), sha256Hex(payload), headers, payload, "complete-multipart")
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	var result completeResult
	decoder := xml.NewDecoder(io.LimitReader(resp.Body, 1<<20))
	if err := decoder.Decode(&result); err != nil {
		return "", fmt.Errorf("objectstore: complete %s: decode: %w", key, err)
	}
	if result.Code != "" || result.ETag == "" {
		return "", &APIError{Op: "complete-multipart", Status: resp.StatusCode, Code: result.Code, Message: result.Message}
	}
	// Stat strips the quotes around an ETag, so the result of the commit must
	// be normalised the same way or the two views of one object disagree.
	return strings.Trim(result.ETag, `"`), nil
}

// abortUpload cancels the multipart upload and reports cause. The cleanup uses a
// detached context: cancelling the transfer must not cancel its own cleanup.
func (c *Client) abortUpload(ctx context.Context, key, uploadID string, cause error) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortTimeout)
	defer cancel()
	err := c.abortRaw(cleanupCtx, key, uploadID)
	if err == nil {
		return cause
	}
	abortErr := fmt.Errorf("%w: %s upload %s: %v", ErrAbortFailed, key, uploadID, err)
	if cause == nil {
		return abortErr
	}
	return errors.Join(cause, abortErr)
}

func (c *Client) abortRaw(ctx context.Context, key, uploadID string) error {
	query := url.Values{}
	query.Set("uploadId", uploadID)
	resp, err := c.do(ctx, http.MethodDelete, c.bucketPath(key, query), "", nil, nil, "abort-multipart")
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			// NoSuchUpload: the parts are already gone, which is the desired
			// end state.
			return nil
		}
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

// byteLimiter paces a transfer to a byte rate. It is deterministic: the clock
// and the sleep are injected, so a test can assert the pacing arithmetic
// without waiting.
type byteLimiter struct {
	rate  int64
	now   func() time.Time
	sleep func(context.Context, time.Duration) error
	start time.Time
	sent  int64
}

func newByteLimiter(rate int64, now func() time.Time, sleep func(context.Context, time.Duration) error) *byteLimiter {
	if rate <= 0 {
		return nil
	}
	return &byteLimiter{rate: rate, now: now, sleep: sleep}
}

// wait blocks until n more bytes may be sent. Because it blocks before the bytes
// are sent, the service never sees a burst and then a stall.
func (l *byteLimiter) wait(ctx context.Context, n int64) error {
	if l == nil || l.rate <= 0 || n <= 0 {
		return nil
	}
	if l.start.IsZero() {
		l.start = l.now()
	}
	l.sent += n
	allowed := time.Duration(float64(l.sent) / float64(l.rate) * float64(time.Second))
	if delay := allowed - l.now().Sub(l.start); delay > 0 {
		return l.sleep(ctx, delay)
	}
	return nil
}
