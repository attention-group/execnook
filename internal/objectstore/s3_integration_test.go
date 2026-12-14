package objectstore

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"
)

// The integration test runs against a real S3-compatible service. It is skipped
// unless EXECNOOK_S3_ENDPOINT is set, so a normal `go test ./...` stays green on
// a machine without an object store — and a skipped run never counts as a passed
// integration check. The bucket is created and removed by the test.
//
//	EXECNOOK_S3_ENDPOINT=http://127.0.0.1:9000 \
//	EXECNOOK_S3_BUCKET=execnook-integration \
//	EXECNOOK_S3_ACCESS_KEY=... EXECNOOK_S3_SECRET_KEY=... \
//	go test -count=1 -run TestIntegration ./internal/objectstore/ -v
func TestIntegrationAgainstAS3Service(t *testing.T) {
	endpoint := os.Getenv("EXECNOOK_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("EXECNOOK_S3_ENDPOINT is not set: no real object store to test against")
	}
	bucket := os.Getenv("EXECNOOK_S3_BUCKET")
	if bucket == "" {
		bucket = "execnook-integration"
	}
	client, err := New(Config{
		Endpoint:  endpoint,
		Region:    envOr("EXECNOOK_S3_REGION", "us-east-1"),
		Bucket:    bucket,
		AccessKey: os.Getenv("EXECNOOK_S3_ACCESS_KEY"),
		SecretKey: os.Getenv("EXECNOOK_S3_SECRET_KEY"),
		PathStyle: true,
		Attempts:  3,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()

	if err := client.createBucketForTest(ctx); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	t.Cleanup(func() {
		_ = client.deleteBucketForTest(context.Background())
	})

	t.Run("wrong secret is rejected by the service", func(t *testing.T) {
		wrong := *client
		wrong.cfg.SecretKey = "not-the-secret"
		err := wrong.Health(ctx)
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusForbidden {
			t.Fatalf("Health with a wrong secret = %v, want a 403 rejection", err)
		}
	})

	t.Run("multipart upload commits, stat and verified download agree", func(t *testing.T) {
		content := deterministicContent(int(11<<20) + 13)
		key, err := client.Key(NamespacePublished, "it-artifact.bin")
		if err != nil {
			t.Fatalf("Key: %v", err)
		}
		result, err := client.Upload(ctx, key, bytes.NewReader(content), UploadOptions{
			MaxBytes:    64 << 20,
			ContentType: "application/octet-stream",
			Metadata:    map[string]string{"origin": "integration"},
		})
		if err != nil {
			t.Fatalf("Upload: %v", err)
		}
		if result.Size != int64(len(content)) || result.Parts != 3 {
			t.Fatalf("result = %+v, want %d bytes in 3 parts", result, len(content))
		}
		if result.SHA256 != sha256Hex(content) {
			t.Fatalf("SHA256 = %s, want the digest of the streamed bytes", result.SHA256)
		}

		info, err := client.Stat(ctx, key)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if info.Size != int64(len(content)) {
			t.Fatalf("Stat size = %d, want %d", info.Size, len(content))
		}
		if info.ETag != "" && info.ETag != result.ETag {
			t.Fatalf("Stat etag = %q, complete etag = %q", info.ETag, result.ETag)
		}

		var out bytes.Buffer
		download, err := client.Download(ctx, key, &out, DownloadOptions{ExpectedSHA256: result.SHA256})
		if err != nil {
			t.Fatalf("Download: %v", err)
		}
		if !download.Verified || !bytes.Equal(out.Bytes(), content) {
			t.Fatalf("download verified=%v, %d bytes, want a verified copy", download.Verified, out.Len())
		}

		removed, err := client.Delete(ctx, key)
		if err != nil || !removed {
			t.Fatalf("Delete = %v, %v", removed, err)
		}
		if _, err := client.Stat(ctx, key); !errors.Is(err, ErrObjectNotFound) {
			t.Fatalf("Stat after delete = %v, want ErrObjectNotFound", err)
		}
	})

	t.Run("over-budget upload leaves no parts behind", func(t *testing.T) {
		key, err := client.Key(NamespaceStaging, "it-oversize.bin")
		if err != nil {
			t.Fatalf("Key: %v", err)
		}
		content := deterministicContent(int(12 << 20))
		if _, err := client.Upload(ctx, key, bytes.NewReader(content), UploadOptions{MaxBytes: 6 << 20}); !errors.Is(err, ErrSizeExceeded) {
			t.Fatalf("Upload error = %v, want ErrSizeExceeded", err)
		}
		uploads, err := client.ListIncompleteUploads(ctx, "staging/it-oversize.bin")
		if err != nil {
			t.Fatalf("ListIncompleteUploads: %v", err)
		}
		if len(uploads) != 0 {
			t.Fatalf("service still holds %d parts for an aborted upload: %+v", len(uploads), uploads)
		}
	})

	t.Run("pacing throttles a real transfer", func(t *testing.T) {
		key, err := client.Key(NamespaceStaging, "it-paced.bin")
		if err != nil {
			t.Fatalf("Key: %v", err)
		}
		content := deterministicContent(int(6 << 20))
		// 6 MiB at 12 MiB/s is 0.5 s of pacing; the floor is deliberately
		// generous so a slow emulated node does not make this flaky.
		start := time.Now()
		if _, err := client.Upload(ctx, key, bytes.NewReader(content), UploadOptions{
			MaxBytes:       64 << 20,
			BytesPerSecond: 12 << 20,
		}); err != nil {
			t.Fatalf("Upload: %v", err)
		}
		elapsed := time.Since(start)
		if elapsed < 400*time.Millisecond {
			t.Fatalf("paced upload finished in %s, want at least 0.4s for 6 MiB at 12 MiB/s", elapsed)
		}
		if _, err := client.Delete(ctx, key); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	})
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// createBucketForTest provisions the test bucket. The adapter has no
// bucket-management operation — storage is provisioned by deployment — so the
// test uses the signed request path directly.
func (c *Client) createBucketForTest(ctx context.Context) error {
	resp, err := c.do(ctx, http.MethodPut, c.bucketPath("", nil), sha256Hex(nil), nil, []byte{}, "create-bucket")
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && (apiErr.Code == "BucketAlreadyOwnedByYou" || apiErr.Code == "BucketAlreadyExists") {
			return nil
		}
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func (c *Client) deleteBucketForTest(ctx context.Context) error {
	u := c.bucketPath("", url.Values{})
	resp, err := c.do(ctx, http.MethodDelete, u, sha256Hex(nil), nil, nil, "delete-bucket")
	if err != nil {
		return err
	}
	return resp.Body.Close()
}
