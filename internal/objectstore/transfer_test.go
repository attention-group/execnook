package objectstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strconv"
	"sync"
	"testing"
	"time"
)

// fakeClock makes pacing arithmetic observable: a sleep advances the clock
// instead of blocking, so a test asserts the schedule without waiting for it.
type fakeClock struct {
	mu    sync.Mutex
	now   time.Time
	slept []time.Duration
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(_ context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.slept = append(c.slept, d)
	c.now = c.now.Add(d)
	return nil
}

func (c *fakeClock) total() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	var sum time.Duration
	for _, d := range c.slept {
		sum += d
	}
	return sum
}

func deterministicContent(n int) []byte {
	content := make([]byte, n)
	for i := range content {
		content[i] = byte(i*7 + 3)
	}
	return content
}

func TestUploadSplitsPartsCommitsAndDigests(t *testing.T) {
	fake, client := newFakeClient(t)
	content := deterministicContent(int(11<<20) + 7)
	key, err := client.Key(NamespaceStaging, "up-1.tar")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}

	result, err := client.Upload(context.Background(), key, bytes.NewReader(content), UploadOptions{
		MaxBytes:    64 << 20,
		ContentType: "application/x-tar",
		Metadata:    map[string]string{"origin": "worker-1"},
	})
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if result.Size != int64(len(content)) {
		t.Fatalf("Size = %d, want %d", result.Size, len(content))
	}
	if result.Parts != 3 {
		t.Fatalf("Parts = %d, want 3 (5 MiB + 5 MiB + 1 MiB)", result.Parts)
	}
	if !result.Multipart {
		t.Fatalf("Multipart = false, want true")
	}
	if want := sha256Hex(content); result.SHA256 != want {
		t.Fatalf("SHA256 = %s, want %s", result.SHA256, want)
	}
	if result.ETag == "" {
		t.Fatalf("ETag is empty")
	}

	obj, ok := fake.object(key)
	if !ok {
		t.Fatalf("object %s was not committed", key)
	}
	if !bytes.Equal(obj.body, content) {
		t.Fatalf("committed %d bytes, want %d", len(obj.body), len(content))
	}
	if _, stored := obj.meta["sha256"]; stored {
		t.Fatalf("multipart object carries a sha256 metadata value that was not known at create time")
	}
	if obj.meta["origin"] != "worker-1" {
		t.Fatalf("stored metadata origin = %q, want worker-1", obj.meta["origin"])
	}
	if got := fake.callCount("create"); got != 1 {
		t.Fatalf("create calls = %d, want 1", got)
	}
	for part := 1; part <= 3; part++ {
		if got := fake.callCount("part" + strconv.Itoa(part)); got != 1 {
			t.Fatalf("part %d calls = %d, want 1", part, got)
		}
	}
	if got := fake.callCount("complete"); got != 1 {
		t.Fatalf("complete calls = %d, want 1", got)
	}
	if got := fake.callCount("abort"); got != 0 {
		t.Fatalf("abort calls = %d, want 0 on success", got)
	}
	if got := fake.openUploads(); got != 0 {
		t.Fatalf("open uploads = %d, want 0 after commit", got)
	}
}

func TestUploadReleasesPartsWhenTheStreamFails(t *testing.T) {
	fake, client := newFakeClient(t)
	key, err := client.Key(NamespaceStaging, "up-2.tar")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	upstream := errors.New("upstream reset")
	body := &failingReader{data: deterministicContent(int(7 << 20)), err: upstream}

	_, err = client.Upload(context.Background(), key, body, UploadOptions{MaxBytes: 64 << 20})
	if !errors.Is(err, upstream) {
		t.Fatalf("Upload error = %v, want it to wrap the stream failure", err)
	}
	if errors.Is(err, ErrAbortFailed) {
		t.Fatalf("Upload error = %v, want a successful abort", err)
	}
	if got := fake.callCount("abort"); got != 1 {
		t.Fatalf("abort calls = %d, want 1", got)
	}
	if got := fake.openUploads(); got != 0 {
		t.Fatalf("open uploads = %d, want 0 (parts must not be left behind)", got)
	}
	if _, ok := fake.object(key); ok {
		t.Fatalf("object %s exists after a failed upload", key)
	}
}

func TestUploadStopsAtTheByteBudget(t *testing.T) {
	fake, client := newFakeClient(t)
	key, err := client.Key(NamespaceStaging, "up-3.tar")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	content := deterministicContent(int(12 << 20))

	_, err = client.Upload(context.Background(), key, bytes.NewReader(content), UploadOptions{MaxBytes: 6 << 20})
	if !errors.Is(err, ErrSizeExceeded) {
		t.Fatalf("Upload error = %v, want ErrSizeExceeded", err)
	}
	if got := fake.callCount("abort"); got != 1 {
		t.Fatalf("abort calls = %d, want 1", got)
	}
	if got := fake.openUploads(); got != 0 {
		t.Fatalf("open uploads = %d, want 0", got)
	}
	if _, ok := fake.object(key); ok {
		t.Fatalf("object %s exists after an over-budget upload", key)
	}
}

func TestUploadReleasesPartsWhenTheCallerCancels(t *testing.T) {
	fake, client := newFakeClient(t)
	key, err := client.Key(NamespaceStaging, "up-4.tar")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	body := &cancelAfterReader{data: deterministicContent(int(8 << 20)), cancelAt: 6 << 20, cancel: cancel}

	_, err = client.Upload(ctx, key, body, UploadOptions{MaxBytes: 64 << 20})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Upload error = %v, want context.Canceled", err)
	}
	if got := fake.callCount("abort"); got != 1 {
		t.Fatalf("abort calls = %d, want 1 (cleanup must survive the cancelled caller)", got)
	}
	if got := fake.openUploads(); got != 0 {
		t.Fatalf("open uploads = %d, want 0", got)
	}
}

func TestUploadRetriesTransientPartAndCommitFailures(t *testing.T) {
	t.Run("part", func(t *testing.T) {
		fake, client := newFakeClient(t)
		fake.failOnce("part2")
		content := deterministicContent(int(11 << 20))
		key, _ := client.Key(NamespaceStaging, "up-5.tar")
		result, err := client.Upload(context.Background(), key, bytes.NewReader(content), UploadOptions{MaxBytes: 64 << 20})
		if err != nil {
			t.Fatalf("Upload: %v", err)
		}
		if result.SHA256 != sha256Hex(content) {
			t.Fatalf("SHA256 = %s, want the digest of the whole stream", result.SHA256)
		}
		if got := fake.callCount("part2"); got != 2 {
			t.Fatalf("part2 attempts = %d, want 2 (one rejected, one accepted)", got)
		}
		if got := fake.callCount("abort"); got != 0 {
			t.Fatalf("abort calls = %d, want 0", got)
		}
	})
	t.Run("commit", func(t *testing.T) {
		fake, client := newFakeClient(t)
		fake.failOnce("complete")
		content := deterministicContent(int(6 << 20))
		key, _ := client.Key(NamespaceStaging, "up-6.tar")
		if _, err := client.Upload(context.Background(), key, bytes.NewReader(content), UploadOptions{MaxBytes: 64 << 20}); err != nil {
			t.Fatalf("Upload: %v", err)
		}
		if got := fake.callCount("complete"); got != 2 {
			t.Fatalf("complete attempts = %d, want 2", got)
		}
		obj, ok := fake.object(key)
		if !ok || !bytes.Equal(obj.body, content) {
			t.Fatalf("committed object missing or wrong after a retried commit")
		}
	})
}

func TestUploadReportsAnAbortItCouldNotFinish(t *testing.T) {
	fake, client := newFakeClient(t)
	upstream := errors.New("upstream reset")
	for i := 0; i < client.cfg.Attempts; i++ {
		fake.failOnce("abort")
	}
	key, _ := client.Key(NamespaceStaging, "up-7.tar")
	body := &failingReader{data: deterministicContent(int(6 << 20)), err: upstream}

	_, err := client.Upload(context.Background(), key, body, UploadOptions{MaxBytes: 64 << 20})
	if !errors.Is(err, upstream) || !errors.Is(err, ErrAbortFailed) {
		t.Fatalf("Upload error = %v, want both the stream failure and ErrAbortFailed", err)
	}
	if got := fake.openUploads(); got != 1 {
		t.Fatalf("open uploads = %d, want 1: the leftover must be visible for reconcile", got)
	}
}

func TestUploadEmptyObjectDoesNotOpenAMultipartUpload(t *testing.T) {
	fake, client := newFakeClient(t)
	key, _ := client.Key(NamespacePublished, "empty.txt")

	result, err := client.Upload(context.Background(), key, bytes.NewReader(nil), UploadOptions{})
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if result.Size != 0 || result.Multipart || result.Parts != 0 {
		t.Fatalf("result = %+v, want an empty single PUT", result)
	}
	if want := sha256Hex(nil); result.SHA256 != want {
		t.Fatalf("SHA256 = %s, want %s", result.SHA256, want)
	}
	if got := fake.callCount("create"); got != 0 {
		t.Fatalf("create calls = %d, want 0", got)
	}
	if got := fake.callCount("put"); got != 1 {
		t.Fatalf("put calls = %d, want 1", got)
	}
	obj, ok := fake.object(key)
	if !ok || len(obj.body) != 0 {
		t.Fatalf("empty object not stored")
	}
}

func TestUploadRejectsUnsafeOptions(t *testing.T) {
	_, client := newFakeClient(t)
	key, _ := client.Key(NamespaceStaging, "up-8.tar")
	tests := []struct {
		name string
		body io.Reader
		opts UploadOptions
	}{
		{name: "nil body", body: nil, opts: UploadOptions{}},
		{name: "part below the S3 minimum", body: bytes.NewReader(nil), opts: UploadOptions{PartSize: 1 << 20}},
		{name: "reserved digest metadata", body: bytes.NewReader(nil), opts: UploadOptions{Metadata: map[string]string{"sha256": "deadbeef"}}},
		{name: "metadata name with a space", body: bytes.NewReader(nil), opts: UploadOptions{Metadata: map[string]string{"bad name": "x"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := client.Upload(context.Background(), key, tt.body, tt.opts); err == nil {
				t.Fatalf("Upload accepted %s", tt.name)
			}
		})
	}
}

func TestDownloadVerifiesTheCommittedDigest(t *testing.T) {
	fake, client := newFakeClient(t)
	content := deterministicContent(int(3 << 20))
	key, _ := client.Key(NamespacePublished, "art-1.bin")
	fake.putObject(key, content, nil)

	var out bytes.Buffer
	result, err := client.Download(context.Background(), key, &out, DownloadOptions{ExpectedSHA256: sha256Hex(content)})
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !result.Verified || result.Size != int64(len(content)) || !bytes.Equal(out.Bytes(), content) {
		t.Fatalf("Download result = %+v, want verified %d bytes", result, len(content))
	}
	if want := sha256Hex(content); result.SHA256 != want {
		t.Fatalf("SHA256 = %s, want %s", result.SHA256, want)
	}

	fake.mu.Lock()
	fake.objects[key].body[0] ^= 0xff
	fake.mu.Unlock()
	if _, err := client.Download(context.Background(), key, &bytes.Buffer{}, DownloadOptions{ExpectedSHA256: sha256Hex(content)}); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("Download of corrupted bytes = %v, want ErrChecksumMismatch", err)
	}

	if _, err := client.Download(context.Background(), "published/absent.bin", &bytes.Buffer{}, DownloadOptions{}); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("Download of a missing object = %v, want ErrObjectNotFound", err)
	}
}

func TestTransferPacesAtTheConfiguredByteRate(t *testing.T) {
	fake, server := newFakeS3(t, "exn-test")
	clock := newFakeClock()
	client := mustClient(t, Config{
		Endpoint:               server.URL,
		PathStyle:              true,
		Attempts:               1,
		TransferBytesPerSecond: 1 << 20,
		Now:                    clock.Now,
	})
	client.sleep = clock.Sleep

	content := deterministicContent(6 << 20)
	key, _ := client.Key(NamespaceStaging, "up-9.tar")
	result, err := client.Upload(context.Background(), key, bytes.NewReader(content), UploadOptions{MaxBytes: 64 << 20})
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if result.Size != int64(len(content)) {
		t.Fatalf("Size = %d, want %d", result.Size, len(content))
	}
	if got := fake.callCount("complete"); got != 1 {
		t.Fatalf("complete calls = %d, want 1", got)
	}
	paced := clock.total()
	if paced < 5*time.Second || paced > 7*time.Second {
		t.Fatalf("paced %s for 6 MiB at 1 MiB/s, want about 6s", paced)
	}
}

func TestTransferWithoutARateNeverSleeps(t *testing.T) {
	clock := newFakeClock()
	client := mustClient(t, Config{Now: clock.Now, Attempts: 1})
	client.sleep = clock.Sleep

	if _, err := client.Upload(context.Background(), "published/absent.bin", bytes.NewReader(nil), UploadOptions{}); err == nil {
		t.Fatalf("Upload of an empty object to an unreachable host unexpectedly succeeded")
	}
	if got := clock.total(); got != 0 {
		t.Fatalf("slept %s without a configured rate or retry delay", got)
	}
}

// failingReader delivers data and then fails, which is what a broken upstream
// stream or a closed pipe looks like to the adapter.
type failingReader struct {
	data []byte
	off  int
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.off >= len(r.data) {
		return 0, r.err
	}
	n := copy(p, r.data[r.off:])
	r.off += n
	return n, nil
}

// cancelAfterReader cancels the caller's context once the stream has been read
// past cancelAt, modelling a shutdown during an upload.
type cancelAfterReader struct {
	data     []byte
	off      int
	cancelAt int
	cancel   func()
}

func (r *cancelAfterReader) Read(p []byte) (int, error) {
	if r.off >= r.cancelAt {
		r.cancel()
		return 0, context.Canceled
	}
	limit := r.cancelAt - r.off
	if limit > len(p) {
		limit = len(p)
	}
	n := copy(p[:limit], r.data[r.off:])
	r.off += n
	return n, nil
}
