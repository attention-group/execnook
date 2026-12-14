package objectstore

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestNewRejectsIncompleteOrUnsafeConfig(t *testing.T) {
	base := Config{
		Endpoint:  "https://s3.example.internal",
		Region:    "us-east-1",
		Bucket:    "exn-test",
		AccessKey: "test-access",
		SecretKey: "test-secret",
	}
	tests := []struct {
		name   string
		mutate func(*Config)
		want   error
	}{
		{"no endpoint", func(c *Config) { c.Endpoint = "" }, ErrNotConfigured},
		{"no bucket", func(c *Config) { c.Bucket = "" }, ErrNotConfigured},
		{"no region", func(c *Config) { c.Region = "" }, ErrNotConfigured},
		{"no access key", func(c *Config) { c.AccessKey = "" }, ErrNotConfigured},
		{"no secret", func(c *Config) { c.SecretKey = "" }, ErrNotConfigured},
		{"plain http to a remote host", func(c *Config) { c.Endpoint = "http://s3.example.internal" }, ErrNotConfigured},
		{"endpoint with a path", func(c *Config) { c.Endpoint = "https://s3.example.internal/bucket" }, ErrNotConfigured},
		{"part size below the S3 minimum", func(c *Config) { c.PartSize = 1 << 20 }, ErrNotConfigured},
		{"attempts below one", func(c *Config) { c.Attempts = -1 }, ErrNotConfigured},
		{"negative rate", func(c *Config) { c.TransferBytesPerSecond = -1 }, ErrNotConfigured},
		{"prefix with traversal", func(c *Config) { c.Prefix = "team/../other" }, ErrInvalidKey},
		{"prefix that is a bare slash", func(c *Config) { c.Prefix = "/" }, ErrInvalidKey},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := base
			tt.mutate(&cfg)
			if _, err := New(cfg); !errors.Is(err, tt.want) {
				t.Fatalf("New error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestNewAcceptsLoopbackHTTPAndDefaults(t *testing.T) {
	client, err := New(Config{
		Endpoint:  "http://127.0.0.1:9000",
		Region:    "us-east-1",
		Bucket:    "exn-test",
		AccessKey: "test-access",
		SecretKey: "test-secret",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if client.cfg.PartSize != MinPartSize {
		t.Fatalf("default part size = %d, want %d", client.cfg.PartSize, MinPartSize)
	}
	if client.cfg.Attempts != defaultAttempts {
		t.Fatalf("default attempts = %d, want %d", client.cfg.Attempts, defaultAttempts)
	}
	if client.cfg.AttemptTimeout != defaultAttemptTime {
		t.Fatalf("default attempt timeout = %s, want %s", client.cfg.AttemptTimeout, defaultAttemptTime)
	}
}

func TestKeyAllocatesNamespacesAndRejectsTraversal(t *testing.T) {
	client := mustClient(t, Config{})
	tests := []struct {
		name    string
		ns      Namespace
		id      string
		want    string
		wantErr error
	}{
		{name: "staging upload", ns: NamespaceStaging, id: "up-1", want: "staging/up-1"},
		{name: "published artifact", ns: NamespacePublished, id: "art-1.tar", want: "published/art-1.tar"},
		{name: "nested log chunk", ns: NamespaceLogs, id: "exec-9/0001.log", want: "logs/exec-9/0001.log"},
		{name: "nested traversal", ns: NamespaceLogs, id: "exec-9/../../etc", wantErr: ErrInvalidKey},
		{name: "empty id", ns: NamespaceLogs, id: "", wantErr: ErrInvalidKey},
		{name: "dot dot", ns: NamespaceLogs, id: "..", wantErr: ErrInvalidKey},
		{name: "absolute", ns: NamespaceLogs, id: "/etc/passwd", wantErr: ErrInvalidKey},
		{name: "unknown namespace", ns: Namespace("../staging"), id: "x", wantErr: ErrInvalidKey},
		{name: "too long", ns: NamespaceLogs, id: strings.Repeat("a", MaxKeyLength), wantErr: ErrInvalidKey},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := client.Key(tt.ns, tt.id)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("Key error = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Key: %v", err)
			}
			if got != tt.want {
				t.Fatalf("Key = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestKeyHonoursTheBucketPrefix(t *testing.T) {
	client := mustClient(t, Config{Prefix: "team-a/stage"})
	key, err := client.Key(NamespacePublished, "art-1")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	if want := "team-a/stage/published/art-1"; key != want {
		t.Fatalf("Key = %q, want %q", key, want)
	}
}

func TestHealthReportsDenialWithoutRetrying(t *testing.T) {
	fake, client := newFakeClient(t)
	fake.mu.Lock()
	fake.health = http.StatusForbidden
	fake.mu.Unlock()

	err := client.Health(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusForbidden {
		t.Fatalf("Health error = %v, want a 403 APIError", err)
	}
	if apiErr.Retryable() {
		t.Fatalf("403 must not be retryable")
	}
	if got := fake.callCount("health"); got != 1 {
		t.Fatalf("health requests = %d, want 1 (a denial is a decision, not a hiccup)", got)
	}

	fake.mu.Lock()
	fake.health = http.StatusOK
	fake.mu.Unlock()
	if err := client.Health(context.Background()); err != nil {
		t.Fatalf("Health after recovery: %v", err)
	}
}

func TestStatAndDeleteAreIdempotent(t *testing.T) {
	fake, client := newFakeClient(t)
	key, err := client.Key(NamespacePublished, "sbx-1.tar")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	fake.putObject(key, []byte("hello"), map[string]string{"origin": "worker-1"})

	info, err := client.Stat(context.Background(), key)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if info.Size != 5 || info.SHA256 != sha256Hex([]byte("hello")) || info.VersionID != "v1" {
		t.Fatalf("Stat = %+v, want size 5, recorded sha256 and version v1", info)
	}

	removed, err := client.Delete(context.Background(), key)
	if err != nil || !removed {
		t.Fatalf("Delete = %v, %v, want true, nil", removed, err)
	}
	removed, err = client.Delete(context.Background(), key)
	if err != nil || removed {
		t.Fatalf("second Delete = %v, %v, want false, nil (already gone is the desired state)", removed, err)
	}
	if _, err := client.Stat(context.Background(), key); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("Stat after delete = %v, want ErrObjectNotFound", err)
	}
}

func TestStatRejectsUnsafeKeys(t *testing.T) {
	_, client := newFakeClient(t)
	if _, err := client.Stat(context.Background(), "../escape"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("Stat error = %v, want ErrInvalidKey", err)
	}
	if _, err := client.Download(context.Background(), "", &strings.Builder{}, DownloadOptions{}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("Download error = %v, want ErrInvalidKey", err)
	}
}

func TestListIncompleteUploadsReportsOnlyTheServiceState(t *testing.T) {
	fake, client := newFakeClient(t)
	fake.startUpload("staging/up-1")
	fake.startUpload("staging/up-2")
	fake.startUpload("logs/exec-1/0001.log")

	uploads, err := client.ListIncompleteUploads(context.Background(), "staging")
	if err != nil {
		t.Fatalf("ListIncompleteUploads: %v", err)
	}
	if len(uploads) != 2 {
		t.Fatalf("uploads = %d, want 2: %+v", len(uploads), uploads)
	}
	for _, u := range uploads {
		if !strings.HasPrefix(u.Key, "staging/") || u.UploadID == "" {
			t.Fatalf("unexpected upload %+v", u)
		}
		if u.Initiated.IsZero() {
			t.Fatalf("upload %+v has no initiation time", u)
		}
	}
}

func newFakeClient(t *testing.T) (*fakeS3, *Client) {
	t.Helper()
	fake, server := newFakeS3(t, "exn-test")
	client := mustClient(t, Config{Endpoint: server.URL, PathStyle: true, Attempts: 3})
	client.sleep = func(context.Context, time.Duration) error { return nil }
	return fake, client
}
