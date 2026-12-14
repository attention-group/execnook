package objectstore

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

// The expected values below were computed outside this package: the canonical
// request text was hashed with sha256sum, and the signature chain was derived
// both with openssl's HMAC and with Python's hmac module from the published
// SigV4 definition. Both agreed, so reproducing them here keeps the signer
// honest without asking the package to verify itself. (A first attempt included
// a trailing newline in the canonical request and produced a different
// signature; the canonical text is asserted below for exactly that reason.)
func TestSignatureMatchesIndependentComputation(t *testing.T) {
	fixed := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	client, err := New(Config{
		Endpoint:  "https://s3.example.internal",
		Region:    "us-east-1",
		Bucket:    "exn-test",
		AccessKey: "AKIDEXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
		Attempts:  1,
		Now:       func() time.Time { return fixed },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	target := client.bucketPath("published/sbx-1/report.csv", nil)
	if got, want := target.String(), "https://exn-test.s3.example.internal/published/sbx-1/report.csv"; got != want {
		t.Fatalf("virtual-host URL = %q, want %q", got, want)
	}
	req, err := http.NewRequest(http.MethodGet, target.String(), nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	scope, canonical, signedHeaders := client.canonicalRequest(req, sha256Hex(nil), "20260501T120000Z")
	wantCanonical := strings.Join([]string{
		"GET",
		"/published/sbx-1/report.csv",
		"",
		"host:exn-test.s3.example.internal",
		"x-amz-content-sha256:" + sha256Hex(nil),
		"x-amz-date:20260501T120000Z",
		"",
		"host;x-amz-content-sha256;x-amz-date",
		sha256Hex(nil),
	}, "\n")
	if canonical != wantCanonical {
		t.Fatalf("canonical request =\n%q\nwant\n%q", canonical, wantCanonical)
	}
	if scope != "20260501/us-east-1/s3/aws4_request" || signedHeaders != "host;x-amz-content-sha256;x-amz-date" {
		t.Fatalf("scope = %q, signed = %q", scope, signedHeaders)
	}
	client.sign(req, sha256Hex(nil))

	want := "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20260501/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host;x-amz-content-sha256;x-amz-date, " +
		"Signature=93024aef708c8272aabb5ee2d93648a8ea2b33837adb4af9cbc240aaf0a15de7"
	if got := req.Header.Get("Authorization"); got != want {
		t.Fatalf("Authorization = %q, want %q", got, want)
	}
	if got, want := req.Header.Get("X-Amz-Date"), "20260501T120000Z"; got != want {
		t.Fatalf("X-Amz-Date = %q, want %q", got, want)
	}
	if got, want := req.Header.Get("X-Amz-Content-Sha256"), sha256Hex(nil); got != want {
		t.Fatalf("X-Amz-Content-Sha256 = %q, want %q", got, want)
	}
}

func TestSignatureSignsSessionTokenAndMetadata(t *testing.T) {
	client := mustClient(t, Config{
		SessionToken: "session-token",
		Now:          func() time.Time { return time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC) },
	})
	req, err := http.NewRequest(http.MethodPut, client.bucketPath("logs/a.log", nil).String(), nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("x-amz-meta-origin", "worker-1")
	client.sign(req, sha256Hex(nil))

	auth := req.Header.Get("Authorization")
	for _, want := range []string{
		"SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-meta-origin;x-amz-security-token",
		"Credential=test-access/",
	} {
		if !strings.Contains(auth, want) {
			t.Fatalf("Authorization %q does not contain %q", auth, want)
		}
	}
}

func TestBucketPathAddressing(t *testing.T) {
	tests := []struct {
		name      string
		pathStyle bool
		query     url.Values
		want      string
	}{
		{
			name:      "virtual host",
			pathStyle: false,
			want:      "https://exn-test.s3.example.internal/published/sbx-1/out.txt",
		},
		{
			name:      "path style",
			pathStyle: true,
			want:      "https://s3.example.internal/exn-test/published/sbx-1/out.txt",
		},
		{
			name:      "bucket only",
			pathStyle: true,
			want:      "https://s3.example.internal/exn-test",
		},
		{
			name:      "query is sorted and percent encoded",
			pathStyle: true,
			query:     url.Values{"uploadId": {"a b+c"}, "partNumber": {"3"}},
			want:      "https://s3.example.internal/exn-test/published/sbx-1/out.txt?partNumber=3&uploadId=a%20b%2Bc",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := mustClient(t, Config{
				PathStyle: tt.pathStyle,
				Now:       func() time.Time { return time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC) },
			})
			key := ""
			if tt.query != nil || tt.name != "bucket only" {
				key = "published/sbx-1/out.txt"
			}
			if got := client.bucketPath(key, tt.query).String(); got != tt.want {
				t.Fatalf("bucketPath = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestEncodePathKeepsSegmentsButEscapesTheRest(t *testing.T) {
	tests := map[string]string{
		"published/sbx-1/out.txt": "published/sbx-1/out.txt",
		"a b/ü.txt":               "a%20b/%C3%BC.txt",
		"logs/2026/05/01-00.log":  "logs/2026/05/01-00.log",
	}
	for in, want := range tests {
		if got := encodePath(in); got != want {
			t.Fatalf("encodePath(%q) = %q, want %q", in, got, want)
		}
	}
}

func mustClient(t *testing.T, overrides Config) *Client {
	t.Helper()
	cfg := Config{
		Endpoint:  "https://s3.example.internal",
		Region:    "us-east-1",
		Bucket:    "exn-test",
		AccessKey: "test-access",
		SecretKey: "test-secret",
		Attempts:  1,
		Now:       func() time.Time { return time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC) },
	}
	if overrides.Endpoint != "" {
		cfg.Endpoint = overrides.Endpoint
	}
	if overrides.Region != "" {
		cfg.Region = overrides.Region
	}
	if overrides.Bucket != "" {
		cfg.Bucket = overrides.Bucket
	}
	if overrides.AccessKey != "" {
		cfg.AccessKey = overrides.AccessKey
	}
	if overrides.SecretKey != "" {
		cfg.SecretKey = overrides.SecretKey
	}
	cfg.SessionToken = overrides.SessionToken
	cfg.Prefix = overrides.Prefix
	cfg.PathStyle = overrides.PathStyle
	cfg.PartSize = overrides.PartSize
	cfg.Attempts = overrides.Attempts
	cfg.AttemptTimeout = overrides.AttemptTimeout
	cfg.TransferBytesPerSecond = overrides.TransferBytesPerSecond
	if overrides.Now != nil {
		cfg.Now = overrides.Now
	}
	cfg.Transport = overrides.Transport
	client, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return client
}
