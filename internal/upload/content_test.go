package upload

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestVerifyContent(t *testing.T) {
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("payload")))
	emptyDigest := fmt.Sprintf("%x", sha256.Sum256(nil))
	cases := []struct {
		name   string
		body   io.Reader
		size   int64
		digest string
		want   string
		err    error
	}{
		{"exact", strings.NewReader("payload"), 7, digest, "payload", nil},
		{"empty", strings.NewReader(""), 0, emptyDigest, "", nil},
		{"too large", strings.NewReader("payload!"), 7, digest, "", ErrContentTooLarge},
		{"too short", strings.NewReader("pay"), 7, digest, "", ErrInvalidContent},
		{"wrong digest", strings.NewReader("payloaz"), 7, digest, "", ErrInvalidContent},
		{"missing terminator", io.MultiReader(strings.NewReader("payload"), interruptedStream{}), 7, digest, "", ErrInvalidContent},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := VerifyContent(tc.body, tc.size, tc.digest)
			data, err := io.ReadAll(body)
			if !errors.Is(err, tc.err) || (err == nil && string(data) != tc.want) {
				t.Fatalf("verified content = %q, %v", data, err)
			}
			if tc.err != nil {
				if n, err := body.Read(make([]byte, 8)); n != 0 || !errors.Is(err, tc.err) {
					t.Fatalf("read after rejection = %d, %v", n, err)
				}
			}
		})
	}
}

type interruptedStream struct{}

func (interruptedStream) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
