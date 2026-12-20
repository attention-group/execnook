package upload

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
)

var (
	ErrContentTooLarge = errors.New("upload body exceeds the reserved size")
	ErrInvalidContent  = errors.New("upload body does not match the reservation")
)

// VerifyContent only returns EOF once the complete body matches the reservation.
// The multipart uploader aborts on any other terminal read result.
func VerifyContent(body io.Reader, size int64, digest string) io.Reader {
	return &verifiedContent{body: body, remaining: size, expected: digest, digest: sha256.New()}
}

type verifiedContent struct {
	body      io.Reader
	remaining int64
	expected  string
	digest    hash.Hash
	terminal  error
}

func (r *verifiedContent) Read(p []byte) (int, error) {
	if r.terminal != nil {
		return 0, r.terminal
	}
	if len(p) == 0 {
		return 0, nil
	}
	// Read one extra byte to distinguish an exact-size stream from overflow.
	if int64(len(p))-1 > r.remaining {
		p = p[:r.remaining+1]
	}
	n, err := r.body.Read(p)
	if int64(n) > r.remaining {
		r.terminal = ErrContentTooLarge
		return 0, r.terminal
	}
	r.remaining -= int64(n)
	_, _ = r.digest.Write(p[:n])
	switch err {
	case nil:
		return n, nil
	case io.EOF:
		if r.remaining == 0 && hex.EncodeToString(r.digest.Sum(nil)) == r.expected {
			r.terminal = io.EOF
			return n, io.EOF
		}
	}
	// A truncated HTTP body may return io.ErrUnexpectedEOF, which the
	// object adapter otherwise interprets as a valid final short part.
	r.terminal = ErrInvalidContent
	return 0, r.terminal
}
