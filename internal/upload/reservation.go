package upload

import (
	"errors"
	"path"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

var ErrInvalidReservation = errors.New("invalid upload reservation")
var digestPattern = regexp.MustCompile("^[0-9a-f]{64}$")

const ReservationTTL = 15 * time.Minute

type Request struct {
	Path      string
	Kind      string
	SizeBytes int64
	SHA256    string
}

func (r *Request) Normalize() error {
	if r.Path == "" || !utf8.ValidString(r.Path) || path.IsAbs(r.Path) || strings.ContainsAny(r.Path, "\\:\x00") {
		return ErrInvalidReservation
	}
	for _, part := range strings.Split(r.Path, "/") {
		if part == ".." {
			return ErrInvalidReservation
		}
	}
	r.Path = path.Clean(r.Path)
	if (r.Kind != "file" && r.Kind != "archive") || (r.Kind == "file" && r.Path == ".") ||
		r.SizeBytes < 0 || !digestPattern.MatchString(r.SHA256) {
		return ErrInvalidReservation
	}
	return nil
}

type Session struct {
	ID        string    `json:"id"`
	Status    string    `json:"status"`
	ExpiresAt time.Time `json:"expires_at"`
}
