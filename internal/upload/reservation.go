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
	canonical, err := NormalizeWorkspacePath(r.Path, r.Kind)
	if err != nil || r.SizeBytes < 0 || !digestPattern.MatchString(r.SHA256) {
		return ErrInvalidReservation
	}
	r.Path = canonical
	return nil
}

// NormalizeWorkspacePath checks the common path and representation used for file transfers.
func NormalizeWorkspacePath(raw, kind string) (string, error) {
	if raw == "" || !utf8.ValidString(raw) || path.IsAbs(raw) || strings.ContainsAny(raw, "\\:\x00") {
		return "", ErrInvalidReservation
	}
	for _, part := range strings.Split(raw, "/") {
		if part == ".." {
			return "", ErrInvalidReservation
		}
	}
	canonical := path.Clean(raw)
	if (kind != "file" && kind != "archive") || (kind == "file" && canonical == ".") {
		return "", ErrInvalidReservation
	}
	return canonical, nil
}

type Session struct {
	ID        string    `json:"id"`
	Status    string    `json:"status"`
	ExpiresAt time.Time `json:"expires_at"`
}
