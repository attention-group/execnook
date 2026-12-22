package artifact

import (
	"strings"
	"time"
	"unicode"

	"github.com/attention-group/execnook/internal/upload"
)

const Retention = 7 * 24 * time.Hour

type ExportRequest struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
}

func (r *ExportRequest) Normalize() error {
	canonical, err := upload.NormalizeWorkspacePath(r.Path, r.Kind)
	if err != nil {
		return err
	}
	if canonical == "." || len(canonical) > 4096 || strings.IndexFunc(canonical, unicode.IsControl) >= 0 {
		return upload.ErrInvalidReservation
	}
	for _, part := range strings.Split(canonical, "/") {
		if len(part) > 255 {
			return upload.ErrInvalidReservation
		}
	}
	r.Path = canonical
	return nil
}

type Metadata struct {
	ID                string    `json:"id"`
	Kind              string    `json:"kind"`
	SourceSandboxID   string    `json:"source_sandbox_id"`
	SourceOperationID string    `json:"source_operation_id"`
	SourcePath        string    `json:"source_path"`
	SizeBytes         int64     `json:"size_bytes"`
	SHA256            string    `json:"sha256"`
	ExpiresAt         time.Time `json:"expires_at"`
	ObjectKey         string    `json:"-"`
}
