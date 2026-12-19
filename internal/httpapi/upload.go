package httpapi

import (
	"context"
	"net/http"

	"github.com/attention-group/execnook/internal/upload"
)

type uploadService interface {
	AuthorizeFiles(ctx context.Context, projectID, bearer string) error
	ReserveUpload(ctx context.Context, projectID, sandboxID, key string, request upload.Request) (upload.Session, error)
}

type uploadRoutes struct {
	service uploadService
}

func (h uploadRoutes) reserve(w http.ResponseWriter, r *http.Request) {
	key, err := sandboxIdempotencyKey(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	var body struct {
		Path      string `json:"path"`
		Kind      string `json:"kind"`
		SizeBytes *int64 `json:"size_bytes"`
		SHA256    string `json:"sha256"`
	}
	if err := decodeJSONBody(w, r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	if body.SizeBytes == nil {
		writeAPIError(w, ErrInvalidRequest)
		return
	}
	result, err := h.service.ReserveUpload(r.Context(), r.PathValue("projectID"), r.PathValue("id"), key, upload.Request{
		Path: body.Path, Kind: body.Kind, SizeBytes: *body.SizeBytes, SHA256: body.SHA256,
	})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, result)
}
