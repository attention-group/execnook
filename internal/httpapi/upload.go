package httpapi

import (
	"context"
	"io"
	"mime"
	"net/http"
	"time"

	"github.com/attention-group/execnook/internal/upload"
)

type uploadService interface {
	CompleteUpload(ctx context.Context, projectID, sandboxID, uploadID string) (upload.Operation, error)
	GetFileOperation(ctx context.Context, projectID, id string) (upload.Operation, error)
	AuthorizeFiles(ctx context.Context, projectID, bearer string) error
	ReserveUpload(ctx context.Context, projectID, sandboxID, key string, request upload.Request) (upload.Session, error)
	PutUploadContent(ctx context.Context, projectID, sandboxID, uploadID string, length int64, body io.Reader) error
}

type uploadRoutes struct {
	service uploadService
}

func (h uploadRoutes) putContent(w http.ResponseWriter, r *http.Request) {
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/octet-stream" {
		writeAPIError(w, &apiError{http.StatusUnsupportedMediaType, "unsupported_media_type", "The request body must be application/octet-stream."})
		return
	}
	controller := http.NewResponseController(w)
	if controller.SetReadDeadline(time.Now().Add(upload.ReservationTTL)) == nil {
		defer controller.SetReadDeadline(time.Time{})
	}
	err = h.service.PutUploadContent(r.Context(), r.PathValue("projectID"), r.PathValue("id"),
		r.PathValue("uploadID"), r.ContentLength, r.Body)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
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

func (h uploadRoutes) complete(w http.ResponseWriter, r *http.Request) {
	if _, err := sandboxIdempotencyKey(r); err != nil {
		writeAPIError(w, err)
		return
	}
	op, err := h.service.CompleteUpload(r.Context(), r.PathValue("projectID"), r.PathValue("id"), r.PathValue("uploadID"))
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, op)
}

func (h uploadRoutes) getOperation(w http.ResponseWriter, r *http.Request) {
	op, err := h.service.GetFileOperation(r.Context(), r.PathValue("projectID"), r.PathValue("id"))
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, op)
}
