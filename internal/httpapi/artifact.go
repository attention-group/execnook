package httpapi

import (
	"context"
	"net/http"

	"github.com/attention-group/execnook/internal/artifact"
	"github.com/attention-group/execnook/internal/upload"
)

type artifactService interface {
	AuthorizeFiles(context.Context, string, string) error
	AuthorizeArtifacts(context.Context, string, string) error
	ExportWorkspace(context.Context, string, string, string, artifact.ExportRequest) (upload.Operation, error)
	GetArtifact(context.Context, string, string) (artifact.Metadata, error)
}

func mountArtifacts(mux *http.ServeMux, s artifactService) {
	mux.HandleFunc("POST /v1/projects/{projectID}/sandboxes/{id}/exports", authorizeProject(s.AuthorizeFiles, func(w http.ResponseWriter, r *http.Request) {
		key, err := sandboxIdempotencyKey(r)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		var body artifact.ExportRequest
		if err := decodeJSONBody(w, r, &body); err != nil {
			writeAPIError(w, err)
			return
		}
		if err := body.Normalize(); err != nil {
			writeAPIError(w, ErrInvalidRequest)
			return
		}
		op, err := s.ExportWorkspace(r.Context(), r.PathValue("projectID"), r.PathValue("id"), key, body)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, op)
	}))
	mux.HandleFunc("GET /v1/projects/{projectID}/artifacts/{id}", authorizeProject(s.AuthorizeArtifacts, func(w http.ResponseWriter, r *http.Request) {
		result, err := s.GetArtifact(r.Context(), r.PathValue("projectID"), r.PathValue("id"))
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	}))
}
