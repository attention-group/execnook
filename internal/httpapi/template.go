package httpapi

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/url"
	"strings"

	"github.com/attention-group/execnook/internal/template"
)

type templateService interface {
	Authorize(context.Context, string, string) error
	ListTemplates(context.Context, string, string, int) ([]template.Version, error)
	GetTemplate(context.Context, string, string) (template.Version, error)
	TemplateOperator(context.Context, string) (string, error)
	GetTemplateApproval(context.Context, string, string) (template.Approval, error)
	SetTemplateApproval(context.Context, string, string, string, string, string) (template.Version, error)
}

var ErrTemplateAdmissionRequired = &apiError{http.StatusUnprocessableEntity, "invalid_request", "The template has no verified image admission."}

func mountTemplates(mux *http.ServeMux, s templateService) {
	project := "/v1/projects/{projectID}/templates"
	admin := "/v1/admin/template-versions/{versionID}/approval"
	mux.HandleFunc("GET "+project, authorizeProject(s.Authorize, func(w http.ResponseWriter, r *http.Request) {
		after, limit, err := decodePageRequest(r)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		items, err := s.ListTemplates(r.Context(), r.PathValue("projectID"), after, limit+1)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		page := struct {
			Items      []template.Version `json:"items"`
			NextCursor string             `json:"next_cursor,omitempty"`
		}{Items: items}
		if len(items) > limit {
			page.Items = items[:limit]
			page.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(items[limit-1].ID))
		}
		writeJSON(w, http.StatusOK, page)
	}))
	mux.HandleFunc("GET "+project+"/{versionID}", authorizeProject(s.Authorize, func(w http.ResponseWriter, r *http.Request) {
		version, err := s.GetTemplate(r.Context(), r.PathValue("projectID"), r.PathValue("versionID"))
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, version)
	}))
	mux.HandleFunc("GET "+admin, serveTemplateAdmin(s, false))
	mux.HandleFunc("PUT "+admin, serveTemplateAdmin(s, true))
}

func serveTemplateAdmin(s templateService, mutate bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		bearer, ok := bearerCredential(r)
		if !ok {
			writeAPIError(w, ErrUnauthenticated)
			return
		}
		actor, err := s.TemplateOperator(r.Context(), bearer)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(query["project_id"]) > 1 || query.Has("project_id") && strings.TrimSpace(query.Get("project_id")) == "" {
			writeAPIError(w, ErrInvalidRequest)
			return
		}
		project, id := query.Get("project_id"), r.PathValue("versionID")
		if !mutate {
			approval, err := s.GetTemplateApproval(r.Context(), project, id)
			if err != nil {
				writeAPIError(w, err)
				return
			}
			writeJSON(w, http.StatusOK, approval)
			return
		}
		var body struct {
			Approved *bool  `json:"approved"`
			Action   string `json:"action"`
			Reason   string `json:"reason"`
		}
		if err := decodeJSONBody(w, r, &body); err != nil {
			writeAPIError(w, err)
			return
		}
		if body.Approved != nil && body.Action == "" {
			body.Action = "disable"
			if *body.Approved {
				body.Action = "approve"
			}
		} else if body.Approved != nil {
			writeAPIError(w, ErrInvalidRequest)
			return
		}
		body.Reason = strings.TrimSpace(body.Reason)
		switch body.Action {
		case "approve", "disable", "revoke":
		default:
			writeAPIError(w, ErrInvalidRequest)
			return
		}
		if len(body.Reason) > 512 || body.Action == "revoke" && body.Reason == "" {
			writeAPIError(w, ErrInvalidRequest)
			return
		}
		version, err := s.SetTemplateApproval(r.Context(), project, id, actor, body.Action, body.Reason)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, version)
	}
}
