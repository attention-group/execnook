package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"time"

	"github.com/attention-group/execnook/internal/audit"
)

type auditService interface {
	AuthorizeAudit(context.Context, string, string) error
	ListAuditEvents(context.Context, string, audit.Event, int) ([]audit.Event, error)
}

type auditCursor struct {
	Project string
	At      time.Time
	ID      string
}

func listAudit(s auditService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		project := r.PathValue("projectID")
		after, limit, err := decodePageRequest(r)
		var cursor auditCursor
		if err != nil || after != "" && (json.Unmarshal([]byte(after), &cursor) != nil || cursor.Project != project || cursor.ID == "" || cursor.At.IsZero()) {
			writeAPIError(w, ErrInvalidRequest)
			return
		}
		items, err := s.ListAuditEvents(r.Context(), project, audit.Event{ID: cursor.ID, OccurredAt: cursor.At}, limit+1)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		page := audit.Page{Items: items}
		if len(items) > limit {
			page.Items = items[:limit]
			last := items[limit-1]
			data, err := json.Marshal(auditCursor{project, last.OccurredAt, last.ID})
			if err != nil {
				writeAPIError(w, err)
				return
			}
			page.NextCursor = base64.RawURLEncoding.EncodeToString(data)
		}
		writeJSON(w, http.StatusOK, page)
	}
}
