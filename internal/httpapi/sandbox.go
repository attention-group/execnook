package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/attention-group/execnook/internal/quota"
)

// SandboxService exposes the sandbox operations needed by the HTTP routes.
type SandboxService interface {
	Ready(context.Context) error
	Authorize(ctx context.Context, projectID, bearer string) error
	Create(ctx context.Context, projectID, key string, request CreateRequest) (Sandbox, error)
	Get(ctx context.Context, projectID, id string) (Sandbox, error)
	List(ctx context.Context, projectID, after string, limit int) ([]Sandbox, error)
	Renew(ctx context.Context, projectID, id, key string, ttlSeconds int64) (Sandbox, error)
	Delete(ctx context.Context, projectID, id string) (Sandbox, error)
}

type usageService interface {
	AuthorizeUsage(ctx context.Context, projectID, bearer string) error
	GetUsage(ctx context.Context, projectID string) (quota.Usage, error)
}

type CreateRequest struct {
	TemplateVersionID string `json:"template_version_id"`
	ResourceProfile   string `json:"resource_profile,omitempty"`
	TTLSeconds        int64  `json:"ttl_seconds,omitempty"`
}

type Sandbox struct {
	ID                string    `json:"id"`
	TemplateVersionID string    `json:"template_version_id"`
	Status            string    `json:"status"`
	ExpiresAt         time.Time `json:"expires_at"`
	CleanupStatus     string    `json:"cleanup_status"`
	Reason            string    `json:"reason,omitempty"`
}

type apiError struct {
	status        int
	code, message string
}

func (e *apiError) Error() string { return e.message }

var (
	ErrInvalidRequest      = &apiError{http.StatusBadRequest, "invalid_request", "The request is invalid."}
	ErrUnauthenticated     = &apiError{http.StatusUnauthorized, "unauthenticated", "A valid bearer credential is required."}
	ErrPermissionDenied    = &apiError{http.StatusForbidden, "permission_denied", "The credential does not authorize this action."}
	ErrNotFound            = &apiError{http.StatusNotFound, "not_found", "The requested resource does not exist."}
	ErrStateConflict       = &apiError{http.StatusConflict, "state_conflict", "The resource state prevents this action."}
	ErrIdempotencyConflict = &apiError{http.StatusConflict, "idempotency_conflict", "The idempotency key was used with different input."}
	ErrResourceExpired     = &apiError{http.StatusGone, "resource_expired", "The requested resource has expired."}
	ErrUploadTooLarge      = &apiError{http.StatusUnprocessableEntity, "workspace_error", "The upload exceeds the sandbox workspace capacity."}
	ErrUploadBodyTooLarge  = &apiError{http.StatusRequestEntityTooLarge, "body_too_large", "The body exceeds the upload reservation."}
	ErrQuotaExceeded       = &apiError{http.StatusTooManyRequests, "quota_exceeded", "The project quota prevents this action."}
	ErrServiceUnavailable  = &apiError{http.StatusServiceUnavailable, "service_unavailable", "The service cannot accept the request right now."}

	errBodyTooLarge         = &apiError{http.StatusRequestEntityTooLarge, "body_too_large", "The request body is too large."}
	errUnsupportedMediaType = &apiError{http.StatusUnsupportedMediaType, "unsupported_media_type", "The request body must be application/json."}
	errInternal             = &apiError{http.StatusInternalServerError, "internal_error", "The service could not complete the request."}
)

const (
	maxJSONBodyBytes = 16 << 10
	defaultPageLimit = 50
	maxPageLimit     = 100
)

type sandboxRoutes struct {
	service SandboxService
}

// NewSandboxHandler enables project sandbox operations alongside the probes.
func NewSandboxHandler(service SandboxService) http.Handler {
	return newSandboxMux(service)
}

func newSandboxMux(service SandboxService) *http.ServeMux {
	routes := sandboxRoutes{service: service}
	mux := newProbeMux(service.Ready)
	const collection = "/v1/projects/{projectID}/sandboxes"
	mux.HandleFunc("POST "+collection, authorizeProject(routes.service.Authorize, routes.create))
	mux.HandleFunc("GET "+collection, authorizeProject(routes.service.Authorize, routes.list))
	mux.HandleFunc("GET "+collection+"/{id}", authorizeProject(routes.service.Authorize, routes.get))
	mux.HandleFunc("POST "+collection+"/{id}/renew", authorizeProject(routes.service.Authorize, routes.renew))
	mux.HandleFunc("DELETE "+collection+"/{id}", authorizeProject(routes.service.Authorize, routes.delete))
	if events, ok := service.(auditService); ok {
		mux.HandleFunc("GET /v1/projects/{projectID}/audit-events", authorizeProject(events.AuthorizeAudit, listAudit(events)))
	}
	if usage, ok := service.(usageService); ok {
		mux.HandleFunc("GET /v1/projects/{projectID}/usage", authorizeProject(usage.AuthorizeUsage, func(w http.ResponseWriter, r *http.Request) {
			result, err := usage.GetUsage(r.Context(), r.PathValue("projectID"))
			if err != nil {
				writeAPIError(w, err)
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			writeJSON(w, http.StatusOK, result)
		}))
	}
	if artifacts, ok := service.(artifactService); ok {
		mountArtifacts(mux, artifacts)
	}
	if templates, ok := service.(templateService); ok {
		mountTemplates(mux, templates)
	}
	if executions, ok := service.(executionService); ok {
		mux.HandleFunc("POST "+collection+"/{id}/executions", authorizeProject(routes.service.Authorize, executionRoutes{service: executions}.submit))
	}
	if executions, ok := service.(executionStatusService); ok {
		const resource = "/v1/projects/{projectID}/executions/{id}"
		mux.HandleFunc("GET "+resource, authorizeProject(service.Authorize, func(w http.ResponseWriter, r *http.Request) {
			result, err := executions.GetExecution(r.Context(), r.PathValue("projectID"), r.PathValue("id"))
			writeExecutionResponse(w, r, http.StatusOK, result, err)
		}))
		mux.HandleFunc("POST "+resource+"/cancel", authorizeProject(service.Authorize, func(w http.ResponseWriter, r *http.Request) {
			result, err := executions.CancelExecution(r.Context(), r.PathValue("projectID"), r.PathValue("id"))
			writeExecutionResponse(w, r, http.StatusAccepted, result, err)
		}))
	}
	if uploads, ok := service.(uploadService); ok {
		upload := uploadRoutes{service: uploads}
		mux.HandleFunc("POST "+collection+"/{id}/uploads", authorizeProject(uploads.AuthorizeFiles, upload.reserve))
		mux.HandleFunc("PUT "+collection+"/{id}/uploads/{uploadID}/content", authorizeProject(uploads.AuthorizeFiles, upload.putContent))
		mux.HandleFunc("POST "+collection+"/{id}/uploads/{uploadID}/complete", authorizeProject(uploads.AuthorizeFiles, upload.complete))
		mux.HandleFunc("GET /v1/projects/{projectID}/operations/{id}", authorizeProject(uploads.AuthorizeFiles, upload.getOperation))
	}
	return mux
}

func authorizeProject(authorize func(context.Context, string, string) error, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		bearer, ok := bearerCredential(r)
		if !ok {
			writeAPIError(w, ErrUnauthenticated)
			return
		}
		if err := authorize(r.Context(), r.PathValue("projectID"), bearer); err != nil {
			writeAPIError(w, err)
			return
		}
		next(w, r)
	}
}

func (h sandboxRoutes) create(w http.ResponseWriter, r *http.Request) {
	key, err := sandboxIdempotencyKey(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	var body struct {
		TemplateVersionID string          `json:"template_version_id"`
		ResourceProfile   json.RawMessage `json:"resource_profile"`
		TTLSeconds        json.RawMessage `json:"ttl_seconds"`
	}
	if err := decodeJSONBody(w, r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	request := CreateRequest{TemplateVersionID: body.TemplateVersionID}
	if strings.TrimSpace(request.TemplateVersionID) == "" {
		writeAPIError(w, ErrInvalidRequest)
		return
	}
	if len(body.ResourceProfile) != 0 {
		if err := json.Unmarshal(body.ResourceProfile, &request.ResourceProfile); err != nil || strings.TrimSpace(request.ResourceProfile) == "" {
			writeAPIError(w, ErrInvalidRequest)
			return
		}
	}
	if len(body.TTLSeconds) != 0 {
		if err := json.Unmarshal(body.TTLSeconds, &request.TTLSeconds); err != nil || request.TTLSeconds < 1 {
			writeAPIError(w, ErrInvalidRequest)
			return
		}
	}

	sandbox, err := h.service.Create(r.Context(), r.PathValue("projectID"), key, request)
	writeSandboxResponse(w, http.StatusAccepted, sandbox, err)
}

func (h sandboxRoutes) get(w http.ResponseWriter, r *http.Request) {
	sandbox, err := h.service.Get(r.Context(), r.PathValue("projectID"), r.PathValue("id"))
	writeSandboxResponse(w, http.StatusOK, sandbox, err)
}

func (h sandboxRoutes) list(w http.ResponseWriter, r *http.Request) {
	after, limit, err := decodePageRequest(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	items, err := h.service.List(r.Context(), r.PathValue("projectID"), after, limit+1)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	page := struct {
		Items      []Sandbox `json:"items"`
		NextCursor string    `json:"next_cursor,omitempty"`
	}{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(items[limit-1].ID))
	}
	if page.Items == nil {
		page.Items = []Sandbox{}
	}
	writeJSON(w, http.StatusOK, page)
}

func (h sandboxRoutes) renew(w http.ResponseWriter, r *http.Request) {
	key, err := sandboxIdempotencyKey(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	var request struct {
		TTLSeconds int64 `json:"ttl_seconds"`
	}
	if err := decodeJSONBody(w, r, &request); err != nil {
		writeAPIError(w, err)
		return
	}
	if request.TTLSeconds < 1 {
		writeAPIError(w, ErrInvalidRequest)
		return
	}
	sandbox, err := h.service.Renew(r.Context(), r.PathValue("projectID"), r.PathValue("id"), key, request.TTLSeconds)
	writeSandboxResponse(w, http.StatusOK, sandbox, err)
}

func (h sandboxRoutes) delete(w http.ResponseWriter, r *http.Request) {
	sandbox, err := h.service.Delete(r.Context(), r.PathValue("projectID"), r.PathValue("id"))
	status := http.StatusAccepted
	if sandbox.CleanupStatus == "complete" {
		status = http.StatusOK
	}
	writeSandboxResponse(w, status, sandbox, err)
}

func sandboxIdempotencyKey(r *http.Request) (string, error) {
	values := r.Header.Values("Idempotency-Key")
	switch {
	case len(values) == 0:
		return "", nil
	case len(values) == 1 && strings.TrimSpace(values[0]) != "":
		return values[0], nil
	default:
		return "", ErrInvalidRequest
	}
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, destination any) error {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return errUnsupportedMediaType
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxJSONBodyBytes))
	decoder.DisallowUnknownFields()
	err = decoder.Decode(destination)
	if err == nil {
		var extra json.RawMessage
		err = decoder.Decode(&extra)
		if errors.Is(err, io.EOF) {
			return nil
		}
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return errBodyTooLarge
	}
	return ErrInvalidRequest
}

func writeSandboxResponse(w http.ResponseWriter, status int, response Sandbox, err error) {
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, status, response)
}

func writeAPIError(w http.ResponseWriter, err error) {
	var problem *apiError
	if !errors.As(err, &problem) {
		problem = errInternal
	}
	if problem.status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	id := w.Header().Get("X-Request-ID")
	if id == "" {
		id = requestID()
		w.Header().Set("X-Request-ID", id)
	}
	writeJSON(w, problem.status, struct {
		Code      string `json:"code"`
		RequestID string `json:"request_id"`
		Message   string `json:"message"`
	}{problem.code, id, problem.message})
}

func requestID() string {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return fmt.Sprintf("req-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(random[:])
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func bearerCredential(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	parts := strings.Fields(values[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", false
	}
	return parts[1], true
}

func decodePageRequest(r *http.Request) (string, int, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query["limit"]) > 1 || len(query["cursor"]) > 1 {
		return "", 0, ErrInvalidRequest
	}
	limit := defaultPageLimit
	if query.Has("limit") {
		limit, err = strconv.Atoi(query.Get("limit"))
		if err != nil || limit < 1 {
			return "", 0, ErrInvalidRequest
		}
		limit = min(limit, maxPageLimit)
	}
	var after string
	if query.Has("cursor") {
		cursor, err := base64.RawURLEncoding.Strict().DecodeString(query.Get("cursor"))
		if err != nil || len(cursor) == 0 || !utf8.Valid(cursor) || strings.ContainsRune(string(cursor), 0) {
			return "", 0, ErrInvalidRequest
		}
		after = string(cursor)
	}
	return after, limit, nil
}
