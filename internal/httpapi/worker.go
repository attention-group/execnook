package httpapi

import (
	"context"
	"encoding/hex"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

type WorkerService interface {
	Register(ctx context.Context, workerID, bearer, diskID, instanceID string) (WorkerLease, bool, error)
	Heartbeat(ctx context.Context, workerID, bearer, sessionID string, sequence int64, health string, capacity WorkerCapacity) (WorkerLease, error)
}

type WorkerCapacity struct {
	CPUMillicores  int64
	MemoryBytes    int64
	WorkspaceBytes int64
	PIDsLimit      int64
}

type WorkerLease struct {
	WorkerID                 string    `json:"worker_id"`
	SessionID                string    `json:"session_id"`
	ServerTime               time.Time `json:"server_time"`
	LeaseExpiresAt           time.Time `json:"lease_expires_at"`
	HeartbeatIntervalSeconds int       `json:"heartbeat_interval_seconds"`
	LastSequence             int64     `json:"last_sequence"`
	AcceptingNewSandboxes    bool      `json:"accepting_new_sandboxes"`
	Draining                 bool      `json:"draining"`
}

// NewControlPlaneHandler serves the public sandbox API and node endpoints
// through the same process, with independent credential checks for each.
func NewControlPlaneHandler(sandboxes SandboxService, workers WorkerService) http.Handler {
	mux := newSandboxMux(sandboxes)
	routes := workerRoutes{service: workers}
	mux.HandleFunc("PUT /v1/workers/{workerID}/registration", routes.register)
	mux.HandleFunc("POST /v1/workers/{workerID}/heartbeat", routes.heartbeat)
	return mux
}

type workerRoutes struct {
	service WorkerService
}

func (h workerRoutes) register(w http.ResponseWriter, r *http.Request) {
	id, bearer, err := workerRequestIdentity(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	var body struct {
		DiskID     string `json:"disk_id"`
		InstanceID string `json:"instance_id"`
	}
	if err := decodeJSONBody(w, r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	instance, valid := normalizeUUID(body.InstanceID)
	if !valid || !validWorkerIdentifier(body.DiskID) {
		writeAPIError(w, ErrInvalidRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	lease, created, err := h.service.Register(ctx, id, bearer, body.DiskID, instance)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, lease)
}

func (h workerRoutes) heartbeat(w http.ResponseWriter, r *http.Request) {
	id, bearer, err := workerRequestIdentity(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	var body struct {
		SessionID string `json:"session_id"`
		Sequence  int64  `json:"sequence"`
		Health    string `json:"health"`
		Capacity  struct {
			CPUMillicores  *int64 `json:"cpu_millicores"`
			MemoryBytes    *int64 `json:"memory_bytes"`
			WorkspaceBytes *int64 `json:"workspace_bytes"`
			PIDsLimit      *int64 `json:"pids_limit"`
		} `json:"capacity"`
	}
	if err := decodeJSONBody(w, r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	session, valid := normalizeUUID(body.SessionID)
	switch body.Health {
	case "reconciling", "ready", "unhealthy":
	default:
		valid = false
	}
	if !valid || body.Sequence < 1 {
		writeAPIError(w, ErrInvalidRequest)
		return
	}
	report := body.Capacity
	for _, value := range []*int64{report.CPUMillicores, report.MemoryBytes, report.WorkspaceBytes, report.PIDsLimit} {
		if value == nil || *value < 0 {
			writeAPIError(w, ErrInvalidRequest)
			return
		}
	}
	capacity := WorkerCapacity{
		CPUMillicores: *report.CPUMillicores, MemoryBytes: *report.MemoryBytes,
		WorkspaceBytes: *report.WorkspaceBytes, PIDsLimit: *report.PIDsLimit,
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	lease, err := h.service.Heartbeat(ctx, id, bearer, session, body.Sequence, body.Health, capacity)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, lease)
}

func workerRequestIdentity(r *http.Request) (string, string, error) {
	bearer, ok := bearerCredential(r)
	if !ok {
		return "", "", ErrUnauthenticated
	}
	id := r.PathValue("workerID")
	if !validWorkerIdentifier(id) {
		return "", "", ErrInvalidRequest
	}
	return id, bearer, nil
}

func validWorkerIdentifier(s string) bool {
	return s != "" && utf8.ValidString(s) && utf8.RuneCountInString(s) <= 128 && !strings.ContainsRune(s, 0)
}

func normalizeUUID(s string) (string, bool) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return "", false
	}
	b, err := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	return strings.ToLower(s), err == nil && len(b) == 16
}
