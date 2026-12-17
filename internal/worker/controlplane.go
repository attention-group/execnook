package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Health is the node's self-reported state in a heartbeat. Only "ready" makes
// the control plane consider the node eligible for new sandboxes.
type Health string

const (
	// HealthReconciling is reported from registration until local recovery
	// checks (preflight, container reconciliation, workspace reconciliation)
	// have finished.
	HealthReconciling Health = "reconciling"
	// HealthReady means the node has finished recovery and its dependencies
	// (Docker, database, object store, workspace volume) are usable.
	HealthReady Health = "ready"
	// HealthUnhealthy means a dependency failed; the control plane must not
	// schedule new sandboxes to this node.
	HealthUnhealthy Health = "unhealthy"
)

// ValidHealth reports whether h is one of the contract's health values.
func ValidHealth(h Health) bool {
	return h == HealthReconciling || h == HealthReady || h == HealthUnhealthy
}

// WorkerCapacity matches the WorkerCapacity schema of api/openapi.yaml. The
// fields are the total ceilings available for ExecNook allocations on the node
// after setting aside host resources; the control plane subtracts its own
// reservations, so the worker must not subtract them again. Zero for a
// resource prevents allocations that need it.
type WorkerCapacity struct {
	CPUMillicores  int64 `json:"cpu_millicores"`
	MemoryBytes    int64 `json:"memory_bytes"`
	WorkspaceBytes int64 `json:"workspace_bytes"`
	PIDsLimit      int64 `json:"pids_limit"`
}

func (c WorkerCapacity) validate() error {
	values := []struct {
		name  string
		value int64
	}{
		{"cpu_millicores", c.CPUMillicores},
		{"memory_bytes", c.MemoryBytes},
		{"workspace_bytes", c.WorkspaceBytes},
		{"pids_limit", c.PIDsLimit},
	}
	for _, field := range values {
		if field.value < 0 {
			return fmt.Errorf("%w: capacity %s must not be negative", ErrInvalidInput, field.name)
		}
	}
	return nil
}

// RegistrationRequest is the body of PUT /v1/workers/{workerID}/registration.
type RegistrationRequest struct {
	DiskID     string `json:"disk_id"`
	InstanceID string `json:"instance_id"`
}

// HeartbeatReport is the body of POST /v1/workers/{workerID}/heartbeat. One
// complete report is sent per heartbeat; it carries every field every time.
type HeartbeatReport struct {
	SessionID string         `json:"session_id"`
	Sequence  int64          `json:"sequence"`
	Health    Health         `json:"health"`
	Capacity  WorkerCapacity `json:"capacity"`
}

// WorkerLease is the response of both worker routes. It reports the
// server-timed lease and the current operator drain gate.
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

func (l WorkerLease) validate(workerID, sessionID string) error {
	if l.WorkerID == "" || l.WorkerID != workerID {
		return fmt.Errorf("%w: lease is for worker %q, expected %q", ErrControlProtocol, l.WorkerID, workerID)
	}
	if !ValidInstanceID(l.SessionID) {
		return fmt.Errorf("%w: lease has an invalid session id %q", ErrControlProtocol, l.SessionID)
	}
	if sessionID != "" && l.SessionID != sessionID {
		return fmt.Errorf("%w: lease session %q does not match the active session", ErrControlConflict, l.SessionID)
	}
	if l.ServerTime.IsZero() || l.LeaseExpiresAt.IsZero() {
		return fmt.Errorf("%w: lease is missing server_time or lease_expires_at", ErrControlProtocol)
	}
	if l.HeartbeatIntervalSeconds < 1 {
		return fmt.Errorf("%w: lease heartbeat_interval_seconds must be at least 1", ErrControlProtocol)
	}
	if l.LastSequence < 0 || l.LastSequence > int64(^uint64(0)>>1) {
		return fmt.Errorf("%w: lease has an invalid last_sequence %d", ErrControlProtocol, l.LastSequence)
	}
	return nil
}

// Control-plane error classification. Callers decide by errors.Is rather than
// by status code so the state machine stays readable.
var (
	// ErrControlConflict means the control plane reported state_conflict: the
	// session was superseded, the sequence is stale or a payload changed under
	// the same sequence. The worker must stop claiming work until registered again.
	ErrControlConflict = errors.New("worker: control plane reported a session conflict")
	// ErrControlLeaseExpired means the lease expired on the control plane
	// (HTTP 410). The worker stop claiming and registers again with a fresh
	// instance id when eligible.
	ErrControlLeaseExpired = errors.New("worker: control plane reports the lease has expired")
	// ErrControlNotFound means the control plane has no session for this worker
	// (HTTP 404). Stop claiming and register again.
	ErrControlNotFound = errors.New("worker: control plane has no session for this worker")
	// ErrControlCredential means the node credential was rejected (HTTP 401).
	ErrControlCredential = errors.New("worker: node credential was rejected")
	// ErrControlForbidden means the node credential is bound to another worker
	// ID (HTTP 403).
	ErrControlForbidden = errors.New("worker: node credential is bound to another worker")
	// ErrControlRejected means the request was rejected as invalid (4xx other
	// than the cases above). Retrying the same payload cannot succeed.
	ErrControlRejected = errors.New("worker: control plane rejected the request")
	// ErrControlUnavailable means the report was definitely not accepted:
	// HTTP 503/5xx, a transport failure or a timeout. Retry the same sequence
	// and report while the last confirmed lease remains valid.
	ErrControlUnavailable = errors.New("worker: control plane is unavailable")
	// ErrControlProtocol means the control plane response was not the contract's
	// shape (bad JSON, wrong worker, missing lease fields).
	ErrControlProtocol = errors.New("worker: control plane response is invalid")
	// ErrInvalidInput is returned for request data that fails local validation
	// before anything is sent.
	ErrInvalidInput = errors.New("worker: invalid input")
)

// ControlError is one non-2xx response from the control plane. Unwrap returns
// the sentinel that classifies it, so errors.Is(err, ErrControlConflict) works
// while the status, code and message stay available for diagnostics.
type ControlError struct {
	Status    int
	Code      string
	Message   string
	RequestID string
	kind      error
}

func (e *ControlError) Error() string {
	if e.Code != "" || e.Message != "" {
		return fmt.Sprintf("%s: HTTP %d %s: %s", e.kind.Error(), e.Status, e.Code, e.Message)
	}
	return fmt.Sprintf("%s: HTTP %d", e.kind.Error(), e.Status)
}

// Unwrap exposes the sentinel classification.
func (e *ControlError) Unwrap() error { return e.kind }

// Retryable reports whether the same report may be retried unchanged later.
func (e *ControlError) Retryable() bool { return errors.Is(e.kind, ErrControlUnavailable) }

// WorkerControlPlane is the two calls a node makes to the control plane.
type WorkerControlPlane interface {
	Register(ctx context.Context, workerID string, request RegistrationRequest) (lease WorkerLease, created bool, err error)
	Heartbeat(ctx context.Context, workerID string, report HeartbeatReport) (lease WorkerLease, err error)
}

const (
	// maxControlResponseBytes bounds how much of a response we will read. A
	// lease is a few hundred bytes; anything larger is a broken peer.
	maxControlResponseBytes = 64 << 10
	defaultControlTimeout   = 10 * time.Second
)

// HTTPControlPlane talks to the control plane's worker routes over HTTPS. Only
// loopback endpoints may use plain HTTP (local integration tests).
type HTTPControlPlane struct {
	endpoint string
	bearer   string
	client   *http.Client
}

// HTTPControlPlaneOptions configures the client. Endpoint is the control-plane
// base URL; Bearer is the node credential scoped to the worker ID.
type HTTPControlPlaneOptions struct {
	Endpoint string
	Bearer   string
	Client   *http.Client
	Timeout  time.Duration
}

// NewHTTPControlPlane validates the endpoint and credential before any request
// can be sent. TLS is mandatory except for loopback addresses because the node
// bearer credential is a long-lived secret.
func NewHTTPControlPlane(opts HTTPControlPlaneOptions) (*HTTPControlPlane, error) {
	if opts.Endpoint == "" {
		return nil, fmt.Errorf("%w: a control-plane endpoint is required", ErrInvalidInput)
	}
	parsed, err := url.Parse(opts.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("%w: control-plane endpoint %q is not a URL: %v", ErrInvalidInput, opts.Endpoint, err)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("%w: control-plane endpoint %q has no host", ErrInvalidInput, opts.Endpoint)
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, fmt.Errorf("%w: control-plane endpoint must not carry credentials, a query or a fragment", ErrInvalidInput)
	}
	switch parsed.Scheme {
	case "https":
	case "http":
		if !isLoopbackHost(parsed.Hostname()) {
			return nil, fmt.Errorf("%w: plain HTTP is only allowed for loopback control-plane endpoints", ErrInvalidInput)
		}
	default:
		return nil, fmt.Errorf("%w: control-plane endpoint scheme %q is not supported", ErrInvalidInput, parsed.Scheme)
	}
	if opts.Bearer == "" {
		return nil, fmt.Errorf("%w: a node bearer credential is required", ErrInvalidInput)
	}
	if strings.ContainsAny(opts.Bearer, "\r\n") {
		return nil, fmt.Errorf("%w: node bearer credential contains a line break", ErrInvalidInput)
	}
	client := opts.Client
	if client == nil {
		timeout := opts.Timeout
		if timeout <= 0 {
			timeout = defaultControlTimeout
		}
		client = &http.Client{Timeout: timeout}
	}
	endpoint := strings.TrimRight(parsed.String(), "/")
	return &HTTPControlPlane{endpoint: endpoint, bearer: opts.Bearer, client: client}, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Register calls PUT /v1/workers/{workerID}/registration. created is true when
// the control plane granted a new session (201) and false for an idempotent
// replay of an active registration (200).
func (c *HTTPControlPlane) Register(ctx context.Context, workerID string, request RegistrationRequest) (WorkerLease, bool, error) {
	if err := ValidateWorkerID(workerID); err != nil {
		return WorkerLease{}, false, err
	}
	if err := ValidateDiskID(request.DiskID); err != nil {
		return WorkerLease{}, false, err
	}
	if !ValidInstanceID(request.InstanceID) {
		return WorkerLease{}, false, fmt.Errorf("%w: instance_id %q is not a lowercase UUID", ErrInvalidInput, request.InstanceID)
	}
	var lease WorkerLease
	status, err := c.do(ctx, http.MethodPut, "/v1/workers/"+url.PathEscape(workerID)+"/registration", request, &lease)
	if err != nil {
		return WorkerLease{}, false, err
	}
	switch status {
	case http.StatusOK:
	case http.StatusCreated:
	default:
		return WorkerLease{}, false, fmt.Errorf("%w: unexpected registration status %d", ErrControlProtocol, status)
	}
	if err := lease.validate(workerID, ""); err != nil {
		return WorkerLease{}, false, err
	}
	return lease, status == http.StatusCreated, nil
}

// Heartbeat calls POST /v1/workers/{workerID}/heartbeat with one complete
// report. A 200 is either a fresh acceptance or a safe replay of the most
// recent identical report.
func (c *HTTPControlPlane) Heartbeat(ctx context.Context, workerID string, report HeartbeatReport) (WorkerLease, error) {
	if err := ValidateWorkerID(workerID); err != nil {
		return WorkerLease{}, err
	}
	if !ValidInstanceID(report.SessionID) {
		return WorkerLease{}, fmt.Errorf("%w: session_id %q is not a lowercase UUID", ErrInvalidInput, report.SessionID)
	}
	if report.Sequence < 1 {
		return WorkerLease{}, fmt.Errorf("%w: heartbeat sequence must start at 1", ErrInvalidInput)
	}
	if !ValidHealth(report.Health) {
		return WorkerLease{}, fmt.Errorf("%w: unknown health %q", ErrInvalidInput, report.Health)
	}
	if err := report.Capacity.validate(); err != nil {
		return WorkerLease{}, err
	}
	var lease WorkerLease
	status, err := c.do(ctx, http.MethodPost, "/v1/workers/"+url.PathEscape(workerID)+"/heartbeat", report, &lease)
	if err != nil {
		return WorkerLease{}, err
	}
	if status != http.StatusOK {
		return WorkerLease{}, fmt.Errorf("%w: unexpected heartbeat status %d", ErrControlProtocol, status)
	}
	if err := lease.validate(workerID, report.SessionID); err != nil {
		return WorkerLease{}, err
	}
	if lease.LastSequence != report.Sequence {
		return WorkerLease{}, fmt.Errorf("%w: lease accepted sequence %d, reported %d", ErrControlProtocol, lease.LastSequence, report.Sequence)
	}
	return lease, nil
}

// do sends one JSON request and returns the HTTP status for 2xx responses,
// decoding the body into out. Non-2xx responses become a classified
// *ControlError. Transport failures and timeouts become ErrControlUnavailable;
// a cancelled caller context is returned as context.Canceled.
func (c *HTTPControlPlane) do(ctx context.Context, method, path string, body, out any) (int, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return 0, fmt.Errorf("%w: cannot encode the request: %v", ErrInvalidInput, err)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint+path, bytes.NewReader(payload))
	if err != nil {
		return 0, fmt.Errorf("%w: cannot build the request: %v", ErrInvalidInput, err)
	}
	req.Header.Set("Authorization", "Bearer "+c.bearer)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, fmt.Errorf("%w: %v", ErrControlUnavailable, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxControlResponseBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, fmt.Errorf("%w: cannot read the response: %v", ErrControlUnavailable, err)
	}
	if len(raw) > maxControlResponseBytes {
		return 0, fmt.Errorf("%w: response body exceeds %d bytes", ErrControlProtocol, maxControlResponseBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return 0, c.errorFromResponse(resp.StatusCode, raw)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return 0, fmt.Errorf("%w: response is not valid JSON: %v", ErrControlProtocol, err)
	}
	return resp.StatusCode, nil
}

func (c *HTTPControlPlane) errorFromResponse(status int, raw []byte) error {
	problem := struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		RequestID string `json:"request_id"`
	}{}
	if len(raw) > 0 {
		// A malformed error body must not hide the status code classification.
		_ = json.Unmarshal(raw, &problem)
	}
	kind := classifyStatus(status)
	return &ControlError{
		Status:    status,
		Code:      problem.Code,
		Message:   problem.Message,
		RequestID: problem.RequestID,
		kind:      kind,
	}
}

func classifyStatus(status int) error {
	switch status {
	case http.StatusConflict:
		return ErrControlConflict
	case http.StatusGone:
		return ErrControlLeaseExpired
	case http.StatusNotFound:
		return ErrControlNotFound
	case http.StatusUnauthorized:
		return ErrControlCredential
	case http.StatusForbidden:
		return ErrControlForbidden
	case http.StatusTooManyRequests:
		return ErrControlUnavailable
	case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return ErrControlUnavailable
	}
	if status >= 500 {
		return ErrControlUnavailable
	}
	return ErrControlRejected
}
