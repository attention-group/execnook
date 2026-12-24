package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Lifecycle is the only path an execution takes into Docker Engine on a worker
// node. It performs create, start, inspect, wait, stop and remove over the local
// unix socket and nothing else: no network plumbing, no exec, no image
// management.
//
// Two properties make retries safe. First, a container is named deterministically
// from (task, kind, attempt), so a worker that crashed after sending a create but
// before recording the result can adopt the container it already made instead of
// starting a second copy of the task. Second, every operation is idempotent on
// the state it is retried from: starting a running container, stopping a stopped
// one and removing an absent one all report success, while a genuine conflict is
// surfaced instead of being retried away.
//
// Retries are limited to transient failures (transport errors and the 5xx/429
// answers Docker returns while it reloads). A 4xx answer means the request or
// the container state is wrong, so repeating it would only bury the cause.
type Lifecycle struct {
	client *http.Client
	socket string
	policy RetryPolicy
	sleep  func(context.Context, time.Duration) error
	// observerMu guards observer so telemetry can be attached while calls run.
	observerMu sync.RWMutex
	observer   DockerCallObserver
}

// apiPrefix pins the Engine API version. The proxy paths used here
// (containers/create, start, json, wait, stop, delete) are stable across the
// Engine releases a node may run; pinning keeps a daemon upgrade from silently
// changing response shapes.
const apiPrefix = "/v1.44"

// defaultEngineTimeout bounds one Engine call. Container operations are local
// and fast except for stop and wait, which pass their own deadline.
const defaultEngineTimeout = 30 * time.Second

// RetryPolicy bounds transient-failure retries. Attempts includes the first
// try. Backoff doubles from Base and is capped at Max, so a stuck engine is
// retried a handful of times instead of hammered.
type RetryPolicy struct {
	Attempts int
	Base     time.Duration
	Max      time.Duration
}

// DefaultRetryPolicy is what a node uses for Engine calls.
var DefaultRetryPolicy = RetryPolicy{
	Attempts: 4,
	Base:     50 * time.Millisecond,
	Max:      time.Second,
}

// backoff returns the delay before the given retry number, counted from zero.
func (p RetryPolicy) backoff(retry int) time.Duration {
	if retry < 1 {
		return 0
	}
	delay := p.Base
	for i := 1; i < retry; i++ {
		delay *= 2
		if delay >= p.Max {
			return p.Max
		}
	}
	if delay > p.Max {
		return p.Max
	}
	return delay
}

// NewLifecycleForNode builds a Lifecycle for a node's own engine, resolving the
// socket the same way the preflight does: an explicit path, then DOCKER_HOST
// when it names a unix endpoint, then the default socket. A remote engine is
// rejected here rather than dialled, because the node-side processes only ever
// talk to the engine on their own machine.
func NewLifecycleForNode(opts Options) (*Lifecycle, error) {
	path, err := resolveSocket(opts.SocketPath)
	if err != nil {
		return nil, err
	}
	return NewLifecycle(path, opts.timeout()), nil
}

// NewLifecycle builds a Lifecycle for the given local unix socket.
func NewLifecycle(socketPath string, timeout time.Duration) *Lifecycle {
	if timeout <= 0 {
		timeout = defaultEngineTimeout
	}
	return &Lifecycle{
		client: newUnixClient(socketPath, timeout),
		socket: socketPath,
		policy: DefaultRetryPolicy,
		sleep:  sleepContext,
	}
}

// sleepContext waits for d or until ctx ends.
func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// APIError is an Engine answer the caller has to classify. StatusCode is the
// HTTP status, so callers can tell "gone", "conflict" and "bad request" apart
// without parsing messages.
type APIError struct {
	// Op names the lifecycle operation that failed.
	Op string
	// StatusCode is the HTTP status the Engine returned.
	StatusCode int
	// Message is the Engine's own explanation, already trimmed.
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("%s: engine returned %d: %s", e.Op, e.StatusCode, e.Message)
}

// IsNotFound reports whether err is an Engine "no such container" answer.
func IsNotFound(err error) bool {
	var api *APIError
	return errors.As(err, &api) && api.StatusCode == http.StatusNotFound
}

// IsConflict reports whether err is an Engine conflict answer, such as a name
// that is already taken or a container that is still running.
func IsConflict(err error) bool {
	var api *APIError
	return errors.As(err, &api) && api.StatusCode == http.StatusConflict
}

// maxEngineBody bounds a response body. Inspect and wait bodies are small; a
// larger one is a broken endpoint rather than a real answer.
const maxEngineBody = 4 << 20

// engineRequest is one Engine call. It is rebuilt for every retry so a retried
// request never reuses a consumed body.
type engineRequest struct {
	op     string
	method string
	path   string
	body   any
}

// call performs the request with bounded retries and returns the status and
// body. A nil error means the Engine answered, whatever the status: only
// transport failures and retry exhaustion are errors here.
func (l *Lifecycle) call(ctx context.Context, req engineRequest) (int, []byte, error) {
	start := time.Now()
	status, body, err := l.callWithRetries(ctx, req)
	l.observeCall(req.op, start, err)
	return status, body, err
}

// callWithRetries performs the bounded retry loop behind call.
func (l *Lifecycle) callWithRetries(ctx context.Context, req engineRequest) (int, []byte, error) {
	var lastErr error
	for attempt := 0; attempt < l.policy.Attempts; attempt++ {
		if attempt > 0 {
			if err := l.sleep(ctx, l.policy.backoff(attempt)); err != nil {
				return 0, nil, err
			}
		}
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}

		status, body, retryable, err := l.once(ctx, req)
		if err == nil {
			if retryable && attempt+1 < l.policy.Attempts {
				lastErr = &APIError{Op: req.op, StatusCode: status, Message: snippet(body)}
				continue
			}
			return status, body, nil
		}
		if !retryable {
			return 0, nil, err
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("%s: no attempt was made", req.op)
	}
	return 0, nil, lastErr
}

// once performs a single Engine call. retryable says whether repeating the call
// could plausibly succeed.
func (l *Lifecycle) once(ctx context.Context, req engineRequest) (status int, body []byte, retryable bool, err error) {
	var payload io.Reader
	if req.body != nil {
		encoded, encodeErr := json.Marshal(req.body)
		if encodeErr != nil {
			return 0, nil, false, fmt.Errorf("%s: cannot encode the request: %w", req.op, encodeErr)
		}
		payload = bytes.NewReader(encoded)
	}

	httpReq, buildErr := http.NewRequestWithContext(ctx, req.method, "http://docker"+apiPrefix+req.path, payload)
	if buildErr != nil {
		return 0, nil, false, fmt.Errorf("%s: cannot build the request: %w", req.op, buildErr)
	}
	if req.body != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}

	resp, doErr := l.client.Do(httpReq)
	if doErr != nil {
		if ctx.Err() != nil {
			return 0, nil, false, ctx.Err()
		}
		return 0, nil, true, fmt.Errorf("%s: engine unreachable: %w", req.op, doErr)
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxEngineBody))
	if readErr != nil {
		return resp.StatusCode, nil, true, fmt.Errorf("%s: cannot read the engine response: %w", req.op, readErr)
	}
	return resp.StatusCode, body, retryableStatus(resp.StatusCode), nil
}

// retryableStatus lists the Engine answers that mean "try again", not "your
// request is wrong": server errors during a daemon reload and explicit rate
// limiting. Every 4xx other than 429 is final.
func retryableStatus(status int) bool {
	switch status {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	}
	return false
}

// apiError turns an unexpected status into an APIError carrying the Engine's
// message when it supplied one.
func apiError(op string, status int, body []byte) *APIError {
	message := snippet(body)
	var envelope struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &envelope); err == nil && strings.TrimSpace(envelope.Message) != "" {
		message = strings.TrimSpace(envelope.Message)
	}
	return &APIError{Op: op, StatusCode: status, Message: message}
}

// ContainerName is the deterministic container name of one attempt. Repeating
// the call for the same task, kind and attempt always yields the same name, and
// two different attempts never share one, so a worker can recognise the
// container it already created after a crash.
//
// The name is bounded to the length the Engine accepts. A long task identifier is
// folded into a hash suffix instead of being truncated, which would let two
// tasks collide on one name.
func ContainerName(taskID string, kind Kind, attempt int) (string, error) {
	if !labelValuePattern.MatchString(taskID) {
		return "", configError("task id", "%q is not a valid task identifier", taskID)
	}
	switch kind {
	case KindExec, KindFiles:
	default:
		return "", configError("kind", "%q is not a container kind", kind)
	}
	if attempt < 1 {
		return "", configError("attempt", "%d must be at least 1", attempt)
	}

	// "exn-" prefix, the kind, and the attempt counter are fixed; the task
	// identifier takes whatever budget is left.
	suffix := fmt.Sprintf("-%s-%d", kind, attempt)
	budget := maxContainerNameLen - len("exn-") - len(suffix)
	slug := nameSlug(taskID)
	if len(slug) > budget {
		sum := sha256.Sum256([]byte(taskID))
		digest := hex.EncodeToString(sum[:])[:8]
		keep := budget - len(digest) - 1
		if keep < 1 {
			keep = 1
		}
		slug = slug[:keep] + "-" + digest
	}
	name := "exn-" + slug + suffix
	if !namePattern.MatchString(name) {
		return "", configError("name", "%q is not a valid container name", name)
	}
	return name, nil
}

// maxContainerNameLen is the Engine limit on a container name.
const maxContainerNameLen = 63

// nameSlug renders a task identifier as name characters. Task identifiers are
// already restricted to label-safe characters; this only lowercases them and
// replaces anything the Engine's name pattern rejects.
func nameSlug(taskID string) string {
	lowered := strings.ToLower(taskID)
	var b strings.Builder
	for _, r := range lowered {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	slug := b.String()
	if slug == "" || !isAlnum(slug[0]) {
		slug = "t" + slug
	}
	return slug
}

// isAlnum reports whether c may start a container name.
func isAlnum(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// CreateResponse is the Engine's answer to a create request.
type CreateResponse struct {
	ID       string   `json:"Id"`
	Warnings []string `json:"Warnings"`
}

// ContainerInfo is the subset of an inspect answer the worker needs: identity,
// the labels it uses for reconciliation, and the state it reports upward.
type ContainerInfo struct {
	ID         string            `json:"Id"`
	Name       string            `json:"Name"`
	Image      string            `json:"Image"`
	Config     ContainerDetails  `json:"Config"`
	HostConfig ContainerHostView `json:"HostConfig"`
	State      ContainerState    `json:"State"`
}

// ContainerDetails is the inspected configuration subset. Beyond the labels
// it keeps the fields an execution's confirmed profile is checked against:
// the identity, entrypoint, working directory and environment the engine
// actually recorded for the container.
type ContainerDetails struct {
	Labels     map[string]string `json:"Labels"`
	Image      string            `json:"Image"`
	User       string            `json:"User"`
	Env        []string          `json:"Env"`
	Entrypoint []string          `json:"Entrypoint"`
	Cmd        []string          `json:"Cmd"`
	WorkingDir string            `json:"WorkingDir"`
	OpenStdin  bool              `json:"OpenStdin"`
	StdinOnce  bool              `json:"StdinOnce"`
}

// ContainerHostView is the inspected host-configuration subset. Runtime proves
// the container actually ran on gVisor rather than the default runtime; the
// rest lets a node confirmation read back the isolation and resource fields
// the profile asked for instead of trusting that the request was honoured.
type ContainerHostView struct {
	Runtime        string            `json:"Runtime"`
	NetworkMode    string            `json:"NetworkMode"`
	ReadonlyRootfs bool              `json:"ReadonlyRootfs"`
	Privileged     bool              `json:"Privileged"`
	CapDrop        []string          `json:"CapDrop"`
	SecurityOpt    []string          `json:"SecurityOpt"`
	Memory         int64             `json:"Memory"`
	MemorySwap     int64             `json:"MemorySwap"`
	NanoCpus       int64             `json:"NanoCpus"`
	PidsLimit      int64             `json:"PidsLimit"`
	Init           *bool             `json:"Init"`
	AutoRemove     bool              `json:"AutoRemove"`
	Binds          []string          `json:"Binds"`
	Tmpfs          map[string]string `json:"Tmpfs"`
}

// ContainerState is the inspected state subset. ExitCode is only meaningful
// once Running is false.
type ContainerState struct {
	Status     string `json:"Status"`
	Running    bool   `json:"Running"`
	ExitCode   int64  `json:"ExitCode"`
	OOMKilled  bool   `json:"OOMKilled"`
	Error      string `json:"Error"`
	StartedAt  string `json:"StartedAt"`
	FinishedAt string `json:"FinishedAt"`
}

// ManagedByExecnook reports whether the container carries the worker's own
// labels. Containers without them are not this worker's to stop or remove.
func (c *ContainerInfo) ManagedByExecnook() bool {
	if c.Config.Labels == nil {
		return false
	}
	return c.Config.Labels[LabelManagedBy] == managedByValue
}

// MatchesAttempt reports whether the container belongs to the given attempt of
// the given task. It is the check that keeps a name collision from being adopted
// as "our" container.
func (c *ContainerInfo) MatchesAttempt(taskID string, kind Kind, attempt int, nodeID string) bool {
	labels := c.Config.Labels
	if labels == nil {
		return false
	}
	return labels[LabelManagedBy] == managedByValue &&
		labels[LabelTask] == taskID &&
		labels[LabelKind] == string(kind) &&
		labels[LabelAttempt] == strconv.Itoa(attempt) &&
		labels[LabelNode] == nodeID
}

// Create makes the container for one attempt and returns its inspect view. The
// container is created but not started: a worker records the attempt before it
// starts anything.
//
// A conflict is not a failure. Because the name is deterministic, a worker that
// lost the answer to an earlier create finds the container it already made; the
// existing container is adopted only when its trusted labels match this exact
// task, kind, attempt and node. Any other occupant of the name is reported as a
// conflict, never reused.
func (l *Lifecycle) Create(ctx context.Context, req ExecRequest) (*ContainerInfo, error) {
	name, err := ContainerName(req.TaskID, req.Kind, req.Attempt)
	if err != nil {
		return nil, err
	}
	if req.Name != "" && req.Name != name {
		return nil, configError("name", "%q does not match the deterministic name %q for this attempt", req.Name, name)
	}
	req.Name = name

	profile, err := BuildProfile(req)
	if err != nil {
		return nil, err
	}

	status, body, err := l.call(ctx, engineRequest{
		op:     "create",
		method: http.MethodPost,
		path:   "/containers/create?name=" + url.QueryEscape(name),
		body:   profile,
	})
	if err != nil {
		return nil, err
	}
	switch status {
	case http.StatusCreated:
		var created CreateResponse
		if err := json.Unmarshal(body, &created); err != nil {
			return nil, fmt.Errorf("create: engine answer is not valid JSON: %w", err)
		}
		if created.ID == "" {
			return nil, errors.New("create: engine returned no container id")
		}
		return l.Inspect(ctx, created.ID)
	case http.StatusConflict:
		return l.adopt(ctx, name, req)
	default:
		return nil, apiError("create", status, body)
	}
}

// adopt resolves a create conflict by inspecting the existing container. It
// returns the container only when it provably belongs to this attempt.
func (l *Lifecycle) adopt(ctx context.Context, name string, req ExecRequest) (*ContainerInfo, error) {
	info, err := l.Inspect(ctx, name)
	if err != nil {
		if IsNotFound(err) {
			// The previous container of this name is being removed right now.
			// Reporting the conflict lets the caller retry the whole attempt
			// instead of inventing an identity.
			return nil, &APIError{Op: "create", StatusCode: http.StatusConflict, Message: "name is in use by a container that no longer exists"}
		}
		return nil, err
	}
	if !info.MatchesAttempt(req.TaskID, req.Kind, req.Attempt, req.NodeID) {
		return nil, &APIError{
			Op:         "create",
			StatusCode: http.StatusConflict,
			Message:    "container " + name + " exists but does not belong to this task attempt",
		}
	}
	return info, nil
}

// Inspect reads one container by name or id.
func (l *Lifecycle) Inspect(ctx context.Context, ref string) (*ContainerInfo, error) {
	if strings.TrimSpace(ref) == "" {
		return nil, configError("container", "an id or name is required")
	}
	status, body, err := l.call(ctx, engineRequest{
		op:     "inspect",
		method: http.MethodGet,
		path:   "/containers/" + url.PathEscape(ref) + "/json",
	})
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, apiError("inspect", status, body)
	}
	info := &ContainerInfo{}
	if err := json.Unmarshal(body, info); err != nil {
		return nil, fmt.Errorf("inspect: engine answer is not valid JSON: %w", err)
	}
	if info.ID == "" {
		return nil, errors.New("inspect: engine returned no container id")
	}
	return info, nil
}

// Start starts a created container. Starting a container that is already running
// succeeds: that is the state the caller asked for.
func (l *Lifecycle) Start(ctx context.Context, ref string) error {
	status, body, err := l.call(ctx, engineRequest{
		op:     "start",
		method: http.MethodPost,
		path:   "/containers/" + url.PathEscape(ref) + "/start",
	})
	if err != nil {
		return err
	}
	switch status {
	case http.StatusNoContent, http.StatusNotModified:
		return nil
	default:
		return apiError("start", status, body)
	}
}

// Wait blocks until the container is no longer running and returns its exit
// code. A wait that starts after the container already stopped returns the
// recorded code, so a worker that restarts can still collect the result.
//
// If the container is gone the caller cannot know the exit code; that is an
// APIError with status 404 rather than a fabricated code, so the control plane
// can report the attempt as interrupted instead of succeeded or failed.
func (l *Lifecycle) Wait(ctx context.Context, ref string) (WaitResult, error) {
	status, body, err := l.call(ctx, engineRequest{
		op:     "wait",
		method: http.MethodPost,
		path:   "/containers/" + url.PathEscape(ref) + "/wait?condition=not-running",
	})
	if err != nil {
		return WaitResult{}, err
	}
	if status != http.StatusOK {
		return WaitResult{}, apiError("wait", status, body)
	}
	var result WaitResult
	if err := json.Unmarshal(body, &result); err != nil {
		return WaitResult{}, fmt.Errorf("wait: engine answer is not valid JSON: %w", err)
	}
	if result.Error != nil && strings.TrimSpace(result.Error.Message) != "" {
		return WaitResult{}, fmt.Errorf("wait: engine reported: %s", strings.TrimSpace(result.Error.Message))
	}
	if result.StatusCode < 0 || result.StatusCode > 255 {
		return WaitResult{}, fmt.Errorf("wait: exit code %d is outside 0-255", result.StatusCode)
	}
	return result, nil
}

// WaitResult is the Engine's wait answer.
type WaitResult struct {
	// StatusCode is the process exit code.
	StatusCode int64 `json:"StatusCode"`
	// Error is set when the Engine could not report a status.
	Error *WaitError `json:"Error"`
}

// WaitError is the Engine's wait error envelope.
type WaitError struct {
	Message string `json:"Message"`
}

// Stop asks the container to exit, giving it the grace period before the Engine
// kills it. Stopping a container that is not running succeeds, and so does
// stopping one that has already been removed: the caller asked for it to be gone.
func (l *Lifecycle) Stop(ctx context.Context, ref string, grace time.Duration) error {
	_, err := l.StopWithResult(ctx, ref, grace)
	return err
}

// StopWithResult reports whether the Engine accepted a stop for a live container.
func (l *Lifecycle) StopWithResult(ctx context.Context, ref string, grace time.Duration) (bool, error) {
	seconds := int(grace / time.Second)
	if seconds < 0 {
		seconds = 0
	}
	status, body, err := l.call(ctx, engineRequest{
		op:     "stop",
		method: http.MethodPost,
		path:   "/containers/" + url.PathEscape(ref) + "/stop?t=" + strconv.Itoa(seconds),
	})
	if err != nil {
		return false, err
	}
	switch status {
	case http.StatusNoContent:
		return true, nil
	case http.StatusNotModified, http.StatusNotFound:
		return false, nil
	default:
		return false, apiError("stop", status, body)
	}
}

// Remove deletes a stopped container and its anonymous volumes. Removing an
// absent container succeeds. A running container is reported as a conflict
// instead of being forced away, because the caller must confirm the exit first.
func (l *Lifecycle) Remove(ctx context.Context, ref string) error {
	status, body, err := l.call(ctx, engineRequest{
		op:     "remove",
		method: http.MethodDelete,
		path:   "/containers/" + url.PathEscape(ref) + "?v=1",
	})
	if err != nil {
		return err
	}
	switch status {
	case http.StatusNoContent, http.StatusNotFound:
		return nil
	default:
		return apiError("remove", status, body)
	}
}

// Cleanup stops and removes one container, returning the errors it hit instead
// of stopping at the first one: a failed stop must not leave the container
// behind just because removal was also attempted.
func (l *Lifecycle) Cleanup(ctx context.Context, ref string, grace time.Duration) error {
	stopErr := l.Stop(ctx, ref, grace)
	removeErr := l.Remove(ctx, ref)
	return errors.Join(stopErr, removeErr)
}
