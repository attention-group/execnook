// Package files holds the worker-side half of workspace file operations.
//
// Every file operation runs in the fixed sandbox file helper image
// (cmd/sandbox-fs) inside a container built from the same runtime profile as a
// user command: runsc, no network, the fixed non-root identity, a read-only
// root filesystem and the sandbox workspace as the only writable mount. The
// worker never touches workspace bytes itself; it moves them over the
// container's stdin and stdout, which is what Helper does.
package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

const (
	// HelperBinary is the entrypoint path inside the helper image.
	HelperBinary = "/sandbox-fs"
	// DefaultHelperImage is the image tag the helper image is bootstrapped
	// under. The Dockerfile lives at images/sandbox-fs/Dockerfile.
	DefaultHelperImage = "execnook/sandbox-fs:1"
	// DefaultTimeout bounds one helper run end to end. A helper that exceeds
	// it is stopped and reported as timed out.
	DefaultTimeout = 60 * time.Second
	// DefaultCleanupGrace is how long a container gets to exit on stop before
	// the engine kills it.
	DefaultCleanupGrace = 5 * time.Second
	// maxCapturedStderr bounds the diagnostics kept in HelperResult.
	maxCapturedStderr = 4 << 10
)

// ErrHelperTimeout is returned when a helper run exceeds its time limit. The
// container has been stopped and removed by the time it is returned.
var ErrHelperTimeout = errors.New("files: file helper exceeded its time limit")

// imagePattern is a deliberately small image-reference check: repository,
// optional tag, no whitespace or shell characters. The runtime profile checks
// the same field again.
var imagePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]*(:[a-zA-Z0-9._-]+)?$`)

// HelperOptions configures the runner.
type HelperOptions struct {
	// Lifecycle is the node's Docker Engine client. Required.
	Lifecycle *runtime.Lifecycle
	// Image is the helper image reference. Empty means DefaultHelperImage.
	Image string
	// NodeID is the worker node that owns the helper container. Required.
	NodeID string
	// Timeout bounds one run. Zero means DefaultTimeout.
	Timeout time.Duration
	// CleanupGrace is the stop grace period. Zero means DefaultCleanupGrace.
	CleanupGrace time.Duration
	// Limits overrides the container resource bounds (defaults apply).
	Limits runtime.Limits
}

// Helper runs sandbox-fs commands through the runtime profile.
type Helper struct {
	lifecycle *runtime.Lifecycle
	image     string
	nodeID    string
	timeout   time.Duration
	grace     time.Duration
	limits    runtime.Limits
}

// NewHelper validates the options and builds a runner.
func NewHelper(opts HelperOptions) (*Helper, error) {
	if opts.Lifecycle == nil {
		return nil, errors.New("files: a runtime lifecycle is required")
	}
	if opts.NodeID == "" {
		return nil, errors.New("files: a node id is required")
	}
	image := opts.Image
	if image == "" {
		image = DefaultHelperImage
	}
	if !imagePattern.MatchString(image) {
		return nil, fmt.Errorf("files: %q is not a valid helper image reference", image)
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	grace := opts.CleanupGrace
	if grace <= 0 {
		grace = DefaultCleanupGrace
	}
	return &Helper{
		lifecycle: opts.Lifecycle,
		image:     image,
		nodeID:    opts.NodeID,
		timeout:   timeout,
		grace:     grace,
		limits:    opts.Limits,
	}, nil
}

// Image reports the helper image this runner uses.
func (h *Helper) Image() string { return h.image }

// Request builds the container request for one helper attempt: a KindFiles
// execution of the helper binary with the given operation arguments. The
// workspace is mounted read-write; write paths (imports and recovery cleanup)
// use it.
func (h *Helper) Request(taskID string, attempt int, workspace string, args []string) (runtime.ExecRequest, error) {
	return h.request(taskID, attempt, workspace, args, false)
}

// RequestReadOnly is Request with the workspace bind-mounted read-only. Read
// paths (exports) use it so a helper run cannot change workspace files even if
// the command it runs would try to write.
func (h *Helper) RequestReadOnly(taskID string, attempt int, workspace string, args []string) (runtime.ExecRequest, error) {
	return h.request(taskID, attempt, workspace, args, true)
}

func (h *Helper) request(taskID string, attempt int, workspace string, args []string, readOnly bool) (runtime.ExecRequest, error) {
	if len(args) == 0 {
		return runtime.ExecRequest{}, errors.New("files: a helper command is required")
	}
	for i, arg := range args {
		if arg == "" {
			return runtime.ExecRequest{}, fmt.Errorf("files: helper argument %d is empty", i)
		}
	}
	argv := make([]string, 0, len(args)+1)
	argv = append(argv, HelperBinary)
	argv = append(argv, args...)
	return runtime.ExecRequest{
		Kind:      runtime.KindFiles,
		TaskID:    taskID,
		Attempt:   attempt,
		NodeID:    h.nodeID,
		Image:     h.image,
		Args:      argv,
		Workspace: workspace,
		ReadOnly:  readOnly,
		Limits:    h.limits,
	}, nil
}

// HelperResult is the outcome of one helper run. A non-zero ExitCode is the
// helper's own classified failure (see cmd/sandbox-fs for the exit codes); err
// is reserved for the platform failing to run or collect the helper at all.
type HelperResult struct {
	// ExitCode is the process exit code of the helper.
	ExitCode int
	// StdoutBytes and StderrBytes count the demultiplexed streams.
	StdoutBytes int64
	StderrBytes int64
	// Stderr holds up to maxCapturedStderr bytes of diagnostics, useful even
	// when the caller did not pass its own stderr writer.
	Stderr string
	// TimedOut is true when the run was stopped at the time limit.
	TimedOut bool
}

// Run executes one helper command against the workspace.
//
// The container is created, attached and only then started, so no output can
// be produced before the stream is in place. stdin is forwarded and its write
// side is half-closed when it ends, giving the helper EOF. stdout and stderr
// may be nil to discard the data (the byte counts are still reported). The
// container is always stopped and removed before Run returns.
func (h *Helper) Run(ctx context.Context, taskID string, attempt int, workspace string, args []string, stdin io.Reader, stdout, stderr io.Writer) (HelperResult, error) {
	return h.run(ctx, taskID, attempt, workspace, args, stdin, stdout, stderr, false)
}

// RunReadOnly is Run with the workspace bind-mounted read-only. It is the
// entry point of read paths such as workspace exports; the container still
// uses the identical isolated profile (runsc, no network, non-root, read-only
// root filesystem), only the workspace mount mode differs.
func (h *Helper) RunReadOnly(ctx context.Context, taskID string, attempt int, workspace string, args []string, stdin io.Reader, stdout, stderr io.Writer) (HelperResult, error) {
	return h.run(ctx, taskID, attempt, workspace, args, stdin, stdout, stderr, true)
}

func (h *Helper) run(ctx context.Context, taskID string, attempt int, workspace string, args []string, stdin io.Reader, stdout, stderr io.Writer, readOnly bool) (HelperResult, error) {
	var result HelperResult
	request, err := h.request(taskID, attempt, workspace, args, readOnly)
	if err != nil {
		return result, err
	}
	// Validate the task identity up front so a rejected identifier never
	// reaches the engine.
	if _, err := runtime.ContainerName(taskID, runtime.KindFiles, attempt); err != nil {
		return result, err
	}

	opCtx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()

	info, err := h.lifecycle.Create(opCtx, request)
	if err != nil {
		if opCtx.Err() != nil && ctx.Err() == nil {
			result.TimedOut = true
			return result, ErrHelperTimeout
		}
		return result, err
	}

	// Whatever happens next, the container must not outlive the call. A fresh
	// context is used because the operation context may already be cancelled.
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), h.grace+30*time.Second)
		defer cleanupCancel()
		_ = h.lifecycle.Cleanup(cleanupCtx, info.ID, h.grace)
	}()

	capture := &headWriter{limit: maxCapturedStderr}
	stderrOut := io.Writer(capture)
	if stderr != nil {
		stderrOut = io.MultiWriter(stderr, capture)
	}

	attached := make(chan struct{})
	type attachOutcome struct {
		result runtime.AttachResult
		err    error
	}
	attachDone := make(chan attachOutcome, 1)
	go func() {
		res, attachErr := h.lifecycle.Attach(opCtx, info.ID, runtime.AttachOptions{
			Stdin:      stdin,
			Stdout:     stdout,
			Stderr:     stderrOut,
			OnAttached: func() { close(attached) },
		})
		attachDone <- attachOutcome{result: res, err: attachErr}
	}()

	// The container must not start before the attach stream is established.
	var early *attachOutcome
	select {
	case <-attached:
	case outcome := <-attachDone:
		// An attach that already ended may still have been established before
		// it closed; only a genuinely refused attach fails the run.
		select {
		case <-attached:
			early = &outcome
		default:
			if outcome.err == nil {
				outcome.err = errors.New("files: attach stream closed before it was established")
			}
			return result, outcome.err
		}
	case <-opCtx.Done():
		return h.abort(result, ctx, opCtx, info.ID)
	}

	if err := h.lifecycle.Start(opCtx, info.ID); err != nil {
		if opCtx.Err() != nil && ctx.Err() == nil {
			result.TimedOut = true
			return result, ErrHelperTimeout
		}
		return result, err
	}

	type waitOutcome struct {
		result runtime.WaitResult
		err    error
	}
	waitDone := make(chan waitOutcome, 1)
	go func() {
		wait, waitErr := h.lifecycle.Wait(opCtx, info.ID)
		waitDone <- waitOutcome{result: wait, err: waitErr}
	}()

	var waitRes waitOutcome
	var attachRes attachOutcome
	waitFinished, attachFinished := false, false
	if early != nil {
		attachRes = *early
		attachFinished = true
		result.StdoutBytes = attachRes.result.StdoutBytes
		result.StderrBytes = attachRes.result.StderrBytes
	}
	for !waitFinished || !attachFinished {
		select {
		case waitRes = <-waitDone:
			waitFinished = true
		case attachRes = <-attachDone:
			attachFinished = true
			result.StdoutBytes = attachRes.result.StdoutBytes
			result.StderrBytes = attachRes.result.StderrBytes
		case <-opCtx.Done():
			return h.abort(result, ctx, opCtx, info.ID)
		}
	}

	result.Stderr = capture.String()
	if waitRes.err != nil {
		return result, waitRes.err
	}
	if attachRes.err != nil {
		return result, attachRes.err
	}
	result.ExitCode = int(waitRes.result.StatusCode)
	return result, nil
}

// abort handles a cancelled operation context: a parent cancellation is
// reported as such, while the helper's own time limit returns
// ErrHelperTimeout. The deferred cleanup stops and removes the container in
// both cases before Run returns.
func (h *Helper) abort(result HelperResult, parent, op context.Context, _ string) (HelperResult, error) {
	if parent.Err() != nil {
		return result, parent.Err()
	}
	if errors.Is(op.Err(), context.DeadlineExceeded) {
		result.TimedOut = true
		return result, ErrHelperTimeout
	}
	return result, op.Err()
}

// headWriter keeps the first limit bytes written to it and discards the rest,
// so diagnostics are captured without letting a chatty helper grow memory.
type headWriter struct {
	limit int
	buf   bytes.Buffer
}

func (w *headWriter) Write(p []byte) (int, error) {
	remaining := w.limit - w.buf.Len()
	if remaining > 0 {
		if len(p) < remaining {
			w.buf.Write(p)
		} else {
			w.buf.Write(p[:remaining])
		}
	}
	return len(p), nil
}

func (w *headWriter) String() string { return w.buf.String() }
