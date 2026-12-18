package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/attention-group/execnook/internal/workspace"
)

// The cleanup job is the node half of sandbox deletion and expiry (design
// §12.5, §12.9, §13.1): once a sandbox is closed to new work, the control plane
// queues one cleanup operation for the node it is bound to. The node has to
// terminate every container of the sandbox, confirm they are gone, then let the
// workspace reclaimer remove the directory, release the XFS project's limits
// and forget the allocation record -- in that order. Only when all of that is
// confirmed may the node report the operation succeeded, which is what lets
// the control plane mark the sandbox deleted and release its platform quota.
//
// The order is the invariant, so the runner has no fallback path: a failure to
// terminate containers never falls through to the workspace step, and a refused
// reclaim is reported as a failed cleanup with the workspace untouched.

var (
	// ErrNoCleanupJob means no cleanup operation is waiting for this node.
	ErrNoCleanupJob = errors.New("worker: no cleanup job is waiting")
	// ErrInvalidCleanupJob means a job cannot safely be executed: it is missing
	// an identifier or names another worker.
	ErrInvalidCleanupJob = errors.New("worker: invalid cleanup job")
	// ErrCleanupUnverified means teardown finished locally but the node could
	// not confirm the sandbox's containers were gone before it touched the
	// workspace. It is the sentinel the runner uses when a terminal step
	// returned no cause of its own.
	ErrCleanupUnverified = errors.New("worker: cleanup could not be confirmed")
)

// CleanupOutcome is the terminal result reported for a cleanup job.
type CleanupOutcome string

const (
	// CleanupSucceeded tells the control plane the node confirmed the sandbox's
	// containers ended and its workspace was reclaimed. The sandbox becomes
	// deleted and its quota is released.
	CleanupSucceeded CleanupOutcome = "succeeded"
	// CleanupFailed tells the control plane cleanup could not be confirmed.
	// The sandbox remains deleting with cleanup_status failed.
	CleanupFailed CleanupOutcome = "failed"
)

func (o CleanupOutcome) valid() bool {
	return o == CleanupSucceeded || o == CleanupFailed
}

// CleanupJob is one cleanup operation assigned to this worker.
type CleanupJob struct {
	// WorkerID is the node the cleanup operation is assigned to. It must match
	// the runner's worker id; a job for another node is never executed here.
	WorkerID string
	// ProjectID and SandboxID identify the sandbox to tear down.
	ProjectID string
	SandboxID string
	// OperationID is the control-plane cleanup operation (the sandbox's
	// "-cleanup" operation) whose attempt this job executes.
	OperationID string
	// AttemptVersion is the attempt the claim returned. It is echoed on the
	// result so a stale attempt cannot change state.
	AttemptVersion int64
}

// validate refuses a job that must not reach the engine or the volume.
func (j CleanupJob) validate(workerID string) error {
	for name, value := range map[string]string{
		"worker id":    j.WorkerID,
		"project id":   j.ProjectID,
		"sandbox id":   j.SandboxID,
		"operation id": j.OperationID,
	} {
		if err := checkJobIdentifier(name, value); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidCleanupJob, err)
		}
	}
	if !cleanupSandboxIDPattern.MatchString(j.SandboxID) {
		return fmt.Errorf("%w: sandbox id %q is not a workspace directory name", ErrInvalidCleanupJob, j.SandboxID)
	}
	if j.WorkerID != workerID {
		return fmt.Errorf("%w: job is assigned to worker %q, this node is %q", ErrInvalidCleanupJob, j.WorkerID, workerID)
	}
	if j.AttemptVersion < 1 {
		return fmt.Errorf("%w: attempt version %d is not a claimed attempt", ErrInvalidCleanupJob, j.AttemptVersion)
	}
	return nil
}

// CleanupJobSource is the control-plane port for cleanup jobs.
//
// ClaimCleanup returns the next queued cleanup operation assigned to workerID
// and records a fresh attempt lease on it; ErrNoCleanupJob means nothing is
// waiting. CompleteCleanup records the terminal outcome for the attempt the
// job carries; a lease conflict is the control plane rejecting a stale attempt
// and must not be retried blindly.
type CleanupJobSource interface {
	ClaimCleanup(ctx context.Context, workerID string, lease time.Duration) (CleanupJob, error)
	CompleteCleanup(ctx context.Context, job CleanupJob, outcome CleanupOutcome, reason string) error
}

// CleanupTerminator ends a sandbox's containers on this node and confirms they
// are gone. *SandboxTerminator implements it.
type CleanupTerminator interface {
	Terminate(ctx context.Context, sandboxID string) (TerminateResult, error)
}

// WorkspaceReclaimer removes a sandbox's workspace and releases its project
// quota. *workspace.Reclaimer implements it.
type WorkspaceReclaimer interface {
	Reclaim(ctx context.Context, sandboxID string) (workspace.ReclaimResult, error)
}

// CleanupRunnerOptions configures a CleanupRunner. Source, Terminator,
// Workspace and WorkerID are required.
type CleanupRunnerOptions struct {
	Source     CleanupJobSource
	Terminator CleanupTerminator
	Workspace  WorkspaceReclaimer
	WorkerID   string
	// LeaseDuration is the attempt lease requested when a job is claimed.
	// Default a minute.
	LeaseDuration time.Duration
}

// CleanupRunner executes cleanup jobs on one node.
type CleanupRunner struct {
	source        CleanupJobSource
	terminator    CleanupTerminator
	workspace     WorkspaceReclaimer
	workerID      string
	leaseDuration time.Duration
}

// NewCleanupRunner validates the options and returns a runner.
func NewCleanupRunner(opts CleanupRunnerOptions) (*CleanupRunner, error) {
	if opts.Source == nil {
		return nil, fmt.Errorf("%w: a cleanup job source is required", ErrInvalidInput)
	}
	if opts.Terminator == nil {
		return nil, fmt.Errorf("%w: a sandbox terminator is required", ErrInvalidInput)
	}
	if opts.Workspace == nil {
		return nil, fmt.Errorf("%w: a workspace reclaimer is required", ErrInvalidInput)
	}
	if err := ValidateWorkerID(opts.WorkerID); err != nil {
		return nil, err
	}
	lease := opts.LeaseDuration
	if lease == 0 {
		lease = time.Minute
	}
	if lease < 0 {
		return nil, fmt.Errorf("%w: lease duration %s is negative", ErrInvalidInput, lease)
	}
	return &CleanupRunner{
		source:        opts.Source,
		terminator:    opts.Terminator,
		workspace:     opts.Workspace,
		workerID:      opts.WorkerID,
		leaseDuration: lease,
	}, nil
}

// CleanupResult is what one RunOnce call did with one job.
type CleanupResult struct {
	Job CleanupJob
	// Termination is the container teardown, populated whenever the termination
	// step ran (even when it failed part-way).
	Termination TerminateResult
	// Reclaimed is the workspace reclaim result. It is zero when the workspace
	// step never ran, because termination did not confirm the containers gone.
	Reclaimed workspace.ReclaimResult
	// WorkspaceAttempted reports whether the workspace step was reached.
	WorkspaceAttempted bool
	// Outcome is the reported outcome; empty when nothing was reported.
	Outcome CleanupOutcome
	// Reason explains a failed outcome.
	Reason string
	// Err is the local failure: container termination or workspace reclaim.
	Err error
	// Reported is true when the control plane accepted the terminal result.
	Reported bool
	// ReportErr is why reporting failed, if it did.
	ReportErr error
}

// Succeeded reports whether the containers were confirmed gone, the workspace
// was reclaimed and the control plane accepted the success result.
func (r CleanupResult) Succeeded() bool {
	return r.Outcome == CleanupSucceeded && r.Reported && r.ReportErr == nil && r.Err == nil
}

// RunOnce claims at most one cleanup job and executes it.
//
// The teardown runs in the order the design fixes: terminate and confirm all
// containers, then reclaim the workspace (refusing while anything is mounted,
// removing the directory, releasing the project's limits and forgetting the
// ledger record). executed is false when no job was waiting. A job that was
// claimed is always accounted for with a terminal result, except when the
// runner is shutting down: a cancelled context leaves the attempt to the
// control plane's lease handling rather than recording a failure the node
// never got to establish.
func (r *CleanupRunner) RunOnce(ctx context.Context) (result CleanupResult, executed bool, err error) {
	if err := ctx.Err(); err != nil {
		return CleanupResult{}, false, err
	}
	job, err := r.source.ClaimCleanup(ctx, r.workerID, r.leaseDuration)
	if err != nil {
		if errors.Is(err, ErrNoCleanupJob) {
			return CleanupResult{}, false, nil
		}
		return CleanupResult{}, false, err
	}
	if err := job.validate(r.workerID); err != nil {
		return CleanupResult{Job: job, Err: err}, true, err
	}

	result = CleanupResult{Job: job}
	result.Termination, err = r.terminator.Terminate(ctx, job.SandboxID)
	if err == nil {
		// A shutdown between phases must not start the destructive workspace
		// step, and the attempt is left to the lease instead of being reported.
		if cause := ctx.Err(); cause != nil {
			result.Err = cause
			return result, true, cause
		}
		result.WorkspaceAttempted = true
		reclaimed, reclaimErr := r.workspace.Reclaim(ctx, job.SandboxID)
		result.Reclaimed = reclaimed
		switch {
		case reclaimErr == nil:
		case errors.Is(reclaimErr, workspace.ErrUnprovisioned):
			// No ledger record: either initialization never got far enough to
			// create a workspace, or an earlier cleanup already reclaimed it and
			// forgot the record. Both mean there is nothing left to release, so
			// a repeated cleanup stays successful.
		default:
			err = reclaimErr
		}
	}
	if err != nil {
		if cause := ctx.Err(); cause != nil && errors.Is(err, cause) {
			result.Err = err
			return result, true, cause
		}
		result.Err = err
		result.Outcome = CleanupFailed
		result.Reason = err.Error()
	} else {
		result.Outcome = CleanupSucceeded
	}
	if !result.Outcome.valid() {
		// Defensive: every path above sets an outcome or returns an error.
		result.Outcome = CleanupFailed
		result.Reason = ErrCleanupUnverified.Error()
	}
	if err := r.source.CompleteCleanup(ctx, job, result.Outcome, result.Reason); err != nil {
		result.ReportErr = err
		if result.Err != nil {
			return result, true, errors.Join(result.Err, err)
		}
		return result, true, err
	}
	result.Reported = true
	return result, true, result.Err
}
