package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/attention-group/execnook/internal/workspace"
)

// The initialization job is the node half of sandbox creation (design §13.1):
// the control plane has already bound a sandbox to this worker and queued its
// initialize operation; the node has to create the workspace directory,
// attach its XFS project, set the hard limits and verify that the volume
// really enforces them before it may report the operation succeeded -- which is
// what moves the sandbox to ready.
//
// The order is the point of this file: a result is only reported after
// Provision returned and an independent read of the directory, the ledger and
// the volume's project quota report agreed with the requested quota. Any
// failure is reported as failed instead, so the control plane never marks a
// sandbox ready whose workspace was not actually created and limited.

var (
	// ErrNoInitJob means no initialization job is waiting for this node.
	ErrNoInitJob = errors.New("worker: no initialization job is waiting")
	// ErrInvalidInitJob means the job cannot be executed safely: it is missing
	// an identifier, names another worker, or carries an unusable quota. The
	// runner refuses it before touching the volume.
	ErrInvalidInitJob = errors.New("worker: invalid initialization job")
	// ErrWorkspaceUnverified means the directory Provision reported is missing,
	// is not a plain directory, or does not carry the container identity.
	ErrWorkspaceUnverified = errors.New("worker: workspace directory could not be verified")
	// ErrQuotaUnverified means the workspace's accounting or the volume's
	// project quota report does not show the requested hard limits.
	ErrQuotaUnverified = errors.New("worker: workspace quota could not be verified")
)

// InitOutcome is the terminal result reported for an initialization job.
type InitOutcome string

const (
	// InitSucceeded moves the sandbox to ready on the control plane. It is
	// only reported after the workspace and its quota were verified.
	InitSucceeded InitOutcome = "succeeded"
	// InitFailed marks the sandbox failed on the control plane.
	InitFailed InitOutcome = "failed"
)

func (o InitOutcome) valid() bool {
	return o == InitSucceeded || o == InitFailed
}

// InitJob is one initialize operation assigned to this worker.
type InitJob struct {
	// WorkerID is the node the operation is assigned to. It must match the
	// runner's worker id; a job for another node is never executed here.
	WorkerID string
	// ProjectID and SandboxID identify the workspace to create.
	ProjectID string
	SandboxID string
	// OperationID is the control-plane operation (the sandbox's "-init"
	// operation) whose attempt this job executes.
	OperationID string
	// AttemptVersion is the attempt the claim returned. It is echoed on the
	// result so a stale attempt cannot change state.
	AttemptVersion int64
	// WorkspaceBytes is the hard byte limit from the sandbox's template
	// version. It is required: an initialization job never invents a quota.
	WorkspaceBytes int64
	// WorkspaceInodes is the hard inode limit. Zero means the workspace
	// package's default (the control plane currently records bytes only).
	WorkspaceInodes int64
}

// quota is the hard limit the workspace must end up with.
func (j InitJob) quota() workspace.Quota {
	q := workspace.Quota{Bytes: j.WorkspaceBytes, Inodes: j.WorkspaceInodes}
	if q.Inodes == 0 {
		q.Inodes = workspace.DefaultInodes
	}
	return q
}

// validate refuses a job that must not reach the volume.
func (j InitJob) validate(workerID string) error {
	for name, value := range map[string]string{
		"worker id":    j.WorkerID,
		"project id":   j.ProjectID,
		"sandbox id":   j.SandboxID,
		"operation id": j.OperationID,
	} {
		if err := checkJobIdentifier(name, value); err != nil {
			return err
		}
	}
	if j.WorkerID != workerID {
		return fmt.Errorf("%w: job is assigned to worker %q, this node is %q", ErrInvalidInitJob, j.WorkerID, workerID)
	}
	if j.AttemptVersion < 1 {
		return fmt.Errorf("%w: attempt version %d is not a claimed attempt", ErrInvalidInitJob, j.AttemptVersion)
	}
	if j.WorkspaceBytes <= 0 {
		return fmt.Errorf("%w: workspace byte limit %d must be positive", ErrInvalidInitJob, j.WorkspaceBytes)
	}
	if j.WorkspaceInodes < 0 {
		return fmt.Errorf("%w: workspace inode limit %d cannot be negative", ErrInvalidInitJob, j.WorkspaceInodes)
	}
	return nil
}

func checkJobIdentifier(name, value string) error {
	if value == "" {
		return fmt.Errorf("%w: %s is required", ErrInvalidInitJob, name)
	}
	if strings.TrimSpace(value) != value || strings.ContainsAny(value, " \t\r\n") {
		return fmt.Errorf("%w: %s %q contains whitespace", ErrInvalidInitJob, name, value)
	}
	return nil
}

// InitJobSource is the control-plane port for initialization jobs.
//
// ClaimInitialization returns the next queued initialize operation assigned to
// workerID and records a fresh attempt lease on it; ErrNoInitJob means nothing
// is waiting. CompleteInitialization records the terminal outcome for the
// attempt the job carries; a lease conflict is the control plane rejecting a
// stale attempt and must not be retried blindly.
type InitJobSource interface {
	ClaimInitialization(ctx context.Context, workerID string, lease time.Duration) (InitJob, error)
	CompleteInitialization(ctx context.Context, job InitJob, outcome InitOutcome, reason string) error
}

// InitWorkspace is the node's workspace volume as the initialization job sees
// it. *workspace.Provisioner implements it.
type InitWorkspace interface {
	Provision(ctx context.Context, spec workspace.Spec) (workspace.Allocation, error)
	Usage(sandboxID string) (workspace.Usage, error)
}

// QuotaReportReader is the volume's kernel-side project quota report.
// *workspace.XFSQuota implements it; tests substitute a scripted report.
//
// The report is what makes verification independent of the node's own ledger:
// Provision can only report what it asked xfs_quota to do, while the report is
// the volume's answer about what it actually enforces.
type QuotaReportReader interface {
	Projects(ctx context.Context) ([]workspace.ProjectReport, error)
}

// InitRunnerOptions configures an InitRunner. Source, Workspace, Quota and
// WorkerID are required.
type InitRunnerOptions struct {
	Source    InitJobSource
	Workspace InitWorkspace
	Quota     QuotaReportReader
	WorkerID  string
	// LeaseDuration is the attempt lease requested when a job is claimed.
	// Default a minute.
	LeaseDuration time.Duration
	// Owner and Group are the identity the workspace directory is given.
	// Zero means the container identity (workspace.DefaultOwner/DefaultGroup).
	Owner int
	Group int
}

// InitRunner executes initialization jobs on one node.
type InitRunner struct {
	source        InitJobSource
	workspace     InitWorkspace
	quota         QuotaReportReader
	workerID      string
	leaseDuration time.Duration
	owner         int
	group         int
}

// NewInitRunner validates the options and returns a runner.
func NewInitRunner(opts InitRunnerOptions) (*InitRunner, error) {
	if opts.Source == nil {
		return nil, fmt.Errorf("%w: a job source is required", ErrInvalidInput)
	}
	if opts.Workspace == nil {
		return nil, fmt.Errorf("%w: a workspace volume is required", ErrInvalidInput)
	}
	if opts.Quota == nil {
		return nil, fmt.Errorf("%w: a quota report reader is required", ErrInvalidInput)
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
	owner, group := opts.Owner, opts.Group
	if owner == 0 {
		owner = workspace.DefaultOwner
	}
	if group == 0 {
		group = workspace.DefaultGroup
	}
	if owner < 0 || group < 0 {
		return nil, fmt.Errorf("%w: workspace owner %d:%d cannot be negative", ErrInvalidInput, owner, group)
	}
	if owner == 0 || group == 0 {
		return nil, fmt.Errorf("%w: a workspace must not be owned by root", ErrInvalidInput)
	}
	return &InitRunner{
		source:        opts.Source,
		workspace:     opts.Workspace,
		quota:         opts.Quota,
		workerID:      opts.WorkerID,
		leaseDuration: lease,
		owner:         owner,
		group:         group,
	}, nil
}

// InitResult is what one RunOnce call did with one job.
type InitResult struct {
	Job        InitJob
	Allocation workspace.Allocation
	// Outcome is the reported outcome; empty when nothing was reported.
	Outcome InitOutcome
	// Reason explains a failed outcome.
	Reason string
	// Err is why the job failed locally (provisioning or verification), nil
	// when the workspace passed verification.
	Err error
	// Reported is true when the control plane accepted the terminal result.
	Reported bool
	// ReportErr is why reporting failed, if it did.
	ReportErr error
}

// Succeeded reports whether the workspace was provisioned, verified and the
// control plane accepted the success result.
func (r InitResult) Succeeded() bool {
	return r.Outcome == InitSucceeded && r.Reported && r.ReportErr == nil && r.Err == nil
}

// RunOnce claims at most one initialization job and executes it.
//
// executed is false when no job was waiting. A job that was claimed is always
// accounted for: either a terminal result is reported or RunOnce returns the
// error that prevented reporting (a cancelled context during shutdown leaves
// the attempt for the control plane's lease handling instead of failing a
// sandbox the node never proved unusable).
func (r *InitRunner) RunOnce(ctx context.Context) (result InitResult, executed bool, err error) {
	if err := ctx.Err(); err != nil {
		return InitResult{}, false, err
	}
	job, err := r.source.ClaimInitialization(ctx, r.workerID, r.leaseDuration)
	if err != nil {
		if errors.Is(err, ErrNoInitJob) {
			return InitResult{}, false, nil
		}
		return InitResult{}, false, err
	}
	if err := job.validate(r.workerID); err != nil {
		return InitResult{Job: job, Err: err}, true, err
	}

	result = r.provision(ctx, job)
	outcome, reason := InitSucceeded, ""
	if result.Err != nil {
		outcome, reason = InitFailed, result.Err.Error()
	}
	// A worker that is shutting down cannot conclude anything about the
	// attempt: the volume may be half-prepared and another process will have
	// to reconcile it. Report nothing rather than fail a healthy sandbox.
	if cause := result.Err; cause != nil && ctx.Err() != nil && errors.Is(cause, ctx.Err()) {
		return result, true, cause
	}
	result.Outcome, result.Reason = outcome, reason
	if err := r.source.CompleteInitialization(ctx, job, outcome, reason); err != nil {
		result.ReportErr = err
		if result.Err != nil {
			return result, true, errors.Join(result.Err, err)
		}
		return result, true, err
	}
	result.Reported = true
	return result, true, result.Err
}

// provision creates the workspace and verifies it. It never reports anything;
// RunOnce decides the outcome so the ordering stays in one place.
func (r *InitRunner) provision(ctx context.Context, job InitJob) InitResult {
	quota := job.quota()
	spec := workspace.Spec{
		SandboxID: job.SandboxID,
		Quota:     quota,
		Owner:     r.owner,
		Group:     r.group,
	}
	alloc, err := r.workspace.Provision(ctx, spec)
	if err != nil {
		return InitResult{Job: job, Err: fmt.Errorf("provision workspace: %w", err)}
	}
	result := InitResult{Job: job, Allocation: alloc}
	if err := r.verify(ctx, job, alloc, spec); err != nil {
		result.Err = err
	}
	return result
}

// verify checks three independent views of the workspace: the directory on
// the volume, the node's own accounting, and the volume's project quota
// report. All three have to agree with the requested quota before the job may
// succeed.
func (r *InitRunner) verify(ctx context.Context, job InitJob, alloc workspace.Allocation, spec workspace.Spec) error {
	if alloc.SandboxID != job.SandboxID {
		return fmt.Errorf("%w: allocation belongs to %q, not %q", ErrQuotaUnverified, alloc.SandboxID, job.SandboxID)
	}
	if alloc.ProjectID == 0 {
		return fmt.Errorf("%w: allocation has no project id", ErrQuotaUnverified)
	}
	if alloc.Quota != spec.Quota {
		return fmt.Errorf("%w: allocation carries quota %s, requested %s", ErrQuotaUnverified, alloc.Quota, spec.Quota)
	}
	if err := checkWorkspaceDir(alloc.Path, spec.Owner, spec.Group); err != nil {
		return err
	}

	usage, err := r.workspace.Usage(job.SandboxID)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrQuotaUnverified, err)
	}
	if usage.Quota != spec.Quota {
		return fmt.Errorf("%w: accounting reports quota %s, requested %s", ErrQuotaUnverified, usage.Quota, spec.Quota)
	}
	if usage.Bytes < 0 || usage.Inodes < 0 {
		return fmt.Errorf("%w: accounting reported negative usage %d bytes / %d inodes", ErrQuotaUnverified, usage.Bytes, usage.Inodes)
	}
	if usage.Bytes > spec.Quota.Bytes {
		return fmt.Errorf("%w: %d bytes already exceed the %d byte limit", ErrQuotaUnverified, usage.Bytes, spec.Quota.Bytes)
	}
	if usage.Inodes > spec.Quota.Inodes {
		return fmt.Errorf("%w: %d inodes already exceed the %d inode limit", ErrQuotaUnverified, usage.Inodes, spec.Quota.Inodes)
	}

	reports, err := r.quota.Projects(ctx)
	if err != nil {
		return fmt.Errorf("%w: volume report: %v", ErrQuotaUnverified, err)
	}
	return checkProjectReport(reports, alloc.ProjectID, spec.Quota)
}

// checkWorkspaceDir checks the directory the volume must hold: a plain
// directory owned by the container identity with no group or other access.
func checkWorkspaceDir(path string, owner, group int) error {
	if !strings.HasPrefix(path, "/") {
		return fmt.Errorf("%w: workspace path %q is not absolute", ErrWorkspaceUnverified, path)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrWorkspaceUnverified, path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s is a symbolic link", ErrWorkspaceUnverified, path)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %s is not a directory", ErrWorkspaceUnverified, path)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		return fmt.Errorf("%w: %s has mode %04o, want 0700", ErrWorkspaceUnverified, path, perm)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("%w: %s has no ownership information", ErrWorkspaceUnverified, path)
	}
	if int(stat.Uid) != owner || int(stat.Gid) != group {
		return fmt.Errorf("%w: %s is owned by %d:%d, want %d:%d", ErrWorkspaceUnverified, path, stat.Uid, stat.Gid, owner, group)
	}
	return nil
}

// checkProjectReport is the volume's own confirmation that the project carries
// hard limits answering the request.
func checkProjectReport(reports []workspace.ProjectReport, projectID uint32, quota workspace.Quota) error {
	for _, report := range reports {
		if report.ID != projectID {
			continue
		}
		if !report.InodesReported {
			return fmt.Errorf("%w: project #%d was reported without inode columns", ErrQuotaUnverified, projectID)
		}
		if report.HardBlocks <= 0 {
			return fmt.Errorf("%w: project #%d has no hard byte limit (report: %s)", ErrQuotaUnverified, projectID, report)
		}
		if report.HardInodes != quota.Inodes {
			return fmt.Errorf("%w: project #%d enforces %d inodes, requested %d", ErrQuotaUnverified, projectID, report.HardInodes, quota.Inodes)
		}
		return nil
	}
	return fmt.Errorf("%w: project #%d is absent from the volume quota report", ErrQuotaUnverified, projectID)
}
