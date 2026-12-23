package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

// Stopping an execution is a three-part contract (design §7, §12.5–12.6):
//
//  1. The attempt's container is asked to stop through the engine and its
//     termination is confirmed from a fresh inspect, never assumed.
//  2. The attempt's durable deadline record stays until the termination path
//     retires it; stopping alone must not erase the evidence of the attempt.
//  3. The sandbox workspace is retained: the stop path never calls the
//     workspace reclaimer and never releases quota, so the next command of the
//     same sandbox can read every file the stopped command left behind.
//
// Cancellation intent itself belongs to the control plane (Postgres
// cancel_requested) and the runner polls it; this file owns the node-side
// stop-and-retain primitive so the confirmation rules live in one place.
// It deliberately exposes no Create or Start call: it can end an attempt but
// never bring one to life.

// Errors returned by the stop-and-retain path.
var (
	// ErrStopInput means the stop request is malformed.
	ErrStopInput = errors.New("worker: invalid execution stop request")
	// ErrStopUnconfirmed means the engine did not prove that the stopped
	// container terminated with a trustworthy exit account.
	ErrStopUnconfirmed = errors.New("worker: execution termination was not confirmed")
	// ErrWorkspaceNotRetained means the sandbox workspace is no longer the
	// recorded allocation after the stop. The caller must not report a clean
	// stop while the workspace it promised to retain is gone.
	ErrWorkspaceNotRetained = errors.New("worker: workspace was not retained")
)

// StopEngine is the part of the Docker adapter a stop needs. It has no Create
// or Start method: stopping an execution can only observe and end a container.
type StopEngine interface {
	Inspect(ctx context.Context, ref string) (*runtime.ContainerInfo, error)
	AwaitExit(ctx context.Context, ref string) (runtime.ExitObservation, error)
	StopWithResult(ctx context.Context, ref string, grace time.Duration) (bool, error)
}

// StopRequest names the attempt to stop and the sandbox whose workspace must
// survive the stop.
type StopRequest struct {
	// ExecutionID is the platform execution identity.
	ExecutionID string
	// Attempt is the positive attempt number whose deterministic container is
	// stopped. A newer attempt's container is never touched.
	Attempt int
	// SandboxID is the sandbox that owns the workspace to retain.
	SandboxID string
}

// WorkspaceRetention is the node's proof that the workspace survived the stop.
type WorkspaceRetention struct {
	SandboxID string
	Path      string
	ProjectID uint32
	Retained  bool
}

// StopReport is the confirmed result of stopping one execution attempt.
type StopReport struct {
	// Container is the deterministic container name of the attempt.
	Container string
	// WasRunning reports whether the attempt's container was running when
	// inspected.
	WasRunning bool
	// StopSent reports whether the engine accepted the stop for a live container.
	StopSent bool
	// Gone reports that the engine no longer knows the container.
	Gone bool
	// Confirmed reports that the engine proved the process exited with a
	// trustworthy exit account (see runtime.ExitObservation).
	Confirmed bool
	// Observation is the confirmed exit account when Confirmed is true.
	Observation runtime.ExitObservation
	// Workspace is the verified retention proof.
	Workspace WorkspaceRetention
}

// ExecutionStopper stops one execution attempt on this node and proves that
// the sandbox workspace is retained.
type ExecutionStopper struct {
	engine StopEngine
	store  *DeadlineStore
	nodeID string
	lookup func(string) (workspace.Allocation, error)
	grace  time.Duration
}

// NewExecutionStopper validates the node-side dependencies. LookupWorkspace
// reads the node's durable workspace ledger; it must not provision or reclaim.
func NewExecutionStopper(engine StopEngine, store *DeadlineStore, nodeID string, lookup func(string) (workspace.Allocation, error)) (*ExecutionStopper, error) {
	if engine == nil {
		return nil, fmt.Errorf("%w: an engine is required", ErrStopInput)
	}
	if store == nil {
		return nil, fmt.Errorf("%w: a deadline store is required", ErrStopInput)
	}
	if lookup == nil {
		return nil, fmt.Errorf("%w: a workspace lookup is required", ErrStopInput)
	}
	if err := ValidateWorkerID(nodeID); err != nil {
		return nil, err
	}
	return &ExecutionStopper{engine: engine, store: store, nodeID: nodeID, lookup: lookup, grace: defaultStopGrace}, nil
}

// StopAndRetain stops the attempt's container and verifies that its workspace
// is still the recorded allocation afterwards. It holds the per-container lock
// for the whole stop so the reaper or a new start cannot race it.
//
// A workspace that is already gone does not prevent the container from being
// stopped (a runaway process must always be stoppable); the report then
// carries the retention failure as ErrWorkspaceNotRetained.
func (s *ExecutionStopper) StopAndRetain(ctx context.Context, req StopRequest) (StopReport, error) {
	if s == nil || s.engine == nil || s.store == nil || s.lookup == nil {
		return StopReport{}, fmt.Errorf("%w: stopper is not configured", ErrStopInput)
	}
	if s.grace < 0 {
		return StopReport{}, fmt.Errorf("%w: negative stop grace", ErrStopInput)
	}
	if req.Attempt <= 0 {
		return StopReport{}, fmt.Errorf("%w: attempt %d must be positive", ErrStopInput, req.Attempt)
	}
	if !cleanupSandboxIDPattern.MatchString(req.SandboxID) {
		return StopReport{}, fmt.Errorf("%w: sandbox id %q", ErrStopInput, req.SandboxID)
	}
	name, err := runtime.ContainerName(req.ExecutionID, runtime.KindExec, req.Attempt)
	if err != nil {
		return StopReport{}, fmt.Errorf("%w: %v", ErrStopInput, err)
	}
	lock, err := s.store.Lock(name)
	if err != nil {
		return StopReport{}, err
	}
	defer lock.Release()

	rec, err := s.store.Load(name)
	if err != nil {
		return StopReport{}, err
	}
	if rec.TaskID != req.ExecutionID || rec.Kind != string(runtime.KindExec) || rec.Attempt != req.Attempt || rec.NodeID != s.nodeID {
		return StopReport{}, fmt.Errorf("%w: deadline record does not describe attempt %s/%d on node %s", ErrForeignContainer, req.ExecutionID, req.Attempt, s.nodeID)
	}
	// Identity of the workspace is checked before anything is stopped: a
	// record pointing at another sandbox's allocation is refused outright.
	if alloc, err := s.lookup(req.SandboxID); err == nil {
		if rec.Workspace != "" && alloc.Path != rec.Workspace {
			return StopReport{}, fmt.Errorf("%w: recorded workspace %q is not the allocation %q of sandbox %s", ErrForeignContainer, rec.Workspace, alloc.Path, req.SandboxID)
		}
	}

	report := StopReport{Container: name}
	info, err := s.engine.Inspect(ctx, name)
	switch {
	case runtime.IsNotFound(err):
		report.Gone = true
	case err != nil:
		return report, err
	default:
		if !info.MatchesAttempt(req.ExecutionID, runtime.KindExec, req.Attempt, s.nodeID) {
			return report, fmt.Errorf("%w: container %s", ErrForeignContainer, name)
		}
		if info.State.Running {
			report.WasRunning = true
			sent, err := s.engine.StopWithResult(ctx, info.ID, s.grace)
			if err != nil {
				return report, err
			}
			report.StopSent = sent
		}
		gone, err := waitNotRunning(ctx, s.engine, info.ID)
		if err != nil {
			return report, err
		}
		if gone {
			report.Gone = true
		} else {
			obs, err := confirmExecutionTerminated(ctx, s.engine, info.ID)
			if err != nil {
				if runtime.IsNotFound(err) {
					report.Gone = true
				} else {
					return report, err
				}
			} else {
				report.Confirmed = obs.Confirmed
				report.Observation = obs
			}
			// A final read of the deterministic name proves the stopped
			// attempt is not running under any reference.
			if final, err := s.engine.Inspect(ctx, name); err != nil {
				if runtime.IsNotFound(err) {
					report.Gone = true
				} else {
					return report, err
				}
			} else if final.State.Running {
				return report, ErrContainerStillRunning
			}
		}
	}

	// The deadline record must survive the stop: retirement belongs to the
	// termination path after the outcome is reported, not to stopping.
	if _, err := s.store.Load(name); err != nil {
		return report, fmt.Errorf("%w: deadline record lost during stop: %v", ErrStopUnconfirmed, err)
	}

	retention, err := verifyWorkspaceRetained(s.lookup, req.SandboxID, rec.Workspace)
	report.Workspace = retention
	if err != nil {
		return report, err
	}
	return report, nil
}

// confirmExecutionTerminated reads a stopped container's exit account and
// requires it to be confirmed: an unconfirmed or contradictory account is an
// error, never a guessed exit code.
func confirmExecutionTerminated(ctx context.Context, engine StopEngine, ref string) (runtime.ExitObservation, error) {
	obs, err := engine.AwaitExit(ctx, ref)
	if err != nil {
		if runtime.IsNotFound(err) {
			return runtime.ExitObservation{}, err
		}
		if errors.Is(err, runtime.ErrExitConflict) || errors.Is(err, runtime.ErrExitUnconfirmed) {
			return obs, fmt.Errorf("%w: %v", ErrStopUnconfirmed, err)
		}
		return obs, err
	}
	if !obs.Confirmed {
		return obs, fmt.Errorf("%w: container %s status %q running=%t", ErrStopUnconfirmed, ref, obs.Status, obs.Running)
	}
	return obs, nil
}

// waitNotRunning waits until inspect reports the container is no longer
// running (or is gone). It never assumes termination from the stop call alone.
func waitNotRunning(ctx context.Context, engine StopEngine, ref string) (bool, error) {
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		info, err := engine.Inspect(ctx, ref)
		if err != nil {
			if runtime.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}
		if !info.State.Running {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, fmt.Errorf("%w: %v", ErrStopUnconfirmed, ctx.Err())
		case <-deadline.C:
			return false, ErrContainerStillRunning
		case <-ticker.C:
		}
	}
}

// verifyWorkspaceRetained proves that the sandbox still owns its recorded
// workspace directory and that the directory is a real directory (not a
// symlink swapped in after the fact). expectedPath is the workspace the
// stopped attempt was actually given; empty skips the path comparison.
func verifyWorkspaceRetained(lookup func(string) (workspace.Allocation, error), sandboxID, expectedPath string) (WorkspaceRetention, error) {
	retention := WorkspaceRetention{SandboxID: sandboxID, Path: expectedPath}
	if lookup == nil {
		return retention, fmt.Errorf("%w: no workspace lookup configured", ErrWorkspaceNotRetained)
	}
	alloc, err := lookup(sandboxID)
	if err != nil {
		return retention, fmt.Errorf("%w: allocation %s: %v", ErrWorkspaceNotRetained, sandboxID, err)
	}
	retention.Path = alloc.Path
	retention.ProjectID = alloc.ProjectID
	if expectedPath != "" && alloc.Path != expectedPath {
		return retention, fmt.Errorf("%w: allocation path %q differs from recorded workspace %q", ErrWorkspaceNotRetained, alloc.Path, expectedPath)
	}
	info, err := os.Lstat(alloc.Path)
	if err != nil {
		return retention, fmt.Errorf("%w: %v", ErrWorkspaceNotRetained, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return retention, fmt.Errorf("%w: %s is not a directory", ErrWorkspaceNotRetained, alloc.Path)
	}
	retention.Retained = true
	return retention, nil
}
