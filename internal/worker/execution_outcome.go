package worker

import (
	"context"
	"errors"
	"fmt"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/runtime"
)

// This file is the node's half of D12.3: turning the engine's raw account of
// an execution container into the terminal outcome the control plane records.
//
// The control plane (migration 0015) accepts exactly these terminal facts:
//
//	succeeded   (reason empty, exit code 0)
//	failed      reason user_exit       (exit code > 0)
//	failed      reason platform_error  (OOM, engine state error, never started)
//	failed      reason workspace_error
//	timed_out   reason timeout
//	canceled    reason canceled
//	interrupted reason result_unknown
//
// The classification below is the one place that maps observed facts onto
// those outcomes, so a user's non-zero exit can never be recorded as a
// platform fault and an OOM kill can never be recorded as the user's exit.

// Errors returned when the node's facts cannot be classified.
var (
	// ErrOutcomeUnconfirmed means the engine has not produced a confirmed
	// terminal state for the container yet.
	ErrOutcomeUnconfirmed = errors.New("worker: execution exit is not confirmed")
	// ErrOutcomeInput means the facts handed to the classifier are
	// contradictory and no outcome may be recorded from them.
	ErrOutcomeInput = errors.New("worker: invalid execution outcome input")
	// ErrForeignContainer means the deterministic container name is occupied
	// by a container that does not carry this attempt's trusted labels.
	ErrForeignContainer = errors.New("worker: container is not this worker's execution attempt")
)

// Log completeness values accepted by the control plane (migration 0015).
const (
	LogStatusPending     = "pending"
	LogStatusComplete    = "complete"
	LogStatusTruncated   = "truncated"
	LogStatusInterrupted = "interrupted"
)

// Stop signals the control plane can report for a live attempt.
const (
	StopReasonNone     = ""
	StopReasonTimeout  = "timeout"
	StopReasonCanceled = "canceled"
)

// ExitFacts is everything the node knows about how one attempt ended.
type ExitFacts struct {
	// Observation is the inspect-derived exit account. A nil Observation means
	// the engine no longer knows the container: the outcome is then
	// interrupted/result_unknown, because no exit code can be confirmed.
	Observation *runtime.ExitObservation
	// StopReason is the control plane's stop signal for the attempt
	// (StopReasonNone, StopReasonTimeout or StopReasonCanceled).
	StopReason string
	// StoppedByPlatform reports that this worker itself observed the container
	// running and stopped it because of StopReason, so the termination is
	// attributable to the platform request. A stop signal alone is only an
	// intent; without this attribution a natural exit keeps its own outcome.
	StoppedByPlatform bool
	// LogStatus is the recorded completeness of the execution's logs. Empty
	// selects a default (pending for a confirmed container, interrupted when
	// the container is gone).
	LogStatus string
}

// ClassifyOutcome maps exit facts onto the control plane's outcome shape.
//
// The precedence is deliberate:
//
//  1. No container (gone)             -> interrupted/result_unknown
//  2. Unconfirmed terminal state      -> failed/platform_error, no exit code
//  3. OOMKilled                       -> failed/platform_error, exit code kept
//  4. Stopped by platform for timeout -> timed_out/timeout
//  5. Stopped by platform for cancel  -> canceled/canceled
//  6. Exit code 0                     -> succeeded
//  7. Exit code > 0                   -> failed/user_exit
//
// Step 2 never fabricates a code: a container that is "dead" or "exited" with
// a state error or unusable timestamps is a platform failure with no claimed
// exit status. Step 3 comes before the process exit code because an OOM kill
// also surfaces as 137; only the engine's OOMKilled flag distinguishes it from
// a user process exiting 137 on its own.
func ClassifyOutcome(facts ExitFacts) (execution.Outcome, error) {
	if err := validateStopReason(facts.StopReason); err != nil {
		return execution.Outcome{}, err
	}
	if facts.StoppedByPlatform && facts.StopReason == StopReasonNone {
		return execution.Outcome{}, fmt.Errorf("%w: stop attribution requires a stop reason", ErrOutcomeInput)
	}
	obs := facts.Observation
	logStatus, err := resolveLogStatus(facts.LogStatus, obs == nil)
	if err != nil {
		return execution.Outcome{}, err
	}

	if obs == nil {
		return execution.Outcome{Status: "interrupted", Reason: "result_unknown", LogStatus: logStatus}, nil
	}
	if !obs.Confirmed {
		return execution.Outcome{Status: "failed", Reason: "platform_error", LogStatus: logStatus}, nil
	}
	exitCode := int(obs.ExitCode)
	if obs.OOMKilled {
		return execution.Outcome{Status: "failed", Reason: "platform_error", ExitCode: &exitCode, LogStatus: logStatus}, nil
	}
	if facts.StoppedByPlatform {
		switch facts.StopReason {
		case StopReasonTimeout:
			return execution.Outcome{Status: "timed_out", Reason: "timeout", ExitCode: &exitCode, LogStatus: logStatus}, nil
		case StopReasonCanceled:
			return execution.Outcome{Status: "canceled", Reason: "canceled", ExitCode: &exitCode, LogStatus: logStatus}, nil
		}
	}
	if obs.ExitCode == 0 {
		// The control plane requires exit_code = 0 (not NULL) for a succeeded
		// execution, so the confirmed zero is carried explicitly.
		return execution.Outcome{Status: "succeeded", ExitCode: &exitCode, LogStatus: logStatus}, nil
	}
	return execution.Outcome{Status: "failed", Reason: "user_exit", ExitCode: &exitCode, LogStatus: logStatus}, nil
}

func validateStopReason(reason string) error {
	switch reason {
	case StopReasonNone, StopReasonTimeout, StopReasonCanceled:
		return nil
	default:
		return fmt.Errorf("%w: stop reason %q", ErrOutcomeInput, reason)
	}
}

func resolveLogStatus(status string, containerGone bool) (string, error) {
	if status == "" {
		if containerGone {
			return LogStatusInterrupted, nil
		}
		return LogStatusPending, nil
	}
	switch status {
	case LogStatusPending, LogStatusComplete, LogStatusTruncated, LogStatusInterrupted:
		return status, nil
	default:
		return "", fmt.Errorf("%w: log status %q", ErrOutcomeInput, status)
	}
}

// ExecutionEngine is the node surface the outcome collector reads: the
// confirmed wait-and-inspect pair and a read-only inspect.
type ExecutionEngine interface {
	AwaitExit(ctx context.Context, ref string) (runtime.ExitObservation, error)
	Inspect(ctx context.Context, ref string) (*runtime.ContainerInfo, error)
}

// OutcomeCollector reads the outcome of one execution attempt from the node.
// It only observes and classifies; stopping containers for a deadline or a
// cancel request is the termination path's job.
type OutcomeCollector struct {
	Engine ExecutionEngine
	// NodeID is the node that owns the attempt. It is checked against the
	// container's trusted labels so a name collision with another node's
	// container is never reported as this attempt.
	NodeID string
}

// NewOutcomeCollector validates the collector's dependencies.
func NewOutcomeCollector(engine ExecutionEngine, nodeID string) (*OutcomeCollector, error) {
	if engine == nil {
		return nil, fmt.Errorf("%w: an execution engine is required", ErrOutcomeInput)
	}
	if err := ValidateWorkerID(nodeID); err != nil {
		return nil, err
	}
	return &OutcomeCollector{Engine: engine, NodeID: nodeID}, nil
}

// Observe inspects the attempt's container without waiting. final is false
// while the container is still live (running or not yet started); a final
// outcome is returned once the container is confirmed exited or dead, or when
// the engine no longer knows it (result_unknown).
func (c *OutcomeCollector) Observe(ctx context.Context, executionID string, attempt int, stopReason, logStatus string) (execution.Outcome, bool, error) {
	name, err := runtime.ContainerName(executionID, runtime.KindExec, attempt)
	if err != nil {
		return execution.Outcome{}, false, fmt.Errorf("%w: %v", ErrOutcomeInput, err)
	}
	info, err := c.Engine.Inspect(ctx, name)
	if err != nil {
		if runtime.IsNotFound(err) {
			outcome, classifyErr := ClassifyOutcome(ExitFacts{StopReason: stopReason, LogStatus: logStatus})
			return outcome, classifyErr == nil, classifyErr
		}
		return execution.Outcome{}, false, fmt.Errorf("observe execution %s: %w", executionID, err)
	}
	if !info.MatchesAttempt(executionID, runtime.KindExec, attempt, c.NodeID) {
		return execution.Outcome{}, false, fmt.Errorf("%w: container %s", ErrForeignContainer, name)
	}
	obs := runtime.ObserveExit(info)
	if liveContainerState(obs) {
		if err := validateStopReason(stopReason); err != nil {
			return execution.Outcome{}, false, err
		}
		return execution.Outcome{}, false, nil
	}
	outcome, err := ClassifyOutcome(ExitFacts{Observation: &obs, StopReason: stopReason, LogStatus: logStatus})
	if err != nil {
		return execution.Outcome{}, false, err
	}
	return outcome, true, nil
}

// Wait blocks until the attempt's container terminates and classifies the
// confirmed exit. A container that disappeared, or whose wait and inspect
// accounts disagree, is reported as interrupted/result_unknown rather than
// with a guessed code. Transport failures and context cancellation are
// returned as errors so the caller can retry.
func (c *OutcomeCollector) Wait(ctx context.Context, executionID string, attempt int, stopReason, logStatus string) (execution.Outcome, error) {
	name, err := runtime.ContainerName(executionID, runtime.KindExec, attempt)
	if err != nil {
		return execution.Outcome{}, fmt.Errorf("%w: %v", ErrOutcomeInput, err)
	}
	obs, err := c.Engine.AwaitExit(ctx, name)
	if err != nil {
		if runtime.IsNotFound(err) {
			return ClassifyOutcome(ExitFacts{StopReason: stopReason, LogStatus: logStatus})
		}
		if errors.Is(err, runtime.ErrExitConflict) {
			return ClassifyOutcome(ExitFacts{StopReason: stopReason, LogStatus: logStatus})
		}
		if errors.Is(err, runtime.ErrExitUnconfirmed) {
			// A terminal-looking state (dead, or exited with a state error or
			// unusable timestamps) is a platform failure; anything else means
			// the container has not produced a usable terminal state at all.
			if !liveContainerState(obs) && (obs.Status == "exited" || obs.Status == "dead") {
				return ClassifyOutcome(ExitFacts{Observation: &obs, StopReason: stopReason, LogStatus: logStatus})
			}
			return ClassifyOutcome(ExitFacts{StopReason: stopReason, LogStatus: logStatus})
		}
		return execution.Outcome{}, fmt.Errorf("wait execution %s: %w", executionID, err)
	}
	if obs.Name != "" && obs.Name != name {
		return execution.Outcome{}, fmt.Errorf("%w: engine reported container %q for %q", ErrOutcomeInput, obs.Name, name)
	}
	return ClassifyOutcome(ExitFacts{Observation: &obs, StopReason: stopReason, LogStatus: logStatus})
}

// liveContainerState reports whether the observation is a container that has
// not reached a terminal state. Anything other than "exited" or "dead" without
// Running is treated as not yet terminal, so an unknown status is never turned
// into a fabricated outcome.
func liveContainerState(obs runtime.ExitObservation) bool {
	if obs.Running {
		return true
	}
	switch obs.Status {
	case "exited", "dead":
		return false
	default:
		return true
	}
}
