package runtime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// ExitObservation is the engine's account of how one attempt's container
// ended, read from a single inspect answer. It is the raw fact, before any
// judgement about whether that ending was the user's own exit or a platform
// failure: a container that exited with code 137 and OOMKilled=true is a
// different event from one that exited with code 137 and OOMKilled=false (the
// user's process killed itself or was killed inside the sandbox), and only the
// engine state can tell the two apart.
type ExitObservation struct {
	// ContainerID and Name identify the container the facts belong to. Name has
	// no leading slash.
	ContainerID string
	Name        string
	// Status is the engine's container status string (created, running,
	// exited, dead, ...).
	Status string
	// Running reports whether the container is still running.
	Running bool
	// Confirmed is true only when the state proves the process terminated and
	// the engine recorded a trustworthy exit code: status is "exited", the
	// container is not running, the state carries no error, the exit code fits
	// 0..255 and both timestamps are present.
	Confirmed bool
	// ExitCode is the recorded process exit code; meaningful only when
	// Confirmed is true.
	ExitCode int64
	// OOMKilled reports whether the engine attributes the termination to the
	// memory limit.
	OOMKilled bool
	// StateError is the engine's state error, empty for a normal exit.
	StateError string
	// StartedAt and FinishedAt are the engine's process timestamps; zero when
	// the engine did not record them.
	StartedAt  time.Time
	FinishedAt time.Time
}

// Errors distinguishing an unconfirmed from a contradictory exit account.
var (
	// ErrExitUnconfirmed means the container state does not prove a terminated
	// process with a recorded exit code (it is still running, was never
	// started, is dead, or the code is outside 0..255). No outcome may be
	// derived from it yet.
	ErrExitUnconfirmed = errors.New("runtime: container exit is not confirmed")
	// ErrExitConflict means wait and inspect disagree on the exit code. The
	// engine's own account is not consistent, so the exit is not reliable.
	ErrExitConflict = errors.New("runtime: wait and inspect disagree on the exit code")
)

// ObserveExit converts an inspect answer into the raw exit facts. It never
// invents a code: a container that is not in the confirmed "exited" state is
// reported with Confirmed=false.
func ObserveExit(info *ContainerInfo) ExitObservation {
	if info == nil {
		return ExitObservation{}
	}
	state := info.State
	obs := ExitObservation{
		ContainerID: info.ID,
		Name:        strings.TrimPrefix(info.Name, "/"),
		Status:      state.Status,
		Running:     state.Running,
		ExitCode:    state.ExitCode,
		OOMKilled:   state.OOMKilled,
		StateError:  strings.TrimSpace(state.Error),
		StartedAt:   parseEngineTime(state.StartedAt),
		FinishedAt:  parseEngineTime(state.FinishedAt),
	}
	obs.Confirmed = !state.Running &&
		state.Status == "exited" &&
		obs.StateError == "" &&
		state.ExitCode >= 0 && state.ExitCode <= 255 &&
		!obs.StartedAt.IsZero() && !obs.FinishedAt.IsZero() && !obs.FinishedAt.Before(obs.StartedAt)
	return obs
}

// parseEngineTime reads the RFC3339 nanosecond timestamps Docker reports. The
// zero time Docker uses for a container that never started is returned as the
// zero time.Time.
func parseEngineTime(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}
	}
	if parsed.IsZero() || parsed.Year() <= 1 {
		return time.Time{}
	}
	return parsed.UTC()
}

// AwaitExit blocks until the container is no longer running and returns the
// confirmed exit facts, reconciling the engine's two accounts of it: the wait
// answer (exit code) and a following inspect (status, OOM flag, timestamps,
// state error). A result is returned only when both agree and the state proves
// the process exited; otherwise the caller must report the attempt as
// unconfirmed rather than pick one side.
//
// A container that is already gone is reported as a not-found error (see
// IsNotFound); a container whose wait code and inspected code differ is
// ErrExitConflict; any other state without a confirmed exit is
// ErrExitUnconfirmed.
func (l *Lifecycle) AwaitExit(ctx context.Context, ref string) (ExitObservation, error) {
	if strings.TrimSpace(ref) == "" {
		return ExitObservation{}, configError("container", "an id or name is required")
	}
	wait, err := l.Wait(ctx, ref)
	if err != nil {
		return ExitObservation{}, err
	}
	info, err := l.Inspect(ctx, ref)
	if err != nil {
		return ExitObservation{}, fmt.Errorf("await exit: inspect after wait: %w", err)
	}
	obs := ObserveExit(info)
	if !obs.Confirmed {
		if obs.StateError != "" {
			return obs, fmt.Errorf("%w: container %s status %q reports state error %q", ErrExitUnconfirmed, ref, obs.Status, obs.StateError)
		}
		return obs, fmt.Errorf("%w: container %s status %q running=%t exit=%d", ErrExitUnconfirmed, ref, obs.Status, obs.Running, obs.ExitCode)
	}
	if obs.ExitCode != wait.StatusCode {
		return obs, fmt.Errorf("%w: container %s wait reported %d, inspect reported %d", ErrExitConflict, ref, wait.StatusCode, obs.ExitCode)
	}
	return obs, nil
}
