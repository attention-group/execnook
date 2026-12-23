package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/executionlog"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

type executionRunEngine interface {
	ExecutionEngine
	ReaperEngine
	StopWithResult(context.Context, string, time.Duration) (bool, error)
	Attach(context.Context, string, runtime.AttachOptions) (runtime.AttachResult, error)
}

// ExecutionRunner owns one node's execution queue and uses the existing starter
// so every container has a durable deadline before it starts.
type ExecutionRunner struct {
	DB              *sql.DB
	NodeID          string
	Starter         *Starter
	Engine          executionRunEngine
	Logs            *executionlog.Spool
	LookupWorkspace func(string) (workspace.Allocation, error)
}

func (r *ExecutionRunner) RunOnce(ctx context.Context) (bool, error) {
	job, err := postgres.ExpiredExecutionJob(ctx, r.DB, r.NodeID)
	if err == nil {
		return true, r.finish(ctx, job, execution.Outcome{}, true)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	job, err = postgres.ClaimExecutionJob(ctx, r.DB, r.NodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	outcome, runErr := r.run(ctx, job)
	if runErr != nil && outcome.Status == "" {
		outcome = execution.Outcome{Status: "interrupted", Reason: "result_unknown", LogStatus: "interrupted"}
	}
	if err := r.finish(context.WithoutCancel(ctx), job, outcome, false); err != nil {
		return true, errors.Join(runErr, err)
	}
	return true, nil
}

func (r *ExecutionRunner) run(ctx context.Context, job postgres.ExecutionJob) (execution.Outcome, error) {
	reporter := PostgresExecutionReporter{DB: r.DB}
	stopReason := func(ctx context.Context) (string, error) {
		return reporter.StopReason(ctx, job.ProjectID, job.ID, r.NodeID, job.Version)
	}
	reason, err := stopReason(ctx)
	if err != nil {
		return execution.Outcome{}, err
	}
	if reason != "" {
		return stoppedExecution(reason, "complete"), nil
	}
	allocation, err := r.LookupWorkspace(job.SandboxID)
	if err != nil {
		return execution.Outcome{Status: "failed", Reason: "workspace_error", LogStatus: "complete"}, err
	}
	record, err := executionlog.NewRecorder(r.Logs, job.ID, 0, 0)
	if err != nil {
		return execution.Outcome{}, err
	}
	defer record.Close()
	streamCtx, stopOutput := context.WithCancel(context.WithoutCancel(ctx))
	defer stopOutput()
	ready := make(chan struct{})
	outputDone := make(chan error, 1)
	writeOutput := func(stream executionlog.Stream) outputWriter {
		return func(p []byte) (int, error) { return record.Write(stream, p) }
	}
	beforeStart := func(launchCtx context.Context, ref string) error {
		go func() {
			_, err := r.Engine.Attach(streamCtx, ref, runtime.AttachOptions{
				Stdout: writeOutput(executionlog.StreamStdout), Stderr: writeOutput(executionlog.StreamStderr),
				OnAttached: func() { close(ready) },
			})
			outputDone <- err
		}()
		select {
		case <-ready:
			reason, err := stopReason(launchCtx)
			if err != nil {
				return err
			}
			if reason != "" {
				return errStopBeforeStart{reason}
			}
			return nil
		case err := <-outputDone:
			if err == nil {
				err = errors.New("engine output closed before start")
			}
			return err
		case <-launchCtx.Done():
			return launchCtx.Err()
		}
	}
	launchCtx, cancel := context.WithDeadline(ctx, job.Deadline)
	info, err := r.Starter.startExecution(launchCtx, runtime.ExecutionSpec{
		ExecutionID: job.ID, Attempt: int(job.Version), Image: job.Image, Workspace: allocation.Path,
		Command: runtime.Command{Argv: job.Command.Argv, CWD: job.Command.CWD, Env: job.Command.Env},
		Limits:  runtime.Limits{NanoCPUs: job.CPUMillis * 1_000_000, MemoryBytes: job.MemoryBytes, PidsLimit: job.PidsLimit},
	}, job.Deadline, beforeStart)
	cancel()
	if err != nil {
		var stopped errStopBeforeStart
		if errors.As(err, &stopped) {
			return stoppedExecution(stopped.reason, "complete"), nil
		}
		if errors.Is(err, ErrDeadlinePassed) || errors.Is(err, context.DeadlineExceeded) {
			return stoppedExecution("timeout", "interrupted"), nil
		}
		return execution.Outcome{Status: "failed", Reason: "platform_error", LogStatus: "interrupted"}, err
	}

	name, err := runtime.ContainerName(job.ID, runtime.KindExec, int(job.Version))
	if err != nil {
		return execution.Outcome{}, err
	}
	lock, err := r.Starter.store.Lock(name)
	if err != nil {
		return execution.Outcome{}, err
	}
	defer lock.Release()

	view, err := r.Engine.Inspect(ctx, info.ID)
	if err != nil {
		return execution.Outcome{}, err
	}
	if !view.MatchesAttempt(job.ID, runtime.KindExec, int(job.Version), r.NodeID) {
		return execution.Outcome{}, ErrForeignContainer
	}
	started := runtime.ObserveExit(view).StartedAt
	if err := postgres.MarkExecutionStartedAt(ctx, r.DB, job.ProjectID, job.ID, r.NodeID, job.Version, started); err != nil {
		return execution.Outcome{}, err
	}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for view.State.Running {
		reason, err = stopReason(ctx)
		if err != nil {
			return execution.Outcome{}, err
		}
		if reason != "" {
			stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			var sent bool
			view, sent, err = r.stopRunning(stopCtx, info.ID)
			cancel()
			if err != nil {
				return execution.Outcome{}, err
			}
			if !sent {
				reason = ""
				break
			}
			if _, err := verifyWorkspaceRetained(r.LookupWorkspace, job.SandboxID, allocation.Path); err != nil {
				return execution.Outcome{Status: "failed", Reason: "workspace_error", LogStatus: "interrupted"}, err
			}
			break
		}
		select {
		case <-ctx.Done():
			return execution.Outcome{}, ctx.Err()
		case <-ticker.C:
			view, err = r.Engine.Inspect(ctx, info.ID)
			if err != nil {
				return execution.Outcome{}, err
			}
		}
	}
	logStatus := "interrupted"
	select {
	case err := <-outputDone:
		if err == nil {
			summary := record.Close()
			switch {
			case summary.SpoolRejectedChunks > 0:
				logStatus = "interrupted"
			case summary.Truncated:
				logStatus = "truncated"
			default:
				logStatus = "complete"
			}
		}
	case <-time.After(3 * time.Second):
	case <-ctx.Done():
	}
	observation, err := r.Engine.AwaitExit(ctx, info.ID)
	switch {
	case runtime.IsNotFound(err), errors.Is(err, runtime.ErrExitConflict):
		return ClassifyOutcome(ExitFacts{LogStatus: logStatus})
	case err != nil && !errors.Is(err, runtime.ErrExitUnconfirmed):
		return execution.Outcome{}, err
	}
	return classifyObservedExecution(observation, reason, logStatus)
}

type errStopBeforeStart struct{ reason string }

func (e errStopBeforeStart) Error() string { return e.reason }

type outputWriter func([]byte) (int, error)

func (w outputWriter) Write(p []byte) (int, error) { return w(p) }

func (r *ExecutionRunner) stopRunning(ctx context.Context, id string) (*runtime.ContainerInfo, bool, error) {
	sent, err := r.Engine.StopWithResult(ctx, id, defaultStopGrace)
	if err != nil {
		return nil, false, err
	}
	gone, err := waitNotRunning(ctx, r.Engine, id)
	if err != nil {
		return nil, false, err
	}
	if gone {
		return nil, sent, nil
	}
	view, err := r.Engine.Inspect(ctx, id)
	if err != nil {
		return nil, false, err
	}
	if view.State.Running {
		return nil, false, ErrContainerStillRunning
	}
	return view, sent, nil
}

func stoppedExecution(reason, logStatus string) execution.Outcome {
	status := "canceled"
	if reason == "timeout" {
		status = "timed_out"
	}
	return execution.Outcome{Status: status, Reason: reason, LogStatus: logStatus}
}

func classifyObservedExecution(observation runtime.ExitObservation, reason, logStatus string) (execution.Outcome, error) {
	outcome, err := ClassifyOutcome(ExitFacts{
		Observation: &observation, StopReason: reason, StoppedByPlatform: reason != StopReasonNone, LogStatus: logStatus,
	})
	if err != nil {
		return execution.Outcome{}, err
	}
	outcome.FinishedAt = observation.FinishedAt
	if observation.Confirmed && observation.OOMKilled {
		outcome.Reason = "out_of_memory"
	}
	return outcome, nil
}

func (r *ExecutionRunner) finish(ctx context.Context, job postgres.ExecutionJob, outcome execution.Outcome, recovery bool) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	name, err := runtime.ContainerName(job.ID, runtime.KindExec, int(job.Version))
	if err != nil {
		return err
	}
	lock, err := r.Starter.store.Lock(name)
	if err != nil {
		return err
	}
	defer lock.Release()
	info, err := r.Engine.Inspect(ctx, name)
	switch {
	case runtime.IsNotFound(err):
		// No container remains on the node.
	case err != nil:
		return err
	default:
		if !info.MatchesAttempt(job.ID, runtime.KindExec, int(job.Version), r.NodeID) {
			return ErrUnmanagedContainer
		}
		if info.State.Running {
			if _, _, err := r.stopRunning(ctx, info.ID); err != nil {
				return err
			}
		}
		if err := r.Engine.Remove(ctx, info.ID); err != nil {
			return err
		}
		if _, err := r.Engine.Inspect(ctx, info.ID); !runtime.IsNotFound(err) {
			return fmt.Errorf("execution %s: container removal was not confirmed: %v", job.ID, err)
		}
	}
	if recovery {
		err = postgres.FinishRecoveredExecution(ctx, r.DB, job.ProjectID, job.ID, r.NodeID, job.Version)
	} else {
		err = postgres.FinishExecution(ctx, r.DB, job.ProjectID, job.ID, r.NodeID, job.Version, outcome)
	}
	if err != nil {
		return err
	}
	return r.Starter.store.Remove(name)
}
