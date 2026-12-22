package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/postgres"
)

// ExecutionReporter is the control-plane side of execution outcome reporting.
// The PostgreSQL implementation below delegates to the control plane's own
// state machine (MarkExecutionStarted, ExecutionStopReason, FinishExecution),
// so lease checks, queue-slot release and terminal-state immutability stay
// defined in one place.
type ExecutionReporter interface {
	// MarkStarted records that the assigned worker confirmed the execution
	// started, before the outcome is collected.
	MarkStarted(ctx context.Context, projectID, executionID, workerID string, version int64) error
	// StopReason reads the control plane's current stop signal for the live
	// attempt; an empty reason means no stop was requested.
	StopReason(ctx context.Context, projectID, executionID, workerID string, version int64) (string, error)
	// Finish records the confirmed terminal outcome and releases the attempt.
	Finish(ctx context.Context, projectID, executionID, workerID string, version int64, outcome execution.Outcome) error
}

// PostgresExecutionReporter is the ExecutionReporter backed by the
// control-plane database.
type PostgresExecutionReporter struct {
	DB *sql.DB
}

func (p *PostgresExecutionReporter) requireDB() error {
	if p == nil || p.DB == nil {
		return fmt.Errorf("%w: a database handle is required", ErrOutcomeInput)
	}
	return nil
}

// MarkStarted delegates to postgres.MarkExecutionStarted.
func (p *PostgresExecutionReporter) MarkStarted(ctx context.Context, projectID, executionID, workerID string, version int64) error {
	if err := p.requireDB(); err != nil {
		return err
	}
	return postgres.MarkExecutionStarted(ctx, p.DB, projectID, executionID, workerID, version)
}

// StopReason delegates to postgres.ExecutionStopReason.
func (p *PostgresExecutionReporter) StopReason(ctx context.Context, projectID, executionID, workerID string, version int64) (string, error) {
	if err := p.requireDB(); err != nil {
		return "", err
	}
	return postgres.ExecutionStopReason(ctx, p.DB, projectID, executionID, workerID, version)
}

// Finish delegates to postgres.FinishExecution.
func (p *PostgresExecutionReporter) Finish(ctx context.Context, projectID, executionID, workerID string, version int64, outcome execution.Outcome) error {
	if err := p.requireDB(); err != nil {
		return err
	}
	return postgres.FinishExecution(ctx, p.DB, projectID, executionID, workerID, version, outcome)
}

// ExecutionSettlement reconciles one execution attempt's recorded state with
// the node: it reads the control plane's stop signal, observes the attempt's
// container, and records the confirmed outcome if there is one.
//
// It is the entry a restarted worker uses to reconcile attempts it inherited:
// a container that already exited yields its outcome without waiting; one that
// is still running (or was never started) yields final=false and nothing is
// recorded; one that is gone is recorded as interrupted/result_unknown because
// the node can no longer confirm how it ended.
type ExecutionSettlement struct {
	Collector *OutcomeCollector
	Reporter  ExecutionReporter
}

// Settle observes one attempt and, when a terminal outcome is confirmed,
// records it. final reports whether an outcome was recorded.
func (s *ExecutionSettlement) Settle(ctx context.Context, workerID, projectID, executionID string, attempt int, version int64, logStatus string) (execution.Outcome, bool, error) {
	if s == nil || s.Collector == nil || s.Reporter == nil {
		return execution.Outcome{}, false, fmt.Errorf("%w: collector and reporter are required", ErrOutcomeInput)
	}
	if version <= 0 {
		return execution.Outcome{}, false, fmt.Errorf("%w: attempt version %d must be positive", ErrOutcomeInput, version)
	}
	stopReason, err := s.Reporter.StopReason(ctx, projectID, executionID, workerID, version)
	if err != nil {
		if errors.Is(err, postgres.ErrOperationLeaseConflict) {
			// The attempt was already settled or handed to another worker;
			// there is nothing for this worker to record.
			return execution.Outcome{}, false, nil
		}
		return execution.Outcome{}, false, fmt.Errorf("settle execution %s: read stop reason: %w", executionID, err)
	}
	outcome, final, err := s.Collector.Observe(ctx, executionID, attempt, stopReason, logStatus)
	if err != nil {
		return execution.Outcome{}, false, fmt.Errorf("settle execution %s: %w", executionID, err)
	}
	if !final {
		return execution.Outcome{}, false, nil
	}
	if err := s.Reporter.Finish(ctx, projectID, executionID, workerID, version, outcome); err != nil {
		return execution.Outcome{}, false, fmt.Errorf("settle execution %s: record outcome: %w", executionID, err)
	}
	return outcome, true, nil
}
