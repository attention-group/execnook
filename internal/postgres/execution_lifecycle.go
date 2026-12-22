package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/attention-group/execnook/internal/execution"
)

// ErrExecutionOutcomeUnavailable means an older record has no confirmed finish time.
var ErrExecutionOutcomeUnavailable = errors.New("execution outcome unavailable")

const executionViewQuery = `
	SELECT e.id, o.sandbox_id, CASE
		WHEN e.terminal_status IS NOT NULL THEN e.terminal_status
		WHEN o.result IS NOT NULL THEN 'interrupted'
		WHEN e.started_at IS NOT NULL THEN 'running'
		WHEN o.attempt_version > 0 THEN 'starting'
		ELSE 'queued'
	END, e.cancel_requested, e.exit_code, COALESCE(e.reason, CASE WHEN o.result IS NOT NULL THEN 'result_unknown' ELSE '' END),
	e.started_at, COALESCE(e.finished_at,a.finished_at),
	CASE WHEN e.terminal_status IS NULL AND o.result IS NOT NULL THEN 'interrupted' ELSE e.log_status END
	FROM execution_requests e
	JOIN sandbox_operations o USING (project_id,id)
	LEFT JOIN operation_attempts a ON (a.project_id,a.operation_id,a.version)=(o.project_id,o.id,o.attempt_version)
	WHERE e.project_id=$1 AND e.id=$2`

// GetExecution reads an execution within its owning project.
func GetExecution(ctx context.Context, db sandboxStateQuerier, projectID, id string) (execution.View, error) {
	var view execution.View
	err := db.QueryRowContext(ctx, executionViewQuery, projectID, id).Scan(
		&view.ID, &view.SandboxID, &view.Status, &view.CancelRequested, &view.ExitCode,
		&view.Reason, &view.StartedAt, &view.FinishedAt, &view.LogStatus,
	)
	if err == nil && view.Status == "interrupted" && view.FinishedAt == nil {
		err = ErrExecutionOutcomeUnavailable
	}
	return view, err
}

func lockExecutionSandbox(ctx context.Context, tx *sql.Tx, projectID, id string) error {
	var sandbox string
	return tx.QueryRowContext(ctx, `
		SELECT s.id FROM execution_requests e
		JOIN sandbox_operations o USING (project_id,id)
		JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
		WHERE e.project_id=$1 AND e.id=$2 FOR UPDATE OF s
	`, projectID, id).Scan(&sandbox)
}

// MarkExecutionStarted persists a start only after the assigned worker confirms it.
func MarkExecutionStarted(ctx context.Context, db *sql.DB, projectID, id, worker string, version int64) error {
	return MarkExecutionStartedAt(ctx, db, projectID, id, worker, version, time.Time{})
}

// MarkExecutionStartedAt accepts the engine's start timestamp when available.
func MarkExecutionStartedAt(ctx context.Context, db *sql.DB, projectID, id, worker string, version int64, observed time.Time) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockExecutionSandbox(ctx, tx, projectID, id); err != nil {
		return err
	}
	var start *time.Time
	if !observed.IsZero() {
		start = &observed
	}
	var started time.Time
	err = tx.QueryRowContext(ctx, `
		WITH current_operation AS MATERIALIZED (
			SELECT project_id,id,attempt_version FROM sandbox_operations
			WHERE project_id=$1 AND id=$2 AND result IS NULL AND attempt_version=$4 FOR UPDATE
		)
		UPDATE execution_requests e SET started_at=COALESCE(e.started_at,LEAST($5::timestamptz,clock_timestamp()))
		FROM current_operation o JOIN operation_attempts a
			ON (a.project_id,a.operation_id,a.version)=(o.project_id,o.id,o.attempt_version)
		WHERE (e.project_id,e.id)=(o.project_id,o.id) AND a.worker_id=$3
			AND a.result IS NULL AND a.lease_expires_at > clock_timestamp()
		RETURNING e.started_at
	`, projectID, id, worker, version, start).Scan(&started)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrOperationLeaseConflict
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

// ExecutionStopReason returns the current control-plane stop signal for a live attempt.
// An empty reason allows the worker to continue. A signal is separate from a confirmed outcome.
func ExecutionStopReason(ctx context.Context, db *sql.DB, projectID, id, worker string, version int64) (string, error) {
	var reason string
	err := db.QueryRowContext(ctx, `
		SELECT CASE
			WHEN e.deadline <= statement_timestamp() OR s.hard_expires_at <= statement_timestamp() THEN 'timeout'
			WHEN e.cancel_requested OR s.state='deleting' THEN 'canceled'
			ELSE ''
		END
		FROM execution_requests e JOIN sandbox_operations o USING (project_id,id)
		JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
		JOIN operation_attempts a ON (a.project_id,a.operation_id,a.version)=(o.project_id,o.id,o.attempt_version)
		WHERE e.project_id=$1 AND e.id=$2 AND a.worker_id=$3 AND a.version=$4
			AND o.result IS NULL AND a.result IS NULL AND a.lease_expires_at > statement_timestamp()
	`, projectID, id, worker, version).Scan(&reason)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrOperationLeaseConflict
	}
	return reason, err
}

// FinishExecution closes the worker attempt and releases its queue slot in one transaction.
func FinishExecution(ctx context.Context, db *sql.DB, projectID, id, worker string, version int64, outcome execution.Outcome) error {
	return finishExecution(ctx, db, projectID, id, worker, version, outcome, false)
}

// FinishRecoveredExecution settles an expired attempt only after node cleanup.
func FinishRecoveredExecution(ctx context.Context, db *sql.DB, projectID, id, worker string, version int64) error {
	return finishExecution(ctx, db, projectID, id, worker, version, execution.Outcome{
		Status: "interrupted", Reason: "result_unknown", LogStatus: "interrupted",
	}, true)
}

func finishExecution(ctx context.Context, db *sql.DB, projectID, id, worker string, version int64, outcome execution.Outcome, recovering bool) error {
	result, err := executionOperationResult(outcome)
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockExecutionSandbox(ctx, tx, projectID, id); err != nil {
		return err
	}
	if recovering {
		var owner string
		err := tx.QueryRowContext(ctx, `
			SELECT s.worker_id FROM sandboxes s
			JOIN sandbox_operations o ON (o.project_id,o.sandbox_id)=(s.project_id,s.id)
			JOIN worker_nodes n ON n.id=s.worker_id
			WHERE o.project_id=$1 AND o.id=$2 AND s.worker_id=$3 AND n.lease_until>clock_timestamp()
		`, projectID, id, worker).Scan(&owner)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrOperationLeaseConflict
		}
		if err != nil {
			return err
		}
	}
	if err := finishOperation(ctx, tx, projectID, id, worker, version, result, recovering); err != nil {
		return err
	}
	var end *time.Time
	if !outcome.FinishedAt.IsZero() {
		end = &outcome.FinishedAt
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE execution_requests e
		SET terminal_status=$4, reason=NULLIF($5,''), exit_code=$6, log_status=$7,
			finished_at=GREATEST(e.started_at,LEAST($8::timestamptz,a.finished_at))
		FROM operation_attempts a
		WHERE e.project_id=$1 AND e.id=$2 AND (a.project_id,a.operation_id,a.version)=(e.project_id,e.id,$3)
	`, projectID, id, version, outcome.Status, outcome.Reason, outcome.ExitCode, outcome.LogStatus, end); err != nil {
		return err
	}
	if _, err := ReleaseProjectQuota(ctx, tx, projectID, QueuedOperationQuota, id); err != nil {
		return err
	}
	return tx.Commit()
}

func executionOperationResult(outcome execution.Outcome) (OperationResult, error) {
	switch outcome.LogStatus {
	case "pending", "complete", "truncated", "interrupted":
	default:
		return "", errors.New("invalid execution log status")
	}
	switch outcome.Status {
	case "succeeded":
		if outcome.Reason == "" && outcome.ExitCode != nil && *outcome.ExitCode == 0 {
			return OperationSucceeded, nil
		}
	case "failed":
		switch outcome.Reason {
		case "user_exit":
			if outcome.ExitCode != nil && *outcome.ExitCode > 0 {
				return OperationFailed, nil
			}
		case "platform_error", "workspace_error", "out_of_memory":
			return OperationFailed, nil
		}
	case "timed_out":
		if outcome.Reason == "timeout" {
			return OperationInterrupted, nil
		}
	case "canceled":
		if outcome.Reason == "canceled" {
			return OperationInterrupted, nil
		}
	case "interrupted":
		if outcome.Reason == "result_unknown" {
			return OperationInterrupted, nil
		}
	}
	return "", errors.New("invalid execution outcome")
}

// RequestExecutionCancel stops queued work immediately and records intent for an active attempt.
func RequestExecutionCancel(ctx context.Context, db *sql.DB, projectID, id string) (execution.View, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return execution.View{}, err
	}
	defer tx.Rollback()
	if err := lockExecutionSandbox(ctx, tx, projectID, id); err != nil {
		return execution.View{}, err
	}
	if _, err := stopQueuedExecution(ctx, tx, projectID, id, true); err != nil {
		return execution.View{}, err
	}
	view, err := GetExecution(ctx, tx, projectID, id)
	if err != nil {
		return execution.View{}, err
	}
	return view, tx.Commit()
}

// stopQueuedExecution runs under the sandbox lock. The operation lock also
// serializes with attempt settlement through the generic operation API.
func stopQueuedExecution(ctx context.Context, tx *sql.Tx, projectID, id string, cancel bool) (bool, error) {
	var attempt int64
	var result sql.NullString
	if err := tx.QueryRowContext(ctx, `
		SELECT attempt_version,result FROM sandbox_operations WHERE project_id=$1 AND id=$2 FOR UPDATE
	`, projectID, id).Scan(&attempt, &result); err != nil {
		return false, err
	}
	if result.Valid {
		return false, nil
	}
	if attempt > 0 {
		if !cancel {
			return false, nil
		}
		_, err := tx.ExecContext(ctx, "UPDATE execution_requests SET cancel_requested=true WHERE project_id=$1 AND id=$2 AND NOT cancel_requested", projectID, id)
		return false, err
	}

	var updated string
	err := tx.QueryRowContext(ctx, `
		WITH event AS MATERIALIZED (SELECT clock_timestamp() AS now)
		UPDATE execution_requests e SET
			terminal_status=CASE WHEN e.deadline<=event.now THEN 'timed_out' ELSE 'canceled' END,
			reason=CASE WHEN e.deadline<=event.now THEN 'timeout' ELSE 'canceled' END,
			cancel_requested=$3 AND e.deadline>event.now,
			log_status='complete', finished_at=event.now
		FROM event WHERE e.project_id=$1 AND e.id=$2 AND ($3 OR e.deadline<=event.now)
		RETURNING e.id
	`, projectID, id, cancel).Scan(&updated)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE sandbox_operations SET result='interrupted' WHERE project_id=$1 AND id=$2", projectID, id); err != nil {
		return false, err
	}
	_, err = ReleaseProjectQuota(ctx, tx, projectID, QueuedOperationQuota, id)
	return err == nil, err
}

// ExpireQueuedExecutions settles expired executions that were never claimed.
func ExpireQueuedExecutions(ctx context.Context, db *sql.DB, limit int) (int, error) {
	expired := 0
	for i := 0; i < limit; i++ {
		found, changed, err := expireNextQueuedExecution(ctx, db)
		if err != nil {
			return expired, err
		}
		if !found {
			break
		}
		if changed {
			expired++
		}
	}
	return expired, nil
}

func expireNextQueuedExecution(ctx context.Context, db *sql.DB) (bool, bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, false, err
	}
	defer tx.Rollback()
	var projectID, id string
	err = tx.QueryRowContext(ctx, `
		SELECT e.project_id,e.id FROM execution_requests e
		JOIN sandbox_operations o USING (project_id,id)
		JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
		WHERE e.terminal_status IS NULL AND e.deadline <= statement_timestamp()
			AND o.result IS NULL AND o.attempt_version=0
		ORDER BY e.deadline,e.project_id,e.id
		LIMIT 1 FOR UPDATE OF s SKIP LOCKED
	`).Scan(&projectID, &id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	changed, err := stopQueuedExecution(ctx, tx, projectID, id, false)
	if err != nil {
		return true, false, err
	}
	return true, changed, tx.Commit()
}
