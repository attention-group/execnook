package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// ErrOperationLeaseConflict means a claim or result does not match a current lease.
var ErrOperationLeaseConflict = errors.New("operation lease conflict")

// OperationResult is a terminal outcome reported by the current attempt.
type OperationResult string

const (
	OperationSucceeded   OperationResult = "succeeded"
	OperationFailed      OperationResult = "failed"
	OperationInterrupted OperationResult = "interrupted"
)

// QueuedOperationQuota is the project quota resource charged on submission.
const QueuedOperationQuota = "queued_operations"

// QueueOperationWithQuota reserves a queue slot and queues the operation in
// the submission transaction. Roll back the transaction on any error.
func QueueOperationWithQuota(ctx context.Context, tx *sql.Tx, projectID, sandboxID, id, kind string) (int64, error) {
	if err := ReserveProjectQuota(ctx, tx, projectID, QueuedOperationQuota, id, 1); err != nil {
		return 0, err
	}
	return QueueOperation(ctx, tx, projectID, sandboxID, id, kind)
}

// QueueOperation assigns the next per-sandbox sequence and inserts the
// operation in the same statement. Call with the submission transaction
// when the request also reserves quota or records idempotency.
func QueueOperation(ctx context.Context, db sandboxStateQuerier, projectID, sandboxID, id, kind string) (int64, error) {
	var seq int64
	err := db.QueryRowContext(ctx, `
		WITH sequence AS (
			UPDATE sandboxes SET operation_sequence = operation_sequence + 1
			WHERE project_id = $1 AND id = $2
			RETURNING project_id, id, operation_sequence
		)
		INSERT INTO sandbox_operations (project_id, sandbox_id, id, kind, sequence)
		SELECT project_id, id, $3, $4, operation_sequence FROM sequence
		RETURNING sequence
	`, projectID, sandboxID, id, kind).Scan(&seq)
	return seq, err
}

// ClaimOperation reserves an identified queued operation and records its
// first attempt. Expiry by itself does not make an operation eligible to run again.
func ClaimOperation(ctx context.Context, db sandboxStateQuerier, projectID, id, workerID string, expiresAt time.Time) (int64, error) {
	var attempt int64
	err := db.QueryRowContext(ctx, `
		WITH locked AS MATERIALIZED (
			SELECT project_id, id, attempt_version FROM sandbox_operations
			WHERE project_id = $1 AND id = $2
			FOR UPDATE
		), claimed AS (
			UPDATE sandbox_operations AS operation
			SET attempt_version = operation.attempt_version + 1
			FROM locked
			WHERE operation.project_id = locked.project_id AND operation.id = locked.id
			  AND CASE WHEN locked.attempt_version = 0 THEN $4::timestamptz > clock_timestamp() ELSE false END
			RETURNING operation.project_id, operation.id, operation.attempt_version
		)
		INSERT INTO operation_attempts (project_id, operation_id, version, worker_id, lease_expires_at)
		SELECT project_id, id, attempt_version, $3, $4 FROM claimed
		RETURNING version
	`, projectID, id, workerID, expiresAt).Scan(&attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrOperationLeaseConflict
	}
	return attempt, err
}

// FinishOperation records a terminal outcome only for the active version and
// owner whose lease is still valid after acquiring the operation lock.
func FinishOperation(ctx context.Context, db sandboxStateQuerier, projectID, id, workerID string, version int64, result OperationResult) error {
	switch result {
	case OperationSucceeded, OperationFailed, OperationInterrupted:
	default:
		return errors.New("invalid operation result")
	}

	var persisted OperationResult
	err := db.QueryRowContext(ctx, `
		WITH locked AS MATERIALIZED (
			SELECT project_id, id, attempt_version FROM sandbox_operations
			WHERE project_id = $1 AND id = $2 AND result IS NULL
			FOR UPDATE
		), finished AS (
			UPDATE operation_attempts AS attempt
			SET result = $5, finished_at = clock_timestamp()
			FROM locked
			WHERE attempt.project_id = locked.project_id AND attempt.operation_id = locked.id
			  AND attempt.worker_id = $3 AND attempt.version = $4 AND attempt.result IS NULL
			  AND CASE WHEN locked.attempt_version = attempt.version
			           THEN attempt.lease_expires_at > clock_timestamp() ELSE false END
			RETURNING attempt.project_id, attempt.operation_id, attempt.version, attempt.result
		)
		UPDATE sandbox_operations AS operation SET result = finished.result
		FROM finished
		WHERE operation.project_id = finished.project_id AND operation.id = finished.operation_id
		  AND operation.attempt_version = finished.version
		RETURNING operation.result
	`, projectID, id, workerID, version, result).Scan(&persisted)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrOperationLeaseConflict
	}
	return err
}
