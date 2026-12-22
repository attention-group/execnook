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
	sequence, err := QueueOperation(ctx, tx, projectID, sandboxID, id, kind)
	if err != nil {
		return 0, err
	}
	if err := ReserveProjectQuota(ctx, tx, projectID, QueuedOperationQuota, id, 1); err != nil {
		return 0, err
	}
	return sequence, nil
}

// QueueOperation assigns the next per-sandbox sequence and inserts the
// operation in the same statement. Call with the submission transaction
// when the request also reserves quota or records idempotency.
func QueueOperation(ctx context.Context, db sandboxStateQuerier, projectID, sandboxID, id, kind string) (int64, error) {
	var seq int64
	err := db.QueryRowContext(ctx, `
		WITH sequence AS (
			UPDATE sandboxes SET operation_sequence = operation_sequence + 1
			WHERE project_id = $1 AND id = $2 AND (
				($4='cleanup' AND state='deleting') OR
				($4<>'cleanup' AND state IN ('creating','ready')
				 AND (hard_expires_at IS NULL OR hard_expires_at > clock_timestamp())
				 AND (idle_expires_at IS NULL OR idle_expires_at > clock_timestamp()))
			)
			RETURNING project_id, id, operation_sequence
		)
		INSERT INTO sandbox_operations (project_id, sandbox_id, id, kind, sequence)
		SELECT project_id, id, $3, $4, operation_sequence FROM sequence
		RETURNING sequence
	`, projectID, sandboxID, id, kind).Scan(&seq)
	return seq, err
}

// ClaimOperation records the first attempt for an identified operation only
// when it heads the sandbox queue. A busy sandbox or queue head conflicts.
// Expiry by itself does not make an operation eligible to run again.
func ClaimOperation(ctx context.Context, db sandboxStateQuerier, projectID, id, workerID string, expiresAt time.Time) (int64, error) {
	var attempt int64
	err := db.QueryRowContext(ctx, `
		WITH locked_sandbox AS MATERIALIZED (
			SELECT sandbox.project_id, sandbox.id
			FROM sandboxes AS sandbox
			JOIN sandbox_operations AS requested
			  ON requested.project_id = sandbox.project_id AND requested.sandbox_id = sandbox.id
			WHERE requested.project_id = $1 AND requested.id = $2
			  AND (sandbox.worker_id IS NULL OR (sandbox.worker_id = $3 AND EXISTS (
			    SELECT 1 FROM worker_nodes n WHERE n.id = sandbox.worker_id AND n.lease_until > clock_timestamp()
			  )))
			  AND ((requested.kind = 'cleanup' AND sandbox.state = 'deleting') OR (requested.kind <> 'cleanup' AND sandbox.state IN ('creating','ready')
			    AND (sandbox.hard_expires_at IS NULL OR sandbox.hard_expires_at > clock_timestamp())
			    AND (sandbox.idle_expires_at IS NULL OR sandbox.idle_expires_at > clock_timestamp())))
			FOR UPDATE OF sandbox SKIP LOCKED
		), locked AS MATERIALIZED (
			SELECT head.project_id, head.id, head.attempt_version
			FROM locked_sandbox AS sandbox
			JOIN sandbox_operations AS head
			  ON head.project_id = sandbox.project_id AND head.sandbox_id = sandbox.id
			WHERE head.id = $2 AND head.result IS NULL
			  AND NOT EXISTS (
				SELECT 1 FROM execution_requests e WHERE (e.project_id,e.id)=(head.project_id,head.id)
					AND e.deadline <= clock_timestamp()
			  )
			  AND NOT EXISTS (
				SELECT 1 FROM sandbox_operations AS earlier
				WHERE earlier.project_id = head.project_id AND earlier.sandbox_id = head.sandbox_id
				  AND earlier.sequence < head.sequence AND earlier.result IS NULL
			  )
			FOR UPDATE OF head SKIP LOCKED
		), claimed AS (
			UPDATE sandbox_operations AS operation
			SET attempt_version = operation.attempt_version + 1
			FROM locked
			WHERE operation.project_id = locked.project_id AND operation.id = locked.id
			  AND CASE WHEN locked.attempt_version = 0 THEN $4::timestamptz > clock_timestamp() ELSE false END
			RETURNING operation.project_id, operation.id, operation.attempt_version, operation.kind, operation.sandbox_id
		), attempt AS (
			INSERT INTO operation_attempts (project_id, operation_id, version, worker_id, lease_expires_at)
			SELECT project_id, id, attempt_version, $3, $4 FROM claimed
			RETURNING version
		), cleanup_started AS (
			UPDATE sandboxes AS sandbox SET cleanup_status='running', updated_at=statement_timestamp()
			FROM claimed WHERE claimed.kind='cleanup' AND sandbox.project_id=claimed.project_id AND sandbox.id=claimed.sandbox_id
		)
		SELECT version FROM attempt
	`, projectID, id, workerID, expiresAt).Scan(&attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrOperationLeaseConflict
	}
	return attempt, err
}

// FinishOperation records a terminal outcome only for the active version and
// owner whose lease is still valid after acquiring the operation lock.
func FinishOperation(ctx context.Context, db sandboxStateQuerier, projectID, id, workerID string, version int64, result OperationResult) error {
	return finishOperation(ctx, db, projectID, id, workerID, version, result, false)
}

func finishOperation(ctx context.Context, db sandboxStateQuerier, projectID, id, workerID string, version int64, result OperationResult, recovering bool) error {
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
			           THEN (attempt.lease_expires_at <= clock_timestamp()) = $6 ELSE false END
			RETURNING attempt.project_id, attempt.operation_id, attempt.version, attempt.result
		)
		UPDATE sandbox_operations AS operation SET result = finished.result
		FROM finished
		WHERE operation.project_id = finished.project_id AND operation.id = finished.operation_id
		  AND operation.attempt_version = finished.version
		RETURNING operation.result
	`, projectID, id, workerID, version, result, recovering).Scan(&persisted)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrOperationLeaseConflict
	}
	return err
}
