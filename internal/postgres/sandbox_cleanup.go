package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/attention-group/execnook/internal/sandbox"
)

// RequestSandboxDeletion closes a sandbox to new work, then queues one cleanup.
// A node must confirm cleanup before its capacity or sandbox quota is released.
func RequestSandboxDeletion(ctx context.Context, db *sql.DB, projectID, id string) (ManagedSandbox, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return ManagedSandbox{}, err
	}
	defer tx.Rollback()
	view, err := readManagedSandbox(tx.QueryRowContext(ctx, "SELECT "+sandboxView+" FROM sandboxes WHERE project_id=$1 AND id=$2 FOR UPDATE", projectID, id))
	if err != nil {
		return ManagedSandbox{}, err
	}
	if view.Status == sandbox.Deleting || view.Status == sandbox.Deleted {
		return view, nil
	}
	if err := queueSandboxCleanup(ctx, tx, projectID, id); err != nil {
		return ManagedSandbox{}, err
	}
	view.Status = sandbox.Deleting
	view.CleanupStatus = "pending"
	return view, tx.Commit()
}

func queueSandboxCleanup(ctx context.Context, tx *sql.Tx, projectID, id string) error {
	rows, err := tx.QueryContext(ctx, `
		WITH interrupted AS (
			UPDATE sandbox_operations SET result='interrupted'
			WHERE project_id=$1 AND sandbox_id=$2 AND result IS NULL AND attempt_version=0 AND kind <> 'cleanup'
			RETURNING id
		), event AS MATERIALIZED (
			SELECT clock_timestamp() AS now
		), finalized AS (
			UPDATE execution_requests e SET
				terminal_status=CASE WHEN e.deadline<=event.now THEN 'timed_out' ELSE 'interrupted' END,
				reason=CASE WHEN e.deadline<=event.now THEN 'timeout' ELSE 'result_unknown' END,
				log_status='complete', finished_at=event.now
			FROM interrupted, event WHERE e.project_id=$1 AND e.id=interrupted.id
		)
		SELECT id FROM interrupted
	`, projectID, id)
	if err != nil {
		return err
	}
	var canceled []string
	for rows.Next() {
		var operation string
		if err := rows.Scan(&operation); err != nil {
			rows.Close()
			return err
		}
		canceled = append(canceled, operation)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, operation := range canceled {
		if _, err := ReleaseProjectQuota(ctx, tx, projectID, QueuedOperationQuota, operation); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE sandboxes SET state='deleting', cleanup_status='pending', state_version=state_version+1, updated_at=clock_timestamp(),
			cancellation_pending=EXISTS (
				SELECT 1 FROM sandbox_operations WHERE project_id=$1 AND sandbox_id=$2 AND result IS NULL AND kind <> 'cleanup'
			)
		WHERE project_id=$1 AND id=$2
	`, projectID, id); err != nil {
		return err
	}
	// System cleanup must still be queued when the project quota is full.
	_, err = QueueOperation(ctx, tx, projectID, id, id+"-cleanup", "cleanup")
	return err
}

const sandboxExpiryCondition = `(s.hard_expires_at <= clock_timestamp() OR (
	s.state='ready' AND s.idle_expires_at <= clock_timestamp() AND NOT EXISTS (
		SELECT 1 FROM sandbox_operations o WHERE o.project_id=s.project_id AND o.sandbox_id=s.id
			AND o.result IS NULL AND o.attempt_version>0
	)
))`

// ExpireManagedSandboxes queues cleanup for a bounded number of expired sandboxes.
// Concurrent API instances skip sandboxes already locked by a sweep or renewal.
func ExpireManagedSandboxes(ctx context.Context, db *sql.DB, limit int) (int, error) {
	for count := 0; count < limit; count++ {
		expired, err := expireManagedSandbox(ctx, db)
		if err != nil || !expired {
			return count, err
		}
	}
	return limit, nil
}

func expireManagedSandbox(ctx context.Context, db *sql.DB) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var projectID, id string
	err = tx.QueryRowContext(ctx, `
		SELECT s.project_id, s.id FROM sandboxes s
		WHERE s.state IN ('creating','ready') AND `+sandboxExpiryCondition+`
		ORDER BY LEAST(s.hard_expires_at,s.idle_expires_at), s.project_id, s.id LIMIT 1 FOR UPDATE SKIP LOCKED
	`).Scan(&projectID, &id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// An operation could have been claimed between taking the query snapshot
	// and acquiring the sandbox lock. Refresh the expiry decision under lock.
	var expired bool
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE("+sandboxExpiryCondition+",false) FROM sandboxes s WHERE s.project_id=$1 AND s.id=$2",
		projectID, id).Scan(&expired); err != nil || !expired {
		return false, err
	}
	if err := queueSandboxCleanup(ctx, tx, projectID, id); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
