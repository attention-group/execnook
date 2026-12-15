package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/attention-group/execnook/internal/sandbox"
)

// FinishManagedSandboxOperation records the result of initialization or cleanup
// reported by the assigned worker. Success means the worker already completed
// the corresponding physical action. An expired attempt cannot change state.
func FinishManagedSandboxOperation(ctx context.Context, db *sql.DB, projectID, operationID, workerID string, version int64, result OperationResult) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id, kind string
	var state sandbox.State
	err = tx.QueryRowContext(ctx, `
		SELECT s.id, o.kind, s.state FROM sandbox_operations o
		JOIN sandboxes s ON s.project_id=o.project_id AND s.id=o.sandbox_id
		WHERE o.project_id=$1 AND o.id=$2 AND s.worker_id=$3 AND o.kind IN ('initialize','cleanup')
		FOR UPDATE OF s
	`, projectID, operationID, workerID).Scan(&id, &kind, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrOperationLeaseConflict
	}
	if err != nil {
		return err
	}
	if err := FinishOperation(ctx, tx, projectID, operationID, workerID, version, result); err != nil {
		return err
	}
	if kind == "initialize" {
		if _, err := ReleaseProjectQuota(ctx, tx, projectID, QueuedOperationQuota, operationID); err != nil {
			return err
		}
		if state == sandbox.Creating {
			if _, err := tx.ExecContext(ctx, `
				UPDATE sandboxes SET state=CASE WHEN $3='succeeded' THEN 'ready' ELSE 'failed' END,
					idle_expires_at=CASE WHEN $3='succeeded' THEN
						LEAST(hard_expires_at,statement_timestamp()+idle_ttl_seconds*interval '1 second') END,
					state_version=state_version+1, updated_at=statement_timestamp()
				WHERE project_id=$1 AND id=$2
			`, projectID, id, result); err != nil {
				return err
			}
		} else if state == sandbox.Deleting {
			if _, err := tx.ExecContext(ctx, `
				UPDATE sandboxes SET cancellation_pending=EXISTS (
					SELECT 1 FROM sandbox_operations WHERE project_id=$1 AND sandbox_id=$2 AND result IS NULL AND kind<>'cleanup'
				), updated_at=statement_timestamp() WHERE project_id=$1 AND id=$2
			`, projectID, id); err != nil {
				return err
			}
		}
	} else {
		if state != sandbox.Deleting {
			return ErrSandboxStateConflict
		}
		if result == OperationSucceeded {
			if _, err := ReleaseProjectQuota(ctx, tx, projectID, SandboxQuota, id); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE sandboxes SET state=CASE WHEN $3='succeeded' THEN 'deleted' ELSE state END,
				cleanup_status=CASE WHEN $3='succeeded' THEN 'complete' ELSE 'failed' END,
				cancellation_pending=false, state_version=state_version+1, updated_at=statement_timestamp()
			WHERE project_id=$1 AND id=$2
		`, projectID, id, result); err != nil {
			return err
		}
	}
	return tx.Commit()
}
