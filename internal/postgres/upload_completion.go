package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"time"

	"github.com/attention-group/execnook/internal/sandbox"
	"github.com/attention-group/execnook/internal/upload"
)

// CompleteUpload queues a verified upload once, using its existing queue reservation.
func CompleteUpload(ctx context.Context, db *sql.DB, projectID, sandboxID, uploadID string) (upload.Operation, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return upload.Operation{}, err
	}
	defer tx.Rollback()

	var state sandbox.State
	var status string
	var operationID sql.NullString
	var deadline time.Time
	err = tx.QueryRowContext(ctx, `
		SELECT s.state, u.status, u.operation_id,
			LEAST(u.expires_at,s.idle_expires_at,s.hard_expires_at)
		FROM sandboxes s JOIN uploads u ON (s.project_id,s.id)=(u.project_id,u.sandbox_id)
		WHERE (s.project_id,s.id,u.id)=($1,$2,$3)
		FOR UPDATE OF s,u
	`, projectID, sandboxID, uploadID).Scan(&state, &status, &operationID, &deadline)
	if err != nil {
		return upload.Operation{}, err
	}
	if operationID.Valid {
		return getFileOperation(ctx, tx, projectID, operationID.String)
	}

	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return upload.Operation{}, err
	}
	if status == "expired" || !deadline.After(now) {
		return upload.Operation{}, ErrSandboxExpired
	}
	if status != "received" || state != sandbox.Ready {
		return upload.Operation{}, ErrSandboxStateConflict
	}

	op := upload.Operation{ID: "op_" + rand.Text(), SandboxID: sandboxID, Kind: "import", Status: "queued"}
	if _, err := QueueOperation(ctx, tx, projectID, sandboxID, op.ID, op.Kind); err != nil {
		// The deadline can pass after the earlier lifetime check.
		if err == sql.ErrNoRows {
			return upload.Operation{}, ErrSandboxExpired
		}
		return upload.Operation{}, err
	}
	var reservation string
	err = tx.QueryRowContext(ctx, `
		UPDATE usage_reservations SET id=$4 WHERE project_id=$1 AND resource=$2 AND id=$3
		RETURNING id
	`, projectID, QueuedOperationQuota, uploadID, op.ID).Scan(&reservation)
	if errors.Is(err, sql.ErrNoRows) {
		return upload.Operation{}, errors.New("upload queue reservation missing")
	}
	if err != nil {
		return upload.Operation{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE uploads SET status='completed',operation_id=$3 WHERE project_id=$1 AND id=$2
	`, projectID, uploadID, op.ID); err != nil {
		return upload.Operation{}, err
	}
	return op, tx.Commit()
}

// FinishImport records the current worker result and releases the transferred queue slot.
func FinishImport(ctx context.Context, db *sql.DB, projectID, id, worker string, version int64, result OperationResult) error {
	return finishImport(ctx, db, projectID, id, worker, version, result, false)
}

// FinishRecoveredImport settles an expired attempt after the node confirms its helper is gone.
func FinishRecoveredImport(ctx context.Context, db *sql.DB, projectID, id, worker string, version int64, result OperationResult) error {
	return finishImport(ctx, db, projectID, id, worker, version, result, true)
}

func finishImport(ctx context.Context, db *sql.DB, projectID, id, worker string, version int64, result OperationResult, recovering bool) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var sandboxID string
	err = tx.QueryRowContext(ctx, `
		SELECT s.id FROM sandboxes s JOIN sandbox_operations o
			ON (o.project_id,o.sandbox_id)=(s.project_id,s.id)
		WHERE o.project_id=$1 AND o.id=$2 AND o.kind='import'
			AND (NOT $4 OR (s.worker_id=$3 AND EXISTS (
				SELECT 1 FROM worker_nodes n WHERE n.id=s.worker_id AND n.lease_until>clock_timestamp()
			))) FOR UPDATE OF s
	`, projectID, id, worker, recovering).Scan(&sandboxID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrOperationLeaseConflict
	}
	if err != nil {
		return err
	}
	if err := finishOperation(ctx, tx, projectID, id, worker, version, result, recovering); err != nil {
		return err
	}
	if _, err := ReleaseProjectQuota(ctx, tx, projectID, QueuedOperationQuota, id); err != nil {
		return err
	}
	return tx.Commit()
}

// GetFileOperation returns project-visible file operation progress.
func GetFileOperation(ctx context.Context, db *sql.DB, projectID, id string) (upload.Operation, error) {
	return getFileOperation(ctx, db, projectID, id)
}

func getFileOperation(ctx context.Context, db sandboxStateQuerier, projectID, id string) (upload.Operation, error) {
	var op upload.Operation
	err := db.QueryRowContext(ctx, `
		SELECT o.id,o.sandbox_id,o.kind,
			COALESCE(o.result, CASE WHEN o.attempt_version>0 THEN 'running' ELSE 'queued' END),COALESCE(a.id,'')
		FROM sandbox_operations o LEFT JOIN artifacts a ON (a.project_id,a.operation_id)=(o.project_id,o.id)
		WHERE o.project_id=$1 AND o.id=$2 AND o.kind IN ('import','export')
	`, projectID, id).Scan(&op.ID, &op.SandboxID, &op.Kind, &op.Status, &op.ArtifactID)
	return op, err
}
