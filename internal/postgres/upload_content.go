package postgres

import (
	"context"
	"database/sql"
	"time"

	"github.com/attention-group/execnook/internal/sandbox"
)

// UpdateUploadContent reserves an immutable object key before writing, then
// marks that same key received after storage confirms the write.
func UpdateUploadContent(ctx context.Context, db *sql.DB, projectID, sandboxID, id, key string, received bool) (size int64, digest string, deadline time.Time, err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, "", time.Time{}, err
	}
	defer tx.Rollback()
	var status string
	var state sandbox.State
	var objectKey sql.NullString
	err = tx.QueryRowContext(ctx, `
		SELECT u.status, s.state, u.object_key, u.size_bytes, u.sha256,
			LEAST(u.expires_at, s.idle_expires_at, s.hard_expires_at)
		FROM uploads u JOIN sandboxes s ON (s.project_id,s.id)=(u.project_id,u.sandbox_id)
		WHERE (u.project_id,u.sandbox_id,u.id)=($1,$2,$3)
		FOR UPDATE OF s,u
	`, projectID, sandboxID, id).Scan(&status, &state, &objectKey, &size, &digest, &deadline)
	if err != nil {
		return 0, "", time.Time{}, err
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return 0, "", time.Time{}, err
	}
	if status == "expired" || !deadline.After(now) {
		return 0, "", time.Time{}, ErrSandboxExpired
	}
	if state != sandbox.Ready || status != "reserved" || objectKey.Valid != received ||
		(received && objectKey.String != key) {
		return 0, "", time.Time{}, ErrSandboxStateConflict
	}
	if received {
		status = "received"
	}
	if _, err := tx.ExecContext(ctx, "UPDATE uploads SET status=$3, object_key=$4 WHERE project_id=$1 AND id=$2",
		projectID, id, status, key); err != nil {
		return 0, "", time.Time{}, err
	}
	return size, digest, deadline, tx.Commit()
}

// ReleaseUploadContent unlocks an attempt whose incomplete body never reached
// the object commit. Unknown outcomes retain their key for reconciliation.
func ReleaseUploadContent(ctx context.Context, db *sql.DB, projectID, id, key string) error {
	_, err := db.ExecContext(ctx, `UPDATE uploads SET object_key=NULL
		WHERE project_id=$1 AND id=$2 AND object_key=$3 AND status='reserved'`, projectID, id, key)
	return err
}
