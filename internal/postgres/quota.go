package postgres

import (
	"context"
	"database/sql"
	"errors"
)

// ErrProjectQuotaExceeded means the project has insufficient configured quota.
var ErrProjectQuotaExceeded = errors.New("project quota exceeded")

// ReserveProjectQuota charges a positive amount against the configured limit.
// Use the same transaction for the reservation and the associated submission,
// and roll it back if any part of the submission fails.
func ReserveProjectQuota(ctx context.Context, tx *sql.Tx, projectID, resource, id string, amount int64) error {
	if amount <= 0 {
		return errors.New("quota reservation amount must be positive")
	}
	res, err := tx.ExecContext(ctx, `
		WITH charged AS (
			UPDATE project_quota_limits SET used = used + $4
			WHERE project_id = $1 AND resource = $2 AND maximum - used >= $4
			RETURNING project_id, resource
		)
		INSERT INTO usage_reservations (project_id, resource, id, amount)
		SELECT project_id, resource, $3, $4 FROM charged
	`, projectID, resource, id, amount)
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err == nil && count == 0 {
		return ErrProjectQuotaExceeded
	}
	return err
}

// ReleaseProjectQuota releases an existing reservation at most once. Use the
// same transaction for the release and its associated state change.
func ReleaseProjectQuota(ctx context.Context, tx *sql.Tx, projectID, resource, id string) (bool, error) {
	res, err := tx.ExecContext(ctx, `
		WITH locked AS MATERIALIZED (
			SELECT project_id, resource FROM project_quota_limits
			WHERE project_id = $1 AND resource = $2
			FOR NO KEY UPDATE
		), released AS (
			DELETE FROM usage_reservations AS reservation USING locked
			WHERE reservation.project_id = locked.project_id
			  AND reservation.resource = locked.resource AND reservation.id = $3
			RETURNING reservation.project_id, reservation.resource, reservation.amount
		)
		UPDATE project_quota_limits AS quota SET used = quota.used - released.amount
		FROM released
		WHERE quota.project_id = released.project_id AND quota.resource = released.resource
	`, projectID, resource, id)
	if err != nil {
		return false, err
	}
	count, err := res.RowsAffected()
	return count != 0, err
}
