package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/attention-group/execnook/internal/sandbox"
)

var (
	ErrInvalidSandboxTTL       = errors.New("sandbox renewal TTL must be positive")
	ErrSandboxExpired          = errors.New("sandbox expired")
	ErrSandboxLifetimeExceeded = errors.New("sandbox renewal exceeds maximum lifetime")
)

// RenewSandbox extends the idle deadline of a ready sandbox. The caller owns
// the transaction so the renewal and its idempotency record can commit together.
func RenewSandbox(ctx context.Context, tx *sql.Tx, projectID, sandboxID string, ttl time.Duration) (time.Time, error) {
	ttl = ttl.Truncate(time.Microsecond)
	if ttl <= 0 {
		return time.Time{}, ErrInvalidSandboxTTL
	}

	var state sandbox.State
	var hard, idle sql.NullTime
	err := tx.QueryRowContext(ctx, `
		SELECT state, hard_expires_at, idle_expires_at FROM sandboxes
		WHERE project_id = $1 AND id = $2 FOR UPDATE
	`, projectID, sandboxID).Scan(&state, &hard, &idle)
	if err != nil {
		return time.Time{}, fmt.Errorf("lock sandbox for renewal: %w", err)
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read renewal time: %w", err)
	}
	if hard.Valid && !now.Before(hard.Time) {
		return time.Time{}, ErrSandboxExpired
	}
	if idle.Valid && !now.Before(idle.Time) {
		var active bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM sandbox_operations
				WHERE project_id=$1 AND sandbox_id=$2 AND result IS NULL AND attempt_version>0)
		`, projectID, sandboxID).Scan(&active); err != nil {
			return time.Time{}, err
		}
		if !active {
			return time.Time{}, ErrSandboxExpired
		}
	}
	if state != sandbox.Ready || !hard.Valid || !idle.Valid {
		return time.Time{}, ErrSandboxStateConflict
	}
	deadline := now.Add(ttl)
	if deadline.After(hard.Time) {
		return time.Time{}, ErrSandboxLifetimeExceeded
	}
	if !deadline.After(idle.Time) {
		return idle.Time, nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE sandboxes SET idle_expires_at = $3, updated_at = $4
		WHERE project_id = $1 AND id = $2
	`, projectID, sandboxID, deadline, now); err != nil {
		return time.Time{}, fmt.Errorf("update sandbox idle deadline: %w", err)
	}
	return deadline, nil
}
