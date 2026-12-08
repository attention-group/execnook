package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/attention-group/execnook/internal/sandbox"
)

// ErrSandboxStateConflict means no row matched the project's expected sandbox state.
var ErrSandboxStateConflict = errors.New("sandbox state conflict")

// SandboxState is the snapshot required for a conditional lifecycle update.
type SandboxState struct {
	State               sandbox.State
	Version             int64
	CancellationPending bool
}

// sandboxStateQuerier accepts a database or an existing transaction.
type sandboxStateQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// CompareAndSetSandboxState applies a valid transition to a matching sandbox
// and returns the new state version.
func CompareAndSetSandboxState(ctx context.Context, db sandboxStateQuerier, projectID, sandboxID string, expected SandboxState, next sandbox.State) (int64, error) {
	if err := expected.State.ValidateTransition(next, expected.CancellationPending); err != nil {
		return 0, err
	}

	var version int64
	err := db.QueryRowContext(ctx, `
		UPDATE sandboxes
		SET state = $1, state_version = state_version + 1, updated_at = statement_timestamp()
		WHERE project_id = $2 AND id = $3
			AND state = $4 AND state_version = $5 AND cancellation_pending = $6
		RETURNING state_version
	`, next, projectID, sandboxID, expected.State, expected.Version, expected.CancellationPending).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrSandboxStateConflict
	}
	if err != nil {
		return 0, fmt.Errorf("update sandbox state: %w", err)
	}
	return version, nil
}
