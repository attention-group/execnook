package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
)

var ErrSandboxCreateKeyConflict = errors.New("sandbox create key already used for a different request")

// ClaimSandboxCreateKey returns the sandbox ID bound to this project and key.
// The caller must create the sandbox and reserve its resources in the same
// transaction if claimed is true. The deferred foreign key prevents committing
// a claim on its own. Use the normalized request's digest and read committed
// isolation so a competing transaction's committed claim is visible on replay.
func ClaimSandboxCreateKey(ctx context.Context, tx *sql.Tx, projectID, key string, requestHash [sha256.Size]byte, candidateID string) (sandboxID string, claimed bool, err error) {
	if key == "" {
		return "", false, errors.New("empty sandbox create key")
	}
	keyHash := sha256.Sum256([]byte(key))
	err = tx.QueryRowContext(ctx, `
		INSERT INTO sandbox_create_keys (project_id, key_hash, request_hash, sandbox_id)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (project_id, key_hash) DO NOTHING
		RETURNING sandbox_id
	`, projectID, keyHash[:], requestHash[:], candidateID).Scan(&sandboxID)
	if err == nil {
		return sandboxID, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", false, fmt.Errorf("claim sandbox create key: %w", err)
	}

	var storedHash []byte
	err = tx.QueryRowContext(ctx, `
		SELECT request_hash, sandbox_id FROM sandbox_create_keys
		WHERE project_id = $1 AND key_hash = $2
	`, projectID, keyHash[:]).Scan(&storedHash, &sandboxID)
	if err != nil {
		return "", false, fmt.Errorf("read sandbox create key: %w", err)
	}
	if !bytes.Equal(storedHash, requestHash[:]) {
		return "", false, ErrSandboxCreateKeyConflict
	}
	return sandboxID, false, nil
}
