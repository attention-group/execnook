package postgres

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"time"

	"github.com/attention-group/execnook/internal/identity"
	"github.com/lib/pq"
)

// IssueProjectServiceToken gives a project owner or admin a new credential.
// The credential is returned only after insertion. Store only its digest.
func IssueProjectServiceToken(ctx context.Context, db sandboxStateQuerier, projectID, principalID string, scopes []identity.ServiceTokenScope, expiresAt time.Time) (int64, string, error) {
	if len(scopes) == 0 {
		return 0, "", errors.New("service token requires at least one scope")
	}
	values := make([]string, len(scopes))
	for i, scope := range scopes {
		if !scope.Valid() {
			return 0, "", errors.New("invalid service token scope")
		}
		values[i] = string(scope)
	}

	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return 0, "", err
	}
	credential := base64.RawURLEncoding.EncodeToString(random[:])
	digest := sha256.Sum256([]byte(credential))
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO project_service_tokens (project_id, digest, scopes, expires_at)
		SELECT project_id, $3, $4, $5
		FROM project_members
		WHERE project_id = $1 AND principal_id = $2 AND role IN ('admin', 'owner')
		  AND $5::timestamptz > clock_timestamp()
		RETURNING id
	`, projectID, principalID, digest[:], pq.StringArray(values), expiresAt).Scan(&id)
	if err != nil {
		return 0, "", err
	}
	return id, credential, nil
}

// AuthenticateProjectServiceToken returns the token ID for an authorized
// request, or sql.ErrNoRows for an unknown, expired, revoked or out-of-scope token.
func AuthenticateProjectServiceToken(ctx context.Context, db sandboxStateQuerier, projectID, credential string, scope identity.ServiceTokenScope) (int64, error) {
	if credential == "" || !scope.Valid() {
		return 0, sql.ErrNoRows
	}
	id, allowed, err := CheckProjectServiceTokenScope(ctx, db, projectID, credential, scope)
	if err == nil && !allowed {
		return 0, sql.ErrNoRows
	}
	return id, err
}

// CheckProjectServiceTokenScope distinguishes a valid current-project token with
// insufficient scope from an unknown, expired or revoked credential.
func CheckProjectServiceTokenScope(ctx context.Context, db sandboxStateQuerier, projectID, credential string, scope identity.ServiceTokenScope) (int64, bool, error) {
	digest := sha256.Sum256([]byte(credential))
	var id int64
	var allowed bool
	err := db.QueryRowContext(ctx, `
		SELECT id, $3 = ANY(scopes) FROM project_service_tokens
		WHERE project_id = $1 AND digest = $2 AND expires_at > clock_timestamp() AND revoked_at IS NULL
	`, projectID, digest[:], scope).Scan(&id, &allowed)
	return id, allowed, err
}

// RevokeProjectServiceToken revokes a token when the actor manages its project.
func RevokeProjectServiceToken(ctx context.Context, db sandboxStateQuerier, projectID, principalID string, id int64) error {
	var revokedID int64
	return db.QueryRowContext(ctx, `
		UPDATE project_service_tokens AS token
		SET revoked_at = clock_timestamp()
		WHERE token.project_id = $1 AND token.id = $3 AND token.revoked_at IS NULL
		  AND EXISTS (
			SELECT 1 FROM project_members
			WHERE project_id = token.project_id AND principal_id = $2 AND role IN ('admin', 'owner')
		  )
		RETURNING token.id
	`, projectID, principalID, id).Scan(&revokedID)
}
