package postgres

import (
	"context"

	"github.com/attention-group/execnook/internal/identity"
)

// LookupProjectRole returns sql.ErrNoRows when the principal has no membership
// in the requested project, including when the project does not exist.
func LookupProjectRole(ctx context.Context, db sandboxStateQuerier, projectID, principalID string) (identity.ProjectRole, error) {
	var role identity.ProjectRole
	err := db.QueryRowContext(ctx, `
		SELECT role FROM project_members WHERE project_id = $1 AND principal_id = $2
	`, projectID, principalID).Scan(&role)
	return role, err
}

// LookupOIDCMember resolves only explicitly linked, current project members.
func LookupOIDCMember(ctx context.Context, db sandboxStateQuerier, projectID, issuer, subject string) (string, error) {
	var principal string
	err := db.QueryRowContext(ctx, `
		SELECT principal_id FROM project_oidc_members
		WHERE project_id = $1 AND issuer = $2 AND subject = $3
	`, projectID, issuer, subject).Scan(&principal)
	return principal, err
}
