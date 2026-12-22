package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"

	"github.com/attention-group/execnook/internal/template"
	"github.com/attention-group/execnook/internal/workspace"
)

var ErrTemplateAdmissionRequired = errors.New("template has no verified admission evidence")

const templateColumns = "id,name,version,approval_state,cpu_millicores,memory_bytes,workspace_bytes"

func readTemplate(row sandboxScanner) (template.Version, error) {
	profile := template.Profile{Name: "default", WorkspaceInodes: workspace.DefaultInodes}
	var version template.Version
	err := row.Scan(&version.ID, &version.Name, &version.Version, &version.State, &profile.CPUMillis, &profile.MemoryBytes, &profile.WorkspaceBytes)
	version.Profiles = []template.Profile{profile}
	return version, err
}

func GetApprovedTemplate(ctx context.Context, db *sql.DB, projectID, id string) (template.Version, error) {
	return readTemplate(db.QueryRowContext(ctx, "SELECT "+templateColumns+" FROM template_versions WHERE project_id=$1 AND id=$2 AND name IS NOT NULL AND approval_state='approved'", projectID, id))
}

func ListApprovedTemplates(ctx context.Context, db *sql.DB, projectID, after string, limit int) ([]template.Version, error) {
	rows, err := db.QueryContext(ctx, "SELECT "+templateColumns+" FROM template_versions WHERE project_id=$1 AND id>$2 AND name IS NOT NULL AND approval_state='approved' ORDER BY id LIMIT $3", projectID, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]template.Version, 0)
	for rows.Next() {
		version, err := readTemplate(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, version)
	}
	return items, rows.Err()
}

func TemplateOperator(ctx context.Context, db *sql.DB, token string) (string, error) {
	digest := sha256.Sum256([]byte(token))
	var actor string
	err := db.QueryRowContext(ctx, `
		SELECT principal_id FROM template_operator_credentials
		WHERE digest=$1 AND revoked_at IS NULL AND expires_at>clock_timestamp()
	`, digest[:]).Scan(&actor)
	return actor, err
}

func resolveTemplateProject(ctx context.Context, tx *sql.Tx, project, id string) (string, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT project_id FROM template_versions
		WHERE id=$1 AND name IS NOT NULL AND ($2='' OR project_id=$2)
		ORDER BY project_id LIMIT 2 FOR UPDATE
	`, id, project)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", err
		}
		return "", sql.ErrNoRows
	}
	if err := rows.Scan(&project); err != nil {
		return "", err
	}
	if rows.Next() {
		return "", ErrSandboxStateConflict
	}
	return project, rows.Err()
}

func GetTemplateApproval(ctx context.Context, db *sql.DB, project, id string) (template.Approval, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return template.Approval{}, err
	}
	defer tx.Rollback()
	project, err = resolveTemplateProject(ctx, tx, project, id)
	if err != nil {
		return template.Approval{}, err
	}
	version, err := readTemplate(tx.QueryRowContext(ctx, "SELECT "+templateColumns+" FROM template_versions WHERE project_id=$1 AND id=$2", project, id))
	if err != nil {
		return template.Approval{}, err
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT principal_id,action,prior_state,reason,at FROM template_approval_events
		WHERE project_id=$1 AND version_id=$2 ORDER BY id DESC LIMIT 50
	`, project, id)
	if err != nil {
		return template.Approval{}, err
	}
	defer rows.Close()
	approval := template.Approval{ProjectID: project, Version: version, Events: []template.ApprovalEvent{}}
	for rows.Next() {
		var event template.ApprovalEvent
		if err := rows.Scan(&event.PrincipalID, &event.Action, &event.PriorState, &event.Reason, &event.At); err != nil {
			return template.Approval{}, err
		}
		approval.Events = append(approval.Events, event)
	}
	return approval, rows.Err()
}

// SetTemplateApproval changes the admission gate and audit record atomically.
func SetTemplateApproval(ctx context.Context, db *sql.DB, project, id, actor, action, reason string) (template.Version, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return template.Version{}, err
	}
	defer tx.Rollback()
	project, err = resolveTemplateProject(ctx, tx, project, id)
	if err != nil {
		return template.Version{}, err
	}
	current, err := readTemplate(tx.QueryRowContext(ctx, "SELECT "+templateColumns+" FROM template_versions WHERE project_id=$1 AND id=$2", project, id))
	if err != nil {
		return template.Version{}, err
	}
	var next string
	switch action {
	case "approve":
		next = "approved"
	case "disable":
		next = "disabled"
	case "revoke":
		next = "revoked"
	default:
		return template.Version{}, ErrSandboxStateConflict
	}
	if next == current.State {
		return current, nil
	}
	if current.State == "revoked" {
		return template.Version{}, ErrSandboxStateConflict
	}
	if action == "approve" {
		var allowed bool
		err := tx.QueryRowContext(ctx, `
			SELECT EXISTS(SELECT 1 FROM template_admissions a JOIN template_versions v
				ON (v.project_id,v.id,v.image_ref)=(a.project_id,a.version_id,a.image_ref)
				WHERE v.project_id=$1 AND v.id=$2 AND a.verified_at<=clock_timestamp())
		`, project, id).Scan(&allowed)
		if err != nil {
			return template.Version{}, err
		}
		if !allowed {
			return template.Version{}, ErrTemplateAdmissionRequired
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE template_versions SET approval_state=$3 WHERE project_id=$1 AND id=$2", project, id, next); err != nil {
		return template.Version{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO template_approval_events(project_id,version_id,principal_id,action,prior_state,reason)
		VALUES($1,$2,$3,$4,$5,$6)
	`, project, id, actor, action, current.State, reason); err != nil {
		return template.Version{}, err
	}
	if action == "revoke" {
		if err := revokeTemplateSandboxes(ctx, tx, project, id); err != nil {
			return template.Version{}, err
		}
	}
	current.State = next
	return current, tx.Commit()
}

func revokeTemplateSandboxes(ctx context.Context, tx *sql.Tx, project, id string) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT id FROM sandboxes WHERE project_id=$1 AND template_version_id=$2
		AND state IN ('creating','ready') ORDER BY id FOR UPDATE
	`, project, id)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var sandboxID string
		if err := rows.Scan(&sandboxID); err != nil {
			return err
		}
		ids = append(ids, sandboxID)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, sandboxID := range ids {
		if err := queueSandboxCleanup(ctx, tx, project, sandboxID); err != nil {
			return err
		}
	}
	return nil
}
