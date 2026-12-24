package postgres

import (
	"context"

	"github.com/attention-group/execnook/internal/quota"
)

// GetProjectUsage reads a single PostgreSQL snapshot of lifecycle and quota records.
func GetProjectUsage(ctx context.Context, db sandboxStateQuerier, project string) (quota.Usage, error) {
	var usage quota.Usage
	err := db.QueryRowContext(ctx, `
		WITH sandbox_usage AS (
			SELECT workspace_bytes, CASE
				WHEN state IN ('deleting','failed','lost') OR
					COALESCE(LEAST(idle_expires_at,hard_expires_at) <= statement_timestamp(),false)
					THEN 'reclaim'
				WHEN state='creating' THEN 'reserved'
				ELSE 'committed' END AS phase
			FROM sandboxes WHERE project_id=$1 AND state<>'deleted'
		), object_usage AS (
			SELECT r.amount, CASE
				WHEN a.expires_at <= statement_timestamp() OR imported.result IS NOT NULL OR
					(u.status IN ('reserved','received') AND (
						LEAST(u.expires_at,s.idle_expires_at,s.hard_expires_at) <= statement_timestamp() OR
						s.state<>'ready')) THEN 'reclaim'
				WHEN a.id IS NOT NULL THEN 'committed'
				ELSE 'reserved' END AS phase
			FROM usage_reservations r
			LEFT JOIN artifacts a ON (a.project_id,a.id)=(r.project_id,r.id)
			LEFT JOIN uploads u ON (u.project_id,u.id)=(r.project_id,r.id)
			LEFT JOIN sandboxes s ON (s.project_id,s.id)=(u.project_id,u.sandbox_id)
			LEFT JOIN sandbox_operations imported ON (imported.project_id,imported.id)=(u.project_id,u.operation_id)
			WHERE r.project_id=$1 AND r.resource='object_bytes'
		), sandbox_totals AS (
			SELECT count(*) FILTER (WHERE phase='committed') AS committed_count,
				COALESCE(sum(workspace_bytes) FILTER (WHERE phase='committed'),0) AS committed_bytes,
				count(*) FILTER (WHERE phase='reserved') AS reserved_count,
				COALESCE(sum(workspace_bytes) FILTER (WHERE phase='reserved'),0) AS reserved_bytes,
				count(*) FILTER (WHERE phase='reclaim') AS reclaim_count,
				COALESCE(sum(workspace_bytes) FILTER (WHERE phase='reclaim'),0) AS reclaim_bytes
			FROM sandbox_usage
		), object_totals AS (
			SELECT COALESCE(sum(amount) FILTER (WHERE phase='committed'),0) AS committed_bytes,
				COALESCE(sum(amount) FILTER (WHERE phase='reserved'),0) AS reserved_bytes,
				COALESCE(sum(amount) FILTER (WHERE phase='reclaim'),0) AS reclaim_bytes
			FROM object_usage
		)
		SELECT s.committed_count,
			(SELECT count(*) FROM execution_requests WHERE project_id=p.id AND started_at IS NOT NULL AND terminal_status IS NULL),
			(SELECT count(*) FROM sandbox_operations WHERE project_id=p.id AND kind<>'cleanup' AND result IS NULL AND attempt_version=0),
			s.committed_bytes, o.committed_bytes, s.reserved_count, s.reserved_bytes,
			(SELECT COALESCE(sum(r.amount),0) FROM usage_reservations r JOIN uploads u USING (project_id,id)
				WHERE r.project_id=p.id AND r.resource='queued_operations' AND u.operation_id IS NULL),
			o.reserved_bytes, s.reclaim_count, s.reclaim_bytes, o.reclaim_bytes
		FROM projects p CROSS JOIN sandbox_totals s CROSS JOIN object_totals o WHERE p.id=$1
	`, project).Scan(
		&usage.Sandboxes, &usage.ActiveExecutions, &usage.QueuedOperations,
		&usage.WorkspaceBytes, &usage.ObjectBytes, &usage.Reserved.Sandboxes,
		&usage.Reserved.WorkspaceBytes, &usage.Reserved.QueueSlots, &usage.Reserved.ObjectBytes,
		&usage.PendingReclaim.Sandboxes, &usage.PendingReclaim.WorkspaceBytes, &usage.PendingReclaim.ObjectBytes,
	)
	return usage, err
}
