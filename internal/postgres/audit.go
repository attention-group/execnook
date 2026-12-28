package postgres

import (
	"context"
	"database/sql"

	"github.com/attention-group/execnook/internal/audit"
)

// ListAuditEvents reapplies the project's disclosure window even on resumed reads.
// Project and time predicates must cover both branches. Only public fields leave SQL.
func ListAuditEvents(ctx context.Context, db *sql.DB, project string, before audit.Event, limit int) ([]audit.Event, error) {
	var anchor any
	if before.ID != "" {
		anchor = before.OccurredAt
	}
	rows, err := db.QueryContext(ctx, `
 WITH bounds AS (
  SELECT LEAST(statement_timestamp(),COALESCE($3::timestamptz,statement_timestamp())) AS until_at,
         statement_timestamp()-audit_window_days*interval '24 hours' AS since_at
  FROM projects WHERE id=$1
 ), events AS (
  SELECT 'file:'||id AS event_id,actor_kind||':'||actor_id AS actor,
         'file.'||action AS action,COALESCE(NULLIF(artifact_id,''),NULLIF(operation_id,''),sandbox_id) AS resource,
         occurred_at,CASE WHEN result='interrupted' THEN 'failed' ELSE result END AS outcome,
         COALESCE(NULLIF(request_id,''),'file:'||id) AS correlation
  FROM file_audit_events,bounds
  WHERE project_id=$1 AND occurred_at BETWEEN since_at AND until_at
  UNION ALL
  SELECT 'template:'||id,'operator:'||principal_id,'template.'||action,version_id,
         at,'succeeded','template:'||id
  FROM template_approval_events,bounds
  WHERE project_id=$1 AND at BETWEEN since_at AND until_at
 )
 SELECT event_id,actor,action,resource,occurred_at,outcome,correlation
 FROM events
 WHERE $2::text='' OR (occurred_at,event_id)<($3::timestamptz,$2)
 ORDER BY occurred_at DESC,event_id DESC LIMIT $4`, project, before.ID, anchor, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]audit.Event, 0, limit)
	for rows.Next() {
		var e audit.Event
		if err := rows.Scan(&e.ID, &e.ActorID, &e.Action, &e.ResourceID, &e.OccurredAt, &e.Outcome, &e.RequestID); err != nil {
			return nil, err
		}
		items = append(items, e)
	}
	return items, rows.Err()
}
