package sdk

import (
	"context"

	"github.com/attention-group/execnook/internal/audit"
)

type AuditEvent = audit.Event
type AuditEventPage = audit.Page

// ListAuditEvents returns a single authorized page within the project window.
func (c *Client) ListAuditEvents(ctx context.Context, cursor string, limit int) (AuditEventPage, error) {
	return listPage[AuditEventPage](ctx, c, "/audit-events", cursor, limit)
}
