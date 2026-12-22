package main

import (
	"context"
	"database/sql"
	"errors"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/template"
)

func (s sandboxDBService) TemplateOperator(ctx context.Context, token string) (string, error) {
	actor, err := postgres.TemplateOperator(ctx, s.db, token)
	if errors.Is(err, sql.ErrNoRows) {
		return "", httpapi.ErrUnauthenticated
	}
	return actor, err
}
func (s sandboxDBService) ListTemplates(ctx context.Context, project, after string, limit int) ([]template.Version, error) {
	items, err := postgres.ListApprovedTemplates(ctx, s.db, project, after, limit)
	return items, sandboxAPIError(err)
}
func (s sandboxDBService) GetTemplate(ctx context.Context, project, id string) (template.Version, error) {
	item, err := postgres.GetApprovedTemplate(ctx, s.db, project, id)
	return item, sandboxAPIError(err)
}
func (s sandboxDBService) GetTemplateApproval(ctx context.Context, project, id string) (template.Approval, error) {
	item, err := postgres.GetTemplateApproval(ctx, s.db, project, id)
	return item, sandboxAPIError(err)
}
func (s sandboxDBService) SetTemplateApproval(ctx context.Context, project, id, actor, action, reason string) (template.Version, error) {
	item, err := postgres.SetTemplateApproval(ctx, s.db, project, id, actor, action, reason)
	if errors.Is(err, postgres.ErrTemplateAdmissionRequired) {
		return template.Version{}, httpapi.ErrTemplateAdmissionRequired
	}
	return item, sandboxAPIError(err)
}
