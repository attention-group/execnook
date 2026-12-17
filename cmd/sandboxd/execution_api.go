package main

import (
	"context"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/postgres"
)

func (s sandboxDBService) SubmitExecution(ctx context.Context, projectID, sandboxID, key string, req execution.Request) (httpapi.Execution, error) {
	id, err := postgres.SubmitExecution(ctx, s.db, projectID, sandboxID, key, req)
	if err != nil {
		return httpapi.Execution{}, sandboxAPIError(err)
	}
	return httpapi.Execution{ID: id, SandboxID: sandboxID, Status: "queued"}, nil
}
