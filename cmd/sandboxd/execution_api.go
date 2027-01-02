package main

import (
	"context"
	"errors"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/postgres"
)

func (s sandboxDBService) SubmitExecution(ctx context.Context, projectID, sandboxID, key string, req execution.Request) (httpapi.Execution, error) {
	id, err := postgres.SubmitExecution(ctx, s.db, projectID, sandboxID, key, req)
	if err != nil {
		return httpapi.Execution{}, sandboxAPIError(err)
	}
	// A retry can refer to an attempt settled before a database restore.
	if key != "" {
		return s.GetExecution(ctx, projectID, id)
	}
	return httpapi.Execution{ID: id, SandboxID: sandboxID, Status: "queued"}, nil
}

func (s sandboxDBService) GetExecution(ctx context.Context, projectID, id string) (httpapi.Execution, error) {
	view, err := postgres.GetExecution(ctx, s.db, projectID, id)
	return view, executionAPIError(err)
}

func (s sandboxDBService) CancelExecution(ctx context.Context, projectID, id string) (httpapi.Execution, error) {
	view, err := postgres.RequestExecutionCancel(ctx, s.db, projectID, id)
	return view, executionAPIError(err)
}

func executionAPIError(err error) error {
	if errors.Is(err, postgres.ErrExecutionOutcomeUnavailable) {
		return httpapi.ErrServiceUnavailable
	}
	return sandboxAPIError(err)
}
