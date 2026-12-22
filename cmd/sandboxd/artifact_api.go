package main

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"time"

	"github.com/attention-group/execnook/internal/artifact"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/objectstore"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/upload"
)

func (s sandboxDBService) AuthorizeArtifacts(ctx context.Context, project, bearer string) error {
	return s.authorizeScope(ctx, project, bearer, identity.ServiceTokenArtifactsRead)
}
func (s sandboxDBService) ExportWorkspace(ctx context.Context, project, sandboxID, key string, req artifact.ExportRequest) (upload.Operation, error) {
	if s.uploads == nil {
		return upload.Operation{}, httpapi.ErrServiceUnavailable
	}
	op, err := postgres.QueueExport(ctx, s.db, project, sandboxID, key, req)
	return op, sandboxAPIError(err)
}
func (s sandboxDBService) GetArtifact(ctx context.Context, project, id string) (artifact.Metadata, error) {
	result, err := postgres.GetArtifact(ctx, s.db, project, id)
	return result, sandboxAPIError(err)
}

func (s sandboxDBService) DownloadArtifact(ctx context.Context, project, bearer, requestID string, metadata artifact.Metadata, dst io.Writer) error {
	token, err := postgres.AuthenticateProjectServiceToken(ctx, s.db, project, bearer, identity.ServiceTokenArtifactsRead)
	if errors.Is(err, sql.ErrNoRows) {
		return httpapi.ErrUnauthenticated
	}
	if err != nil {
		return httpapi.ErrServiceUnavailable
	}
	result := postgres.OperationFailed
	if s.uploads != nil {
		download, err := s.uploads.Download(ctx, metadata.ObjectKey, dst, objectstore.DownloadOptions{ExpectedSHA256: metadata.SHA256})
		switch {
		case ctx.Err() != nil:
			result = postgres.OperationInterrupted
		case err == nil && download.Verified && download.Size == metadata.SizeBytes:
			result = postgres.OperationSucceeded
		}
	}
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := postgres.RecordArtifactDownload(auditCtx, s.db, project, token, requestID, metadata, result); err != nil ||
		result != postgres.OperationSucceeded {
		return httpapi.ErrServiceUnavailable
	}
	return nil
}
