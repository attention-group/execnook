package main

import (
	"context"
	"io"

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

func (s sandboxDBService) DownloadArtifact(ctx context.Context, metadata artifact.Metadata, dst io.Writer) error {
	if s.uploads == nil {
		return httpapi.ErrServiceUnavailable
	}
	result, err := s.uploads.Download(ctx, metadata.ObjectKey, dst, objectstore.DownloadOptions{ExpectedSHA256: metadata.SHA256})
	if err != nil || !result.Verified || result.Size != metadata.SizeBytes {
		return httpapi.ErrServiceUnavailable
	}
	return nil
}
