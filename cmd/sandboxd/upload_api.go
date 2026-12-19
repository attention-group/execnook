package main

import (
	"context"
	"errors"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/upload"
)

func (s sandboxDBService) AuthorizeFiles(ctx context.Context, projectID, bearer string) error {
	return s.authorizeScope(ctx, projectID, bearer, identity.ServiceTokenFiles)
}

func (s sandboxDBService) ReserveUpload(ctx context.Context, projectID, sandboxID, key string, request upload.Request) (upload.Session, error) {
	session, err := postgres.ReserveUpload(ctx, s.db, projectID, sandboxID, key, request)
	if errors.Is(err, upload.ErrInvalidReservation) {
		return upload.Session{}, httpapi.ErrInvalidRequest
	}
	if errors.Is(err, postgres.ErrUploadTooLarge) {
		return upload.Session{}, httpapi.ErrUploadTooLarge
	}
	return session, sandboxAPIError(err)
}
