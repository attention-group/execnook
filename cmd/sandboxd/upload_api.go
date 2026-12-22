package main

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/objectstore"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/upload"
)

func (s sandboxDBService) AuthorizeFiles(ctx context.Context, projectID, bearer string) error {
	return s.authorizeScope(ctx, projectID, bearer, identity.ServiceTokenFiles)
}

func (s sandboxDBService) PutUploadContent(ctx context.Context, projectID, sandboxID, uploadID string, length int64, body io.Reader) error {
	if s.uploads == nil {
		return httpapi.ErrServiceUnavailable
	}
	key, err := s.uploads.Key(objectstore.NamespaceStaging, rand.Text())
	if err != nil {
		return err
	}
	size, digest, deadline, err := postgres.UpdateUploadContent(ctx, s.db, projectID, sandboxID, uploadID, key, false)
	if err != nil {
		return sandboxAPIError(err)
	}

	switch {
	case length > size:
		err = upload.ErrContentTooLarge
	case length >= 0 && length != size:
		err = upload.ErrInvalidContent
	default:
		transferCtx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		_, err = s.uploads.Upload(transferCtx, key, upload.VerifyContent(body, size, digest), objectstore.UploadOptions{MaxBytes: size})
	}
	if err == nil {
		_, _, _, err := postgres.UpdateUploadContent(ctx, s.db, projectID, sandboxID, uploadID, key, true)
		return sandboxAPIError(err)
	}
	badBody := errors.Is(err, upload.ErrInvalidContent)
	tooLarge := errors.Is(err, upload.ErrContentTooLarge)
	if (badBody || tooLarge) && !errors.Is(err, objectstore.ErrAbortFailed) {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := postgres.ReleaseUploadContent(cleanup, s.db, projectID, uploadID, key); err != nil {
			return httpapi.ErrServiceUnavailable
		}
		if tooLarge {
			return httpapi.ErrUploadBodyTooLarge
		}
		return httpapi.ErrInvalidRequest
	}
	return httpapi.ErrServiceUnavailable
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

func (s sandboxDBService) CompleteUpload(ctx context.Context, projectID, sandboxID, uploadID string) (upload.Operation, error) {
	op, err := postgres.CompleteUpload(ctx, s.db, projectID, sandboxID, uploadID)
	return op, sandboxAPIError(err)
}

func (s sandboxDBService) GetFileOperation(ctx context.Context, projectID, id string) (upload.Operation, error) {
	op, err := postgres.GetFileOperation(ctx, s.db, projectID, id)
	return op, sandboxAPIError(err)
}
