package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/lib/pq"
)

type workerDBService struct {
	db *sql.DB
}

func (s workerDBService) Register(ctx context.Context, id, bearer, disk, instance string) (httpapi.WorkerLease, bool, error) {
	lease, created, err := postgres.RegisterWorker(ctx, s.db, id, bearer, disk, instance)
	return httpapi.WorkerLease(lease), created, workerAPIError(err)
}

func (s workerDBService) Heartbeat(ctx context.Context, id, bearer, session string, sequence int64, health string, capacity httpapi.WorkerCapacity) (httpapi.WorkerLease, error) {
	lease, err := postgres.ReportWorkerHeartbeat(ctx, s.db, id, bearer, session, sequence, health, postgres.WorkerCapacity(capacity))
	return httpapi.WorkerLease(lease), workerAPIError(err)
}

func workerAPIError(err error) error {
	var pqErr *pq.Error
	var netErr net.Error
	switch {
	case errors.Is(err, postgres.ErrWorkerCredential):
		return httpapi.ErrUnauthenticated
	case errors.Is(err, postgres.ErrWorkerCredentialScope):
		return httpapi.ErrPermissionDenied
	case errors.Is(err, sql.ErrNoRows):
		return httpapi.ErrNotFound
	case errors.Is(err, postgres.ErrWorkerSessionConflict):
		return httpapi.ErrStateConflict
	case errors.Is(err, postgres.ErrWorkerLeaseExpired):
		return httpapi.ErrResourceExpired
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, driver.ErrBadConn), errors.As(err, &netErr):
		return httpapi.ErrServiceUnavailable
	case errors.As(err, &pqErr) && (pqErr.Code.Class() == "08" || pqErr.Code == "57P01" || pqErr.Code == "57P03"):
		return httpapi.ErrServiceUnavailable
	default:
		return err
	}
}
