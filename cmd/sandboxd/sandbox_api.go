package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/attention-group/execnook/internal/audit"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/objectstore"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/quota"
)

type sandboxDBService struct {
	db      *sql.DB
	uploads *objectstore.Client
	oidc    *identity.OIDCVerifier
}

func (s sandboxDBService) Ready(ctx context.Context) error {
	var ready bool
	err := s.db.QueryRowContext(ctx, `
		SELECT to_regclass('execnook_schema_migrations') IS NOT NULL AND
			to_regclass('sandbox_renew_keys') IS NOT NULL AND to_regclass('worker_nodes') IS NOT NULL AND
			to_regclass('worker_credentials') IS NOT NULL AND to_regclass('worker_instances') IS NOT NULL AND
			to_regclass('execution_requests') IS NOT NULL AND to_regclass('uploads') IS NOT NULL AND
			EXISTS (SELECT FROM pg_attribute WHERE attrelid='projects'::regclass
				AND attname='audit_window_days' AND NOT attisdropped
				AND atttypid='integer'::regtype AND attnotnull AND atthasdef) AND
			(SELECT count(*)=22 AND min(version)=1 AND max(version)=22 FROM execnook_schema_migrations)
	`).Scan(&ready)
	if err == nil && !ready {
		return httpapi.ErrServiceUnavailable
	}
	return err
}

func (s sandboxDBService) Authorize(ctx context.Context, projectID, bearer string) error {
	return s.authorizeScope(ctx, projectID, bearer, identity.ServiceTokenExecute)
}

func (s sandboxDBService) AuthorizeAudit(ctx context.Context, projectID, bearer string) error {
	return s.authorizeScope(ctx, projectID, bearer, identity.ServiceTokenAuditRead)
}

func (s sandboxDBService) ListAuditEvents(ctx context.Context, project string, before audit.Event, limit int) ([]audit.Event, error) {
	events, err := postgres.ListAuditEvents(ctx, s.db, project, before, limit)
	return events, sandboxAPIError(err)
}

func (s sandboxDBService) AuthorizeUsage(ctx context.Context, projectID, bearer string) error {
	return s.authorizeScope(ctx, projectID, bearer, identity.ServiceTokenUsageRead)
}

func (s sandboxDBService) GetUsage(ctx context.Context, projectID string) (quota.Usage, error) {
	usage, err := postgres.GetProjectUsage(ctx, s.db, projectID)
	return usage, sandboxAPIError(err)
}

func (s sandboxDBService) authorizeScope(ctx context.Context, projectID, bearer string, scope identity.ServiceTokenScope) error {
	_, err := s.projectActor(ctx, projectID, bearer, scope)
	return err
}

func (s sandboxDBService) projectActor(ctx context.Context, projectID, bearer string, scope identity.ServiceTokenScope) (postgres.FileActor, error) {
	var actor postgres.FileActor
	var allowed bool
	var err error
	// Service tokens are opaque base64url credentials without separators.
	if s.oidc != nil && strings.Count(bearer, ".") == 2 {
		claims, verifyErr := s.oidc.Verify(bearer)
		if verifyErr != nil {
			return actor, httpapi.ErrUnauthenticated
		}
		actor.Kind = "user"
		actor.ID, err = postgres.LookupOIDCMember(ctx, s.db, projectID, claims.Issuer, claims.Subject)
		allowed = slices.Contains(strings.Split(claims.Scope, " "), string(scope))
	} else {
		var id int64
		id, allowed, err = postgres.CheckProjectServiceTokenScope(ctx, s.db, projectID, bearer, scope)
		actor = postgres.FileActor{Kind: "service_token", ID: strconv.FormatInt(id, 10)}
	}
	if errors.Is(err, sql.ErrNoRows) {
		return actor, httpapi.ErrUnauthenticated
	}
	if err != nil {
		return actor, httpapi.ErrServiceUnavailable
	}
	if !allowed {
		return actor, httpapi.ErrPermissionDenied
	}
	return actor, nil
}

func (s sandboxDBService) Create(ctx context.Context, projectID, key string, req httpapi.CreateRequest) (httpapi.Sandbox, error) {
	if req.ResourceProfile != "" && req.ResourceProfile != "default" {
		return httpapi.Sandbox{}, httpapi.ErrInvalidRequest
	}
	if req.TTLSeconds == 0 {
		req.TTLSeconds = postgres.DefaultSandboxTTLSeconds
	}
	return apiSandbox(postgres.CreateManagedSandbox(ctx, s.db, projectID, key, req.TemplateVersionID, req.TTLSeconds))
}

func (s sandboxDBService) Get(ctx context.Context, projectID, id string) (httpapi.Sandbox, error) {
	return apiSandbox(postgres.GetManagedSandbox(ctx, s.db, projectID, id))
}

func (s sandboxDBService) List(ctx context.Context, projectID, after string, limit int) ([]httpapi.Sandbox, error) {
	found, err := postgres.ListManagedSandboxes(ctx, s.db, projectID, after, limit)
	if err != nil {
		return nil, err
	}
	result := make([]httpapi.Sandbox, len(found))
	for i, row := range found {
		result[i], _ = apiSandbox(row, nil)
	}
	return result, nil
}

func (s sandboxDBService) Renew(ctx context.Context, projectID, id, key string, ttlSeconds int64) (httpapi.Sandbox, error) {
	return apiSandbox(postgres.RenewManagedSandbox(ctx, s.db, projectID, id, key, ttlSeconds))
}

func (s sandboxDBService) Delete(ctx context.Context, projectID, id string) (httpapi.Sandbox, error) {
	return apiSandbox(postgres.RequestSandboxDeletion(ctx, s.db, projectID, id))
}

func apiSandbox(view postgres.ManagedSandbox, err error) (httpapi.Sandbox, error) {
	return httpapi.Sandbox{
		ID: view.ID, TemplateVersionID: view.TemplateVersionID, Status: string(view.Status),
		ExpiresAt: view.ExpiresAt, CleanupStatus: view.CleanupStatus,
	}, sandboxAPIError(err)
}

func sandboxAPIError(err error) error {
	switch {
	case errors.Is(err, sql.ErrNoRows):
		err = httpapi.ErrNotFound
	case errors.Is(err, postgres.ErrSandboxCreateKeyConflict):
		err = httpapi.ErrIdempotencyConflict
	case errors.Is(err, postgres.ErrSandboxStateConflict), errors.Is(err, postgres.ErrSandboxLifetimeExceeded):
		err = httpapi.ErrStateConflict
	case errors.Is(err, postgres.ErrSandboxExpired):
		err = httpapi.ErrResourceExpired
	case errors.Is(err, postgres.ErrInvalidSandboxTTL):
		err = httpapi.ErrInvalidRequest
	case errors.Is(err, postgres.ErrNoWorkerCapacity):
		err = httpapi.ErrServiceUnavailable
	case errors.Is(err, postgres.ErrProjectQuotaExceeded):
		err = httpapi.ErrQuotaExceeded
	}
	return err
}

func sweepManagedSandboxes(ctx context.Context, db *sql.DB, logger *log.Logger) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		sweepCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if _, err := postgres.ExpireQueuedExecutions(sweepCtx, db, 32); err != nil && ctx.Err() == nil {
			logger.Print("queued execution expiry scan failed")
		}
		_, err := postgres.ExpireManagedSandboxes(sweepCtx, db, 32)
		if err := postgres.ExpireUploadReservations(sweepCtx, db, 32); err != nil && ctx.Err() == nil {
			logger.Print("upload reservation expiry scan failed")
		}
		cancel()
		if err != nil && ctx.Err() == nil {
			logger.Print("sandbox expiry scan failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
