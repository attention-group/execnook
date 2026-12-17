package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/attention-group/execnook/internal/postgres"
)

// PostgresInitJobs is the PostgreSQL-backed InitJobSource for a node that has
// database access to the control plane's schema (design §2: the worker talks
// to PostgreSQL and the local Docker Engine).
//
// It does not re-implement any state transition. Discovery is one read-only
// query for the initialize operations assigned to this worker; the claim and
// the result go through the control plane's own ClaimOperation and
// FinishManagedSandboxOperation, so FIFO ordering, queue-head exclusion, the
// attempt version, lease expiry and the creating→ready/failed transition stay
// defined in one place. When the control plane exposes a worker job route,
// an HTTP adapter can replace this type without touching InitRunner.
type PostgresInitJobs struct {
	DB *sql.DB
	// MaxCandidates bounds how many queued rows one claim call inspects when
	// an earlier candidate conflicts. Zero means eight.
	MaxCandidates int
}

const defaultMaxInitCandidates = 8

// ClaimInitialization claims the next queued initialize operation assigned to
// workerID. The attempt lease is measured on the database clock, so skew
// between the node's clock and the control plane cannot lengthen or shorten
// the lease the control plane will check against.
func (p *PostgresInitJobs) ClaimInitialization(ctx context.Context, workerID string, lease time.Duration) (InitJob, error) {
	if p == nil || p.DB == nil {
		return InitJob{}, fmt.Errorf("%w: a database handle is required", ErrInvalidInput)
	}
	if err := ValidateWorkerID(workerID); err != nil {
		return InitJob{}, err
	}
	if lease <= 0 {
		return InitJob{}, fmt.Errorf("%w: lease duration %s must be positive", ErrInvalidInput, lease)
	}
	maxCandidates := p.MaxCandidates
	if maxCandidates <= 0 {
		maxCandidates = defaultMaxInitCandidates
	}

	rows, err := p.DB.QueryContext(ctx, `
		SELECT o.project_id, o.sandbox_id, o.id, s.workspace_bytes
		FROM sandbox_operations AS o
		JOIN sandboxes AS s ON s.project_id = o.project_id AND s.id = o.sandbox_id
		WHERE o.kind = 'initialize'
		  AND o.result IS NULL
		  AND o.attempt_version = 0
		  AND s.worker_id = $1
		  AND s.state IN ('creating', 'ready')
		  AND (s.hard_expires_at IS NULL OR s.hard_expires_at > clock_timestamp())
		  AND (s.idle_expires_at IS NULL OR s.idle_expires_at > clock_timestamp())
		  AND NOT EXISTS (
			SELECT 1 FROM sandbox_operations AS earlier
			WHERE earlier.project_id = o.project_id AND earlier.sandbox_id = o.sandbox_id
			  AND earlier.sequence < o.sequence AND earlier.result IS NULL
		  )
		ORDER BY o.project_id, o.sandbox_id, o.sequence
		LIMIT $2
	`, workerID, maxCandidates)
	if err != nil {
		return InitJob{}, fmt.Errorf("list initialization jobs for %s: %w", workerID, err)
	}
	type candidate struct {
		projectID, sandboxID, operationID string
		workspaceBytes                    int64
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.projectID, &c.sandboxID, &c.operationID, &c.workspaceBytes); err != nil {
			rows.Close()
			return InitJob{}, fmt.Errorf("read initialization job: %w", err)
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return InitJob{}, fmt.Errorf("list initialization jobs for %s: %w", workerID, err)
	}
	rows.Close()
	if len(candidates) == 0 {
		return InitJob{}, ErrNoInitJob
	}

	var serverTime time.Time
	if err := p.DB.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&serverTime); err != nil {
		return InitJob{}, fmt.Errorf("read database time: %w", err)
	}
	expiresAt := serverTime.Add(lease)

	for _, c := range candidates {
		version, err := postgres.ClaimOperation(ctx, p.DB, c.projectID, c.operationID, workerID, expiresAt)
		if errors.Is(err, postgres.ErrOperationLeaseConflict) {
			// A busy queue head, an expired sandbox or a concurrent claim took
			// this candidate; try the next queued row instead of failing.
			continue
		}
		if err != nil {
			return InitJob{}, fmt.Errorf("claim initialization %s: %w", c.operationID, err)
		}
		return InitJob{
			WorkerID:       workerID,
			ProjectID:      c.projectID,
			SandboxID:      c.sandboxID,
			OperationID:    c.operationID,
			AttemptVersion: version,
			WorkspaceBytes: c.workspaceBytes,
		}, nil
	}
	return InitJob{}, ErrNoInitJob
}

// CompleteInitialization records the terminal outcome for the claimed attempt.
// reason is diagnostic context for the caller's logs; the control plane's
// operation result stores the outcome only.
func (p *PostgresInitJobs) CompleteInitialization(ctx context.Context, job InitJob, outcome InitOutcome, reason string) error {
	if p == nil || p.DB == nil {
		return fmt.Errorf("%w: a database handle is required", ErrInvalidInput)
	}
	if err := job.validate(job.WorkerID); err != nil {
		return err
	}
	var result postgres.OperationResult
	switch outcome {
	case InitSucceeded:
		result = postgres.OperationSucceeded
	case InitFailed:
		result = postgres.OperationFailed
	default:
		return fmt.Errorf("%w: unknown initialization outcome %q", ErrInvalidInput, outcome)
	}
	if err := postgres.FinishManagedSandboxOperation(ctx, p.DB, job.ProjectID, job.OperationID, job.WorkerID, job.AttemptVersion, result); err != nil {
		return fmt.Errorf("record initialization result for %s: %w", job.OperationID, err)
	}
	return nil
}
