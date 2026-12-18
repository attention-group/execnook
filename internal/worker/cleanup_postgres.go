package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/attention-group/execnook/internal/postgres"
)

// PostgresCleanupJobs is the PostgreSQL-backed CleanupJobSource for a node
// with database access to the control plane's schema.
//
// Like the initialization source it does not re-implement any state
// transition. Discovery is one read-only query for cleanup operations assigned
// to this worker; the claim and the result go through the control plane's own
// ClaimOperation and FinishManagedSandboxOperation, so queue-head ordering,
// the attempt version, the deleting state requirement, cleanup_status
// (pending → running → complete/failed) and the release of the sandbox quota
// stay defined in one place.
type PostgresCleanupJobs struct {
	DB *sql.DB
	// MaxCandidates bounds how many queued rows one claim call inspects when
	// an earlier candidate conflicts. Zero means eight.
	MaxCandidates int
}

const defaultMaxCleanupCandidates = 8

// ClaimCleanup claims the next queued cleanup operation assigned to workerID.
// The attempt lease is measured on the database clock, so skew between the
// node's clock and the control plane cannot lengthen or shorten the lease the
// control plane will check against.
func (p *PostgresCleanupJobs) ClaimCleanup(ctx context.Context, workerID string, lease time.Duration) (CleanupJob, error) {
	if p == nil || p.DB == nil {
		return CleanupJob{}, fmt.Errorf("%w: a database handle is required", ErrInvalidInput)
	}
	if err := ValidateWorkerID(workerID); err != nil {
		return CleanupJob{}, err
	}
	if lease <= 0 {
		return CleanupJob{}, fmt.Errorf("%w: lease duration %s must be positive", ErrInvalidInput, lease)
	}
	maxCandidates := p.MaxCandidates
	if maxCandidates <= 0 {
		maxCandidates = defaultMaxCleanupCandidates
	}

	// A cleanup is only a candidate when the sandbox is already in deleting
	// state, which is what QueueOperation requires before it inserts a cleanup
	// row in the first place. The queue-head check is repeated here so an
	// unfinished operation ahead of the cleanup keeps it out of the list, and
	// ClaimOperation checks it again under the sandbox lock.
	rows, err := p.DB.QueryContext(ctx, `
		SELECT o.project_id, o.sandbox_id, o.id
		FROM sandbox_operations AS o
		JOIN sandboxes AS s ON s.project_id = o.project_id AND s.id = o.sandbox_id
		WHERE o.kind = 'cleanup'
		  AND o.result IS NULL
		  AND o.attempt_version = 0
		  AND s.worker_id = $1
		  AND s.state = 'deleting'
		  AND NOT EXISTS (
			SELECT 1 FROM sandbox_operations AS earlier
			WHERE earlier.project_id = o.project_id AND earlier.sandbox_id = o.sandbox_id
			  AND earlier.sequence < o.sequence AND earlier.result IS NULL
		  )
		ORDER BY o.project_id, o.sandbox_id, o.sequence
		LIMIT $2
	`, workerID, maxCandidates)
	if err != nil {
		return CleanupJob{}, fmt.Errorf("list cleanup jobs for %s: %w", workerID, err)
	}
	type candidate struct {
		projectID, sandboxID, operationID string
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.projectID, &c.sandboxID, &c.operationID); err != nil {
			rows.Close()
			return CleanupJob{}, fmt.Errorf("read cleanup job: %w", err)
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return CleanupJob{}, fmt.Errorf("list cleanup jobs for %s: %w", workerID, err)
	}
	rows.Close()
	if len(candidates) == 0 {
		return CleanupJob{}, ErrNoCleanupJob
	}

	var serverTime time.Time
	if err := p.DB.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&serverTime); err != nil {
		return CleanupJob{}, fmt.Errorf("read database time: %w", err)
	}
	expiresAt := serverTime.Add(lease)

	for _, c := range candidates {
		version, err := postgres.ClaimOperation(ctx, p.DB, c.projectID, c.operationID, workerID, expiresAt)
		if errors.Is(err, postgres.ErrOperationLeaseConflict) {
			// A concurrent claim or a state change took this candidate; try the
			// next queued row instead of failing the pass.
			continue
		}
		if err != nil {
			return CleanupJob{}, fmt.Errorf("claim cleanup %s: %w", c.operationID, err)
		}
		return CleanupJob{
			WorkerID:       workerID,
			ProjectID:      c.projectID,
			SandboxID:      c.sandboxID,
			OperationID:    c.operationID,
			AttemptVersion: version,
		}, nil
	}
	return CleanupJob{}, ErrNoCleanupJob
}

// CompleteCleanup records the terminal outcome for the claimed attempt. reason
// is diagnostic context for the caller's logs; the control plane's operation
// result stores the outcome only.
func (p *PostgresCleanupJobs) CompleteCleanup(ctx context.Context, job CleanupJob, outcome CleanupOutcome, reason string) error {
	if p == nil || p.DB == nil {
		return fmt.Errorf("%w: a database handle is required", ErrInvalidInput)
	}
	if err := job.validate(job.WorkerID); err != nil {
		return err
	}
	var result postgres.OperationResult
	switch outcome {
	case CleanupSucceeded:
		result = postgres.OperationSucceeded
	case CleanupFailed:
		result = postgres.OperationFailed
	default:
		return fmt.Errorf("%w: unknown cleanup outcome %q", ErrInvalidInput, outcome)
	}
	if err := postgres.FinishManagedSandboxOperation(ctx, p.DB, job.ProjectID, job.OperationID, job.WorkerID, job.AttemptVersion, result); err != nil {
		return fmt.Errorf("record cleanup result for %s: %w", job.OperationID, err)
	}
	return nil
}
