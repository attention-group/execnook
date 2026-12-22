package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/attention-group/execnook/internal/execution"
)

// ExecutionJob carries the accepted command and immutable runtime settings.
type ExecutionJob struct {
	ProjectID, SandboxID, ID, Image            string
	Version, CPUMillis, MemoryBytes, PidsLimit int64
	Deadline                                   time.Time
	Command                                    execution.Request
}

// ClaimExecutionJob claims a ready sandbox's queue head assigned to this node.
func ClaimExecutionJob(ctx context.Context, db *sql.DB, worker string) (ExecutionJob, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return ExecutionJob{}, err
	}
	defer tx.Rollback()
	var job ExecutionJob
	var input []byte
	err = tx.QueryRowContext(ctx, `
		SELECT o.project_id,o.sandbox_id,o.id,t.image_ref,s.cpu_millicores,s.memory_bytes,s.pids_limit,
		       LEAST(e.deadline,s.hard_expires_at),e.input
		FROM execution_requests e JOIN sandbox_operations o USING(project_id,id)
		JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
		JOIN template_versions t ON (t.project_id,t.id)=(s.project_id,s.template_version_id)
		JOIN worker_nodes n ON n.id=s.worker_id
		WHERE s.worker_id=$1 AND n.lease_until>clock_timestamp() AND s.state='ready'
			AND o.result IS NULL AND o.attempt_version=0 AND e.deadline>clock_timestamp()
			AND (s.hard_expires_at IS NULL OR s.hard_expires_at>clock_timestamp())
			AND (s.idle_expires_at IS NULL OR s.idle_expires_at>clock_timestamp())
			AND NOT EXISTS (
				SELECT 1 FROM sandbox_operations earlier
				WHERE (earlier.project_id,earlier.sandbox_id)=(o.project_id,o.sandbox_id)
					AND earlier.sequence<o.sequence AND earlier.result IS NULL
			)
		ORDER BY e.deadline,o.project_id,o.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED
	`, worker).Scan(&job.ProjectID, &job.SandboxID, &job.ID, &job.Image, &job.CPUMillis, &job.MemoryBytes, &job.PidsLimit, &job.Deadline, &input)
	if err != nil {
		return ExecutionJob{}, err
	}
	if err := json.Unmarshal(input, &job.Command); err != nil {
		return ExecutionJob{}, err
	}
	job.Version, err = ClaimOperation(ctx, tx, job.ProjectID, job.ID, worker, job.Deadline.Add(90*time.Second))
	if errors.Is(err, ErrOperationLeaseConflict) {
		return ExecutionJob{}, sql.ErrNoRows
	}
	if err != nil {
		return ExecutionJob{}, err
	}
	return job, tx.Commit()
}

// ExpiredExecutionJob returns an abandoned attempt still assigned to this node.
func ExpiredExecutionJob(ctx context.Context, db *sql.DB, worker string) (ExecutionJob, error) {
	var job ExecutionJob
	err := db.QueryRowContext(ctx, `
		SELECT o.project_id,o.sandbox_id,o.id,a.version,LEAST(e.deadline,s.hard_expires_at)
		FROM execution_requests e JOIN sandbox_operations o USING(project_id,id)
		JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
		JOIN operation_attempts a ON (a.project_id,a.operation_id,a.version)=(o.project_id,o.id,o.attempt_version)
		JOIN worker_nodes n ON n.id=s.worker_id
		WHERE s.worker_id=$1 AND n.lease_until>clock_timestamp() AND a.worker_id=$1
			AND o.result IS NULL AND a.result IS NULL AND a.lease_expires_at<=clock_timestamp()
		ORDER BY a.lease_expires_at,o.project_id,o.id LIMIT 1
	`, worker).Scan(&job.ProjectID, &job.SandboxID, &job.ID, &job.Version, &job.Deadline)
	return job, err
}
