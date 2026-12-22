package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// ImportJob is the immutable staging record for a claimed workspace import.
type ImportJob struct {
	ProjectID, SandboxID, ID string
	Path, Kind, Key, SHA256  string
	SizeBytes, Version       int64
	LeaseUntil               time.Time
	RunFor                   time.Duration
}

const importJobSelect = `
	SELECT o.project_id,o.sandbox_id,o.id,u.path,u.kind,u.object_key,u.sha256,u.size_bytes,s.hard_expires_at
	FROM sandbox_operations o
	JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
	JOIN uploads u ON (u.project_id,u.operation_id)=(o.project_id,o.id)
	JOIN worker_nodes n ON n.id=s.worker_id
`

// ClaimImportJob selects and claims an import without advancing past a sandbox queue head.
// A worker with an expired registration cannot acquire an attempt.
func ClaimImportJob(ctx context.Context, db *sql.DB, worker string, lease time.Duration) (ImportJob, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return ImportJob{}, err
	}
	defer tx.Rollback()
	var job ImportJob
	var hardDeadline sql.NullTime
	err = tx.QueryRowContext(ctx, importJobSelect+`
		WHERE s.worker_id=$1 AND n.lease_until>clock_timestamp() AND s.state='ready'
			AND o.kind='import' AND o.result IS NULL AND o.attempt_version=0
			AND (s.idle_expires_at IS NULL OR s.idle_expires_at>clock_timestamp())
			AND (s.hard_expires_at IS NULL OR s.hard_expires_at>clock_timestamp())
			AND NOT EXISTS (
				SELECT 1 FROM sandbox_operations earlier
				WHERE (earlier.project_id,earlier.sandbox_id)=(o.project_id,o.sandbox_id)
					AND earlier.result IS NULL AND earlier.sequence<o.sequence
			)
		ORDER BY u.expires_at,o.project_id,o.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED
	`, worker).Scan(&job.ProjectID, &job.SandboxID, &job.ID, &job.Path, &job.Kind, &job.Key, &job.SHA256, &job.SizeBytes, &hardDeadline)
	if err != nil {
		return ImportJob{}, err
	}
	if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&job.LeaseUntil); err != nil {
		return ImportJob{}, err
	}
	job.RunFor = lease / 2
	if hardDeadline.Valid {
		job.RunFor = min(job.RunFor, hardDeadline.Time.Sub(job.LeaseUntil))
	}
	job.LeaseUntil = job.LeaseUntil.Add(lease)
	job.Version, err = ClaimOperation(ctx, tx, job.ProjectID, job.ID, worker, job.LeaseUntil)
	if errors.Is(err, ErrOperationLeaseConflict) {
		return ImportJob{}, sql.ErrNoRows
	}
	if err != nil {
		return ImportJob{}, err
	}
	return job, tx.Commit()
}

// ExpiredImportJob returns one abandoned attempt still assigned to this node.
func ExpiredImportJob(ctx context.Context, db *sql.DB, worker string) (ImportJob, error) {
	var job ImportJob
	err := db.QueryRowContext(ctx, `
		SELECT o.project_id,o.sandbox_id,o.id,u.path,u.kind,u.object_key,u.sha256,u.size_bytes,a.version,a.lease_expires_at
		FROM sandbox_operations o
		JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
		JOIN uploads u ON (u.project_id,u.operation_id)=(o.project_id,o.id)
		JOIN operation_attempts a ON (a.project_id,a.operation_id,a.version)=(o.project_id,o.id,o.attempt_version)
		JOIN worker_nodes n ON n.id=s.worker_id
		WHERE s.worker_id=$1 AND n.lease_until>clock_timestamp() AND a.worker_id=$1
			AND o.kind='import' AND o.result IS NULL AND a.result IS NULL
			AND a.lease_expires_at<=clock_timestamp()
		ORDER BY a.lease_expires_at,o.project_id,o.id LIMIT 1
	`, worker).Scan(&job.ProjectID, &job.SandboxID, &job.ID, &job.Path, &job.Kind, &job.Key, &job.SHA256, &job.SizeBytes, &job.Version, &job.LeaseUntil)
	return job, err
}
