package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/attention-group/execnook/internal/artifact"
)

type ExportJob struct {
	ProjectID, SandboxID, ID, ArtifactID, Path, Kind string
	ObjectKey, SHA256                                string
	SizeBytes, Version                               int64
	Deadline                                         time.Time
}

func ClaimExportJob(ctx context.Context, db *sql.DB, worker string) (ExportJob, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return ExportJob{}, err
	}
	defer tx.Rollback()
	var job ExportJob
	err = tx.QueryRowContext(ctx, `
		SELECT e.project_id,o.sandbox_id,e.id,e.artifact_id,e.path,e.kind,
		       LEAST(s.hard_expires_at,clock_timestamp()+interval '2 minutes')
		FROM export_requests e JOIN sandbox_operations o USING(project_id,id)
		JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
		JOIN worker_nodes n ON n.id=s.worker_id
		WHERE s.worker_id=$1 AND n.lease_until>clock_timestamp() AND s.state='ready'
			AND o.result IS NULL AND o.attempt_version=0
			AND (s.hard_expires_at IS NULL OR s.hard_expires_at>clock_timestamp())
			AND (s.idle_expires_at IS NULL OR s.idle_expires_at>clock_timestamp())
			AND NOT EXISTS(SELECT 1 FROM sandbox_operations earlier
				WHERE (earlier.project_id,earlier.sandbox_id)=(o.project_id,o.sandbox_id)
				AND earlier.sequence<o.sequence AND earlier.result IS NULL)
		ORDER BY o.project_id,o.sandbox_id,o.sequence LIMIT 1 FOR UPDATE OF s SKIP LOCKED
	`, worker).Scan(&job.ProjectID, &job.SandboxID, &job.ID, &job.ArtifactID, &job.Path, &job.Kind, &job.Deadline)
	if err != nil {
		return ExportJob{}, err
	}
	job.Version, err = ClaimOperation(ctx, tx, job.ProjectID, job.ID, worker, job.Deadline.Add(90*time.Second))
	if errors.Is(err, ErrOperationLeaseConflict) {
		return ExportJob{}, sql.ErrNoRows
	}
	if err != nil {
		return ExportJob{}, err
	}
	return job, tx.Commit()
}

func ExpiredExportJob(ctx context.Context, db *sql.DB, worker string) (ExportJob, error) {
	var job ExportJob
	err := db.QueryRowContext(ctx, `
		SELECT e.project_id,o.sandbox_id,e.id,e.artifact_id,e.path,e.kind,a.version,
		       COALESCE(e.object_key,''),COALESCE(e.size_bytes,0),COALESCE(e.sha256,'')
		FROM export_requests e JOIN sandbox_operations o USING(project_id,id)
		JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
		JOIN worker_nodes n ON n.id=s.worker_id
		JOIN operation_attempts a ON (a.project_id,a.operation_id,a.version)=(o.project_id,o.id,o.attempt_version)
		WHERE s.worker_id=$1 AND a.worker_id=$1 AND n.lease_until>clock_timestamp()
			AND o.result IS NULL AND a.result IS NULL AND a.lease_expires_at<=clock_timestamp()
		ORDER BY a.lease_expires_at,o.project_id,o.id LIMIT 1
	`, worker).Scan(&job.ProjectID, &job.SandboxID, &job.ID, &job.ArtifactID, &job.Path, &job.Kind, &job.Version, &job.ObjectKey, &job.SizeBytes, &job.SHA256)
	return job, err
}

// lockExport serializes quota, object publication and sandbox cleanup.
func lockExport(ctx context.Context, tx *sql.Tx, job ExportJob, worker string, recovery bool) (string, sql.NullString, error) {
	var artifactID string
	var objectKey sql.NullString
	err := tx.QueryRowContext(ctx, `
		SELECT e.artifact_id,e.object_key
		FROM export_requests e JOIN sandbox_operations o USING(project_id,id)
		JOIN sandboxes s ON (s.project_id,s.id)=(o.project_id,o.sandbox_id)
		JOIN worker_nodes n ON n.id=s.worker_id
		JOIN operation_attempts a ON (a.project_id,a.operation_id,a.version)=(o.project_id,o.id,o.attempt_version)
		WHERE e.project_id=$1 AND e.id=$2 AND a.worker_id=$3 AND a.version=$4
			AND s.worker_id=$3 AND o.result IS NULL AND a.result IS NULL
			AND (NOT $5 OR n.lease_until>clock_timestamp())
			AND (a.lease_expires_at<=clock_timestamp())=$5
		FOR UPDATE OF s
	`, job.ProjectID, job.ID, worker, job.Version, recovery).Scan(&artifactID, &objectKey)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrOperationLeaseConflict
	}
	return artifactID, objectKey, err
}

// PrepareExportObject charges the exact bytes before any external upload and
// makes the immutable key and digest recoverable if the worker loses the reply.
func PrepareExportObject(ctx context.Context, db *sql.DB, job ExportJob, worker string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	id, old, err := lockExport(ctx, tx, job, worker, false)
	if err != nil {
		return err
	}
	if old.Valid {
		return ErrSandboxStateConflict
	}
	if job.SizeBytes > 0 {
		if err := ReserveProjectQuota(ctx, tx, job.ProjectID, uploadBytesQuota, id, job.SizeBytes); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE export_requests SET object_key=$3,size_bytes=$4,sha256=$5 WHERE project_id=$1 AND id=$2
	`, job.ProjectID, job.ID, job.ObjectKey, job.SizeBytes, job.SHA256); err != nil {
		return err
	}
	return tx.Commit()
}

// FinishExport records the result only after the worker has confirmed that
// its helper is absent and the prepared object is verified or absent.
func FinishExport(ctx context.Context, db *sql.DB, job ExportJob, worker string, result OperationResult, recovery bool) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	id, key, err := lockExport(ctx, tx, job, worker, recovery)
	if err != nil {
		return err
	}
	if result == OperationSucceeded && (!key.Valid || key.String != job.ObjectKey) {
		return ErrSandboxStateConflict
	}
	if err := finishOperation(ctx, tx, job.ProjectID, job.ID, worker, job.Version, result, recovery); err != nil {
		return err
	}
	if result == OperationSucceeded {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO artifacts(project_id,id,operation_id,expires_at) VALUES($1,$2,$3,clock_timestamp()+$4*interval '1 second')
		`, job.ProjectID, id, job.ID, int64(artifact.Retention/time.Second)); err != nil {
			return err
		}
	} else if key.Valid {
		if _, err := ReleaseProjectQuota(ctx, tx, job.ProjectID, uploadBytesQuota, id); err != nil {
			return err
		}
	}
	if _, err := ReleaseProjectQuota(ctx, tx, job.ProjectID, QueuedOperationQuota, job.ID); err != nil {
		return err
	}
	return tx.Commit()
}
