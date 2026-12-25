package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"

	"github.com/attention-group/execnook/internal/artifact"
	"github.com/attention-group/execnook/internal/upload"
)

func QueueExport(ctx context.Context, db *sql.DB, project, sandboxID, key string, request artifact.ExportRequest) (upload.Operation, error) {
	if err := request.Normalize(); err != nil {
		return upload.Operation{}, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return upload.Operation{}, err
	}
	defer tx.Rollback()
	var keyHash any
	if key != "" {
		digest, err := lockSandboxMutationKey(ctx, tx, project, key)
		if err != nil {
			return upload.Operation{}, err
		}
		keyHash = digest[:]
		var id, source, path, kind string
		err = tx.QueryRowContext(ctx, `
			SELECT e.id,o.sandbox_id,e.path,e.kind FROM export_requests e JOIN sandbox_operations o USING(project_id,id)
			WHERE e.project_id=$1 AND e.key_hash=$2
		`, project, keyHash).Scan(&id, &source, &path, &kind)
		switch {
		case err == nil:
			if source != sandboxID || path != request.Path || kind != request.Kind {
				return upload.Operation{}, ErrSandboxCreateKeyConflict
			}
			return getFileOperation(ctx, tx, project, id)
		case !errors.Is(err, sql.ErrNoRows):
			return upload.Operation{}, err
		}
		var used bool
		err = tx.QueryRowContext(ctx, `
			SELECT EXISTS(SELECT 1 FROM sandbox_create_keys WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS(SELECT 1 FROM sandbox_renew_keys WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS(SELECT 1 FROM execution_requests WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS(SELECT 1 FROM uploads WHERE project_id=$1 AND key_hash=$2)
		`, project, keyHash).Scan(&used)
		if err != nil {
			return upload.Operation{}, err
		}
		if used {
			return upload.Operation{}, ErrSandboxCreateKeyConflict
		}
	}
	var status string
	var expired bool
	err = tx.QueryRowContext(ctx, `
		SELECT state,COALESCE(LEAST(idle_expires_at,hard_expires_at)<=clock_timestamp(),false)
		FROM sandboxes WHERE project_id=$1 AND id=$2 FOR UPDATE
	`, project, sandboxID).Scan(&status, &expired)
	if err != nil {
		return upload.Operation{}, err
	}
	if expired {
		return upload.Operation{}, ErrSandboxExpired
	}
	if status != "ready" {
		return upload.Operation{}, ErrSandboxStateConflict
	}
	op := upload.Operation{ID: "op_" + rand.Text(), SandboxID: sandboxID, Kind: "export", Status: "queued"}
	if _, err := QueueOperationWithQuota(ctx, tx, project, sandboxID, op.ID, "export"); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return upload.Operation{}, ErrSandboxExpired
		}
		return upload.Operation{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO export_requests(project_id,id,artifact_id,path,kind,key_hash) VALUES($1,$2,$3,$4,$5,$6)
	`, project, op.ID, "art_"+rand.Text(), request.Path, request.Kind, keyHash); err != nil {
		return upload.Operation{}, err
	}
	return op, tx.Commit()
}

func GetArtifact(ctx context.Context, db *sql.DB, project, id string) (artifact.Metadata, error) {
	var result artifact.Metadata
	var expired bool
	err := db.QueryRowContext(ctx, `
		SELECT a.id,e.kind,o.sandbox_id,e.id,e.path,e.size_bytes,e.sha256,a.expires_at,e.object_key,
		       a.expires_at<=clock_timestamp()
		FROM artifacts a JOIN export_requests e ON (e.project_id,e.id)=(a.project_id,a.operation_id)
		JOIN sandbox_operations o ON (o.project_id,o.id)=(e.project_id,e.id)
		WHERE a.project_id=$1 AND a.id=$2
	`, project, id).Scan(&result.ID, &result.Kind, &result.SourceSandboxID, &result.SourceOperationID, &result.SourcePath,
		&result.SizeBytes, &result.SHA256, &result.ExpiresAt, &result.ObjectKey, &expired)
	if err == nil && expired {
		err = ErrSandboxExpired
	}
	return result, err
}

type FileActor struct {
	Kind string
	ID   string
}

func RecordArtifactDownload(ctx context.Context, db *sql.DB, project string, actor FileActor, requestID string, metadata artifact.Metadata, result OperationResult) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO file_audit_events (
			project_id,action,result,actor_kind,actor_id,sandbox_id,operation_id,artifact_id,request_id
		) VALUES ($1,'download',$2,$3,$4,$5,$6,$7,$8)
	`, project, result, actor.Kind, actor.ID, metadata.SourceSandboxID, metadata.SourceOperationID, metadata.ID, requestID)
	return err
}
