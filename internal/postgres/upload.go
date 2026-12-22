package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	"github.com/attention-group/execnook/internal/sandbox"
	"github.com/attention-group/execnook/internal/upload"
)

const uploadBytesQuota = "object_bytes"

var ErrUploadTooLarge = errors.New("upload exceeds sandbox workspace capacity")

// ReserveUpload charges staging bytes and a future queue slot before accepting content.
func ReserveUpload(ctx context.Context, db *sql.DB, projectID, sandboxID, key string, request upload.Request) (upload.Session, error) {
	if err := request.Normalize(); err != nil {
		return upload.Session{}, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return upload.Session{}, err
	}
	defer tx.Rollback()

	var keyHash any
	if key != "" {
		digest, err := lockSandboxMutationKey(ctx, tx, projectID, key)
		if err != nil {
			return upload.Session{}, err
		}
		keyHash = digest[:]
		var previous upload.Session
		var saved upload.Request
		var savedSandbox string
		err = tx.QueryRowContext(ctx, `
			SELECT id, CASE WHEN status <> 'completed' AND expires_at <= clock_timestamp() THEN 'expired' ELSE status END,
				expires_at, sandbox_id, path, kind, size_bytes, sha256
			FROM uploads WHERE project_id=$1 AND key_hash=$2
		`, projectID, keyHash).Scan(&previous.ID, &previous.Status, &previous.ExpiresAt,
			&savedSandbox, &saved.Path, &saved.Kind, &saved.SizeBytes, &saved.SHA256)
		switch {
		case err == nil:
			if savedSandbox != sandboxID || saved != request {
				return upload.Session{}, ErrSandboxCreateKeyConflict
			}
			return previous, nil
		case !errors.Is(err, sql.ErrNoRows):
			return upload.Session{}, err
		}
		var used bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM sandbox_create_keys WHERE project_id=$1 AND key_hash=$2)
				OR EXISTS (SELECT 1 FROM sandbox_renew_keys WHERE project_id=$1 AND key_hash=$2)
				OR EXISTS (SELECT 1 FROM execution_requests WHERE project_id=$1 AND key_hash=$2)
				OR EXISTS (SELECT 1 FROM export_requests WHERE project_id=$1 AND key_hash=$2)
		`, projectID, keyHash).Scan(&used); err != nil {
			return upload.Session{}, err
		}
		if used {
			return upload.Session{}, ErrSandboxCreateKeyConflict
		}
	}

	var state sandbox.State
	var deadline sql.NullTime
	var workspaceBytes int64
	err = tx.QueryRowContext(ctx, `
		SELECT state, LEAST(idle_expires_at,hard_expires_at), workspace_bytes
		FROM sandboxes WHERE project_id=$1 AND id=$2 FOR UPDATE
	`, projectID, sandboxID).Scan(&state, &deadline, &workspaceBytes)
	if err != nil {
		return upload.Session{}, err
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return upload.Session{}, err
	}
	if deadline.Valid && !deadline.Time.After(now) {
		return upload.Session{}, ErrSandboxExpired
	}
	if state != sandbox.Ready {
		return upload.Session{}, ErrSandboxStateConflict
	}
	if request.SizeBytes > workspaceBytes {
		return upload.Session{}, ErrUploadTooLarge
	}

	var randomID [16]byte
	if _, err := rand.Read(randomID[:]); err != nil {
		return upload.Session{}, err
	}
	session := upload.Session{ID: "upl_" + hex.EncodeToString(randomID[:]), Status: "reserved", ExpiresAt: now.Add(upload.ReservationTTL)}
	if deadline.Valid && deadline.Time.Before(session.ExpiresAt) {
		session.ExpiresAt = deadline.Time
	}
	if request.SizeBytes > 0 {
		if err := ReserveProjectQuota(ctx, tx, projectID, uploadBytesQuota, session.ID, request.SizeBytes); err != nil {
			return upload.Session{}, err
		}
	}
	if err := ReserveProjectQuota(ctx, tx, projectID, QueuedOperationQuota, session.ID, 1); err != nil {
		return upload.Session{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO uploads (project_id,sandbox_id,id,path,kind,size_bytes,sha256,expires_at,key_hash)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
	`, projectID, sandboxID, session.ID, request.Path, request.Kind, request.SizeBytes, request.SHA256, session.ExpiresAt, keyHash); err != nil {
		return upload.Session{}, err
	}
	return session, tx.Commit()
}

// ExpireUploadReservations releases reservations for sessions that have not received content.
func ExpireUploadReservations(ctx context.Context, db *sql.DB, limit int) error {
	for range limit {
		expired, err := expireUploadReservation(ctx, db)
		if err != nil || !expired {
			return err
		}
	}
	return nil
}

func expireUploadReservation(ctx context.Context, db *sql.DB) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var projectID, id string
	err = tx.QueryRowContext(ctx, `
		UPDATE uploads SET status='expired' WHERE (project_id,id) = (
			SELECT project_id,id FROM uploads
			WHERE status='reserved' AND object_key IS NULL AND expires_at <= statement_timestamp()
			ORDER BY expires_at, project_id, id LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		RETURNING project_id,id
	`).Scan(&projectID, &id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, resource := range []string{uploadBytesQuota, QueuedOperationQuota} {
		if _, err := ReleaseProjectQuota(ctx, tx, projectID, resource, id); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}
