package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/sandbox"
	"github.com/lib/pq"
)

// SubmitExecution records the validated command, deadline and FIFO operation atomically.
func SubmitExecution(ctx context.Context, db *sql.DB, projectID, sandboxID, key string, request execution.Request) (string, error) {
	if err := request.Normalize(); err != nil {
		return "", err
	}
	input, err := json.Marshal(request)
	if err != nil {
		return "", err
	}
	var randomID [16]byte
	if _, err := rand.Read(randomID[:]); err != nil {
		return "", err
	}
	id := "exe_" + hex.EncodeToString(randomID[:])
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	var keyHash, requestHash any
	if key != "" {
		digest, err := lockSandboxMutationKey(ctx, tx, projectID, key)
		if err != nil {
			return "", err
		}
		keyHash = digest[:]
		hash := sha256.Sum256(input)
		requestHash = hash[:]
		var existingID, existingSandbox string
		var existingHash []byte
		err = tx.QueryRowContext(ctx, `
			SELECT e.id, o.sandbox_id, e.request_hash
			FROM execution_requests e JOIN sandbox_operations o USING (project_id, id)
			WHERE e.project_id=$1 AND e.key_hash=$2
		`, projectID, keyHash).Scan(&existingID, &existingSandbox, &existingHash)
		switch {
		case err == nil:
			if existingSandbox != sandboxID || !bytes.Equal(existingHash, hash[:]) {
				return "", ErrSandboxCreateKeyConflict
			}
			return existingID, nil
		case !errors.Is(err, sql.ErrNoRows):
			return "", err
		}
		var used bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM sandbox_create_keys WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS (SELECT 1 FROM sandbox_renew_keys WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS (SELECT 1 FROM uploads WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS (SELECT 1 FROM export_requests WHERE project_id=$1 AND key_hash=$2)
		`, projectID, keyHash).Scan(&used); err != nil {
			return "", err
		}
		if used {
			return "", ErrSandboxCreateKeyConflict
		}
	}

	var state sandbox.State
	var expires sql.NullTime
	var maxTimeout int64
	var env pq.StringArray
	if err := tx.QueryRowContext(ctx, `
		SELECT s.state, LEAST(s.idle_expires_at,s.hard_expires_at),
		    v.execution_timeout_seconds, v.execution_env_allowlist
		FROM sandboxes s JOIN template_versions v ON (v.project_id,v.id)=(s.project_id,s.template_version_id)
		WHERE s.project_id=$1 AND s.id=$2 FOR UPDATE OF s
	`, projectID, sandboxID).Scan(&state, &expires, &maxTimeout, &env); err != nil {
		return "", err
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return "", err
	}
	if expires.Valid && !expires.Time.After(now) {
		return "", ErrSandboxExpired
	}
	if state != sandbox.Ready {
		return "", ErrSandboxStateConflict
	}
	timeout := request.TimeoutSeconds
	if timeout == 0 {
		timeout = maxTimeout
	}
	if timeout > maxTimeout {
		return "", &execution.InputError{Field: "timeout_seconds", Message: "The timeout exceeds the template limit."}
	}
	for key := range request.Env {
		if !slices.Contains(env, key) {
			return "", &execution.InputError{Field: "env." + key, Message: "The template does not allow this variable."}
		}
	}
	deadline := now.Add(time.Duration(timeout) * time.Second)
	if expires.Valid && expires.Time.Before(deadline) {
		deadline = expires.Time
	}
	if _, err := QueueOperationWithQuota(ctx, tx, projectID, sandboxID, id, "execute"); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", ErrSandboxExpired
		}
		return "", err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO execution_requests (project_id,id,input,timeout_seconds,deadline,key_hash,request_hash)
		VALUES ($1,$2,$3::jsonb,$4,$5,$6,$7)
	`, projectID, id, string(input), timeout, deadline, keyHash, requestHash); err != nil {
		return "", err
	}
	return id, tx.Commit()
}
