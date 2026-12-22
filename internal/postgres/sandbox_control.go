package postgres

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/attention-group/execnook/internal/sandbox"
)

const (
	DefaultSandboxTTLSeconds int64 = 30 * 60
	MaxSandboxTTLSeconds     int64 = 8 * 60 * 60
	SandboxQuota                   = "sandboxes"
)

var ErrNoWorkerCapacity = errors.New("no healthy worker has sufficient capacity")

// ManagedSandbox is the project-scoped view returned by the control plane.
type ManagedSandbox struct {
	ID                string        `json:"id"`
	TemplateVersionID string        `json:"template_version_id"`
	Status            sandbox.State `json:"status"`
	ExpiresAt         time.Time     `json:"expires_at"`
	CleanupStatus     string        `json:"cleanup_status"`
}

const sandboxView = "id, template_version_id, state, COALESCE(idle_expires_at, hard_expires_at, created_at), cleanup_status"

type sandboxScanner interface {
	Scan(...any) error
}

func readManagedSandbox(row sandboxScanner) (ManagedSandbox, error) {
	var result ManagedSandbox
	err := row.Scan(&result.ID, &result.TemplateVersionID, &result.Status, &result.ExpiresAt, &result.CleanupStatus)
	return result, err
}

func GetManagedSandbox(ctx context.Context, db sandboxStateQuerier, projectID, id string) (ManagedSandbox, error) {
	return readManagedSandbox(db.QueryRowContext(ctx, "SELECT "+sandboxView+" FROM sandboxes WHERE project_id=$1 AND id=$2", projectID, id))
}

func ListManagedSandboxes(ctx context.Context, db *sql.DB, projectID, after string, limit int) ([]ManagedSandbox, error) {
	rows, err := db.QueryContext(ctx, "SELECT "+sandboxView+" FROM sandboxes WHERE project_id=$1 AND id>$2 ORDER BY id LIMIT $3", projectID, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]ManagedSandbox, 0)
	for rows.Next() {
		view, err := readManagedSandbox(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, view)
	}
	return result, rows.Err()
}

// CreateManagedSandbox binds a new sandbox, quota reservations, the initialization
// operation and its optional idempotency key in one database transaction.
func CreateManagedSandbox(ctx context.Context, db *sql.DB, projectID, key, templateID string, ttlSeconds int64) (ManagedSandbox, error) {
	if ttlSeconds < 1 || ttlSeconds > MaxSandboxTTLSeconds {
		return ManagedSandbox{}, ErrInvalidSandboxTTL
	}
	var rawID [16]byte
	if _, err := rand.Read(rawID[:]); err != nil {
		return ManagedSandbox{}, err
	}
	id := "sbx_" + hex.EncodeToString(rawID[:])
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ManagedSandbox{}, err
	}
	defer tx.Rollback()
	if key != "" {
		digest, err := lockSandboxMutationKey(ctx, tx, projectID, key)
		if err != nil {
			return ManagedSandbox{}, err
		}
		var usedForRenewal bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM sandbox_renew_keys WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS (SELECT 1 FROM execution_requests WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS (SELECT 1 FROM uploads WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS (SELECT 1 FROM export_requests WHERE project_id=$1 AND key_hash=$2)
		`, projectID, digest[:]).Scan(&usedForRenewal); err != nil {
			return ManagedSandbox{}, err
		}
		if usedForRenewal {
			return ManagedSandbox{}, ErrSandboxCreateKeyConflict
		}
		hash := sha256.Sum256([]byte(strconv.Quote(templateID) + ":" + strconv.FormatInt(ttlSeconds, 10)))
		existing, claimed, err := ClaimSandboxCreateKey(ctx, tx, projectID, key, hash, id)
		if err != nil {
			return ManagedSandbox{}, err
		}
		if !claimed {
			return GetManagedSandbox(ctx, tx, projectID, existing)
		}
	}
	var resources templateResources
	if err := tx.QueryRowContext(ctx, `
		SELECT cpu_millicores, memory_bytes, workspace_bytes, pids_limit
		FROM template_versions WHERE project_id=$1 AND id=$2 AND name IS NOT NULL AND approval_state='approved' FOR SHARE
	`, projectID, templateID).Scan(&resources.cpu, &resources.memory, &resources.workspace, &resources.pids); err != nil {
		return ManagedSandbox{}, err
	}
	worker, err := reserveSandboxWorker(ctx, tx, resources)
	if err != nil {
		return ManagedSandbox{}, err
	}
	if err := ReserveProjectQuota(ctx, tx, projectID, SandboxQuota, id, 1); err != nil {
		return ManagedSandbox{}, err
	}
	view, err := readManagedSandbox(tx.QueryRowContext(ctx, `
		INSERT INTO sandboxes (project_id, id, template_version_id, worker_id, cpu_millicores, memory_bytes, workspace_bytes,
			pids_limit, hard_expires_at, idle_ttl_seconds)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,statement_timestamp() + $9 * interval '1 second',$10)
		RETURNING `+sandboxView, projectID, id, templateID, worker, resources.cpu, resources.memory,
		resources.workspace, resources.pids, MaxSandboxTTLSeconds, ttlSeconds))
	if err != nil {
		return ManagedSandbox{}, err
	}
	if _, err := QueueOperationWithQuota(ctx, tx, projectID, id, id+"-init", "initialize"); err != nil {
		return ManagedSandbox{}, err
	}
	return view, tx.Commit()
}

type templateResources struct {
	cpu, pids         int
	memory, workspace int64
}

func reserveSandboxWorker(ctx context.Context, tx *sql.Tx, resources templateResources) (string, error) {
	var after string
	for {
		var id string
		err := tx.QueryRowContext(ctx, `
			SELECT id FROM worker_nodes
			WHERE id > $1 AND accepting AND NOT draining AND lease_until > clock_timestamp()
				AND cpu_millicores >= $2 AND memory_bytes >= $3 AND workspace_bytes >= $4 AND pids_limit >= $5
			ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
		`, after, resources.cpu, resources.memory, resources.workspace, resources.pids).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return "", ErrNoWorkerCapacity
		}
		if err != nil {
			return "", err
		}
		// Use a new statement after acquiring the worker lock: the prior allocator
		// might have committed its sandbox after the selection snapshot was taken.
		var fits bool
		err = tx.QueryRowContext(ctx, `
			SELECT accepting AND NOT draining AND lease_until > clock_timestamp() AND
			    n.cpu_millicores - COALESCE(sum(s.cpu_millicores),0) >= $2 AND
			    n.memory_bytes - COALESCE(sum(s.memory_bytes),0) >= $3 AND
			    n.workspace_bytes - COALESCE(sum(s.workspace_bytes),0) >= $4 AND
			    n.pids_limit - COALESCE(sum(s.pids_limit),0) >= $5
			FROM worker_nodes n LEFT JOIN sandboxes s ON s.worker_id=n.id AND s.state <> 'deleted'
			WHERE n.id=$1 GROUP BY n.id
		`, id, resources.cpu, resources.memory, resources.workspace, resources.pids).Scan(&fits)
		if err != nil || fits {
			return id, err
		}
		after = id
	}
}

func RenewManagedSandbox(ctx context.Context, db *sql.DB, projectID, id, key string, seconds int64) (ManagedSandbox, error) {
	if seconds < 1 || seconds > MaxSandboxTTLSeconds {
		return ManagedSandbox{}, ErrInvalidSandboxTTL
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ManagedSandbox{}, err
	}
	defer tx.Rollback()
	var digest [sha256.Size]byte
	if key != "" {
		digest, err = lockSandboxMutationKey(ctx, tx, projectID, key)
		if err != nil {
			return ManagedSandbox{}, err
		}
		var usedForCreate bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM sandbox_create_keys WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS (SELECT 1 FROM execution_requests WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS (SELECT 1 FROM uploads WHERE project_id=$1 AND key_hash=$2)
			    OR EXISTS (SELECT 1 FROM export_requests WHERE project_id=$1 AND key_hash=$2)
		`, projectID, digest[:]).Scan(&usedForCreate); err != nil {
			return ManagedSandbox{}, err
		}
		if usedForCreate {
			return ManagedSandbox{}, ErrSandboxCreateKeyConflict
		}
		var recordedID string
		var recordedTTL int64
		var raw []byte
		err = tx.QueryRowContext(ctx, `
			SELECT sandbox_id, ttl_seconds, response FROM sandbox_renew_keys WHERE project_id=$1 AND key_hash=$2
		`, projectID, digest[:]).Scan(&recordedID, &recordedTTL, &raw)
		switch {
		case err == nil:
			if recordedID != id || recordedTTL != seconds {
				return ManagedSandbox{}, ErrSandboxCreateKeyConflict
			}
			var response ManagedSandbox
			err := json.Unmarshal(raw, &response)
			return response, err
		case !errors.Is(err, sql.ErrNoRows):
			return ManagedSandbox{}, err
		}
	}
	if _, err := RenewSandbox(ctx, tx, projectID, id, time.Duration(seconds)*time.Second); err != nil {
		return ManagedSandbox{}, err
	}
	view, err := GetManagedSandbox(ctx, tx, projectID, id)
	if err != nil {
		return ManagedSandbox{}, err
	}
	if key != "" {
		response, err := json.Marshal(view)
		if err != nil {
			return ManagedSandbox{}, err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO sandbox_renew_keys (project_id, key_hash, sandbox_id, ttl_seconds, response)
			VALUES ($1,$2,$3,$4,$5::jsonb)
		`, projectID, digest[:], id, seconds, string(response)); err != nil {
			return ManagedSandbox{}, err
		}
	}
	return view, tx.Commit()
}

// Mutations use the project-scoped key namespace. A database lock
// serializes checks and writes across API instances and releases on rollback.
func lockSandboxMutationKey(ctx context.Context, tx *sql.Tx, projectID, key string) ([sha256.Size]byte, error) {
	digest := sha256.Sum256([]byte(key))
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1::text, 9188623))", projectID+":"+hex.EncodeToString(digest[:]))
	return digest, err
}
