package postgres

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

var (
	ErrWorkerCredential      = errors.New("worker credential is invalid")
	ErrWorkerCredentialScope = errors.New("worker credential is bound to another node")
	ErrWorkerSessionConflict = errors.New("worker session or report sequence conflicts")
	ErrWorkerLeaseExpired    = errors.New("worker lease expired")
)

const (
	workerHeartbeatSeconds = 15
	workerLeaseDuration    = 45 * time.Second
)

type WorkerCapacity struct {
	CPUMillicores  int64
	MemoryBytes    int64
	WorkspaceBytes int64
	PIDsLimit      int64
}

type WorkerLease struct {
	WorkerID                 string
	SessionID                string
	ServerTime               time.Time
	LeaseExpiresAt           time.Time
	HeartbeatIntervalSeconds int
	LastSequence             int64
	AcceptingNewSandboxes    bool
	Draining                 bool
}

type workerRow struct {
	diskID     string
	instanceID string
	sessionID  string
	leaseUntil time.Time
	health     string
	sequence   int64
	accepting  bool
	draining   bool
	capacity   WorkerCapacity
}

// RegisterWorker issues a new fenced lease or returns the existing lease for an
// idempotent retry. The credential and node row are checked in the transaction.
func RegisterWorker(ctx context.Context, db *sql.DB, workerID, credential, diskID, instanceID string) (WorkerLease, bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return WorkerLease{}, false, err
	}
	defer tx.Rollback()
	expiresAt, err := authorizeWorkerCredential(ctx, tx, workerID, credential)
	if err != nil {
		return WorkerLease{}, false, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO worker_nodes (id, disk_id, lease_until, cpu_millicores, memory_bytes, workspace_bytes, pids_limit)
		VALUES ($1,$2,clock_timestamp(),0,0,0,0) ON CONFLICT (id) DO NOTHING
	`, workerID, diskID); err != nil {
		return WorkerLease{}, false, err
	}
	row, now, err := lockWorker(ctx, tx, workerID)
	if err != nil {
		return WorkerLease{}, false, err
	}
	if !now.Before(expiresAt) {
		return WorkerLease{}, false, ErrWorkerCredential
	}
	if row.diskID != diskID {
		return WorkerLease{}, false, ErrWorkerSessionConflict
	}
	if row.sessionID != "" && now.Before(row.leaseUntil) {
		if row.instanceID != instanceID {
			return WorkerLease{}, false, ErrWorkerSessionConflict
		}
		return row.lease(workerID, now), false, tx.Commit()
	}

	// Retain the accepted instance IDs so a superseded process cannot obtain
	// another session by replaying registration after a later lease expires.
	claim, err := tx.ExecContext(ctx, `
		INSERT INTO worker_instances (worker_id, instance_id) VALUES ($1,$2)
		ON CONFLICT (worker_id, instance_id) DO NOTHING
	`, workerID, instanceID)
	if err != nil {
		return WorkerLease{}, false, err
	}
	n, err := claim.RowsAffected()
	if err != nil {
		return WorkerLease{}, false, err
	}
	if n != 1 {
		return WorkerLease{}, false, ErrWorkerSessionConflict
	}
	session, err := newWorkerSessionID()
	if err != nil {
		return WorkerLease{}, false, err
	}
	row.sessionID = session
	row.leaseUntil = now.Add(workerLeaseDuration)
	row.sequence = 0
	row.accepting = false
	if _, err := tx.ExecContext(ctx, `
		UPDATE worker_nodes SET instance_id=$2, session_id=$3, lease_until=$4, accepting=false, health='reconciling',
			last_sequence=0, cpu_millicores=0, memory_bytes=0, workspace_bytes=0, pids_limit=0
		WHERE id=$1
	`, workerID, instanceID, session, row.leaseUntil); err != nil {
		return WorkerLease{}, false, err
	}
	return row.lease(workerID, now), true, tx.Commit()
}

// ReportWorkerHeartbeat applies one full report under the node row lock. The
// effective drain is owned by the control plane and never updated by reports.
func ReportWorkerHeartbeat(ctx context.Context, db *sql.DB, workerID, credential, sessionID string, sequence int64, health string, capacity WorkerCapacity) (WorkerLease, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return WorkerLease{}, err
	}
	defer tx.Rollback()
	expiresAt, err := authorizeWorkerCredential(ctx, tx, workerID, credential)
	if err != nil {
		return WorkerLease{}, err
	}
	row, now, err := lockWorker(ctx, tx, workerID)
	if err != nil {
		return WorkerLease{}, err
	}
	switch {
	case !now.Before(expiresAt):
		return WorkerLease{}, ErrWorkerCredential
	case row.sessionID == "":
		return WorkerLease{}, sql.ErrNoRows
	case row.sessionID != sessionID:
		return WorkerLease{}, ErrWorkerSessionConflict
	case !now.Before(row.leaseUntil):
		return WorkerLease{}, ErrWorkerLeaseExpired
	case sequence <= 0 || sequence < row.sequence || (row.sequence == 0 && sequence != 1):
		return WorkerLease{}, ErrWorkerSessionConflict
	case sequence == row.sequence:
		if health != row.health || capacity != row.capacity {
			return WorkerLease{}, ErrWorkerSessionConflict
		}
		return row.lease(workerID, now), tx.Commit()
	}
	row.sequence = sequence
	row.leaseUntil = now.Add(workerLeaseDuration)
	row.accepting = health == "ready"
	if _, err := tx.ExecContext(ctx, `
		UPDATE worker_nodes SET last_sequence=$2, lease_until=$3, accepting=$4, health=$5,
			cpu_millicores=$6, memory_bytes=$7, workspace_bytes=$8, pids_limit=$9 WHERE id=$1
	`, workerID, sequence, row.leaseUntil, row.accepting, health, capacity.CPUMillicores,
		capacity.MemoryBytes, capacity.WorkspaceBytes, capacity.PIDsLimit); err != nil {
		return WorkerLease{}, err
	}
	return row.lease(workerID, now), tx.Commit()
}

func authorizeWorkerCredential(ctx context.Context, tx *sql.Tx, workerID, credential string) (time.Time, error) {
	digest := sha256.Sum256([]byte(credential))
	var boundWorker string
	var expiresAt time.Time
	err := tx.QueryRowContext(ctx, `
		SELECT worker_id, expires_at FROM worker_credentials
		WHERE digest=$1 AND revoked_at IS NULL AND expires_at > clock_timestamp() FOR SHARE
	`, digest[:]).Scan(&boundWorker, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, ErrWorkerCredential
	}
	if err != nil {
		return time.Time{}, err
	}
	if workerID != boundWorker {
		return time.Time{}, ErrWorkerCredentialScope
	}
	return expiresAt, nil
}

func lockWorker(ctx context.Context, tx *sql.Tx, workerID string) (workerRow, time.Time, error) {
	var row workerRow
	err := tx.QueryRowContext(ctx, `
		SELECT disk_id, COALESCE(instance_id::text,''), COALESCE(session_id::text,''), lease_until,
			health, last_sequence, accepting, draining, cpu_millicores, memory_bytes, workspace_bytes, pids_limit
		FROM worker_nodes WHERE id=$1 FOR UPDATE
	`, workerID).Scan(&row.diskID, &row.instanceID, &row.sessionID, &row.leaseUntil, &row.health,
		&row.sequence, &row.accepting, &row.draining, &row.capacity.CPUMillicores, &row.capacity.MemoryBytes,
		&row.capacity.WorkspaceBytes, &row.capacity.PIDsLimit)
	if err != nil {
		return workerRow{}, time.Time{}, err
	}
	// Take the server timestamp after the possibly blocking lock.
	var now time.Time
	err = tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now)
	return row, now, err
}

func (r workerRow) lease(id string, now time.Time) WorkerLease {
	return WorkerLease{
		WorkerID: id, SessionID: r.sessionID, ServerTime: now.UTC(), LeaseExpiresAt: r.leaseUntil.UTC(),
		HeartbeatIntervalSeconds: workerHeartbeatSeconds, LastSequence: r.sequence,
		AcceptingNewSandboxes: r.accepting && !r.draining && now.Before(r.leaseUntil), Draining: r.draining,
	}
}

func newWorkerSessionID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:]), nil
}
