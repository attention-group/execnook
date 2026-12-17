package worker

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"net"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/lib/pq"
)

// pgWorkerService bridges the real worker routes to the real PostgreSQL
// registration functions, with the same error mapping sandboxd uses. The
// integration test below therefore exercises the complete node-to-control-plane
// path: our HTTP client and registrar, A's HTTP handler, and A's PostgreSQL
// state machine with server-timed leases.
type pgWorkerService struct {
	db *sql.DB
}

func (s pgWorkerService) Register(ctx context.Context, id, bearer, disk, instance string) (httpapi.WorkerLease, bool, error) {
	lease, created, err := postgres.RegisterWorker(ctx, s.db, id, bearer, disk, instance)
	return httpapi.WorkerLease(lease), created, pgWorkerAPIError(err)
}

func (s pgWorkerService) Heartbeat(ctx context.Context, id, bearer, session string, sequence int64, health string, capacity httpapi.WorkerCapacity) (httpapi.WorkerLease, error) {
	lease, err := postgres.ReportWorkerHeartbeat(ctx, s.db, id, bearer, session, sequence, health, postgres.WorkerCapacity(capacity))
	return httpapi.WorkerLease(lease), pgWorkerAPIError(err)
}

func pgWorkerAPIError(err error) error {
	var pqErr *pq.Error
	var netErr net.Error
	switch {
	case err == nil:
		return nil
	case errors.Is(err, postgres.ErrWorkerCredential):
		return httpapi.ErrUnauthenticated
	case errors.Is(err, postgres.ErrWorkerCredentialScope):
		return httpapi.ErrPermissionDenied
	case errors.Is(err, sql.ErrNoRows):
		return httpapi.ErrNotFound
	case errors.Is(err, postgres.ErrWorkerSessionConflict):
		return httpapi.ErrStateConflict
	case errors.Is(err, postgres.ErrWorkerLeaseExpired):
		return httpapi.ErrResourceExpired
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.As(err, &netErr):
		return httpapi.ErrServiceUnavailable
	case errors.As(err, &pqErr) && (pqErr.Code.Class() == "08" || pqErr.Code == "57P01" || pqErr.Code == "57P03"):
		return httpapi.ErrServiceUnavailable
	default:
		return err
	}
}

// TestRegistrarWithRealControlPlaneAndPostgres is optional: it runs only when
// EXECNOOK_TEST_POSTGRES_DSN points at a disposable migrated database (the same
// variable A's TestWorkerAPIWithPostgres uses). Without it the test is skipped
// so go test ./... stays green on machines without PostgreSQL.
func TestRegistrarWithRealControlPlaneAndPostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated PostgreSQL database")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	prefix := "worker-reg-" + time.Now().UTC().Format("150405.000000000")
	workerA := prefix + "-01"
	workerB := prefix + "-02"
	tokenA := prefix + "-token-01"
	tokenB := prefix + "-token-02"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("sql %q: %v", query, err)
		}
	}
	provision := func(workerID, token string) {
		digest := sha256.Sum256([]byte(token))
		exec("INSERT INTO worker_credentials (worker_id, digest, expires_at) VALUES ($1,$2,clock_timestamp()+interval '1 hour')", workerID, digest[:])
	}
	provision(workerA, tokenA)
	provision(workerB, tokenB)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, query := range []string{
			"DELETE FROM worker_instances WHERE worker_id IN ($1,$2)",
			"DELETE FROM worker_credentials WHERE worker_id IN ($1,$2)",
			"DELETE FROM worker_nodes WHERE id IN ($1,$2)",
		} {
			if _, err := db.ExecContext(cleanup, query, workerA, workerB); err != nil {
				t.Logf("cleanup %q: %v", query, err)
			}
		}
	})

	server := httptest.NewServer(httpapi.NewControlPlaneHandler(stubSandbox{}, pgWorkerService{db: db}))
	defer server.Close()
	client, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: tokenA})
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()
	identityStore, err := NewIdentityStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	registrar, err := NewRegistrar(RegistrarOptions{
		Control: client, Identity: identityStore, WorkerID: workerA, DiskID: "xfs-volume-e2e",
		Capacity: testCapacity, MinHeartbeatInterval: time.Second, RetryInterval: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Registration, readiness and the control plane's eligibility view.
	if _, err := registrar.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := registrar.Heartbeat(ctx, HealthReconciling); err != nil {
		t.Fatal(err)
	}
	if registrar.Accepting() {
		t.Fatal("reconciling node must not accept")
	}
	ready, err := registrar.Heartbeat(ctx, HealthReady)
	if err != nil {
		t.Fatal(err)
	}
	if !ready.AcceptingNewSandboxes || !registrar.Accepting() {
		t.Fatalf("ready node should accept: lease=%+v", ready)
	}
	var accepting, draining bool
	if err := db.QueryRowContext(ctx, "SELECT accepting, draining FROM worker_nodes WHERE id=$1", workerA).Scan(&accepting, &draining); err != nil {
		t.Fatal(err)
	}
	if !accepting || draining {
		t.Fatalf("worker_nodes accepting=%v draining=%v, want true/false", accepting, draining)
	}

	// Idempotent replay returns the same deadline; changed payload conflicts.
	capacity := testCapacityValue()
	replay, err := client.Heartbeat(ctx, workerA, HeartbeatReport{SessionID: ready.SessionID, Sequence: 2, Health: HealthReady, Capacity: capacity})
	if err != nil {
		t.Fatal(err)
	}
	if !replay.LeaseExpiresAt.Equal(ready.LeaseExpiresAt) || replay.LastSequence != 2 {
		t.Fatalf("replay changed the lease: %+v vs %+v", replay, ready)
	}
	changed := capacity
	changed.PIDsLimit--
	_, err = client.Heartbeat(ctx, workerA, HeartbeatReport{SessionID: ready.SessionID, Sequence: 2, Health: HealthReady, Capacity: changed})
	if !errors.Is(err, ErrControlConflict) {
		t.Fatalf("changed payload: got %v, want ErrControlConflict", err)
	}

	// Credential checks are enforced by the real server.
	wrong, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "wrong-" + tokenA})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := wrong.Register(ctx, workerA, RegistrationRequest{DiskID: "xfs-volume-e2e", InstanceID: mustUUID(t)}); !errors.Is(err, ErrControlCredential) {
		t.Fatalf("wrong credential: got %v, want ErrControlCredential", err)
	}
	scoped, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: tokenB})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := scoped.Register(ctx, workerA, RegistrationRequest{DiskID: "xfs-volume-e2e", InstanceID: mustUUID(t)}); !errors.Is(err, ErrControlForbidden) {
		t.Fatalf("foreign credential: got %v, want ErrControlForbidden", err)
	}

	// The operator drain gate stops accepting and cannot be cleared by reports.
	exec("UPDATE worker_nodes SET draining=true WHERE id=$1", workerA)
	drained, err := registrar.Heartbeat(ctx, HealthReady)
	if err != nil {
		t.Fatal(err)
	}
	if !drained.Draining || drained.AcceptingNewSandboxes || registrar.Accepting() {
		t.Fatalf("drained lease=%+v accepting=%v", drained, registrar.Accepting())
	}
	exec("UPDATE worker_nodes SET draining=false WHERE id=$1", workerA)
	if _, err := registrar.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !registrar.Accepting() {
		t.Fatal("clearing the drain should make the ready node acceptable again")
	}

	// A restart on the same node and disk keeps the identity, presents a fresh
	// instance, and is refused until the old lease expires.
	oldIdentity := registrar.Identity()
	oldInstance := registrar.InstanceID()
	oldSession := registrar.SessionID()
	restartedStore, err := NewIdentityStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := NewRegistrar(RegistrarOptions{
		Control: client, Identity: restartedStore, WorkerID: workerA, DiskID: "xfs-volume-e2e",
		Capacity: testCapacity, MinHeartbeatInterval: time.Second, RetryInterval: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if restarted.Identity() != oldIdentity || restarted.InstanceID() == oldInstance {
		t.Fatalf("restart identity=%+v instance=%q (old %q)", restarted.Identity(), restarted.InstanceID(), oldInstance)
	}
	if _, err := restarted.Register(ctx); !errors.Is(err, ErrControlConflict) {
		t.Fatalf("restart during live lease: got %v, want ErrControlConflict", err)
	}
	exec("UPDATE worker_nodes SET lease_until = clock_timestamp() - interval '1 second' WHERE id=$1", workerA)
	second, err := restarted.Register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if second.SessionID == oldSession {
		t.Fatal("re-registration must issue a new session fence")
	}
	if _, err := restarted.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !restarted.Accepting() {
		t.Fatal("restarted process should accept after ready is confirmed")
	}

	// A different disk for the same worker is an operator conflict, and the
	// local state directory refuses a different disk or node first.
	if _, _, err := client.Register(ctx, workerA, RegistrationRequest{DiskID: "other-disk", InstanceID: mustUUID(t)}); !errors.Is(err, ErrControlConflict) {
		t.Fatalf("different disk registration: got %v, want ErrControlConflict", err)
	}
	if _, err := NewRegistrar(RegistrarOptions{
		Control: client, Identity: restartedStore, WorkerID: workerA, DiskID: "other-disk", Capacity: testCapacity,
	}); !errors.Is(err, ErrDifferentDisk) {
		t.Fatalf("local disk mismatch: got %v, want ErrDifferentDisk", err)
	}
	if _, err := NewRegistrar(RegistrarOptions{
		Control: client, Identity: restartedStore, WorkerID: workerB, DiskID: "xfs-volume-e2e", Capacity: testCapacity,
	}); !errors.Is(err, ErrDifferentWorker) {
		t.Fatalf("local worker mismatch: got %v, want ErrDifferentWorker", err)
	}

	// Server-side lease expiry returns 410 and the node stops claiming until it
	// re-registers with a fresh instance.
	exec("UPDATE worker_nodes SET lease_until = clock_timestamp() - interval '1 second' WHERE id=$1", workerA)
	if _, err := restarted.Heartbeat(ctx, HealthReady); !errors.Is(err, ErrControlLeaseExpired) {
		t.Fatalf("expired lease: got %v, want ErrControlLeaseExpired", err)
	}
	if restarted.Accepting() || !restarted.NeedsRegistration() {
		t.Fatalf("expired lease must stop claiming: accepting=%v needs=%v", restarted.Accepting(), restarted.NeedsRegistration())
	}
	third, err := restarted.Register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if third.SessionID == second.SessionID || third.LastSequence != 0 {
		t.Fatalf("fresh registration after expiry = %+v", third)
	}
	if _, err := restarted.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !restarted.Accepting() {
		t.Fatal("expected accepting after re-registration")
	}

	// A worker whose credential fails is simply unauthenticated; the failed
	// attempt never creates a node row.
	if _, _, err := wrong.Register(ctx, workerB, RegistrationRequest{DiskID: "d", InstanceID: mustUUID(t)}); !errors.Is(err, ErrControlCredential) {
		t.Fatalf("unauthenticated worker: got %v, want ErrControlCredential", err)
	}
	var nodes int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM worker_nodes WHERE id=$1", workerB).Scan(&nodes); err != nil {
		t.Fatal(err)
	}
	if nodes != 0 {
		t.Fatalf("unauthenticated registration created %d worker rows", nodes)
	}
}

func mustUUID(t *testing.T) string {
	t.Helper()
	id, err := NewInstanceID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
