package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
)

// stubSandbox satisfies httpapi.SandboxService so the real control-plane
// handler (the exact mux, decoding, validation and error envelopes A ships)
// can serve the worker routes under test. Only the worker routes are exercised.
type stubSandbox struct{}

func (stubSandbox) Ready(context.Context) error { return nil }
func (stubSandbox) Authorize(context.Context, string, string) error {
	return httpapi.ErrPermissionDenied
}
func (stubSandbox) Create(context.Context, string, string, httpapi.CreateRequest) (httpapi.Sandbox, error) {
	return httpapi.Sandbox{}, httpapi.ErrServiceUnavailable
}
func (stubSandbox) Get(context.Context, string, string) (httpapi.Sandbox, error) {
	return httpapi.Sandbox{}, httpapi.ErrNotFound
}
func (stubSandbox) List(context.Context, string, string, int) ([]httpapi.Sandbox, error) {
	return nil, nil
}
func (stubSandbox) Renew(context.Context, string, string, string, int64) (httpapi.Sandbox, error) {
	return httpapi.Sandbox{}, httpapi.ErrNotFound
}
func (stubSandbox) Delete(context.Context, string, string) (httpapi.Sandbox, error) {
	return httpapi.Sandbox{}, httpapi.ErrNotFound
}

type fakeWorkerRow struct {
	diskID     string
	instanceID string
	sessionID  string
	leaseUntil time.Time
	health     string
	sequence   int64
	accepting  bool
	draining   bool
	capacity   httpapi.WorkerCapacity
	instances  map[string]bool
}

// fakeWorkerService mirrors the server state machine from
// internal/postgres/worker_registration.go on a controllable clock.
type fakeWorkerService struct {
	mu              sync.Mutex
	now             time.Time
	lease           time.Duration
	interval        int
	creds           map[string]string
	workers         map[string]*fakeWorkerRow
	registerFaults  []error
	heartbeatFaults []error
	sessions        int
}

func newFakeWorkerService() *fakeWorkerService {
	return &fakeWorkerService{
		now:      time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC),
		lease:    45 * time.Second,
		interval: 15,
		creds:    map[string]string{},
		workers:  map[string]*fakeWorkerRow{},
	}
}

func (s *fakeWorkerService) advance(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = s.now.Add(d)
}

func (s *fakeWorkerService) authorize(workerID, bearer string) error {
	expected, ok := s.creds[workerID]
	if !ok {
		return httpapi.ErrUnauthenticated
	}
	if bearer != expected {
		// A valid credential bound to another worker is a scope error.
		boundElsewhere := false
		for _, token := range s.creds {
			if token == bearer {
				boundElsewhere = true
			}
		}
		if boundElsewhere {
			return httpapi.ErrPermissionDenied
		}
		return httpapi.ErrUnauthenticated
	}
	return nil
}

func (s *fakeWorkerService) toHTTP(row *fakeWorkerRow, workerID string) httpapi.WorkerLease {
	return httpapi.WorkerLease{
		WorkerID:                 workerID,
		SessionID:                row.sessionID,
		ServerTime:               s.now.UTC(),
		LeaseExpiresAt:           row.leaseUntil.UTC(),
		HeartbeatIntervalSeconds: s.interval,
		LastSequence:             row.sequence,
		AcceptingNewSandboxes:    row.accepting && !row.draining && s.now.Before(row.leaseUntil),
		Draining:                 row.draining,
	}
}

func (s *fakeWorkerService) Register(_ context.Context, workerID, bearer, diskID, instanceID string) (httpapi.WorkerLease, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.authorize(workerID, bearer); err != nil {
		return httpapi.WorkerLease{}, false, err
	}
	if len(s.registerFaults) > 0 {
		fault := s.registerFaults[0]
		s.registerFaults = s.registerFaults[1:]
		return httpapi.WorkerLease{}, false, fault
	}
	row, ok := s.workers[workerID]
	if !ok {
		row = &fakeWorkerRow{diskID: diskID, instances: map[string]bool{}}
		s.workers[workerID] = row
	}
	if row.diskID != diskID {
		return httpapi.WorkerLease{}, false, httpapi.ErrStateConflict
	}
	if row.sessionID != "" && s.now.Before(row.leaseUntil) {
		if row.instanceID != instanceID {
			return httpapi.WorkerLease{}, false, httpapi.ErrStateConflict
		}
		return s.toHTTP(row, workerID), false, nil
	}
	if row.instances[instanceID] {
		return httpapi.WorkerLease{}, false, httpapi.ErrStateConflict
	}
	row.instances[instanceID] = true
	row.instanceID = instanceID
	s.sessions++
	row.sessionID = fmt.Sprintf("11111111-2222-4333-8444-%012d", s.sessions)
	row.leaseUntil = s.now.Add(s.lease)
	row.sequence = 0
	row.accepting = false
	row.health = "reconciling"
	row.capacity = httpapi.WorkerCapacity{}
	return s.toHTTP(row, workerID), true, nil
}

func (s *fakeWorkerService) Heartbeat(_ context.Context, workerID, bearer, sessionID string, sequence int64, health string, capacity httpapi.WorkerCapacity) (httpapi.WorkerLease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.authorize(workerID, bearer); err != nil {
		return httpapi.WorkerLease{}, err
	}
	if len(s.heartbeatFaults) > 0 {
		fault := s.heartbeatFaults[0]
		s.heartbeatFaults = s.heartbeatFaults[1:]
		return httpapi.WorkerLease{}, fault
	}
	row, ok := s.workers[workerID]
	if !ok || row.sessionID == "" {
		return httpapi.WorkerLease{}, httpapi.ErrNotFound
	}
	if row.sessionID != sessionID {
		return httpapi.WorkerLease{}, httpapi.ErrStateConflict
	}
	if !s.now.Before(row.leaseUntil) {
		return httpapi.WorkerLease{}, httpapi.ErrResourceExpired
	}
	if sequence <= 0 || sequence < row.sequence || (row.sequence == 0 && sequence != 1) {
		return httpapi.WorkerLease{}, httpapi.ErrStateConflict
	}
	if sequence == row.sequence {
		if health != row.health || capacity != row.capacity {
			return httpapi.WorkerLease{}, httpapi.ErrStateConflict
		}
		return s.toHTTP(row, workerID), nil
	}
	row.sequence = sequence
	row.leaseUntil = s.now.Add(s.lease)
	row.accepting = health == "ready"
	row.health = health
	row.capacity = capacity
	return s.toHTTP(row, workerID), nil
}

func (s *fakeWorkerService) setDraining(workerID string, draining bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workers[workerID].draining = draining
}

func (s *fakeWorkerService) supersedeSession(workerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.workers[workerID]
	row.sessionID = "99999999-8888-4777-8666-555555555555"
	row.instanceID = "other-instance"
}

func (s *fakeWorkerService) expireLease(workerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.workers[workerID]
	row.leaseUntil = s.now.Add(-time.Second)
}

func (s *fakeWorkerService) lastHeartbeat(workerID string) *fakeWorkerRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.workers[workerID]
	copied := *row
	return &copied
}

func startWorkerServer(t *testing.T, svc *fakeWorkerService) (*httptest.Server, *HTTPControlPlane) {
	t.Helper()
	svc.creds["worker-01"] = "node-token-01"
	svc.creds["worker-02"] = "node-token-02"
	server := httptest.NewServer(httpapi.NewControlPlaneHandler(stubSandbox{}, svc))
	t.Cleanup(server.Close)
	client, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "node-token-01"})
	if err != nil {
		t.Fatal(err)
	}
	return server, client
}

func TestHTTPControlPlaneRegisterAndHeartbeatAgainstRealHandler(t *testing.T) {
	svc := newFakeWorkerService()
	_, client := startWorkerServer(t, svc)
	ctx := context.Background()
	instance := "9f6ee009-99a3-4ef8-a255-55a3844d5732"

	lease, created, err := client.Register(ctx, "worker-01", RegistrationRequest{DiskID: "xfs-volume-01", InstanceID: instance})
	if err != nil {
		t.Fatal(err)
	}
	if !created {
		t.Fatal("first registration should create a session (201)")
	}
	if !ValidInstanceID(lease.SessionID) || lease.WorkerID != "worker-01" || lease.HeartbeatIntervalSeconds != 15 {
		t.Fatalf("unexpected lease %+v", lease)
	}
	if lease.LastSequence != 0 || lease.AcceptingNewSandboxes || lease.Draining {
		t.Fatalf("new registration must not be accepting: %+v", lease)
	}
	if lease.LeaseExpiresAt.Sub(lease.ServerTime) != 45*time.Second {
		t.Fatalf("lease duration = %v, want 45s", lease.LeaseExpiresAt.Sub(lease.ServerTime))
	}

	// Repeating the same registration replays the active session (200).
	replay, created, err := client.Register(ctx, "worker-01", RegistrationRequest{DiskID: "xfs-volume-01", InstanceID: instance})
	if err != nil || created || replay.SessionID != lease.SessionID {
		t.Fatalf("replay: lease=%+v created=%v err=%v", replay, created, err)
	}

	capacity := WorkerCapacity{CPUMillicores: 8000, MemoryBytes: 17179869184, WorkspaceBytes: 107374182400, PIDsLimit: 2048}
	reconciling, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: lease.SessionID, Sequence: 1, Health: HealthReconciling, Capacity: capacity})
	if err != nil {
		t.Fatal(err)
	}
	if reconciling.AcceptingNewSandboxes || reconciling.LastSequence != 1 || reconciling.HeartbeatIntervalSeconds != 15 {
		t.Fatalf("reconciling lease = %+v", reconciling)
	}
	ready, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: lease.SessionID, Sequence: 2, Health: HealthReady, Capacity: capacity})
	if err != nil {
		t.Fatal(err)
	}
	if !ready.AcceptingNewSandboxes || ready.Draining || ready.LastSequence != 2 {
		t.Fatalf("ready lease = %+v", ready)
	}

	// The identical replay of the most recently accepted report is safe and
	// returns the same lease deadline without extending it.
	svc.advance(5 * time.Second)
	again, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: lease.SessionID, Sequence: 2, Health: HealthReady, Capacity: capacity})
	if err != nil {
		t.Fatal(err)
	}
	if !again.LeaseExpiresAt.Equal(ready.LeaseExpiresAt) || again.LastSequence != 2 {
		t.Fatalf("replay changed the lease: %+v vs %+v", again, ready)
	}

	// A changed payload under the same sequence conflicts.
	other := capacity
	other.PIDsLimit++
	_, err = client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: lease.SessionID, Sequence: 2, Health: HealthReady, Capacity: other})
	if !errors.Is(err, ErrControlConflict) {
		t.Fatalf("changed payload: got %v, want ErrControlConflict", err)
	}
	var controlErr *ControlError
	if !errors.As(err, &controlErr) || controlErr.Status != http.StatusConflict || controlErr.Code != "state_conflict" || controlErr.RequestID == "" {
		t.Fatalf("conflict error is not a classified ControlError: %v", err)
	}
	// An older sequence conflicts as well.
	if _, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: lease.SessionID, Sequence: 1, Health: HealthReconciling, Capacity: capacity}); !errors.Is(err, ErrControlConflict) {
		t.Fatalf("stale sequence: got %v, want ErrControlConflict", err)
	}
	// Another session conflicts.
	if _, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: "00000000-0000-4000-8000-000000000000", Sequence: 3, Health: HealthReady, Capacity: capacity}); !errors.Is(err, ErrControlConflict) {
		t.Fatalf("wrong session: got %v, want ErrControlConflict", err)
	}

	// A drain gate set by the operator is reported and cannot be cleared by a report.
	svc.setDraining("worker-01", true)
	drained, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: lease.SessionID, Sequence: 3, Health: HealthReady, Capacity: capacity})
	if err != nil {
		t.Fatal(err)
	}
	if !drained.Draining || drained.AcceptingNewSandboxes {
		t.Fatalf("drained lease = %+v", drained)
	}
	svc.setDraining("worker-01", false)
	// Expire the lease: the next report gets 410 resource_expired.
	svc.expireLease("worker-01")
	if _, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: lease.SessionID, Sequence: 4, Health: HealthReady, Capacity: capacity}); !errors.Is(err, ErrControlLeaseExpired) {
		t.Fatalf("expired lease: got %v, want ErrControlLeaseExpired", err)
	}
}

func TestHTTPControlPlaneErrorClassification(t *testing.T) {
	svc := newFakeWorkerService()
	_, client := startWorkerServer(t, svc)
	ctx := context.Background()
	instance := "9f6ee009-99a3-4ef8-a255-55a3844d5732"

	server := httptest.NewServer(httpapi.NewControlPlaneHandler(stubSandbox{}, svc))
	defer server.Close()
	// Wrong bearer (401).
	wrong, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "not-a-token"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := wrong.Register(ctx, "worker-01", RegistrationRequest{DiskID: "d", InstanceID: instance}); !errors.Is(err, ErrControlCredential) {
		t.Fatalf("wrong bearer: got %v, want ErrControlCredential", err)
	}
	// Valid credential for worker-02 used on worker-01's path (403).
	scoped, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "node-token-02"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := scoped.Register(ctx, "worker-01", RegistrationRequest{DiskID: "d", InstanceID: instance}); !errors.Is(err, ErrControlForbidden) {
		t.Fatalf("foreign credential: got %v, want ErrControlForbidden", err)
	}

	lease, _, err := client.Register(ctx, "worker-01", RegistrationRequest{DiskID: "xfs-volume-01", InstanceID: instance})
	if err != nil {
		t.Fatal(err)
	}
	capacity := WorkerCapacity{CPUMillicores: 1000, MemoryBytes: 1024, WorkspaceBytes: 1024, PIDsLimit: 16}

	// Service unavailable (503) is retryable and definitely not accepted.
	svc.mu.Lock()
	svc.heartbeatFaults = append(svc.heartbeatFaults, httpapi.ErrServiceUnavailable)
	svc.mu.Unlock()
	_, err = client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: lease.SessionID, Sequence: 1, Health: HealthReady, Capacity: capacity})
	if !errors.Is(err, ErrControlUnavailable) {
		t.Fatalf("503: got %v, want ErrControlUnavailable", err)
	}
	var controlErr *ControlError
	if !errors.As(err, &controlErr) || !controlErr.Retryable() || controlErr.Status != http.StatusServiceUnavailable {
		t.Fatalf("503 classification: %+v", err)
	}

	// A worker that never registered has no session (404).
	worker2, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "node-token-02"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker2.Heartbeat(ctx, "worker-02", HeartbeatReport{SessionID: lease.SessionID, Sequence: 1, Health: HealthReady, Capacity: capacity}); !errors.Is(err, ErrControlNotFound) {
		t.Fatalf("unregistered worker: got %v, want ErrControlNotFound", err)
	}

	// Different instance cannot replace a live session (409 on register).
	if _, _, err := client.Register(ctx, "worker-01", RegistrationRequest{DiskID: "xfs-volume-01", InstanceID: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"}); !errors.Is(err, ErrControlConflict) {
		t.Fatalf("live session replacement: got %v, want ErrControlConflict", err)
	}
	// Different disk for an existing worker conflicts.
	svc.expireLease("worker-01")
	if _, _, err := client.Register(ctx, "worker-01", RegistrationRequest{DiskID: "other-disk", InstanceID: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"}); !errors.Is(err, ErrControlConflict) {
		t.Fatalf("disk change: got %v, want ErrControlConflict", err)
	}
}

func TestHTTPControlPlaneTreatsBadResponsesAsProtocolErrors(t *testing.T) {
	ctx := context.Background()
	capacity := WorkerCapacity{CPUMillicores: 1000, MemoryBytes: 1024, WorkspaceBytes: 1024, PIDsLimit: 16}

	t.Run("malformed JSON", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{broken")
		}))
		defer server.Close()
		client, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "t"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := client.Register(ctx, "worker-01", RegistrationRequest{DiskID: "d", InstanceID: "9f6ee009-99a3-4ef8-a255-55a3844d5732"}); !errors.Is(err, ErrControlProtocol) {
			t.Fatalf("got %v, want ErrControlProtocol", err)
		}
	})
	t.Run("oversized response", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(make([]byte, maxControlResponseBytes+1))
		}))
		defer server.Close()
		client, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "t"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: "9f6ee009-99a3-4ef8-a255-55a3844d5732", Sequence: 1, Health: HealthReady, Capacity: capacity}); !errors.Is(err, ErrControlProtocol) {
			t.Fatalf("got %v, want ErrControlProtocol", err)
		}
	})
	t.Run("lease for another worker", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(WorkerLease{
				WorkerID: "worker-99", SessionID: "9f6ee009-99a3-4ef8-a255-55a3844d5733",
				ServerTime: time.Now().UTC(), LeaseExpiresAt: time.Now().UTC().Add(time.Minute),
				HeartbeatIntervalSeconds: 15, LastSequence: 1,
			})
		}))
		defer server.Close()
		client, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "t"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: "9f6ee009-99a3-4ef8-a255-55a3844d5732", Sequence: 1, Health: HealthReady, Capacity: capacity}); !errors.Is(err, ErrControlProtocol) {
			t.Fatalf("got %v, want ErrControlProtocol", err)
		}
	})
	t.Run("transport failure is retryable", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		endpoint := server.URL
		server.Close()
		client, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: endpoint, Bearer: "t"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: "9f6ee009-99a3-4ef8-a255-55a3844d5732", Sequence: 1, Health: HealthReady, Capacity: capacity})
		if !errors.Is(err, ErrControlUnavailable) {
			t.Fatalf("got %v, want ErrControlUnavailable", err)
		}
	})
	t.Run("cancelled context is not misreported as unavailable", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		defer server.Close()
		client, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "t"})
		if err != nil {
			t.Fatal(err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = client.Heartbeat(cancelled, "worker-01", HeartbeatReport{SessionID: "9f6ee009-99a3-4ef8-a255-55a3844d5732", Sequence: 1, Health: HealthReady, Capacity: capacity})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	})
}

func TestHTTPControlPlaneValidatesConfigurationAndInput(t *testing.T) {
	invalid := []HTTPControlPlaneOptions{
		{},
		{Endpoint: "http://example.com", Bearer: "t"},
		{Endpoint: "https://user:pass@example.com", Bearer: "t"},
		{Endpoint: "https://example.com?x=1", Bearer: "t"},
		{Endpoint: "https://example.com#frag", Bearer: "t"},
		{Endpoint: "ftp://example.com", Bearer: "t"},
		{Endpoint: "https://example.com", Bearer: ""},
		{Endpoint: "https://example.com", Bearer: "bad\nheader"},
	}
	for _, opts := range invalid {
		if _, err := NewHTTPControlPlane(opts); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("options %+v: got %v, want ErrInvalidInput", opts, err)
		}
	}
	for _, endpoint := range []string{"https://control.example.com", "https://control.example.com/prefix/", "http://127.0.0.1:8080", "http://localhost:9000", "http://[::1]:9000"} {
		client, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: endpoint, Bearer: "t"})
		if err != nil {
			t.Errorf("endpoint %q rejected: %v", endpoint, err)
			continue
		}
		if client.endpoint == "" {
			t.Errorf("client not constructed for %q", endpoint)
		}
	}

	server := httptest.NewServer(httpapi.NewControlPlaneHandler(stubSandbox{}, newFakeWorkerService()))
	defer server.Close()
	client, err := NewHTTPControlPlane(HTTPControlPlaneOptions{Endpoint: server.URL, Bearer: "t"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	capacity := WorkerCapacity{CPUMillicores: 1, MemoryBytes: 1, WorkspaceBytes: 1, PIDsLimit: 1}
	if _, _, err := client.Register(ctx, "bad id", RegistrationRequest{DiskID: "d", InstanceID: "9f6ee009-99a3-4ef8-a255-55a3844d5732"}); !errors.Is(err, ErrInvalidIdentity) {
		t.Errorf("bad worker id: %v", err)
	}
	if _, _, err := client.Register(ctx, "worker-01", RegistrationRequest{DiskID: "d", InstanceID: "not-a-uuid"}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("bad instance id: %v", err)
	}
	if _, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: "not-a-uuid", Sequence: 1, Health: HealthReady, Capacity: capacity}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("bad session id: %v", err)
	}
	if _, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: "9f6ee009-99a3-4ef8-a255-55a3844d5732", Sequence: 0, Health: HealthReady, Capacity: capacity}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("zero sequence: %v", err)
	}
	if _, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: "9f6ee009-99a3-4ef8-a255-55a3844d5732", Sequence: 1, Health: "sleeping", Capacity: capacity}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("bad health: %v", err)
	}
	negative := capacity
	negative.PIDsLimit = -1
	if _, err := client.Heartbeat(ctx, "worker-01", HeartbeatReport{SessionID: "9f6ee009-99a3-4ef8-a255-55a3844d5732", Sequence: 1, Health: HealthReady, Capacity: negative}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("negative capacity: %v", err)
	}
}
