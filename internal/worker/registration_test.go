package worker

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
)

// fakeControl adapts the HTTP-level fake worker service (controlplane_test.go)
// to the WorkerControlPlane interface and records every request, so the
// registrar state machine is exercised in-process against the same server
// rules without sockets. Wire-level behaviour is covered separately against
// the real httpapi handler.
type fakeControl struct {
	mu               sync.Mutex
	svc              *fakeWorkerService
	registerRequests []RegistrationRequest
	heartbeatReports []HeartbeatReport
	injectRegister   []error
	injectHeartbeat  []error
}

func newFakeControl(svc *fakeWorkerService) *fakeControl {
	return &fakeControl{svc: svc}
}

func (f *fakeControl) Register(ctx context.Context, workerID string, request RegistrationRequest) (WorkerLease, bool, error) {
	f.mu.Lock()
	f.registerRequests = append(f.registerRequests, request)
	var injected error
	if len(f.injectRegister) > 0 {
		injected = f.injectRegister[0]
		f.injectRegister = f.injectRegister[1:]
	}
	f.mu.Unlock()
	if injected != nil {
		return WorkerLease{}, false, injected
	}
	lease, created, err := f.svc.Register(ctx, workerID, f.svc.creds[workerID], request.DiskID, request.InstanceID)
	if err != nil {
		return WorkerLease{}, false, convertTestControlError(err)
	}
	return convertTestLease(lease), created, nil
}

func (f *fakeControl) Heartbeat(ctx context.Context, workerID string, report HeartbeatReport) (WorkerLease, error) {
	f.mu.Lock()
	f.heartbeatReports = append(f.heartbeatReports, report)
	var injected error
	if len(f.injectHeartbeat) > 0 {
		injected = f.injectHeartbeat[0]
		f.injectHeartbeat = f.injectHeartbeat[1:]
	}
	f.mu.Unlock()
	if injected != nil {
		return WorkerLease{}, injected
	}
	lease, err := f.svc.Heartbeat(ctx, workerID, f.svc.creds[workerID], report.SessionID, report.Sequence, string(report.Health), httpapi.WorkerCapacity{
		CPUMillicores: report.Capacity.CPUMillicores, MemoryBytes: report.Capacity.MemoryBytes,
		WorkspaceBytes: report.Capacity.WorkspaceBytes, PIDsLimit: report.Capacity.PIDsLimit,
	})
	if err != nil {
		return WorkerLease{}, convertTestControlError(err)
	}
	return convertTestLease(lease), nil
}

func convertTestLease(lease httpapi.WorkerLease) WorkerLease {
	return WorkerLease{
		WorkerID:                 lease.WorkerID,
		SessionID:                lease.SessionID,
		ServerTime:               lease.ServerTime,
		LeaseExpiresAt:           lease.LeaseExpiresAt,
		HeartbeatIntervalSeconds: lease.HeartbeatIntervalSeconds,
		LastSequence:             lease.LastSequence,
		AcceptingNewSandboxes:    lease.AcceptingNewSandboxes,
		Draining:                 lease.Draining,
	}
}

func convertTestControlError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, httpapi.ErrStateConflict):
		return fmt.Errorf("%w: %v", ErrControlConflict, err)
	case errors.Is(err, httpapi.ErrResourceExpired):
		return fmt.Errorf("%w: %v", ErrControlLeaseExpired, err)
	case errors.Is(err, httpapi.ErrNotFound):
		return fmt.Errorf("%w: %v", ErrControlNotFound, err)
	case errors.Is(err, httpapi.ErrUnauthenticated):
		return fmt.Errorf("%w: %v", ErrControlCredential, err)
	case errors.Is(err, httpapi.ErrPermissionDenied):
		return fmt.Errorf("%w: %v", ErrControlForbidden, err)
	case errors.Is(err, httpapi.ErrServiceUnavailable):
		return fmt.Errorf("%w: %v", ErrControlUnavailable, err)
	default:
		return err
	}
}

func (f *fakeControl) registers() []RegistrationRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]RegistrationRequest, len(f.registerRequests))
	copy(out, f.registerRequests)
	return out
}

func (f *fakeControl) heartbeats() []HeartbeatReport {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]HeartbeatReport, len(f.heartbeatReports))
	copy(out, f.heartbeatReports)
	return out
}

func (f *fakeControl) injectNextHeartbeat(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.injectHeartbeat = append(f.injectHeartbeat, err)
}

func (f *fakeControl) injectNextRegister(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.injectRegister = append(f.injectRegister, err)
}

func (f *fakeControl) nextHeartbeats(n int) []HeartbeatReport {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n > len(f.heartbeatReports) {
		n = len(f.heartbeatReports)
	}
	out := make([]HeartbeatReport, n)
	copy(out, f.heartbeatReports[len(f.heartbeatReports)-n:])
	return out
}

var testCapacity = CapacityFunc(func() (WorkerCapacity, error) {
	return WorkerCapacity{CPUMillicores: 8000, MemoryBytes: 16 << 30, WorkspaceBytes: 100 << 30, PIDsLimit: 2048}, nil
})

type testRegistrar struct {
	registrar *Registrar
	control   *fakeControl
	svc       *fakeWorkerService
	stateDir  string
}

func newTestRegistrarWith(t *testing.T, stateDir, workerID, diskID string, capacity CapacityProvider, mutate func(*RegistrarOptions)) *testRegistrar {
	t.Helper()
	svc := newFakeWorkerService()
	svc.creds["worker-01"] = "node-token-01"
	svc.creds["worker-02"] = "node-token-02"
	return newRegistrarOn(t, svc, stateDir, workerID, diskID, capacity, mutate)
}

func newRegistrarOn(t *testing.T, svc *fakeWorkerService, stateDir, workerID, diskID string, capacity CapacityProvider, mutate func(*RegistrarOptions)) *testRegistrar {
	t.Helper()
	control := newFakeControl(svc)
	identity, err := NewIdentityStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if capacity == nil {
		capacity = testCapacity
	}
	opts := RegistrarOptions{
		Control:              control,
		Identity:             identity,
		WorkerID:             workerID,
		DiskID:               diskID,
		Capacity:             capacity,
		Now:                  svc.currentTime,
		MinHeartbeatInterval: time.Second,
		RetryInterval:        time.Second,
	}
	if mutate != nil {
		mutate(&opts)
	}
	registrar, err := NewRegistrar(opts)
	if err != nil {
		t.Fatal(err)
	}
	return &testRegistrar{registrar: registrar, control: control, svc: svc, stateDir: stateDir}
}

func newTestRegistrar(t *testing.T, capacity CapacityProvider) *testRegistrar {
	t.Helper()
	return newTestRegistrarWith(t, t.TempDir(), "worker-01", "xfs-volume-01", capacity, nil)
}

func (s *fakeWorkerService) currentTime() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.now
}

func TestRegistrarAcceptsOnlyAfterAReadyReportIsConfirmed(t *testing.T) {
	h := newTestRegistrar(t, nil)
	r := h.registrar
	if r.Accepting() || !r.NeedsRegistration() || r.SessionID() != "" {
		t.Fatalf("fresh registrar must not accept: accepting=%v needs=%v session=%q", r.Accepting(), r.NeedsRegistration(), r.SessionID())
	}
	instance := r.InstanceID()
	if !ValidInstanceID(instance) {
		t.Fatalf("instance id %q is not a UUID", instance)
	}
	lease, err := r.Register(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if lease.SessionID == "" || r.NeedsRegistration() || r.SessionID() != lease.SessionID {
		t.Fatalf("registration did not establish a session: %+v", lease)
	}
	if r.Accepting() {
		t.Fatal("registration alone must not make the worker eligible")
	}
	if _, err := r.Heartbeat(context.Background(), HealthReconciling); err != nil {
		t.Fatal(err)
	}
	if r.Accepting() {
		t.Fatal("a reconciling report must not make the worker eligible")
	}
	if _, err := r.Heartbeat(context.Background(), HealthReady); err != nil {
		t.Fatal(err)
	}
	if !r.Accepting() || r.Health() != HealthReady {
		t.Fatalf("after ready confirmation: accepting=%v health=%s", r.Accepting(), r.Health())
	}
	reports := h.control.heartbeats()
	if len(reports) != 2 || reports[0].Sequence != 1 || reports[1].Sequence != 2 {
		t.Fatalf("sequences must start at 1 and increase: %+v", reports)
	}
	if reports[1].Health != HealthReady || reports[1].Capacity != testCapacityValue() {
		t.Fatalf("ready report = %+v", reports[1])
	}
	if remaining := r.LeaseRemaining(); remaining != 45*time.Second {
		t.Fatalf("lease remaining = %v, want 45s", remaining)
	}

	// Reporting unhealthy takes effect locally at once, before the report is
	// even confirmed by the next response.
	h.svc.heartbeatFaults = append(h.svc.heartbeatFaults, httpapi.ErrServiceUnavailable)
	if _, err := r.Heartbeat(context.Background(), HealthUnhealthy); !errors.Is(err, ErrControlUnavailable) {
		t.Fatalf("unhealthy report on 503: got %v, want ErrControlUnavailable", err)
	}
	if r.Accepting() {
		t.Fatal("local unhealthy must stop claiming immediately even when the report failed")
	}
}

func testCapacityValue() WorkerCapacity {
	c, _ := testCapacity.Capacity()
	return c
}

func TestLostWorkerStopsAcceptingWhenLeaseExpires(t *testing.T) {
	h := newTestRegistrar(t, nil)
	r := h.registrar
	ctx := context.Background()
	if _, err := r.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !r.Accepting() {
		t.Fatal("worker should be accepting after a ready report")
	}

	// The control plane becomes unreachable for longer than the lease.
	h.control.injectNextHeartbeat(fmt.Errorf("%w: connection refused", ErrControlUnavailable))
	if _, err := r.Heartbeat(ctx, HealthReady); !errors.Is(err, ErrControlUnavailable) {
		t.Fatalf("got %v, want ErrControlUnavailable", err)
	}
	h.svc.advance(44 * time.Second)
	if !r.Accepting() {
		t.Fatal("worker must stay eligible while the last confirmed lease is still valid")
	}
	h.svc.advance(2 * time.Second) // now past the 45s lease
	if r.Accepting() {
		t.Fatal("a worker whose lease expired must stop claiming even without a server response")
	}
	if remaining := r.LeaseRemaining(); remaining != 0 {
		t.Fatalf("LeaseRemaining() = %v after expiry, want 0", remaining)
	}
	// The control plane also refuses the expired session.
	if _, err := r.Heartbeat(ctx, HealthReady); !errors.Is(err, ErrControlLeaseExpired) {
		t.Fatalf("expired session: got %v, want ErrControlLeaseExpired", err)
	}
	if r.Accepting() || !r.NeedsRegistration() || r.SessionID() != "" {
		t.Fatalf("expired session must be invalidated: accepting=%v needs=%v session=%q", r.Accepting(), r.NeedsRegistration(), r.SessionID())
	}
}

func TestUnconfirmedReportIsReplayedUnchangedBeforeANewSequence(t *testing.T) {
	h := newTestRegistrar(t, nil)
	r := h.registrar
	ctx := context.Background()
	if _, err := r.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Heartbeat(ctx, HealthReconciling); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	h.svc.advance(40 * time.Second)

	// A report is composed for sequence 3 but never confirmed.
	h.control.injectNextHeartbeat(fmt.Errorf("%w: timeout", ErrControlUnavailable))
	if _, err := r.Heartbeat(ctx, HealthReady); !errors.Is(err, ErrControlUnavailable) {
		t.Fatalf("got %v, want ErrControlUnavailable", err)
	}
	// The caller asks for a different health on retry; the pending report must
	// still be replayed byte-for-byte (same sequence, same payload), because a
	// changed payload under the same sequence is a conflict.
	h.svc.advance(time.Second)
	if _, err := r.Heartbeat(ctx, HealthUnhealthy); err != nil {
		t.Fatal(err)
	}
	reports := h.control.heartbeats()
	if len(reports) != 4 {
		t.Fatalf("reports sent = %d, want 4", len(reports))
	}
	if reports[2] != reports[3] {
		t.Fatalf("retry changed the report:\n first=%+v\n retry=%+v", reports[2], reports[3])
	}
	if reports[3].Sequence != 3 || reports[3].Health != HealthReady {
		t.Fatalf("replay = %+v, want seq 3 with the original ready payload", reports[3])
	}
	if r.Health() != HealthUnhealthy || r.Accepting() {
		t.Fatalf("local health must stay unhealthy after the replay: health=%s accepting=%v", r.Health(), r.Accepting())
	}
	// The next report uses the next sequence and the requested health.
	if _, err := r.Heartbeat(ctx, HealthUnhealthy); err != nil {
		t.Fatal(err)
	}
	next := h.control.nextHeartbeats(1)[0]
	if next.Sequence != 4 || next.Health != HealthUnhealthy {
		t.Fatalf("next report = %+v, want seq 4 unhealthy", next)
	}
}

func TestHeartbeatConflictStopsClaimingAndReregistersWithFreshInstance(t *testing.T) {
	h := newTestRegistrar(t, nil)
	r := h.registrar
	ctx := context.Background()
	first, err := r.Register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	firstInstance := r.InstanceID()
	if !r.Accepting() {
		t.Fatal("expected accepting before the conflict")
	}

	// Another instance supersedes the session on the control plane.
	h.svc.supersedeSession("worker-01")
	if _, err := r.Heartbeat(ctx, HealthReady); !errors.Is(err, ErrControlConflict) {
		t.Fatalf("superseded session: got %v, want ErrControlConflict", err)
	}
	if r.Accepting() || !r.NeedsRegistration() || r.SessionID() != "" {
		t.Fatalf("conflict must stop claiming at once: accepting=%v needs=%v", r.Accepting(), r.NeedsRegistration())
	}
	secondInstance := r.InstanceID()
	if secondInstance == firstInstance || !ValidInstanceID(secondInstance) {
		t.Fatalf("conflict must rotate the instance id: %q -> %q", firstInstance, secondInstance)
	}

	// While the other instance's session is live, registering again conflicts
	// and the node keeps not claiming.
	if _, err := r.Register(ctx); !errors.Is(err, ErrControlConflict) {
		t.Fatalf("registration during a live foreign session: got %v, want ErrControlConflict", err)
	}
	if r.Accepting() || !r.NeedsRegistration() {
		t.Fatal("must stay ineligible while registration conflicts")
	}

	// After the foreign lease expires the same instance registers and gets a
	// brand-new session.
	h.svc.advance(46 * time.Second)
	second, err := r.Register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if second.SessionID == first.SessionID || second.SessionID == "" {
		t.Fatalf("re-registration must yield a new session: first=%q second=%q", first.SessionID, second.SessionID)
	}
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !r.Accepting() {
		t.Fatal("re-registered worker should accept again after a ready report")
	}
	registers := h.control.registers()
	if len(registers) != 3 {
		t.Fatalf("register attempts = %d, want 3", len(registers))
	}
	if registers[0].InstanceID != firstInstance || registers[1].InstanceID != secondInstance || registers[2].InstanceID != secondInstance {
		t.Fatalf("instance ids across attempts: %+v", registers)
	}
	if registers[2].DiskID != "xfs-volume-01" {
		t.Fatalf("disk id changed across re-registration: %q", registers[2].DiskID)
	}
}

func TestLeaseExpiredResponseInvalidatesAndRegistersFreshInstance(t *testing.T) {
	h := newTestRegistrar(t, nil)
	r := h.registrar
	ctx := context.Background()
	first, err := r.Register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	firstInstance := r.InstanceID()
	h.svc.expireLease("worker-01")

	if _, err := r.Heartbeat(ctx, HealthReady); !errors.Is(err, ErrControlLeaseExpired) {
		t.Fatalf("got %v, want ErrControlLeaseExpired", err)
	}
	if !r.NeedsRegistration() || r.Accepting() {
		t.Fatal("410 must invalidate the session and stop claiming")
	}
	second, err := r.Register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if second.SessionID == first.SessionID {
		t.Fatal("new session must be fenced with a different session id")
	}
	if r.InstanceID() == firstInstance {
		t.Fatal("re-registration after an expired lease must use a fresh instance id")
	}
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !r.Accepting() {
		t.Fatal("expected accepting after re-registration and ready report")
	}
}

func TestDrainGateStopsAcceptingEvenWhenReady(t *testing.T) {
	h := newTestRegistrar(t, nil)
	r := h.registrar
	ctx := context.Background()
	if _, err := r.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !r.Accepting() {
		t.Fatal("expected accepting")
	}
	h.svc.setDraining("worker-01", true)
	lease, err := r.Heartbeat(ctx, HealthReady)
	if err != nil {
		t.Fatal(err)
	}
	if !lease.Draining || lease.AcceptingNewSandboxes {
		t.Fatalf("drained lease = %+v", lease)
	}
	if r.Accepting() {
		t.Fatal("a drained node must stop claiming new sandboxes")
	}
	// Heartbeats cannot clear the operator drain gate.
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if r.Accepting() {
		t.Fatal("heartbeat must not clear the drain gate")
	}
	h.svc.setDraining("worker-01", false)
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !r.Accepting() {
		t.Fatal("expected accepting after the operator cleared the drain")
	}
}

func TestCredentialRejectionStopsClaiming(t *testing.T) {
	h := newTestRegistrar(t, nil)
	r := h.registrar
	ctx := context.Background()
	if _, err := r.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	h.control.injectNextHeartbeat(fmt.Errorf("%w: token revoked", ErrControlCredential))
	if _, err := r.Heartbeat(ctx, HealthReady); !errors.Is(err, ErrControlCredential) {
		t.Fatalf("got %v, want ErrControlCredential", err)
	}
	if r.Accepting() {
		t.Fatal("a rejected credential must stop claiming")
	}
	// Further heartbeats are refused locally instead of hammering the control plane.
	before := len(h.control.heartbeats())
	if _, err := r.Heartbeat(ctx, HealthReady); !errors.Is(err, ErrNoActiveSession) {
		t.Fatalf("after credential rejection: got %v, want ErrNoActiveSession", err)
	}
	if got := len(h.control.heartbeats()); got != before {
		t.Fatalf("heartbeat was sent despite the rejected credential: %d -> %d", before, got)
	}
	if h.control.registers() != nil && len(h.control.registers()) != 1 {
		t.Fatalf("unexpected registrations: %+v", h.control.registers())
	}
	// Register reports the same rejection and keeps the node ineligible.
	h.control.injectNextRegister(fmt.Errorf("%w: token expired", ErrControlCredential))
	if _, err := r.Register(ctx); !errors.Is(err, ErrControlCredential) {
		t.Fatalf("register: got %v, want ErrControlCredential", err)
	}
	if r.Accepting() {
		t.Fatal("still ineligible after rejected registration")
	}
}

type switchingCapacity struct {
	mu     sync.Mutex
	value  WorkerCapacity
	failed bool
}

func (s *switchingCapacity) Capacity() (WorkerCapacity, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed {
		return WorkerCapacity{}, errors.New("meminfo unreadable")
	}
	return s.value, nil
}

func (s *switchingCapacity) setFailed(failed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failed = failed
}

func TestCapacityFailureReportsUnhealthyWithZeroCapacity(t *testing.T) {
	provider := &switchingCapacity{value: testCapacityValue()}
	h := newTestRegistrar(t, provider)
	r := h.registrar
	ctx := context.Background()
	if _, err := r.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !r.Accepting() {
		t.Fatal("expected accepting")
	}

	provider.setFailed(true)
	lease, err := r.Heartbeat(ctx, HealthReady)
	if !errors.Is(err, ErrCapacityUnavailable) {
		t.Fatalf("capacity failure: got %v, want ErrCapacityUnavailable", err)
	}
	if lease.SessionID == "" || lease.LastSequence != 2 {
		t.Fatalf("the unhealthy report should still be accepted as sequence 2: %+v", lease)
	}
	if lease.AcceptingNewSandboxes {
		t.Fatalf("unhealthy lease must not be accepting: %+v", lease)
	}
	sent := h.control.nextHeartbeats(1)[0]
	if sent.Health != HealthUnhealthy || sent.Capacity != (WorkerCapacity{}) {
		t.Fatalf("capacity failure report = %+v, want unhealthy with zero capacity", sent)
	}
	if r.Health() != HealthUnhealthy || r.Accepting() {
		t.Fatalf("local state after capacity failure: health=%s accepting=%v", r.Health(), r.Accepting())
	}

	// Once the probe recovers the next report is ready again.
	provider.setFailed(false)
	if _, err := r.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !r.Accepting() {
		t.Fatal("expected accepting after capacity recovered and ready was accepted")
	}
	reports := h.control.heartbeats()
	if reports[len(reports)-1].Sequence != 3 || reports[len(reports)-1].Capacity != testCapacityValue() {
		t.Fatalf("recovered report = %+v", reports[len(reports)-1])
	}
}

func TestRestartKeepsNodeAndDiskIdentityButUsesAFreshInstance(t *testing.T) {
	stateDir := t.TempDir()
	ctx := context.Background()
	first := newTestRegistrarWith(t, stateDir, "worker-01", "xfs-volume-01", nil, nil)
	if _, err := first.registrar.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := first.registrar.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	oldSession := first.registrar.SessionID()
	oldInstance := first.registrar.InstanceID()
	oldIdentity := first.registrar.Identity()

	// A restarted process on the same node and disk shares the durable
	// identity but presents a fresh instance id. It talks to the same control
	// plane, which still holds the first process's live session.
	restarted := newRegistrarOn(t, first.svc, stateDir, "worker-01", "xfs-volume-01", nil, nil)
	if restarted.registrar.Identity() != oldIdentity {
		t.Fatalf("restart changed the durable identity: %+v -> %+v", oldIdentity, restarted.registrar.Identity())
	}
	if restarted.registrar.InstanceID() == oldInstance {
		t.Fatal("a restarted process must generate a fresh instance id")
	}
	// While the old process's lease is live, the replacement is refused and
	// must keep claiming nothing.
	if _, err := restarted.registrar.Register(ctx); !errors.Is(err, ErrControlConflict) {
		t.Fatalf("restart during a live session: got %v, want ErrControlConflict", err)
	}
	if restarted.registrar.Accepting() {
		t.Fatal("a replacement process must not claim work before it owns a session")
	}
	// The control plane still holds the old lease; once it expires the fresh
	// instance registers under the same worker and disk.
	restarted.svc.advance(46 * time.Second)
	lease, err := restarted.registrar.Register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lease.SessionID == oldSession {
		t.Fatal("the new instance must receive a new session fence")
	}
	if _, err := restarted.registrar.Heartbeat(ctx, HealthReady); err != nil {
		t.Fatal(err)
	}
	if !restarted.registrar.Accepting() {
		t.Fatal("restarted process should accept after ready was confirmed")
	}

	// A state directory recorded for another node is refused.
	if _, err := NewRegistrar(RegistrarOptions{
		Control: newFakeControl(newFakeWorkerService()), Identity: mustIdentityStore(t, stateDir),
		WorkerID: "worker-02", DiskID: "xfs-volume-01", Capacity: testCapacity,
	}); !errors.Is(err, ErrDifferentWorker) {
		t.Fatalf("different worker: got %v, want ErrDifferentWorker", err)
	}
	// A different disk on the same state directory is refused too.
	if _, err := NewRegistrar(RegistrarOptions{
		Control: newFakeControl(newFakeWorkerService()), Identity: mustIdentityStore(t, stateDir),
		WorkerID: "worker-01", DiskID: "xfs-volume-02", Capacity: testCapacity,
	}); !errors.Is(err, ErrDifferentDisk) {
		t.Fatalf("different disk: got %v, want ErrDifferentDisk", err)
	}
	recorded, found, err := mustIdentityStore(t, stateDir).Load()
	if err != nil || !found || recorded.DiskID != "xfs-volume-01" || recorded.WorkerID != "worker-01" {
		t.Fatalf("identity after refusals = %+v found=%v err=%v", recorded, found, err)
	}
}

func mustIdentityStore(t *testing.T, dir string) *IdentityStore {
	t.Helper()
	store, err := NewIdentityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestRegisterRetryReusesInstanceUntilASessionExists(t *testing.T) {
	h := newTestRegistrar(t, nil)
	r := h.registrar
	ctx := context.Background()
	instance := r.InstanceID()
	h.control.injectNextRegister(fmt.Errorf("%w: connection reset", ErrControlUnavailable))
	if _, err := r.Register(ctx); !errors.Is(err, ErrControlUnavailable) {
		t.Fatalf("got %v, want ErrControlUnavailable", err)
	}
	// A transport failure says nothing about the registration, so the process
	// keeps its instance id and the retry is idempotent on the server.
	if r.InstanceID() != instance {
		t.Fatal("transport failure must not rotate the instance id")
	}
	if _, err := r.Register(ctx); err != nil {
		t.Fatal(err)
	}
	registers := h.control.registers()
	if len(registers) != 2 || registers[0].InstanceID != instance || registers[1].InstanceID != instance {
		t.Fatalf("register attempts = %+v", registers)
	}
	// Replaying the same registration for the active session is safe.
	if _, err := r.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if got := h.control.registers(); len(got) != 3 || got[2].InstanceID != instance {
		t.Fatalf("idempotent re-register = %+v", got)
	}
	if r.InstanceID() != instance {
		t.Fatal("idempotent replay must keep the same instance")
	}
}

func TestRegistrarRunReportsReplaysAndStopsOnCancel(t *testing.T) {
	svc := newFakeWorkerService()
	svc.creds["worker-01"] = "node-token-01"
	control := newFakeControl(svc)
	identity := mustIdentityStore(t, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var sleeps []time.Duration
	var acceptingSeen []bool
	var registrar *Registrar
	sleep := func(_ context.Context, d time.Duration) error {
		sleeps = append(sleeps, d)
		svc.advance(d)
		acceptingSeen = append(acceptingSeen, registrar.Accepting())
		if len(sleeps) >= 5 {
			cancel()
			return context.Canceled
		}
		return nil
	}
	var err error
	registrar, err = NewRegistrar(RegistrarOptions{
		Control: control, Identity: identity, WorkerID: "worker-01", DiskID: "xfs-volume-01",
		Capacity: testCapacity, Now: svc.currentTime, MinHeartbeatInterval: time.Second, RetryInterval: time.Second, Sleep: sleep,
	})
	if err != nil {
		t.Fatal(err)
	}
	healthCalls := 0
	health := func() Health {
		healthCalls++
		if healthCalls <= 2 {
			return HealthReconciling
		}
		return HealthReady
	}
	// One unavailable response: the loop must replay the same report.
	control.injectNextHeartbeat(fmt.Errorf("%w: 503", ErrControlUnavailable))
	err = registrar.Run(ctx, health)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
	if got := len(control.registers()); got != 1 {
		t.Fatalf("registrations = %d, want 1", got)
	}
	reports := control.heartbeats()
	if len(reports) < 4 {
		t.Fatalf("heartbeats = %d, want at least 4: %+v", len(reports), reports)
	}
	if reports[0] != reports[1] {
		t.Fatalf("the unconfirmed report was not replayed unchanged:\n %+v\n %+v", reports[0], reports[1])
	}
	if reports[0].Sequence != 1 || reports[0].Health != HealthReconciling {
		t.Fatalf("first report = %+v", reports[0])
	}
	if reports[2].Sequence != 2 {
		t.Fatalf("sequence after confirmation = %d, want 2", reports[2].Sequence)
	}
	last := reports[len(reports)-1]
	if last.Health != HealthReady {
		t.Fatalf("last report = %+v, want ready", last)
	}
	if !registrar.Accepting() || registrar.SessionID() == "" {
		t.Fatalf("after Run: accepting=%v session=%q", registrar.Accepting(), registrar.SessionID())
	}
	if len(sleeps) < 3 || sleeps[0] != time.Second {
		t.Fatalf("sleeps = %v, want a retry interval first", sleeps)
	}
	if sleeps[1] < 15*time.Second {
		t.Fatalf("heartbeat interval sleep = %v, want the server-recommended 15s", sleeps[1])
	}
	foundAccepting := false
	for _, value := range acceptingSeen {
		if value {
			foundAccepting = true
		}
	}
	if !foundAccepting {
		t.Fatalf("Run never became accepting: %v", acceptingSeen)
	}
}

func TestRegistrarRunRecoversFromSessionConflict(t *testing.T) {
	svc := newFakeWorkerService()
	svc.creds["worker-01"] = "node-token-01"
	control := newFakeControl(svc)
	identity := mustIdentityStore(t, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var sleeps int
	var registrar *Registrar
	sleep := func(_ context.Context, d time.Duration) error {
		sleeps++
		svc.advance(d)
		if sleeps >= 70 {
			cancel()
			return context.Canceled
		}
		return nil
	}
	var err error
	registrar, err = NewRegistrar(RegistrarOptions{
		Control: control, Identity: identity, WorkerID: "worker-01", DiskID: "xfs-volume-01",
		Capacity: testCapacity, Now: svc.currentTime, MinHeartbeatInterval: time.Second, RetryInterval: time.Second, Sleep: sleep,
	})
	if err != nil {
		t.Fatal(err)
	}
	// First heartbeat conflicts right after registration, while the server
	// still considers the session live: the loop must rotate the instance and
	// back off until the old lease expires and a new session is granted.
	control.injectNextHeartbeat(fmt.Errorf("%w: superseded", ErrControlConflict))
	if err := registrar.Run(ctx, func() Health { return HealthReady }); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
	registers := control.registers()
	if len(registers) < 2 {
		t.Fatalf("expected a re-registration attempt, got %d", len(registers))
	}
	if registers[0].InstanceID == registers[1].InstanceID {
		t.Fatal("re-registration after conflict must use a fresh instance id")
	}
	if !registrar.Accepting() || registrar.SessionID() == "" {
		t.Fatalf("Run did not recover a session: accepting=%v session=%q lastErr=%v", registrar.Accepting(), registrar.SessionID(), registrar.LastError())
	}
	// After recovery, the sequence restarted at 1 for the new session.
	reports := control.heartbeats()
	last := reports[len(reports)-1]
	if last.SessionID != registrar.SessionID() || last.Sequence < 1 || last.Health != HealthReady {
		t.Fatalf("last report = %+v, session=%q", last, registrar.SessionID())
	}
}

func TestNewRegistrarValidation(t *testing.T) {
	identity := mustIdentityStore(t, t.TempDir())
	control := newFakeControl(newFakeWorkerService())
	cases := []struct {
		name string
		opts RegistrarOptions
	}{
		{"no control plane", RegistrarOptions{Identity: identity, WorkerID: "worker-01", DiskID: "disk", Capacity: testCapacity}},
		{"no identity store", RegistrarOptions{Control: control, WorkerID: "worker-01", DiskID: "disk", Capacity: testCapacity}},
		{"no capacity", RegistrarOptions{Control: control, Identity: identity, WorkerID: "worker-01", DiskID: "disk"}},
		{"bad worker id", RegistrarOptions{Control: control, Identity: identity, WorkerID: "bad/id", DiskID: "disk", Capacity: testCapacity}},
		{"bad disk id", RegistrarOptions{Control: control, Identity: identity, WorkerID: "worker-01", DiskID: "", Capacity: testCapacity}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewRegistrar(tc.opts); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
	// A bad instance generator is rejected rather than sending a malformed UUID.
	if _, err := NewRegistrar(RegistrarOptions{
		Control: control, Identity: identity, WorkerID: "worker-01", DiskID: "disk", Capacity: testCapacity,
		NewInstanceID: func() (string, error) { return "not-a-uuid", nil },
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("bad instance generator: got %v, want ErrInvalidInput", err)
	}
	// Invalid health values are rejected before anything is sent.
	r, err := NewRegistrar(RegistrarOptions{
		Control: control, Identity: identity, WorkerID: "worker-01", DiskID: "disk", Capacity: testCapacity,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Heartbeat(context.Background(), Health("sleeping")); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid health: got %v, want ErrInvalidInput", err)
	}
	if _, err := r.Heartbeat(context.Background(), HealthReady); !errors.Is(err, ErrNoActiveSession) {
		t.Fatalf("heartbeat before registration: got %v, want ErrNoActiveSession", err)
	}
	if !reflect.DeepEqual(r.Identity().WorkerID, "worker-01") {
		t.Fatalf("identity = %+v", r.Identity())
	}
}
