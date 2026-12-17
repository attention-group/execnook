package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrNoActiveSession means the registrar has no session it may send a report
// on: it has never registered, its session was invalidated by a conflict or an
// expiry, or the credential was rejected. The caller must register again (or
// fix the credential) before anything can be claimed.
var ErrNoActiveSession = errors.New("worker: no active control-plane session")

// RegistrarOptions configures a Registrar. Control, Identity, WorkerID, DiskID
// and Capacity are required; the function fields and intervals have defaults
// suitable for tests and production.
type RegistrarOptions struct {
	Control  WorkerControlPlane
	Identity *IdentityStore
	WorkerID string
	DiskID   string
	Capacity CapacityProvider
	// Now is the local clock. Lease validity is always computed from the
	// local observation time plus the server-reported remaining duration, so
	// clock skew between node and control plane cannot extend a lease.
	Now func() time.Time
	// NewInstanceID generates a fresh UUID for each process start and for
	// every re-registration after a lost session.
	NewInstanceID func() (string, error)
	// MinHeartbeatInterval is the shortest sleep between accepted heartbeats.
	MinHeartbeatInterval time.Duration
	// RetryInterval is the wait after a failed registration or report.
	RetryInterval time.Duration
	// Sleep waits for d or until ctx is done; tests replace it to drive the
	// Run loop without real delays.
	Sleep func(ctx context.Context, d time.Duration) error
}

// Registrar is the node half of the worker registration contract: it owns the
// stable identity, the process instance, the fenced session, the heartbeat
// sequence and the eligibility gate.
//
// The single question it answers for the rest of the worker is Accepting():
// may this node claim a new sandbox right now? It is true only while a ready
// health has been accepted, the last confirmed lease is still valid on the
// local monotonic clock, the control plane has not drained the node, and the
// session has not been invalidated. A lost node therefore stops claiming by
// itself even before the control plane notices, and a network failure never
// makes it claim longer than the lease it actually confirmed.
type Registrar struct {
	control       WorkerControlPlane
	identityStore *IdentityStore
	identity      WorkerIdentity
	workerID      string
	diskID        string
	capacity      CapacityProvider
	now           func() time.Time
	newInstanceID func() (string, error)
	minHeartbeat  time.Duration
	retryInterval time.Duration
	sleep         func(ctx context.Context, d time.Duration) error

	mu             sync.Mutex
	instanceID     string
	sessionID      string
	health         Health
	lease          WorkerLease
	leaseExpires   time.Time
	lastAccepted   int64
	pending        *HeartbeatReport
	sessionInvalid bool
	authFailed     bool
	blocked        bool
	lastErr        error
}

// NewRegistrar validates the options, ensures the durable node identity (which
// refuses a different worker or disk), and generates this process's instance
// id. It does not contact the control plane; call Register or Run for that.
func NewRegistrar(opts RegistrarOptions) (*Registrar, error) {
	if opts.Control == nil {
		return nil, fmt.Errorf("%w: a control-plane client is required", ErrInvalidInput)
	}
	if opts.Identity == nil {
		return nil, fmt.Errorf("%w: an identity store is required", ErrInvalidInput)
	}
	if opts.Capacity == nil {
		return nil, fmt.Errorf("%w: a capacity provider is required", ErrInvalidInput)
	}
	if err := ValidateWorkerID(opts.WorkerID); err != nil {
		return nil, err
	}
	if err := ValidateDiskID(opts.DiskID); err != nil {
		return nil, err
	}
	identity, err := opts.Identity.Ensure(opts.WorkerID, opts.DiskID)
	if err != nil {
		return nil, err
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	newInstanceID := opts.NewInstanceID
	if newInstanceID == nil {
		newInstanceID = NewInstanceID
	}
	instanceID, err := newInstanceID()
	if err != nil {
		return nil, err
	}
	if !ValidInstanceID(instanceID) {
		return nil, fmt.Errorf("%w: generated instance id %q is not a lowercase UUID", ErrInvalidInput, instanceID)
	}
	minHeartbeat := opts.MinHeartbeatInterval
	if minHeartbeat <= 0 {
		minHeartbeat = time.Second
	}
	retryInterval := opts.RetryInterval
	if retryInterval <= 0 {
		retryInterval = time.Second
	}
	sleep := opts.Sleep
	if sleep == nil {
		sleep = sleepContext
	}
	return &Registrar{
		control:       opts.Control,
		identityStore: opts.Identity,
		identity:      identity,
		workerID:      opts.WorkerID,
		diskID:        opts.DiskID,
		capacity:      opts.Capacity,
		now:           now,
		newInstanceID: newInstanceID,
		minHeartbeat:  minHeartbeat,
		retryInterval: retryInterval,
		sleep:         sleep,
		instanceID:    instanceID,
		health:        HealthReconciling,
	}, nil
}

// Identity returns the durable identity loaded at construction.
func (r *Registrar) Identity() WorkerIdentity { return r.identity }

// WorkerID is the stable worker identifier.
func (r *Registrar) WorkerID() string { return r.workerID }

// DiskID is the stable disk identifier.
func (r *Registrar) DiskID() string { return r.diskID }

// InstanceID returns the UUID this process will present at its next
// registration. It changes only after a session is lost.
func (r *Registrar) InstanceID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.instanceID
}

// SessionID returns the active fenced session, or "" when there is none.
func (r *Registrar) SessionID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessionID
}

// Health returns the local health state last requested for reporting.
func (r *Registrar) Health() Health {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.health
}

// LastError returns the most recent control-plane or capacity error, if any.
func (r *Registrar) LastError() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastErr
}

// Lease returns the last confirmed lease and whether one is held.
func (r *Registrar) Lease() (WorkerLease, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessionID == "" || r.lease.SessionID == "" {
		return WorkerLease{}, false
	}
	return r.lease, true
}

// NeedsRegistration reports whether the node must register before it can send
// a report. It is true before the first registration and after any session
// invalidation (conflict, expiry, unknown session).
func (r *Registrar) NeedsRegistration() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessionID == "" || r.sessionInvalid
}

// LeaseRemaining returns how long the last confirmed lease remains valid on
// the local monotonic clock, clamped at zero. Without a confirmed lease it is
// zero.
func (r *Registrar) LeaseRemaining() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leaseRemainingLocked(r.now())
}

func (r *Registrar) leaseRemainingLocked(now time.Time) time.Duration {
	if r.sessionID == "" || r.sessionInvalid || r.leaseExpires.IsZero() {
		return 0
	}
	remaining := r.leaseExpires.Sub(now)
	if remaining < 0 {
		return 0
	}
	return remaining
}

// leaseValid reports whether the confirmed lease has not expired locally.
func (r *Registrar) leaseValidLocked(now time.Time) bool {
	if r.sessionID == "" || r.sessionInvalid || r.leaseExpires.IsZero() {
		return false
	}
	return now.Before(r.leaseExpires)
}

// Accepting reports whether the node may claim a new sandbox right now. Every
// condition is necessary: an accepted ready report, an unexpired lease on the
// local clock, no operator drain, a valid session and no blocking error.
func (r *Registrar) Accepting() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessionID == "" || r.sessionInvalid || r.authFailed || r.blocked {
		return false
	}
	if r.health != HealthReady {
		return false
	}
	if !r.leaseValidLocked(r.now()) {
		return false
	}
	if r.lease.Draining || !r.lease.AcceptingNewSandboxes {
		return false
	}
	return true
}

// Register calls the registration route. If a session exists but its lease
// has already expired locally, the session is dropped and a fresh instance id
// is used, as the contract requires for re-registration after expiry.
func (r *Registrar) Register(ctx context.Context) (WorkerLease, error) {
	r.mu.Lock()
	if r.sessionID != "" && !r.leaseValidLocked(r.now()) {
		r.invalidateSessionLocked()
	}
	instanceID := r.instanceID
	r.mu.Unlock()

	started := r.now()
	lease, _, err := r.control.Register(ctx, r.workerID, RegistrationRequest{
		DiskID:     r.diskID,
		InstanceID: instanceID,
	})

	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.lastErr = err
		if errors.Is(err, ErrControlCredential) || errors.Is(err, ErrControlForbidden) {
			r.authFailed = true
		}
		return WorkerLease{}, err
	}
	if err := lease.validate(r.workerID, ""); err != nil {
		r.lastErr = err
		r.blocked = true
		return WorkerLease{}, err
	}
	if r.instanceID != instanceID {
		// A concurrent invalidation rotated the instance while the request was
		// in flight; this lease belongs to a superseded attempt.
		r.lastErr = ErrNoActiveSession
		return WorkerLease{}, ErrNoActiveSession
	}
	r.sessionID = lease.SessionID
	r.lease = lease
	r.leaseExpires = started.Add(lease.LeaseExpiresAt.Sub(lease.ServerTime))
	r.lastAccepted = lease.LastSequence
	r.pending = nil
	r.sessionInvalid = false
	r.authFailed = false
	r.blocked = false
	r.health = HealthReconciling
	r.lastErr = nil
	return lease, nil
}

// Heartbeat sends one complete report. The requested health becomes the local
// health immediately (so a dependency failure stops claiming before the next
// round trip). If a previous report was not confirmed, the exact same sequence
// and payload are sent again; a new sequence is only used after the control
// plane accepted the previous one.
//
// If the capacity probe fails, the report is sent as unhealthy with zero
// capacity (so the control plane stops allocating to the node) and the
// capacity error is returned together with the accepted lease.
func (r *Registrar) Heartbeat(ctx context.Context, health Health) (WorkerLease, error) {
	if !ValidHealth(health) {
		return WorkerLease{}, fmt.Errorf("%w: unknown health %q", ErrInvalidInput, health)
	}
	r.mu.Lock()
	r.health = health
	if r.sessionID == "" || r.sessionInvalid || r.authFailed || r.blocked {
		r.lastErr = ErrNoActiveSession
		r.mu.Unlock()
		return WorkerLease{}, ErrNoActiveSession
	}
	var capacityErr error
	report := r.pending
	if report == nil {
		capacity, err := r.capacity.Capacity()
		if err != nil {
			capacityErr = wrapCapacityError(err)
			capacity = WorkerCapacity{}
			r.health = HealthUnhealthy
		} else if err := capacity.validate(); err != nil {
			capacityErr = fmt.Errorf("%w: capacity provider returned %v", ErrCapacityUnavailable, err)
			capacity = WorkerCapacity{}
			r.health = HealthUnhealthy
		}
		composed := HeartbeatReport{
			SessionID: r.sessionID,
			Sequence:  r.lastAccepted + 1,
			Health:    r.health,
			Capacity:  capacity,
		}
		r.pending = &composed
		report = &composed
	}
	payload := *report
	sessionID := r.sessionID
	r.mu.Unlock()

	started := r.now()
	lease, sendErr := r.control.Heartbeat(ctx, r.workerID, payload)

	r.mu.Lock()
	defer r.mu.Unlock()
	if sendErr != nil {
		r.lastErr = sendErr
		switch {
		case errors.Is(sendErr, ErrControlConflict),
			errors.Is(sendErr, ErrControlLeaseExpired),
			errors.Is(sendErr, ErrControlNotFound):
			// The session is unusable: stop claiming, rotate the instance and
			// register again. A conflict from a superseded session can never
			// be repaired by replaying reports.
			r.invalidateSessionLocked()
		case errors.Is(sendErr, ErrControlCredential), errors.Is(sendErr, ErrControlForbidden):
			r.authFailed = true
			r.pending = nil
		case errors.Is(sendErr, ErrControlRejected), errors.Is(sendErr, ErrControlProtocol):
			r.blocked = true
			r.pending = nil
		default:
			// Timeout, 503 or transport failure: the report was not
			// confirmed, so keep the pending payload and the last confirmed
			// lease. Accepting() keeps working until that lease expires.
		}
		if capacityErr != nil {
			return WorkerLease{}, errors.Join(capacityErr, sendErr)
		}
		return WorkerLease{}, sendErr
	}
	if r.sessionID != sessionID || r.sessionInvalid {
		r.lastErr = ErrNoActiveSession
		return WorkerLease{}, ErrNoActiveSession
	}
	if err := lease.validate(r.workerID, sessionID); err != nil {
		r.lastErr = err
		r.blocked = true
		r.pending = nil
		return WorkerLease{}, err
	}
	if lease.LastSequence != payload.Sequence {
		err := fmt.Errorf("%w: lease accepted sequence %d, reported %d", ErrControlProtocol, lease.LastSequence, payload.Sequence)
		r.lastErr = err
		r.blocked = true
		r.pending = nil
		return WorkerLease{}, err
	}
	r.lease = lease
	r.leaseExpires = started.Add(lease.LeaseExpiresAt.Sub(lease.ServerTime))
	r.lastAccepted = payload.Sequence
	r.pending = nil
	r.lastErr = capacityErr
	if capacityErr != nil {
		return lease, capacityErr
	}
	return lease, nil
}

func wrapCapacityError(err error) error {
	if errors.Is(err, ErrCapacityUnavailable) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrCapacityUnavailable, err)
}

// invalidateSessionLocked drops the current session and prepares a fresh
// instance id for the next registration. Callers must hold r.mu. The fresh
// instance matters: the control plane retains accepted instance ids and
// refuses to grant another session to one of them.
func (r *Registrar) invalidateSessionLocked() {
	r.sessionID = ""
	r.lease = WorkerLease{}
	r.leaseExpires = time.Time{}
	r.lastAccepted = 0
	r.pending = nil
	r.sessionInvalid = true
	r.blocked = false
	r.health = HealthReconciling
	if id, err := r.newInstanceID(); err == nil {
		r.instanceID = id
	} else {
		r.lastErr = err
	}
}

// Run is the long-lived worker loop: register, report health and capacity on
// the server-recommended interval, replay unconfirmed reports, and register
// again with a fresh instance id after a conflict or an expired lease.
//
// health is called before every report; it should return reconciling until the
// node has finished local recovery checks, ready once they passed, and
// unhealthy when a dependency fails. Run returns when ctx is done.
func (r *Registrar) Run(ctx context.Context, health func() Health) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		r.mu.Lock()
		authFailed := r.authFailed
		r.mu.Unlock()
		if authFailed {
			// A rejected credential cannot be fixed by retrying faster; wait
			// and try again in case the operator re-provisions it.
			if err := r.sleep(ctx, r.retryInterval); err != nil {
				return err
			}
			continue
		}
		if r.NeedsRegistration() {
			if _, err := r.Register(ctx); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err := r.sleep(ctx, r.retryInterval); err != nil {
					return err
				}
				continue
			}
		}
		state := HealthReady
		if health != nil {
			state = health()
		}
		lease, err := r.Heartbeat(ctx, state)
		if err != nil && lease.SessionID == "" {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if r.NeedsRegistration() {
				// Conflict or expiry already invalidated the session: register
				// again without waiting for the heartbeat interval.
				continue
			}
			if errors.Is(err, ErrNoActiveSession) {
				if err := r.sleep(ctx, r.retryInterval); err != nil {
					return err
				}
				continue
			}
			if err := r.sleep(ctx, r.retryInterval); err != nil {
				return err
			}
			continue
		}
		wait := time.Duration(lease.HeartbeatIntervalSeconds) * time.Second
		if wait < r.minHeartbeat {
			wait = r.minHeartbeat
		}
		// Never sleep past half of the remaining lease: renew while the last
		// confirmed lease is still valid, especially after a long outage.
		if remaining := r.LeaseRemaining(); remaining > 0 && wait > remaining/2 {
			wait = remaining / 2
			if wait < r.retryInterval {
				wait = r.retryInterval
			}
		}
		if err := r.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		d = time.Millisecond
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
