package worker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// Lifecycle is the part of the Docker adapter a worker starts containers
// through. runtime.Lifecycle implements it; tests substitute their own.
type Lifecycle interface {
	Create(ctx context.Context, req runtime.ExecRequest) (*runtime.ContainerInfo, error)
	Start(ctx context.Context, ref string) error
}

// Starter starts one execution container, and is the only path from a task to
// a running container on this node.
//
// The order it enforces is the point of the type: the absolute deadline is
// durable before Docker is asked to create anything, and the per-container lock
// is held across the record, the create and the start so the reaper cannot
// decide the same container is expired while it is being born.
type Starter struct {
	store  *DeadlineStore
	engine Lifecycle
	nodeID string
	// now is the clock used to refuse attempts whose deadline has already
	// passed. It is a field so a test can place the attempt relative to a fixed
	// time.
	now func() time.Time
}

// NewStarter wires a starter to a record directory and a Docker adapter. The
// node identity is required because it is written into both the container
// labels and the local record: a container that cannot be attributed to this
// node must not be adopted by it.
func NewStarter(store *DeadlineStore, engine Lifecycle, nodeID string) (*Starter, error) {
	if store == nil {
		return nil, errors.New("worker: a deadline store is required")
	}
	if engine == nil {
		return nil, errors.New("worker: a container lifecycle is required")
	}
	if strings.TrimSpace(nodeID) == "" {
		return nil, errors.New("worker: a node id is required")
	}
	return &Starter{
		store:  store,
		engine: engine,
		nodeID: nodeID,
		now:    func() time.Time { return time.Now().UTC() },
	}, nil
}

// StartRequest is one attempt to run a command or a file helper.
type StartRequest struct {
	// Deadline is the absolute time by which the container must be gone. It is
	// computed by the control plane as the earlier of the command's run limit
	// and the sandbox's latest expiry, and is required: an attempt without one
	// cannot be started, because nothing could guarantee it ever stops.
	Deadline time.Time
	// Container is the container request. NodeID and Name are filled in by
	// Start from the starter's node and the deterministic container name.
	Container runtime.ExecRequest
	// BeforeStart prepares local observation while the container is still stopped.
	BeforeStart func(context.Context, string) error
}

// Start records the deadline, creates the container and starts it.
//
// A failure before Create means nothing was started: no deadline, a deadline in
// the past, or a record that could not be made durable all return an error with
// the engine untouched. A failure after the record exists keeps the record, so
// a container that may have been created is still visible to the reaper and to
// reconciliation instead of leaking silently; the termination path removes the
// record once the container is confirmed gone.
func (s *Starter) Start(ctx context.Context, req StartRequest) (*runtime.ContainerInfo, error) {
	if req.Deadline.IsZero() {
		return nil, fmt.Errorf("%w: refusing to start %s", ErrNoDeadline, req.Container.TaskID)
	}
	deadline := req.Deadline.UTC()
	if !deadline.After(s.now()) {
		return nil, fmt.Errorf("%w: %s was due at %s", ErrDeadlinePassed, req.Container.TaskID, deadline.Format(time.RFC3339))
	}

	container := req.Container
	container.NodeID = s.nodeID
	name, err := runtime.ContainerName(container.TaskID, container.Kind, container.Attempt)
	if err != nil {
		return nil, err
	}
	if container.Name != "" && container.Name != name {
		return nil, fmt.Errorf("worker: container name %q does not match the deterministic name %q of this attempt", container.Name, name)
	}
	container.Name = name

	lock, err := s.store.Lock(name)
	if err != nil {
		return nil, err
	}
	defer lock.Release()

	record := DeadlineRecord{
		Container: name,
		TaskID:    container.TaskID,
		Kind:      string(container.Kind),
		Attempt:   container.Attempt,
		NodeID:    s.nodeID,
		Workspace: container.Workspace,
		Deadline:  deadline,
	}
	if err := s.store.Persist(record); err != nil {
		return nil, fmt.Errorf("worker: refusing to start %s without a persisted deadline: %w", name, err)
	}

	info, err := s.engine.Create(ctx, container)
	if err != nil {
		return nil, fmt.Errorf("worker: %s was not started: create failed: %w", name, err)
	}
	ref := name
	if info != nil && info.ID != "" {
		ref = info.ID
	}
	if req.BeforeStart != nil {
		if err := req.BeforeStart(ctx, ref); err != nil {
			return nil, fmt.Errorf("worker: %s observation setup failed: %w", name, err)
		}
	}
	if err := s.engine.Start(ctx, ref); err != nil {
		return nil, fmt.Errorf("worker: %s may have been created but did not start: %w", name, err)
	}
	if info == nil {
		info = &runtime.ContainerInfo{ID: ref, Name: name}
	}
	return info, nil
}
