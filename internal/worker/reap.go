package worker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// ReaperEngine is the part of the Docker adapter the reaper needs. It is
// deliberately narrower than the worker's lifecycle: a reaper never creates or
// starts anything, so a bug in it cannot produce a second copy of a task.
type ReaperEngine interface {
	Inspect(ctx context.Context, ref string) (*runtime.ContainerInfo, error)
	Stop(ctx context.Context, ref string, grace time.Duration) error
	Remove(ctx context.Context, ref string) error
}

// ReapStatus classifies what the reaper did with one record.
type ReapStatus string

const (
	// ReapStopped means the container was still running past its deadline, was
	// stopped, was confirmed to have exited, and was removed.
	ReapStopped ReapStatus = "stopped"
	// ReapCollected means the container had already exited past its deadline.
	// Its exit code was read and the container was removed.
	ReapCollected ReapStatus = "collected"
	// ReapRetired means the record described a container that no longer exists,
	// so the record was retired without touching Docker's state.
	ReapRetired ReapStatus = "retired"
	// ReapNotDue means the deadline has not passed; nothing was done.
	ReapNotDue ReapStatus = "not_due"
	// ReapHeld means another process holds the container's lock: the worker is
	// still working on it, so reaping it now would race the start path.
	ReapHeld ReapStatus = "held"
	// ReapForeign means the record belongs to another node. A node never stops
	// another node's containers.
	ReapForeign ReapStatus = "foreign"
	// ReapFailed means the end of the container could not be confirmed, so the
	// record was kept and the next pass tries again.
	ReapFailed ReapStatus = "failed"
)

// Reaped is one line of a reaper pass.
type Reaped struct {
	// Container is the container name from the record.
	Container string
	// TaskID, Kind and Attempt identify the attempt the record belongs to.
	TaskID  string
	Kind    string
	Attempt int
	// Status is what the pass did.
	Status ReapStatus
	// ExitCode is the container's exit code when it was observed after it
	// stopped. It is only meaningful for ReapStopped and ReapCollected.
	ExitCode int64
	// Deadline is the deadline from the record.
	Deadline time.Time
	// Reason explains a status that did not reap the container.
	Reason string
}

// ReapReport is the outcome of one reaper pass.
type ReapReport struct {
	// Entries lists every record the pass looked at, in store order.
	Entries []Reaped
	// NodeID is the node the pass ran for.
	NodeID string
	// At is when the pass ran.
	At time.Time
}

// Failed counts the records that still need another pass. A failure is not
// fatal to the pass: a stuck container must not stop the others from being
// reaped.
func (r ReapReport) Failed() int {
	n := 0
	for _, entry := range r.Entries {
		if entry.Status == ReapFailed {
			n++
		}
	}
	return n
}

// Reaped counts the containers the pass ended and removed.
func (r ReapReport) Reaped() int {
	n := 0
	for _, entry := range r.Entries {
		if entry.Status == ReapStopped || entry.Status == ReapCollected {
			n++
		}
	}
	return n
}

// Summary renders a one-line description for the node log.
func (r ReapReport) Summary() string {
	retired := 0
	for _, entry := range r.Entries {
		if entry.Status == ReapRetired {
			retired++
		}
	}
	return fmt.Sprintf("reap on %s: %d records, %d stopped, %d retired, %d failed",
		r.NodeID, len(r.Entries), r.Reaped(), retired, r.Failed())
}

// Reaper ends the containers whose deadline has passed when their worker is
// gone.
//
// It is the one component that acts on a container without a live worker, and
// it acts only on trusted local records. A container with no record is never
// touched here (reconciliation reports it as unknown instead): without a
// deadline there is nothing that says when it should end.
//
// Every step is ordered so that the record outlives the container. The record
// is retired only after the container is confirmed gone, so a crash anywhere in
// the pass leaves a record that the next pass picks up again.
type Reaper struct {
	store  *DeadlineStore
	engine ReaperEngine
	nodeID string
	grace  time.Duration
	// now is the clock that decides whether a deadline has passed. It is a
	// field so tests can place records relative to a fixed time.
	now func() time.Time
}

// NewReaper wires a reaper to the node's record directory and its Docker
// adapter. The node id is required: a record written by another node is not
// this node's to stop.
func NewReaper(store *DeadlineStore, engine ReaperEngine, nodeID string, grace time.Duration) (*Reaper, error) {
	if store == nil {
		return nil, errors.New("worker: a deadline store is required to reap")
	}
	if engine == nil {
		return nil, errors.New("worker: a container lifecycle is required to reap")
	}
	if strings.TrimSpace(nodeID) == "" {
		return nil, errors.New("worker: a node id is required to reap")
	}
	if grace < 0 {
		return nil, fmt.Errorf("worker: stop grace %s must not be negative", grace)
	}
	return &Reaper{
		store:  store,
		engine: engine,
		nodeID: nodeID,
		grace:  grace,
		now:    func() time.Time { return time.Now().UTC() },
	}, nil
}

// Reap runs one pass over every record in the store.
//
// A record the store cannot read is an error: it may be the only trace of a
// container still running, so the pass refuses to report success. Everything
// else - an unreachable engine, a container that will not stop - is reported
// per record, because one stuck container must not hide the others.
func (r *Reaper) Reap(ctx context.Context) (ReapReport, error) {
	records, err := r.store.List()
	if err != nil {
		return ReapReport{}, fmt.Errorf("worker: cannot read deadline records to reap: %w", err)
	}
	report := ReapReport{NodeID: r.nodeID, At: r.now(), Entries: make([]Reaped, 0, len(records))}
	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		report.Entries = append(report.Entries, r.reapOne(ctx, rec))
	}
	return report, nil
}

// reapOne handles one record. The caller has already read the record, so a
// failure here is about the container, not about the record directory.
func (r *Reaper) reapOne(ctx context.Context, rec DeadlineRecord) Reaped {
	entry := Reaped{
		Container: rec.Container,
		TaskID:    rec.TaskID,
		Kind:      rec.Kind,
		Attempt:   rec.Attempt,
		Deadline:  rec.Deadline,
	}
	if rec.NodeID != r.nodeID {
		entry.Status = ReapForeign
		entry.Reason = "record belongs to node " + rec.NodeID
		return entry
	}
	if rec.Deadline.After(r.now()) {
		entry.Status = ReapNotDue
		return entry
	}

	// The lock is what separates "the worker died" from "the worker is still
	// bringing this container up". A held lock is not an error: the start path
	// owns the container and will stop it at its deadline.
	lock, err := r.store.Lock(rec.Container)
	if err != nil {
		if errors.Is(err, ErrLocked) {
			entry.Status = ReapHeld
			entry.Reason = "the worker still holds this container"
			return entry
		}
		entry.Status = ReapFailed
		entry.Reason = err.Error()
		return entry
	}
	defer lock.Release()

	info, err := r.engine.Inspect(ctx, rec.Container)
	if err != nil {
		if runtime.IsNotFound(err) {
			// Nothing to stop. The attempt either never got as far as a
			// container or was removed out of band; either way the record is
			// the only thing left and it is past its deadline.
			if rmErr := r.store.Remove(rec.Container); rmErr != nil {
				entry.Status = ReapFailed
				entry.Reason = "the container is gone but its record could not be retired: " + rmErr.Error()
				return entry
			}
			entry.Status = ReapRetired
			entry.Reason = "no container exists for this record"
			return entry
		}
		entry.Status = ReapFailed
		entry.Reason = "cannot inspect the container: " + err.Error()
		return entry
	}
	if info != nil && !info.ManagedByExecnook() {
		entry.Status = ReapFailed
		entry.Reason = "the container at this name is not managed by execnook"
		return entry
	}

	running := info != nil && info.State.Running
	if running {
		if err := r.engine.Stop(ctx, rec.Container, r.grace); err != nil {
			entry.Status = ReapFailed
			entry.Reason = "stop failed: " + err.Error()
			return entry
		}
		// A stop request is not proof of an end. Inspecting again is what makes
		// "the container ended" an observation rather than an assumption.
		if info, err = r.engine.Inspect(ctx, rec.Container); err != nil {
			if runtime.IsNotFound(err) {
				if rmErr := r.store.Remove(rec.Container); rmErr != nil {
					entry.Status = ReapFailed
					entry.Reason = "the container disappeared but its record could not be retired: " + rmErr.Error()
					return entry
				}
				entry.Status = ReapStopped
				entry.Reason = "the container was gone after stop"
				return entry
			}
			entry.Status = ReapFailed
			entry.Reason = "cannot confirm the container stopped: " + err.Error()
			return entry
		}
		if info != nil && info.State.Running {
			entry.Status = ReapFailed
			entry.Reason = "the container is still running after stop"
			return entry
		}
	}

	exitCode := int64(0)
	if info != nil {
		exitCode = info.State.ExitCode
	}
	if err := r.engine.Remove(ctx, rec.Container); err != nil {
		entry.Status = ReapFailed
		entry.Reason = "the container ended but could not be removed: " + err.Error()
		return entry
	}
	if err := r.store.Remove(rec.Container); err != nil {
		entry.Status = ReapFailed
		entry.Reason = "the container is gone but its record could not be retired: " + err.Error()
		return entry
	}
	entry.ExitCode = exitCode
	if running {
		entry.Status = ReapStopped
	} else {
		entry.Status = ReapCollected
	}
	return entry
}
