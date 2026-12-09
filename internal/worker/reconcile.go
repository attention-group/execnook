package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// Reconciliation is the step a worker takes before it accepts any work: it
// compares the node's actual containers with its own trusted deadline records
// and reports every disagreement.
//
// The rule it enforces is the one the design makes non-negotiable: a container
// the node cannot account for is never re-run. Reconciliation has no start
// path at all -- it cannot create, start or restart anything -- so a container
// that outlived its worker is reported, never resurrected as a second copy of
// the same task. Acting on it belongs to the reaper (which only trusts records)
// and to the termination path, both of which need a record to act on.
type ContainerLister interface {
	ListManaged(ctx context.Context, nodeID string) ([]runtime.ContainerSummary, error)
}

// ReconcileStatus classifies one container or one record.
type ReconcileStatus string

const (
	// StatusAdopted is a running container whose attempt has a trusted record
	// and whose deadline has not passed. The worker keeps it; its result is
	// collected and it is reaped at the deadline like any other attempt.
	StatusAdopted ReconcileStatus = "adopted"
	// StatusExpired is a running container whose deadline has passed. It is
	// reported so the reaper stops it; reconciliation does not stop it itself.
	StatusExpired ReconcileStatus = "expired"
	// StatusFinished is a container that is no longer running. Its record is
	// kept until the termination path confirms it is gone.
	StatusFinished ReconcileStatus = "finished"
	// StatusUnknown is a managed container with no trusted record on this node.
	// It is never re-run and never touched: nothing on this node can say when it
	// should stop.
	StatusUnknown ReconcileStatus = "unknown"
	// StatusMissing is a record whose container no longer exists, which happens
	// when a worker crashed between persisting the deadline and creating the
	// container, or when a container was removed out of band.
	StatusMissing ReconcileStatus = "missing"
	// StatusForeign is a managed container labelled for another node. It is
	// ignored: a node does not act on another node's containers.
	StatusForeign ReconcileStatus = "foreign"
)

// ReconcileAction is what the worker is allowed to do about an entry.
type ReconcileAction string

const (
	// ActionKeep means the container belongs to a known attempt and stays as it
	// is until its normal termination.
	ActionKeep ReconcileAction = "keep"
	// ActionReport means nothing on this node may act automatically. An operator
	// (or the control plane, once it has a record) decides.
	ActionReport ReconcileAction = "report"
)

// Reconciled is one line of the startup report.
type Reconciled struct {
	// Container is the container name when it is known.
	Container string
	// TaskID, Kind and Attempt identify the attempt the container claims, from
	// its trusted labels when they are readable and from its record otherwise.
	TaskID  string
	Kind    string
	Attempt int
	// NodeID is the node label the container carries.
	NodeID string
	// Status classifies the entry.
	Status ReconcileStatus
	// Action is what the worker may do about it.
	Action ReconcileAction
	// Running is the state the Engine reported.
	Running bool
	// Deadline is the attempt's deadline when a record exists.
	Deadline time.Time
	// Reason explains a status that needs a human or another component to act.
	Reason string
}

// Report is the outcome of a startup reconciliation.
type Report struct {
	// Known lists containers and records that agree with each other.
	Known []Reconciled
	// Unknown lists managed containers with no trusted record. They are never
	// re-run; each one needs an operator decision.
	Unknown []Reconciled
	// Missing lists records whose container is gone.
	Missing []Reconciled
	// Foreign lists managed containers labelled for another node.
	Foreign []Reconciled
	// NodeID is the node the report was produced for.
	NodeID string
	// At is when reconciliation ran.
	At time.Time
}

// NeedsAttention reports whether the node must be looked at by a human before
// it is trusted with more work. A missing container only needs the termination
// path to retire the record, so it is not counted here; an unknown container
// is, because nothing local will ever stop it.
func (r Report) NeedsAttention() bool { return len(r.Unknown) > 0 }

// Summary renders a one-line description for the node log.
func (r Report) Summary() string {
	return fmt.Sprintf("reconcile on %s: %d known, %d unknown, %d missing, %d foreign",
		r.NodeID, len(r.Known), len(r.Unknown), len(r.Missing), len(r.Foreign))
}

// Reconciler compares the node's containers with its records.
type Reconciler struct {
	store      *DeadlineStore
	containers ContainerLister
	nodeID     string
	now        func() time.Time
}

// NewReconciler wires reconciliation to the node's record directory and its
// container inventory. The node id is required because a container labelled for
// another node is not this node's business.
func NewReconciler(store *DeadlineStore, containers ContainerLister, nodeID string) (*Reconciler, error) {
	if store == nil {
		return nil, errors.New("worker: a deadline store is required for reconciliation")
	}
	if containers == nil {
		return nil, errors.New("worker: a container inventory is required for reconciliation")
	}
	if nodeID == "" {
		return nil, errors.New("worker: a node id is required for reconciliation")
	}
	return &Reconciler{
		store:      store,
		containers: containers,
		nodeID:     nodeID,
		now:        func() time.Time { return time.Now().UTC() },
	}, nil
}

// Reconcile builds the startup report. It mutates nothing: no container is
// started, stopped or removed and no record is written or deleted.
//
// An error means the node's inventory or its records could not be read, so the
// caller has no trustworthy picture of the node and must not accept work. A
// successful call may still describe containers that need an operator; that is
// reported, not turned into an error, because refusing to start the worker
// forever would not stop the container either.
func (r *Reconciler) Reconcile(ctx context.Context) (Report, error) {
	rows, err := r.containers.ListManaged(ctx, r.nodeID)
	if err != nil {
		return Report{}, fmt.Errorf("worker: cannot list containers for reconciliation: %w", err)
	}
	records, err := r.store.List()
	if err != nil {
		return Report{}, fmt.Errorf("worker: cannot read deadline records for reconciliation: %w", err)
	}
	byContainer := make(map[string]DeadlineRecord, len(records))
	for _, rec := range records {
		byContainer[rec.Container] = rec
	}

	report := Report{NodeID: r.nodeID, At: r.now()}
	seen := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		// The Engine filters on the managed label; the check is repeated so a
		// misbehaving filter can never make this worker adopt a foreign
		// container.
		if !row.ManagedByExecnook() {
			continue
		}
		name, taskID, kind, attempt, nodeID, refErr := row.AttemptRef()
		if refErr != nil {
			report.Unknown = append(report.Unknown, Reconciled{
				Container: row.Name(),
				NodeID:    nodeID,
				Status:    StatusUnknown,
				Action:    ActionReport,
				Running:   row.Running(),
				Reason:    "trusted labels cannot identify the attempt: " + refErr.Error(),
			})
			continue
		}
		if nodeID != r.nodeID {
			report.Foreign = append(report.Foreign, Reconciled{
				Container: name,
				TaskID:    taskID,
				Kind:      string(kind),
				Attempt:   attempt,
				NodeID:    nodeID,
				Status:    StatusForeign,
				Action:    ActionReport,
				Running:   row.Running(),
				Reason:    "container is labelled for another node",
			})
			continue
		}
		if actual := row.Name(); actual != "" && actual != name {
			report.Unknown = append(report.Unknown, Reconciled{
				Container: actual,
				TaskID:    taskID,
				Kind:      string(kind),
				Attempt:   attempt,
				NodeID:    nodeID,
				Status:    StatusUnknown,
				Action:    ActionReport,
				Running:   row.Running(),
				Reason:    fmt.Sprintf("container name %q contradicts the labels' deterministic name %q", actual, name),
			})
			continue
		}
		seen[name] = struct{}{}

		rec, ok := byContainer[name]
		if !ok {
			report.Unknown = append(report.Unknown, Reconciled{
				Container: name,
				TaskID:    taskID,
				Kind:      string(kind),
				Attempt:   attempt,
				NodeID:    nodeID,
				Status:    StatusUnknown,
				Action:    ActionReport,
				Running:   row.Running(),
				Reason:    "no trusted deadline record on this node: the attempt must not be re-run",
			})
			continue
		}

		status := StatusAdopted
		switch {
		case !row.Running():
			status = StatusFinished
		case !rec.Deadline.After(r.now()):
			status = StatusExpired
		}
		entry := Reconciled{
			Container: name,
			TaskID:    taskID,
			Kind:      string(kind),
			Attempt:   attempt,
			NodeID:    nodeID,
			Status:    status,
			Action:    ActionKeep,
			Running:   row.Running(),
			Deadline:  rec.Deadline,
		}
		if status == StatusExpired {
			entry.Reason = "deadline has passed while the container still runs: hand to the reaper"
		}
		report.Known = append(report.Known, entry)
	}

	for _, rec := range records {
		if _, ok := seen[rec.Container]; ok {
			continue
		}
		report.Missing = append(report.Missing, Reconciled{
			Container: rec.Container,
			TaskID:    rec.TaskID,
			Kind:      rec.Kind,
			Attempt:   rec.Attempt,
			NodeID:    rec.NodeID,
			Status:    StatusMissing,
			Action:    ActionReport,
			Deadline:  rec.Deadline,
			Reason:    "record exists but the container does not: the attempt was not created or was removed out of band",
		})
	}
	return report, nil
}
