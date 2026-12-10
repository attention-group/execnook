package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// fakeLister serves a fixed node inventory to reconciliation.
type fakeLister struct {
	rows  []runtime.ContainerSummary
	err   error
	calls int
	node  string
}

func (f *fakeLister) ListManaged(_ context.Context, nodeID string) ([]runtime.ContainerSummary, error) {
	f.calls++
	f.node = nodeID
	if f.err != nil {
		return nil, f.err
	}
	return f.rows, nil
}

// summary builds a listed container for one attempt.
func summary(t *testing.T, taskID string, kind runtime.Kind, attempt int, nodeID, state string) runtime.ContainerSummary {
	t.Helper()
	name, err := runtime.ContainerName(taskID, kind, attempt)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	return runtime.ContainerSummary{
		ID:    "id-" + name,
		Names: []string{"/" + name},
		Labels: map[string]string{
			runtime.LabelManagedBy: "execnook",
			runtime.LabelTask:      taskID,
			runtime.LabelKind:      string(kind),
			runtime.LabelAttempt:   itoa(attempt),
			runtime.LabelNode:      nodeID,
		},
		State: state,
	}
}

// itoa keeps the test helper independent of strconv formatting choices.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	digits := ""
	for n > 0 {
		digits = string(rune('0'+n%10)) + digits
		n /= 10
	}
	return digits
}

// newReconciler wires reconciliation over a fresh store and a fake inventory.
func newReconciler(t *testing.T, rows ...runtime.ContainerSummary) (*Reconciler, *DeadlineStore, *fakeLister) {
	t.Helper()
	store := newTestStore(t)
	lister := &fakeLister{rows: rows}
	reconciler, err := NewReconciler(store, lister, "node-a")
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	reconciler.now = func() time.Time { return time.Date(2026, 12, 9, 9, 0, 0, 0, time.UTC) }
	return reconciler, store, lister
}

func TestReconcileKeepsRunningAttemptThatHasARecord(t *testing.T) {
	row := summary(t, "task_1", runtime.KindExec, 1, "node-a", "running")
	reconciler, store, lister := newReconciler(t, row)
	if err := store.Persist(testRecord(t, "task_1", time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC))); err != nil {
		t.Fatalf("persist: %v", err)
	}

	report, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if lister.node != "node-a" {
		t.Errorf("inventory was asked for node %q", lister.node)
	}
	if len(report.Known) != 1 || len(report.Unknown) != 0 || len(report.Missing) != 0 {
		t.Fatalf("unexpected report: %+v", report)
	}
	entry := report.Known[0]
	if entry.Status != StatusAdopted || entry.Action != ActionKeep || !entry.Running {
		t.Errorf("entry = %+v, want an adopted running attempt", entry)
	}
	if !entry.Deadline.Equal(time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("deadline = %s", entry.Deadline)
	}
	if report.NeedsAttention() {
		t.Error("a node whose containers all have records needs no operator")
	}
}

func TestReconcileMarksExpiredRunningAttemptForTheReaper(t *testing.T) {
	row := summary(t, "task_1", runtime.KindExec, 1, "node-a", "running")
	reconciler, store, _ := newReconciler(t, row)
	if err := store.Persist(testRecord(t, "task_1", time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC))); err != nil {
		t.Fatalf("persist: %v", err)
	}

	report, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(report.Known) != 1 || report.Known[0].Status != StatusExpired {
		t.Fatalf("report = %+v, want one expired attempt", report)
	}
	if report.Known[0].Action != ActionKeep {
		t.Error("an expired attempt is left to the reaper, not removed during reconciliation")
	}
}

func TestReconcileReportsFinishedAttempt(t *testing.T) {
	row := summary(t, "task_1", runtime.KindExec, 1, "node-a", "exited")
	reconciler, store, _ := newReconciler(t, row)
	if err := store.Persist(testRecord(t, "task_1", time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC))); err != nil {
		t.Fatalf("persist: %v", err)
	}

	report, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(report.Known) != 1 || report.Known[0].Status != StatusFinished {
		t.Fatalf("report = %+v, want one finished attempt", report)
	}
}

func TestReconcileNeverRerunsUnknownContainer(t *testing.T) {
	// The container exists, the worker has no record of it, and the only way a
	// node could "help" is to start the task again. That must not happen: the
	// engine below counts every call, and reconciliation must make none beyond
	// the inventory itself.
	row := summary(t, "task_9", runtime.KindExec, 1, "node-a", "running")
	reconciler, store, lister := newReconciler(t, row)
	engine := &fakeEngine{}
	starter, err := NewStarter(store, engine, "node-a")
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}

	report, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(report.Unknown) != 1 {
		t.Fatalf("report = %+v, want one unknown container", report)
	}
	entry := report.Unknown[0]
	if entry.Status != StatusUnknown || entry.Action != ActionReport || !entry.Running {
		t.Errorf("entry = %+v", entry)
	}
	if entry.TaskID != "task_9" {
		t.Errorf("unknown entry lost the task identity: %+v", entry)
	}
	if !report.NeedsAttention() {
		t.Error("an unaccounted running container needs an operator")
	}

	// Nothing was started, and reconciliation left no record behind: the
	// attempt stays unknown instead of being adopted by a local guess.
	if len(engine.calls) != 0 {
		t.Fatalf("reconciliation touched the engine: %v", engine.calls)
	}
	if lister.calls != 1 {
		t.Errorf("inventory was read %d times", lister.calls)
	}
	if _, err := store.Load(row.Name()); !errors.Is(err, ErrNoDeadline) {
		t.Errorf("reconciliation invented a record: %v", err)
	}
	// The deadline is relative to the wall clock on purpose: this assertion is
	// about reconciliation not blocking a fresh attempt, so it must stay true
	// no matter when the suite runs. A calendar literal here would silently
	// become "already passed" and break the build on that date.
	if _, err := starter.Start(context.Background(), StartRequest{Deadline: time.Now().UTC().Add(time.Hour), Container: execRequest()}); err != nil {
		t.Fatalf("starter should still work for a new attempt: %v", err)
	}
}

func TestReconcileReportsRecordWithoutContainer(t *testing.T) {
	reconciler, store, _ := newReconciler(t)
	if err := store.Persist(testRecord(t, "task_1", time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC))); err != nil {
		t.Fatalf("persist: %v", err)
	}

	report, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(report.Missing) != 1 || len(report.Known) != 0 {
		t.Fatalf("report = %+v, want one missing container", report)
	}
	if report.Missing[0].TaskID != "task_1" || report.Missing[0].Action != ActionReport {
		t.Errorf("missing entry = %+v", report.Missing[0])
	}
	// The record is kept: only the termination path removes it.
	if _, err := store.Load(report.Missing[0].Container); err != nil {
		t.Errorf("reconciliation removed a record: %v", err)
	}
}

func TestReconcileIgnoresAnotherNodesContainers(t *testing.T) {
	row := summary(t, "task_1", runtime.KindExec, 1, "node-b", "running")
	reconciler, store, _ := newReconciler(t, row)
	if err := store.Persist(testRecord(t, "task_1", time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC))); err != nil {
		t.Fatalf("persist: %v", err)
	}

	report, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(report.Foreign) != 1 || report.Foreign[0].NodeID != "node-b" {
		t.Fatalf("report = %+v, want one foreign container", report)
	}
	if len(report.Known) != 0 || len(report.Unknown) != 0 {
		t.Error("another node's container must not be adopted or flagged as unknown")
	}
}

func TestReconcileRejectsAContainerWhoseNameContradictsItsLabels(t *testing.T) {
	row := summary(t, "task_1", runtime.KindExec, 1, "node-a", "running")
	row.Names = []string{"/exn-task-7-exec-1"}
	reconciler, _, _ := newReconciler(t, row)

	report, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(report.Unknown) != 1 {
		t.Fatalf("report = %+v, want the contradiction reported as unknown", report)
	}
	if report.Unknown[0].Action != ActionReport {
		t.Error("a contradictory container must not be acted on")
	}
}

func TestReconcileRejectsUnusableLabels(t *testing.T) {
	row := summary(t, "task_1", runtime.KindExec, 1, "node-a", "running")
	row.Labels[runtime.LabelAttempt] = "first"
	reconciler, _, _ := newReconciler(t, row)

	report, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(report.Unknown) != 1 || report.Unknown[0].TaskID != "" {
		t.Fatalf("report = %+v, want an unidentifiable container reported", report)
	}
}

func TestReconcileSkipsContainersWithoutTheManagedLabel(t *testing.T) {
	row := summary(t, "task_1", runtime.KindExec, 1, "node-a", "running")
	delete(row.Labels, runtime.LabelManagedBy)
	reconciler, _, _ := newReconciler(t, row)

	report, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(report.Known)+len(report.Unknown)+len(report.Missing)+len(report.Foreign) != 0 {
		t.Fatalf("a container without our label was reconciled: %+v", report)
	}
}

func TestReconcileFailsWhenTheNodeCannotBeRead(t *testing.T) {
	reconciler, _, lister := newReconciler(t)
	lister.err = errors.New("socket unreachable")

	report, err := reconciler.Reconcile(context.Background())
	if err == nil {
		t.Fatal("an unreadable inventory must fail reconciliation")
	}
	if len(report.Known)+len(report.Unknown) != 0 {
		t.Errorf("a failed run returned a partial report: %+v", report)
	}
}

func TestReconcileFailsWhenARecordIsUnreadable(t *testing.T) {
	reconciler, store, _ := newReconciler(t)
	if err := os.WriteFile(filepath.Join(store.Dir(), "exn-task-1-exec-1.json"), []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write corrupt record: %v", err)
	}

	if _, err := reconciler.Reconcile(context.Background()); err == nil {
		t.Fatal("an unreadable record must fail reconciliation instead of being skipped")
	}
}

func TestReconcileIsReadOnlyAndRepeatable(t *testing.T) {
	row := summary(t, "task_1", runtime.KindExec, 1, "node-a", "running")
	reconciler, store, _ := newReconciler(t, row)
	if err := store.Persist(testRecord(t, "task_1", time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC))); err != nil {
		t.Fatalf("persist: %v", err)
	}
	before, err := os.ReadDir(store.Dir())
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}

	first, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	second, err := reconciler.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if len(first.Known) != len(second.Known) || first.Known[0].Status != second.Known[0].Status {
		t.Errorf("reconciliation is not repeatable: %+v vs %+v", first, second)
	}
	after, err := os.ReadDir(store.Dir())
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(before) != len(after) {
		t.Errorf("reconciliation changed the record directory: %d entries became %d", len(before), len(after))
	}
}

func TestNewReconcilerRequiresItsDependencies(t *testing.T) {
	store := newTestStore(t)
	if _, err := NewReconciler(nil, &fakeLister{}, "node-a"); err == nil {
		t.Error("a nil store must be rejected")
	}
	if _, err := NewReconciler(store, nil, "node-a"); err == nil {
		t.Error("a nil inventory must be rejected")
	}
	if _, err := NewReconciler(store, &fakeLister{}, ""); err == nil {
		t.Error("an empty node id must be rejected")
	}
}
