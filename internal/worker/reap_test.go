package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// reapEngine is a scripted Docker adapter. It keeps a container table so a test
// can describe the node's real state - running, exited, absent - and see
// exactly which lifecycle calls the reaper made.
type reapEngine struct {
	calls      []string
	containers map[string]runtime.ContainerInfo
	inspectErr error
	stopErr    error
	removeErr  error
	// onStop runs after a successful stop and lets a test decide what the stop
	// actually did to the container.
	onStop func(name string, e *reapEngine)
}

func newReapEngine() *reapEngine {
	return &reapEngine{containers: make(map[string]runtime.ContainerInfo)}
}

func (e *reapEngine) Inspect(_ context.Context, ref string) (*runtime.ContainerInfo, error) {
	e.calls = append(e.calls, "inspect:"+ref)
	if e.inspectErr != nil {
		return nil, e.inspectErr
	}
	info, ok := e.containers[ref]
	if !ok {
		return nil, &runtime.APIError{Op: "inspect", StatusCode: 404, Message: "no such container"}
	}
	return &info, nil
}

func (e *reapEngine) Stop(_ context.Context, ref string, _ time.Duration) error {
	e.calls = append(e.calls, "stop:"+ref)
	if e.stopErr != nil {
		return e.stopErr
	}
	if e.onStop != nil {
		e.onStop(ref, e)
		return nil
	}
	info := e.containers[ref]
	info.State.Running = false
	e.containers[ref] = info
	return nil
}

func (e *reapEngine) Remove(_ context.Context, ref string) error {
	e.calls = append(e.calls, "remove:"+ref)
	if e.removeErr != nil {
		return e.removeErr
	}
	delete(e.containers, ref)
	return nil
}

// managedContainer builds the inspect view of a container this node owns.
func managedContainer(name string, running bool, exitCode int64) runtime.ContainerInfo {
	return runtime.ContainerInfo{
		ID:   "id-" + name,
		Name: name,
		Config: runtime.ContainerDetails{Labels: map[string]string{
			runtime.LabelManagedBy: "execnook",
		}},
		State: runtime.ContainerState{Running: running, ExitCode: exitCode},
	}
}

// newTestReaper wires a reaper over a fresh store and a scripted engine.
func newTestReaper(t *testing.T) (*Reaper, *DeadlineStore, *reapEngine) {
	t.Helper()
	store := newTestStore(t)
	engine := newReapEngine()
	reaper, err := NewReaper(store, engine, "node-a", 5*time.Second)
	if err != nil {
		t.Fatalf("NewReaper: %v", err)
	}
	return reaper, store, engine
}

// expiredRecord persists a record whose deadline has passed, which is the state
// a worker leaves behind when it dies while a container runs.
func expiredRecord(t *testing.T, store *DeadlineStore) DeadlineRecord {
	t.Helper()
	rec := testRecord(t, "task-1", time.Now().UTC().Add(-time.Minute).Truncate(time.Second))
	if err := store.Persist(rec); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	return rec
}

// The acceptance for this item: a worker that died leaves a running container
// and its record; the reaper must be able to confirm that container ended.
func TestReapStopsAnExpiredContainerOfACrashedWorker(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := expiredRecord(t, store)
	engine.containers[rec.Container] = managedContainer(rec.Container, true, 7)

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if len(report.Entries) != 1 {
		t.Fatalf("report has %d entries, want 1", len(report.Entries))
	}
	entry := report.Entries[0]
	if entry.Status != ReapStopped {
		t.Fatalf("status = %q (%s), want stopped", entry.Status, entry.Reason)
	}
	if entry.ExitCode != 7 {
		t.Fatalf("exit code = %d, want the observed 7", entry.ExitCode)
	}
	wantCalls := []string{"inspect:" + rec.Container, "stop:" + rec.Container, "inspect:" + rec.Container, "remove:" + rec.Container}
	if strings.Join(engine.calls, ",") != strings.Join(wantCalls, ",") {
		t.Fatalf("calls = %v, want %v", engine.calls, wantCalls)
	}
	if _, err := store.Load(rec.Container); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("the record was not retired after the container ended: %v", err)
	}
	if report.Reaped() != 1 || report.Failed() != 0 {
		t.Fatalf("report = %d reaped, %d failed; want 1 and 0", report.Reaped(), report.Failed())
	}
}

func TestReapCollectsAContainerThatAlreadyExited(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := expiredRecord(t, store)
	engine.containers[rec.Container] = managedContainer(rec.Container, false, 3)

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	entry := report.Entries[0]
	if entry.Status != ReapCollected {
		t.Fatalf("status = %q (%s), want collected", entry.Status, entry.Reason)
	}
	if entry.ExitCode != 3 {
		t.Fatalf("exit code = %d, want 3", entry.ExitCode)
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "stop:") {
			t.Fatalf("a stopped container was stopped again: %v", engine.calls)
		}
	}
	if _, err := store.Load(rec.Container); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("the record was not retired: %v", err)
	}
}

func TestReapSkipsAContainerTheWorkerStillHolds(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := expiredRecord(t, store)
	engine.containers[rec.Container] = managedContainer(rec.Container, true, 0)

	held, err := store.Lock(rec.Container)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	defer held.Release()

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if entry := report.Entries[0]; entry.Status != ReapHeld {
		t.Fatalf("status = %q (%s), want held", entry.Status, entry.Reason)
	}
	if len(engine.calls) != 0 {
		t.Fatalf("the reaper touched a container the worker owns: %v", engine.calls)
	}
	if _, err := store.Load(rec.Container); err != nil {
		t.Fatalf("the record of a live attempt was removed: %v", err)
	}
}

func TestReapLeavesAnAttemptBeforeItsDeadline(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := testRecord(t, "task-1", time.Now().UTC().Add(time.Hour))
	if err := store.Persist(rec); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	engine.containers[rec.Container] = managedContainer(rec.Container, true, 0)

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if entry := report.Entries[0]; entry.Status != ReapNotDue {
		t.Fatalf("status = %q (%s), want not_due", entry.Status, entry.Reason)
	}
	if len(engine.calls) != 0 {
		t.Fatalf("an attempt that is not due was touched: %v", engine.calls)
	}
	if _, err := store.Load(rec.Container); err != nil {
		t.Fatalf("the record of an attempt that is not due was removed: %v", err)
	}
}

func TestReapIgnoresAnotherNodesRecord(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := testRecord(t, "task-1", time.Now().UTC().Add(-time.Minute))
	rec.NodeID = "node-b"
	if err := store.Persist(rec); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	engine.containers[rec.Container] = managedContainer(rec.Container, true, 0)

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if entry := report.Entries[0]; entry.Status != ReapForeign {
		t.Fatalf("status = %q (%s), want foreign", entry.Status, entry.Reason)
	}
	if len(engine.calls) != 0 {
		t.Fatalf("another node's container was touched: %v", engine.calls)
	}
	if _, err := store.Load(rec.Container); err != nil {
		t.Fatalf("another node's record was removed: %v", err)
	}
}

func TestReapRetiresARecordWhoseContainerNeverExisted(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := expiredRecord(t, store)

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if entry := report.Entries[0]; entry.Status != ReapRetired {
		t.Fatalf("status = %q (%s), want retired", entry.Status, entry.Reason)
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "stop:") || strings.HasPrefix(call, "remove:") {
			t.Fatalf("a container that does not exist was acted on: %v", engine.calls)
		}
	}
	if _, err := store.Load(rec.Container); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("the record of a vanished container was kept: %v", err)
	}
}

func TestReapRetiresTheRecordWhenTheContainerDisappearsDuringStop(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := expiredRecord(t, store)
	engine.containers[rec.Container] = managedContainer(rec.Container, true, 0)
	engine.onStop = func(name string, e *reapEngine) { delete(e.containers, name) }

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if entry := report.Entries[0]; entry.Status != ReapStopped {
		t.Fatalf("status = %q (%s), want stopped", entry.Status, entry.Reason)
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "remove:") {
			t.Fatalf("a container that was already gone was removed: %v", engine.calls)
		}
	}
	if _, err := store.Load(rec.Container); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("the record was not retired: %v", err)
	}
}

func TestReapKeepsTheRecordWhenStopFails(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := expiredRecord(t, store)
	engine.containers[rec.Container] = managedContainer(rec.Container, true, 0)
	engine.stopErr = errors.New("engine said no")

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	entry := report.Entries[0]
	if entry.Status != ReapFailed {
		t.Fatalf("status = %q (%s), want failed", entry.Status, entry.Reason)
	}
	if !strings.Contains(entry.Reason, "stop failed") {
		t.Fatalf("reason %q does not explain the failed stop", entry.Reason)
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "remove:") {
			t.Fatalf("a container that may still run was removed: %v", engine.calls)
		}
	}
	if _, err := store.Load(rec.Container); err != nil {
		t.Fatalf("the record was retired without a confirmed end: %v", err)
	}
	if report.Failed() != 1 {
		t.Fatalf("Failed() = %d, want 1", report.Failed())
	}
}

func TestReapKeepsTheRecordWhenTheContainerSurvivesStop(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := expiredRecord(t, store)
	engine.containers[rec.Container] = managedContainer(rec.Container, true, 0)
	engine.onStop = func(string, *reapEngine) {} // the stop request changes nothing

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	entry := report.Entries[0]
	if entry.Status != ReapFailed {
		t.Fatalf("status = %q (%s), want failed", entry.Status, entry.Reason)
	}
	if !strings.Contains(entry.Reason, "still running") {
		t.Fatalf("reason %q does not say the container survived", entry.Reason)
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "remove:") {
			t.Fatalf("a running container was removed: %v", engine.calls)
		}
	}
	if _, err := store.Load(rec.Container); err != nil {
		t.Fatalf("the record was retired without a confirmed end: %v", err)
	}
}

func TestReapKeepsTheRecordWhenRemoveFails(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := expiredRecord(t, store)
	engine.containers[rec.Container] = managedContainer(rec.Container, true, 0)
	engine.removeErr = errors.New("engine said no")

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if entry := report.Entries[0]; entry.Status != ReapFailed {
		t.Fatalf("status = %q (%s), want failed", entry.Status, entry.Reason)
	}
	if _, err := store.Load(rec.Container); err != nil {
		t.Fatalf("the record was retired while the container still exists: %v", err)
	}
}

func TestReapDoesNotTouchAForeignContainerAtOurName(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	rec := expiredRecord(t, store)
	engine.containers[rec.Container] = runtime.ContainerInfo{
		ID:   "id-foreign",
		Name: rec.Container,
		Config: runtime.ContainerDetails{Labels: map[string]string{
			runtime.LabelManagedBy: "someone-else",
		}},
		State: runtime.ContainerState{Running: true},
	}

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if entry := report.Entries[0]; entry.Status != ReapFailed {
		t.Fatalf("status = %q (%s), want failed", entry.Status, entry.Reason)
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "stop:") || strings.HasPrefix(call, "remove:") {
			t.Fatalf("a container this node does not manage was acted on: %v", engine.calls)
		}
	}
	if _, err := store.Load(rec.Container); err != nil {
		t.Fatalf("the record was retired although its container was not handled: %v", err)
	}
}

func TestReapKeepsGoingAfterAFailure(t *testing.T) {
	reaper, store, engine := newTestReaper(t)
	first := testRecord(t, "task-1", time.Now().UTC().Add(-2*time.Minute))
	if err := store.Persist(first); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	second := testRecord(t, "task-2", time.Now().UTC().Add(-time.Minute))
	if err := store.Persist(second); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	engine.containers[first.Container] = managedContainer(first.Container, true, 0)
	engine.containers[second.Container] = managedContainer(second.Container, true, 0)

	// The engine refuses the first stop and nothing about the second.
	engine.onStop = func(name string, e *reapEngine) {
		if name == first.Container {
			return // stays running: an unconfirmed end
		}
		info := e.containers[name]
		info.State.Running = false
		e.containers[name] = info
	}

	report, err := reaper.Reap(context.Background())
	if err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if len(report.Entries) != 2 {
		t.Fatalf("report has %d entries, want 2", len(report.Entries))
	}
	statuses := map[string]ReapStatus{}
	for _, entry := range report.Entries {
		statuses[entry.Container] = entry.Status
	}
	if statuses[first.Container] != ReapFailed {
		t.Fatalf("the stuck container is %q, want failed", statuses[first.Container])
	}
	if statuses[second.Container] != ReapStopped {
		t.Fatalf("the healthy container is %q, want stopped", statuses[second.Container])
	}
	if !strings.Contains(report.Summary(), "2 records") {
		t.Fatalf("summary %q does not describe both records", report.Summary())
	}
	if _, err := store.Load(first.Container); err != nil {
		t.Fatalf("the stuck container's record was retired: %v", err)
	}
}

func TestReapStopsWhenTheContextEnds(t *testing.T) {
	reaper, store, _ := newTestReaper(t)
	expiredRecord(t, store)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := reaper.Reap(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Reap after cancellation returned %v, want context.Canceled", err)
	}
}

func TestReapFailsOnAnUnreadableRecordDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a directory regardless of its mode")
	}
	store := newTestStore(t)
	os.Chmod(store.Dir(), 0o000)
	t.Cleanup(func() { os.Chmod(store.Dir(), 0o700) })

	reaper, err := NewReaper(store, newReapEngine(), "node-a", 5*time.Second)
	if err != nil {
		t.Fatalf("NewReaper: %v", err)
	}
	if _, err := reaper.Reap(context.Background()); err == nil {
		t.Fatal("an unreadable record directory must be an error, not an empty pass")
	}
}

func TestNewReaperValidatesItsInputs(t *testing.T) {
	store := newTestStore(t)
	engine := newReapEngine()
	if _, err := NewReaper(nil, engine, "node-a", 0); err == nil {
		t.Fatal("a reaper without a store must be rejected")
	}
	if _, err := NewReaper(store, nil, "node-a", 0); err == nil {
		t.Fatal("a reaper without an engine must be rejected")
	}
	if _, err := NewReaper(store, engine, "  ", 0); err == nil {
		t.Fatal("a reaper without a node id must be rejected")
	}
	if _, err := NewReaper(store, engine, "node-a", -time.Second); err == nil {
		t.Fatal("a negative grace period must be rejected")
	}
}

// The state directory has to be usable by a separate process, so the reaper
// must accept a path that does not exist yet and create it like the worker does.
func TestNewReaperCreatesItsStateDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state", "deadlines")
	store, err := NewDeadlineStore(dir)
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	if _, err := NewReaper(store, newReapEngine(), "node-a", time.Second); err != nil {
		t.Fatalf("NewReaper: %v", err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("state directory: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", dir)
	}
}
