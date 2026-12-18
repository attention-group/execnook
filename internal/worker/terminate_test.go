package worker

import (
	"context"
	"errors"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// cleanupEngine is a scripted Docker adapter for cleanup tests. It keeps the
// node's containers in a map and records every lifecycle call, so a test can
// assert the exact sequence cleanup produced.
type cleanupEngine struct {
	calls      []string
	events     *[]string
	containers map[string]*runtime.ContainerInfo
	meta       map[string]cleanupMeta
	// extra rows are appended to every ListManaged answer, for tests that
	// simulate a container appearing or surviving.
	extra    []runtime.ContainerSummary
	listFail error
	stopFail error
	rmFail   error
	onStop   func(name string, e *cleanupEngine)
	onList   func(call int, e *cleanupEngine)
	listCall int
}

type cleanupMeta struct {
	task, kind, node string
	attempt          int
	managed          bool
}

func newCleanupEngine(events *[]string) *cleanupEngine {
	return &cleanupEngine{
		events:     events,
		containers: make(map[string]*runtime.ContainerInfo),
		meta:       make(map[string]cleanupMeta),
	}
}

func (e *cleanupEngine) record(call string) {
	e.calls = append(e.calls, call)
	if e.events != nil {
		*e.events = append(*e.events, call)
	}
}

// add puts a container on the node under its deterministic attempt name.
func (e *cleanupEngine) add(t *testing.T, task string, kind runtime.Kind, attempt int, node string, running bool, exitCode int64) string {
	t.Helper()
	name, err := runtime.ContainerName(task, kind, attempt)
	if err != nil {
		t.Fatalf("ContainerName(%q, %q, %d): %v", task, kind, attempt, err)
	}
	labels := map[string]string{
		runtime.LabelManagedBy: "execnook",
		runtime.LabelTask:      task,
		runtime.LabelKind:      string(kind),
		runtime.LabelAttempt:   strconv.Itoa(attempt),
		runtime.LabelNode:      node,
	}
	e.containers[name] = &runtime.ContainerInfo{
		ID:     "id-" + name,
		Name:   name,
		Config: runtime.ContainerDetails{Labels: labels},
		State:  runtime.ContainerState{Running: running, ExitCode: exitCode},
	}
	e.meta[name] = cleanupMeta{task: task, kind: string(kind), node: node, attempt: attempt, managed: true}
	return name
}

func (e *cleanupEngine) ListManaged(_ context.Context, nodeID string) ([]runtime.ContainerSummary, error) {
	e.listCall++
	e.record("list:" + nodeID)
	if e.onList != nil {
		e.onList(e.listCall, e)
	}
	if e.listFail != nil {
		return nil, e.listFail
	}
	names := make([]string, 0, len(e.containers))
	for name := range e.containers {
		names = append(names, name)
	}
	sort.Strings(names)
	rows := make([]runtime.ContainerSummary, 0, len(names)+len(e.extra))
	for _, name := range names {
		info := e.containers[name]
		meta := e.meta[name]
		labels := map[string]string{
			runtime.LabelManagedBy: "execnook",
			runtime.LabelTask:      meta.task,
			runtime.LabelKind:      meta.kind,
			runtime.LabelAttempt:   itoa(meta.attempt),
			runtime.LabelNode:      meta.node,
		}
		if !meta.managed {
			delete(labels, runtime.LabelManagedBy)
		}
		state := "exited"
		if info.State.Running {
			state = "running"
		}
		rows = append(rows, runtime.ContainerSummary{
			ID:     info.ID,
			Names:  []string{"/" + name},
			Labels: labels,
			State:  state,
		})
	}
	rows = append(rows, e.extra...)
	return rows, nil
}

func (e *cleanupEngine) Inspect(_ context.Context, ref string) (*runtime.ContainerInfo, error) {
	e.record("inspect:" + ref)
	info, ok := e.containers[ref]
	if !ok {
		return nil, &runtime.APIError{Op: "inspect", StatusCode: 404, Message: "no such container"}
	}
	copied := *info
	return &copied, nil
}

func (e *cleanupEngine) Stop(_ context.Context, ref string, grace time.Duration) error {
	e.record("stop:" + ref)
	if e.stopFail != nil {
		return e.stopFail
	}
	if e.onStop != nil {
		e.onStop(ref, e)
		return nil
	}
	if info, ok := e.containers[ref]; ok {
		info.State.Running = false
	}
	return nil
}

func (e *cleanupEngine) Remove(_ context.Context, ref string) error {
	e.record("remove:" + ref)
	if e.rmFail != nil {
		return e.rmFail
	}
	delete(e.containers, ref)
	return nil
}

// cleanupWorkspaceRecord persists one deadline record linking a container to
// a workspace path.
func cleanupWorkspaceRecord(t *testing.T, store *DeadlineStore, task string, kind runtime.Kind, attempt int, node, workspace string) DeadlineRecord {
	t.Helper()
	name, err := runtime.ContainerName(task, kind, attempt)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	rec := DeadlineRecord{
		Version:    deadlineVersion,
		Container:  name,
		TaskID:     task,
		Kind:       string(kind),
		Attempt:    attempt,
		NodeID:     node,
		Workspace:  workspace,
		Deadline:   time.Now().UTC().Add(time.Hour),
		RecordedAt: time.Now().UTC(),
	}
	if err := store.Persist(rec); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	return rec
}

func TestTerminateStopsConfirmsRemovesAndRetiresImages(t *testing.T) {
	events := make([]string, 0)
	engine := newCleanupEngine(&events)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-clean-1"
	workspace := filepath.Join(root, sandbox)

	runningName := engine.add(t, "exe-run", runtime.KindExec, 1, node, true, 0)
	runningRec := cleanupWorkspaceRecord(t, store, "exe-run", runtime.KindExec, 1, node, workspace)
	exitedName := engine.add(t, "exe-exit", runtime.KindExec, 1, node, false, 7)
	exitedRec := cleanupWorkspaceRecord(t, store, "exe-exit", runtime.KindExec, 1, node, workspace)

	// An unrelated sandbox's container on the same node must not be touched.
	otherName := engine.add(t, "exe-other", runtime.KindExec, 1, node, true, 0)
	cleanupWorkspaceRecord(t, store, "exe-other", runtime.KindExec, 1, node, filepath.Join(root, "sbx-other"))

	term, err := NewSandboxTerminator(store, engine, node, root, 2*time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	result, err := term.Terminate(context.Background(), sandbox)
	if err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	if result.SandboxID != sandbox || len(result.Containers) != 2 {
		t.Fatalf("result = %+v, want two containers", result)
	}
	want := []string{
		"list:" + node,
		"inspect:" + exitedName,
		"remove:" + exitedName,
		"inspect:" + runningName,
		"stop:" + runningName,
		"inspect:" + runningName,
		"remove:" + runningName,
		"list:" + node,
	}
	if strings.Join(engine.calls, ",") != strings.Join(want, ",") {
		t.Fatalf("calls = %v\n want %v", engine.calls, want)
	}
	byName := map[string]ContainerTermination{}
	for _, c := range result.Containers {
		byName[c.Container] = c
	}
	if got := byName[runningName]; got.Action != TerminationRemovedRunning {
		t.Fatalf("running container action = %+v, want removed_running", got)
	}
	if got := byName[exitedName]; got.Action != TerminationRemovedExited || got.ExitCode != 7 {
		t.Fatalf("exited container = %+v, want removed_exited with exit code 7", got)
	}
	for _, rec := range []DeadlineRecord{runningRec, exitedRec} {
		if _, err := store.Load(rec.Container); !errors.Is(err, ErrNoDeadline) {
			t.Fatalf("record %s not retired: %v", rec.Container, err)
		}
	}
	if _, ok := engine.containers[otherName]; !ok {
		t.Fatalf("container of another sandbox was removed")
	}
	for _, call := range engine.calls {
		if strings.Contains(call, otherName) {
			t.Fatalf("unrelated container was touched: %v", engine.calls)
		}
	}
}

func TestTerminateTreatsATaskNamedAfterTheSandboxAsItsOwn(t *testing.T) {
	events := make([]string, 0)
	engine := newCleanupEngine(&events)
	store := newTestStore(t)
	const node, sandbox = "node-a", "sbx-direct"
	// No deadline record: attribution falls back to the task label naming the
	// sandbox itself.
	name := engine.add(t, sandbox, runtime.KindFiles, 1, node, true, 0)
	term, err := NewSandboxTerminator(store, engine, node, t.TempDir(), time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	result, err := term.Terminate(context.Background(), sandbox)
	if err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	if len(result.Containers) != 1 || result.Containers[0].Container != name || result.Containers[0].Action != TerminationRemovedRunning {
		t.Fatalf("result = %+v", result)
	}
	if len(engine.containers) != 0 {
		t.Fatalf("containers remain: %v", engine.containers)
	}
}

func TestTerminateRetiresAStaleRecordWithoutAContainer(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-stale"
	rec := cleanupWorkspaceRecord(t, store, "exe-gone", runtime.KindExec, 1, node, filepath.Join(root, sandbox))
	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	result, err := term.Terminate(context.Background(), sandbox)
	if err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	if len(result.Containers) != 1 || result.Containers[0].Action != TerminationAbsent {
		t.Fatalf("result = %+v, want one absent container", result)
	}
	if _, err := store.Load(rec.Container); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("stale record not retired: %v", err)
	}
	want := []string{"list:" + node, "inspect:" + rec.Container, "list:" + node}
	if strings.Join(engine.calls, ",") != strings.Join(want, ",") {
		t.Fatalf("calls = %v, want %v", engine.calls, want)
	}
}

func TestTerminateRefusesWhileAContainerIsLocked(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-locked"
	name := engine.add(t, "exe-lock", runtime.KindExec, 1, node, true, 0)
	cleanupWorkspaceRecord(t, store, "exe-lock", runtime.KindExec, 1, node, filepath.Join(root, sandbox))

	// Another process (reaper or a start in flight) holds the lock.
	lock, err := store.Lock(name)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	defer lock.Release()

	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	_, err = term.Terminate(context.Background(), sandbox)
	if !errors.Is(err, ErrSandboxBusy) {
		t.Fatalf("Terminate error = %v, want ErrSandboxBusy", err)
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "stop:") || strings.HasPrefix(call, "remove:") {
			t.Fatalf("locked container was acted on: %v", engine.calls)
		}
	}
	if !engine.containers[name].State.Running {
		t.Fatalf("locked container was changed")
	}
}

func TestTerminateRefusesAContainerItDoesNotManage(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-unmanaged"
	name := engine.add(t, "exe-x", runtime.KindExec, 1, node, true, 0)
	cleanupWorkspaceRecord(t, store, "exe-x", runtime.KindExec, 1, node, filepath.Join(root, sandbox))
	// The name is occupied by a container without the managed label.
	engine.containers[name].Config.Labels = map[string]string{runtime.LabelManagedBy: "someone-else"}

	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	_, err = term.Terminate(context.Background(), sandbox)
	if !errors.Is(err, ErrUnmanagedContainer) {
		t.Fatalf("Terminate error = %v, want ErrUnmanagedContainer", err)
	}
	if _, ok := engine.containers[name]; !ok {
		t.Fatalf("unmanaged container was removed")
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "stop:") || strings.HasPrefix(call, "remove:") {
			t.Fatalf("unmanaged container was acted on: %v", engine.calls)
		}
	}
}

func TestTerminateReportsAContainerThatSurvivesStop(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-survive"
	name := engine.add(t, "exe-s", runtime.KindExec, 1, node, true, 0)
	cleanupWorkspaceRecord(t, store, "exe-s", runtime.KindExec, 1, node, filepath.Join(root, sandbox))
	// A stop request that returns success but leaves the container running.
	engine.onStop = func(string, *cleanupEngine) {}

	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	_, err = term.Terminate(context.Background(), sandbox)
	if !errors.Is(err, ErrContainerStillRunning) {
		t.Fatalf("Terminate error = %v, want ErrContainerStillRunning", err)
	}
	if _, ok := engine.containers[name]; !ok {
		t.Fatalf("container that survived stop was removed")
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "remove:") {
			t.Fatalf("remove was called for a running container: %v", engine.calls)
		}
	}
	if _, err := store.Load(name); err != nil {
		t.Fatalf("record of a surviving container was retired: %v", err)
	}
}

func TestTerminateKeepsGoingAfterOneContainerFails(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-partial"
	first := engine.add(t, "exe-a", runtime.KindExec, 1, node, true, 0)
	second := engine.add(t, "exe-b", runtime.KindExec, 1, node, false, 0)
	cleanupWorkspaceRecord(t, store, "exe-a", runtime.KindExec, 1, node, filepath.Join(root, sandbox))
	cleanupWorkspaceRecord(t, store, "exe-b", runtime.KindExec, 1, node, filepath.Join(root, sandbox))
	engine.onStop = func(name string, e *cleanupEngine) {
		if name == first {
			// leaves first running; second is stopped normally
			return
		}
	}
	// first is running and survives stop; second is exited and must still be removed.
	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	result, err := term.Terminate(context.Background(), sandbox)
	if !errors.Is(err, ErrContainerStillRunning) {
		t.Fatalf("Terminate error = %v, want ErrContainerStillRunning", err)
	}
	if _, ok := engine.containers[first]; !ok {
		t.Fatalf("running container disappeared")
	}
	if _, ok := engine.containers[second]; ok {
		t.Fatalf("second container was not removed despite first failing")
	}
	if len(result.Containers) != 1 || result.Containers[0].Container != second {
		t.Fatalf("result = %+v, want only the second container handled", result)
	}
}

func TestTerminateFailsConfirmationWhenAnAttributedContainerRemains(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-remain2"
	engine.add(t, "exe-stuck", runtime.KindExec, 1, node, false, 0)
	cleanupWorkspaceRecord(t, store, "exe-stuck", runtime.KindExec, 1, node, filepath.Join(root, sandbox))
	// Simulate a container attributed to the sandbox appearing while teardown
	// runs: the confirming listing reports it, so termination must not claim
	// the sandbox is clear.
	ghostName, err := runtime.ContainerName(sandbox, runtime.KindFiles, 1)
	if err != nil {
		t.Fatal(err)
	}
	engine.onList = func(call int, e *cleanupEngine) {
		if call >= 2 {
			// A container whose task label is the sandbox id stays attributed
			// without a deadline record, so it is visible on the confirming list.
			e.extra = []runtime.ContainerSummary{{
				ID:    "id-ghost",
				Names: []string{"/" + ghostName},
				Labels: map[string]string{
					runtime.LabelManagedBy: "execnook",
					runtime.LabelTask:      sandbox,
					runtime.LabelKind:      string(runtime.KindFiles),
					runtime.LabelAttempt:   "1",
					runtime.LabelNode:      node,
				},
				State: "exited",
			}}
		}
	}
	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	_, err = term.Terminate(context.Background(), sandbox)
	if !errors.Is(err, ErrSandboxContainersRemain) {
		t.Fatalf("Terminate error = %v, want ErrSandboxContainersRemain", err)
	}
}

func TestTerminateRejectsUntrustedLabelsOnAnOwnedName(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-badlabels"
	rec := cleanupWorkspaceRecord(t, store, "exe-bad", runtime.KindExec, 1, node, filepath.Join(root, sandbox))
	// A managed-labelled row at the record's name whose attempt label is
	// unparseable must not be guessed at.
	engine.extra = []runtime.ContainerSummary{{
		ID:    "id-bad",
		Names: []string{"/" + rec.Container},
		Labels: map[string]string{
			runtime.LabelManagedBy: "execnook",
			runtime.LabelTask:      rec.TaskID,
			runtime.LabelKind:      rec.Kind,
			runtime.LabelAttempt:   "many",
			runtime.LabelNode:      node,
		},
		State: "running",
	}}
	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	_, err = term.Terminate(context.Background(), sandbox)
	if err == nil || !strings.Contains(err.Error(), "untrusted labels") {
		t.Fatalf("Terminate error = %v, want untrusted labels refusal", err)
	}
	for _, call := range engine.calls {
		if strings.HasPrefix(call, "stop:") || strings.HasPrefix(call, "remove:") {
			t.Fatalf("untrusted container was acted on: %v", engine.calls)
		}
	}
}

func TestTerminateIgnoresRecordsOfOtherNodes(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-foreign"
	// A record for the same workspace path written by another node must not be
	// acted on here.
	rec := cleanupWorkspaceRecord(t, store, "exe-b", runtime.KindExec, 1, "node-b", filepath.Join(root, sandbox))
	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	result, err := term.Terminate(context.Background(), sandbox)
	if err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	if len(result.Containers) != 0 {
		t.Fatalf("result = %+v, want nothing handled", result)
	}
	if _, err := store.Load(rec.Container); err != nil {
		t.Fatalf("foreign record was retired: %v", err)
	}
}

func TestRunningProbeCountsExistingContainersOfOneSandbox(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-probe"
	cleanupWorkspaceRecord(t, store, "exe-p", runtime.KindExec, 1, node, filepath.Join(root, sandbox))
	name := engine.add(t, "exe-p", runtime.KindExec, 1, node, false, 0)

	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	// A stopped container still has the workspace bind-mounted in its own
	// namespace, so existence counts as a hold.
	running, err := term.Running(context.Background(), sandbox)
	if err != nil || !running {
		t.Fatalf("Running = %v, %v; want true, nil", running, err)
	}
	if running, err := term.Running(context.Background(), "sbx-other"); err != nil || running {
		t.Fatalf("Running(other) = %v, %v; want false, nil", running, err)
	}
	if _, err := term.Terminate(context.Background(), sandbox); err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	if _, ok := engine.containers[name]; ok {
		t.Fatalf("container still present")
	}
	if running, err := term.Running(context.Background(), sandbox); err != nil || running {
		t.Fatalf("Running after terminate = %v, %v; want false, nil", running, err)
	}
	engine.listFail = errors.New("engine down")
	if _, err := term.Running(context.Background(), sandbox); err == nil {
		t.Fatalf("Running with a failing engine reported no error")
	}
}

func TestTerminateRemovesAContainerThatVanishesAfterStop(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	root := t.TempDir()
	const node, sandbox = "node-a", "sbx-vanish"
	name := engine.add(t, "exe-v", runtime.KindExec, 1, node, true, 0)
	rec := cleanupWorkspaceRecord(t, store, "exe-v", runtime.KindExec, 1, node, filepath.Join(root, sandbox))
	engine.onStop = func(name string, e *cleanupEngine) { delete(e.containers, name) }
	term, err := NewSandboxTerminator(store, engine, node, root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	result, err := term.Terminate(context.Background(), sandbox)
	if err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	if len(result.Containers) != 1 || result.Containers[0].Action != TerminationRemovedRunning {
		t.Fatalf("result = %+v", result)
	}
	if _, ok := engine.containers[name]; ok {
		t.Fatalf("container present")
	}
	if _, err := store.Load(rec.Container); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("record not retired: %v", err)
	}
}

func TestTerminateRejectsInvalidInput(t *testing.T) {
	engine := newCleanupEngine(nil)
	store := newTestStore(t)
	if _, err := NewSandboxTerminator(nil, engine, "node-a", "", 0); err == nil {
		t.Fatal("nil store accepted")
	}
	if _, err := NewSandboxTerminator(store, nil, "node-a", "", 0); err == nil {
		t.Fatal("nil engine accepted")
	}
	if _, err := NewSandboxTerminator(store, engine, " ", "", 0); err == nil {
		t.Fatal("blank node accepted")
	}
	if _, err := NewSandboxTerminator(store, engine, "node-a", "", -time.Second); err == nil {
		t.Fatal("negative grace accepted")
	}
	if _, err := NewSandboxTerminator(store, engine, "node-a", "relative/root", 0); err == nil {
		t.Fatal("relative workspace root accepted")
	}
	term, err := NewSandboxTerminator(store, engine, "node-a", t.TempDir(), 0)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	if term.grace != defaultStopGrace {
		t.Fatalf("default grace = %s, want %s", term.grace, defaultStopGrace)
	}
	for _, bad := range []string{"", "../escape", "has space", "slash/id"} {
		if _, err := term.Terminate(context.Background(), bad); !errors.Is(err, ErrInvalidSandboxID) {
			t.Fatalf("Terminate(%q) error = %v, want ErrInvalidSandboxID", bad, err)
		}
		if _, err := term.Running(context.Background(), bad); !errors.Is(err, ErrInvalidSandboxID) {
			t.Fatalf("Running(%q) error = %v, want ErrInvalidSandboxID", bad, err)
		}
	}
}
