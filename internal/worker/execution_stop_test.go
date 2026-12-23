package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

// stopTestEngine is a scripted stop surface. It implements the real exit
// observation logic through runtime.ObserveExit so the tests exercise the same
// confirmation rules the node uses.
type stopTestEngine struct {
	containers   map[string]runtime.ContainerInfo
	calls        []string
	stopErr      error
	stopRejected bool
	onStop       func(e *stopTestEngine, ref string)
	awaitErr     error
	awaitObs     runtime.ExitObservation
	awaitSet     bool
}

func newStopTestEngine() *stopTestEngine {
	return &stopTestEngine{containers: make(map[string]runtime.ContainerInfo)}
}

func (e *stopTestEngine) find(ref string) (runtime.ContainerInfo, bool) {
	if info, ok := e.containers[ref]; ok {
		return info, true
	}
	for _, info := range e.containers {
		if info.ID == ref {
			return info, true
		}
	}
	return runtime.ContainerInfo{}, false
}

func (e *stopTestEngine) Inspect(_ context.Context, ref string) (*runtime.ContainerInfo, error) {
	e.calls = append(e.calls, "inspect:"+ref)
	info, ok := e.find(ref)
	if !ok {
		return nil, &runtime.APIError{Op: "inspect", StatusCode: 404, Message: "no such container"}
	}
	return &info, nil
}

func (e *stopTestEngine) StopWithResult(_ context.Context, ref string, _ time.Duration) (bool, error) {
	e.calls = append(e.calls, "stop:"+ref)
	if e.stopErr != nil {
		return false, e.stopErr
	}
	if e.onStop != nil {
		e.onStop(e, ref)
	} else if e.stopRejected {
		return false, nil
	} else {
		for name, info := range e.containers {
			if info.ID != ref && name != ref {
				continue
			}
			info.State.Running = false
			info.State.Status = "exited"
			info.State.ExitCode = 137
			info.State.FinishedAt = "2026-12-23T03:00:01Z"
			e.containers[name] = info
		}
	}
	if e.stopRejected {
		return false, nil
	}
	return true, nil
}

func (e *stopTestEngine) AwaitExit(_ context.Context, ref string) (runtime.ExitObservation, error) {
	e.calls = append(e.calls, "await:"+ref)
	if e.awaitErr != nil {
		return e.awaitObs, e.awaitErr
	}
	if e.awaitSet {
		return e.awaitObs, nil
	}
	info, ok := e.find(ref)
	if !ok {
		return runtime.ExitObservation{}, &runtime.APIError{Op: "wait", StatusCode: 404, Message: "no such container"}
	}
	return runtime.ObserveExit(&info), nil
}

func (e *stopTestEngine) stopCalls() int {
	count := 0
	for _, call := range e.calls {
		if strings.HasPrefix(call, "stop:") {
			count++
		}
	}
	return count
}

// stopTestContainer builds the inspect view of an attempt's container with the
// labels runtime.BuildProfile stamps.
func stopTestContainer(executionID string, attempt int, nodeID string, running bool) runtime.ContainerInfo {
	name, _ := runtime.ContainerName(executionID, runtime.KindExec, attempt)
	status := "exited"
	if running {
		status = "running"
	}
	finished := "2026-12-23T03:00:02Z"
	if running {
		finished = "0001-01-01T00:00:00Z"
	}
	return runtime.ContainerInfo{
		ID:   "cid-" + name,
		Name: name,
		Config: runtime.ContainerDetails{Labels: map[string]string{
			runtime.LabelManagedBy: "execnook",
			runtime.LabelTask:      executionID,
			runtime.LabelKind:      string(runtime.KindExec),
			runtime.LabelAttempt:   strconv.Itoa(attempt),
			runtime.LabelNode:      nodeID,
		}},
		State: runtime.ContainerState{
			Status: status, Running: running, ExitCode: 0,
			StartedAt: "2026-12-23T03:00:00Z", FinishedAt: finished,
		},
	}
}

type stopFixture struct {
	t          *testing.T
	store      *DeadlineStore
	engine     *stopTestEngine
	stopper    *ExecutionStopper
	sandboxID  string
	execution  string
	attempt    int
	nodeID     string
	workspace  string
	alloc      workspace.Allocation
	lookupErr  error
	lookupPath string
}

func newStopFixture(t *testing.T, running bool) *stopFixture {
	t.Helper()
	f := &stopFixture{
		t: t, store: newTestStore(t), engine: newStopTestEngine(),
		sandboxID: "sbx-stop-1", execution: "exe_stop_1", attempt: 1, nodeID: "node-a",
	}
	f.workspace = t.TempDir()
	if err := os.WriteFile(filepath.Join(f.workspace, "keep.txt"), []byte("kept"), 0o600); err != nil {
		t.Fatalf("write workspace file: %v", err)
	}
	f.alloc = workspace.Allocation{SandboxID: f.sandboxID, Path: f.workspace, ProjectID: 10001}
	name, err := runtime.ContainerName(f.execution, runtime.KindExec, f.attempt)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	rec := DeadlineRecord{
		Container: name, TaskID: f.execution, Kind: string(runtime.KindExec), Attempt: f.attempt,
		NodeID: f.nodeID, Workspace: f.workspace, Deadline: time.Now().UTC().Add(time.Hour),
	}
	if err := f.store.Persist(rec); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	f.engine.containers[name] = stopTestContainer(f.execution, f.attempt, f.nodeID, running)
	stopper, err := NewExecutionStopper(f.engine, f.store, f.nodeID, f.lookup)
	if err != nil {
		t.Fatalf("NewExecutionStopper: %v", err)
	}
	f.stopper = stopper
	return f
}

func (f *stopFixture) lookup(sandboxID string) (workspace.Allocation, error) {
	if f.lookupErr != nil {
		return workspace.Allocation{}, f.lookupErr
	}
	alloc := f.alloc
	if f.lookupPath != "" {
		alloc.Path = f.lookupPath
	}
	if alloc.SandboxID != sandboxID {
		return workspace.Allocation{}, errors.New("unknown sandbox")
	}
	return alloc, nil
}

func (f *stopFixture) request() StopRequest {
	return StopRequest{ExecutionID: f.execution, Attempt: f.attempt, SandboxID: f.sandboxID}
}

func (f *stopFixture) containerName() string {
	name, _ := runtime.ContainerName(f.execution, runtime.KindExec, f.attempt)
	return name
}

func TestStopAndRetainStopsRunningAttemptAndRetainsWorkspace(t *testing.T) {
	f := newStopFixture(t, true)
	report, err := f.stopper.StopAndRetain(context.Background(), f.request())
	if err != nil {
		t.Fatalf("StopAndRetain: %v", err)
	}
	if report.Container != f.containerName() {
		t.Errorf("container = %q, want %q", report.Container, f.containerName())
	}
	if !report.WasRunning || !report.StopSent || report.Gone {
		t.Errorf("report = %+v, want a running container the engine accepted to stop", report)
	}
	if !report.Confirmed || report.Observation.Status != "exited" || report.Observation.ExitCode != 137 {
		t.Errorf("observation = %+v (confirmed=%t), want a confirmed exit", report.Observation, report.Confirmed)
	}
	if !report.Workspace.Retained || report.Workspace.Path != f.workspace || report.Workspace.ProjectID != f.alloc.ProjectID {
		t.Errorf("retention = %+v, want the recorded allocation retained", report.Workspace)
	}
	wantCalls := []string{
		"inspect:" + f.containerName(), "stop:cid-" + f.containerName(),
		"inspect:cid-" + f.containerName(), "await:cid-" + f.containerName(),
		"inspect:" + f.containerName(),
	}
	if strings.Join(f.engine.calls, ",") != strings.Join(wantCalls, ",") {
		t.Errorf("engine calls = %v, want %v", f.engine.calls, wantCalls)
	}
	if info := f.engine.containers[f.containerName()]; info.State.Running {
		t.Error("container is still running after a confirmed stop")
	}
	// Workspace files and the deadline record both survive the stop.
	content, err := os.ReadFile(filepath.Join(f.workspace, "keep.txt"))
	if err != nil || string(content) != "kept" {
		t.Errorf("workspace file = %q, %v; want kept", content, err)
	}
	if _, err := f.store.Load(f.containerName()); err != nil {
		t.Errorf("deadline record did not survive the stop: %v", err)
	}
}

func TestStopAndRetainConfirmsAnAlreadyExitedAttemptWithoutStopping(t *testing.T) {
	f := newStopFixture(t, false)
	info := f.engine.containers[f.containerName()]
	info.State.ExitCode = 5
	f.engine.containers[f.containerName()] = info
	report, err := f.stopper.StopAndRetain(context.Background(), f.request())
	if err != nil {
		t.Fatalf("StopAndRetain: %v", err)
	}
	if report.WasRunning || report.StopSent {
		t.Errorf("report = %+v, want no stop for an exited container", report)
	}
	if !report.Confirmed || report.Observation.ExitCode != 5 {
		t.Errorf("observation = %+v, want the confirmed exit code 5", report.Observation)
	}
	if f.engine.stopCalls() != 0 {
		t.Errorf("engine calls = %v, want no stop", f.engine.calls)
	}
	if !report.Workspace.Retained {
		t.Errorf("workspace not retained: %+v", report.Workspace)
	}
}

func TestStopAndRetainReportsGoneContainerAndStillVerifiesWorkspace(t *testing.T) {
	f := newStopFixture(t, true)
	delete(f.engine.containers, f.containerName())
	report, err := f.stopper.StopAndRetain(context.Background(), f.request())
	if err != nil {
		t.Fatalf("StopAndRetain: %v", err)
	}
	if !report.Gone || report.WasRunning || report.StopSent || report.Confirmed {
		t.Errorf("report = %+v, want a gone container with no fabricated exit", report)
	}
	if !report.Workspace.Retained || report.Workspace.Path != f.workspace {
		t.Errorf("retention = %+v, want the workspace verified", report.Workspace)
	}
	if f.engine.stopCalls() != 0 {
		t.Errorf("engine calls = %v, want no stop for an absent container", f.engine.calls)
	}
}

func TestStopAndRetainRefusesUnconfirmedTermination(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*stopTestEngine)
	}{
		{name: "unconfirmed exit", setup: func(e *stopTestEngine) {
			e.awaitSet, e.awaitObs = true, runtime.ExitObservation{Status: "exited"}
		}},
		{name: "await unconfirmed error", setup: func(e *stopTestEngine) {
			e.awaitErr = runtime.ErrExitUnconfirmed
		}},
		{name: "await conflict error", setup: func(e *stopTestEngine) {
			e.awaitErr = runtime.ErrExitConflict
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newStopFixture(t, true)
			tc.setup(f.engine)
			_, err := f.stopper.StopAndRetain(context.Background(), f.request())
			if !errors.Is(err, ErrStopUnconfirmed) {
				t.Fatalf("err = %v, want ErrStopUnconfirmed", err)
			}
		})
	}
}

func TestStopAndRetainTreatsDisappearanceDuringStopAsGone(t *testing.T) {
	f := newStopFixture(t, true)
	f.engine.onStop = func(e *stopTestEngine, ref string) {
		for name, info := range e.containers {
			if info.ID == ref {
				delete(e.containers, name)
			}
		}
	}
	report, err := f.stopper.StopAndRetain(context.Background(), f.request())
	if err != nil {
		t.Fatalf("StopAndRetain: %v", err)
	}
	if !report.Gone || !report.WasRunning || !report.StopSent || report.Confirmed {
		t.Errorf("report = %+v, want a gone container after a requested stop", report)
	}
	if !report.Workspace.Retained {
		t.Errorf("retention = %+v, want retained", report.Workspace)
	}
}

func TestStopAndRetainFailsWhenStopLeavesContainerRunning(t *testing.T) {
	f := newStopFixture(t, true)
	f.engine.stopRejected = true
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, err := f.stopper.StopAndRetain(ctx, f.request())
	if !errors.Is(err, ErrStopUnconfirmed) {
		t.Fatalf("err = %v, want ErrStopUnconfirmed", err)
	}
}

func TestStopAndRetainPropagatesStopErrors(t *testing.T) {
	f := newStopFixture(t, true)
	sentinel := &runtime.APIError{Op: "stop", StatusCode: 500, Message: "engine down"}
	f.engine.stopErr = sentinel
	_, err := f.stopper.StopAndRetain(context.Background(), f.request())
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want the engine error", err)
	}
}

func TestStopAndRetainRefusesForeignOrUnrecordedAttempts(t *testing.T) {
	t.Run("foreign labels", func(t *testing.T) {
		f := newStopFixture(t, true)
		info := f.engine.containers[f.containerName()]
		info.Config.Labels[runtime.LabelNode] = "other-node"
		f.engine.containers[f.containerName()] = info
		if _, err := f.stopper.StopAndRetain(context.Background(), f.request()); !errors.Is(err, ErrForeignContainer) {
			t.Fatalf("err = %v, want ErrForeignContainer", err)
		}
		if f.engine.stopCalls() != 0 {
			t.Errorf("engine calls = %v, want no stop", f.engine.calls)
		}
	})
	t.Run("another node's record", func(t *testing.T) {
		f := newStopFixture(t, true)
		rec, err := f.store.Load(f.containerName())
		if err != nil {
			t.Fatal(err)
		}
		rec.NodeID = "other-node"
		if err := f.store.Persist(rec); err != nil {
			t.Fatal(err)
		}
		if _, err := f.stopper.StopAndRetain(context.Background(), f.request()); !errors.Is(err, ErrForeignContainer) {
			t.Fatalf("err = %v, want ErrForeignContainer", err)
		}
		if f.engine.stopCalls() != 0 {
			t.Errorf("engine calls = %v, want no stop", f.engine.calls)
		}
	})
	t.Run("missing record", func(t *testing.T) {
		f := newStopFixture(t, true)
		if err := f.store.Remove(f.containerName()); err != nil {
			t.Fatal(err)
		}
		if _, err := f.stopper.StopAndRetain(context.Background(), f.request()); !errors.Is(err, ErrNoDeadline) {
			t.Fatalf("err = %v, want ErrNoDeadline", err)
		}
		if f.engine.stopCalls() != 0 {
			t.Errorf("engine calls = %v, want no stop", f.engine.calls)
		}
	})
	t.Run("record names another workspace", func(t *testing.T) {
		f := newStopFixture(t, true)
		other := t.TempDir()
		rec, err := f.store.Load(f.containerName())
		if err != nil {
			t.Fatal(err)
		}
		rec.Workspace = other
		if err := f.store.Persist(rec); err != nil {
			t.Fatal(err)
		}
		if _, err := f.stopper.StopAndRetain(context.Background(), f.request()); !errors.Is(err, ErrForeignContainer) {
			t.Fatalf("err = %v, want ErrForeignContainer", err)
		}
		if f.engine.stopCalls() != 0 {
			t.Errorf("engine calls = %v, want no stop", f.engine.calls)
		}
	})
}

func TestStopAndRetainRefusesInvalidRequests(t *testing.T) {
	f := newStopFixture(t, true)
	cases := []struct {
		name    string
		request StopRequest
	}{
		{name: "zero attempt", request: StopRequest{ExecutionID: "exe_stop_1", Attempt: 0, SandboxID: "sbx-stop-1"}},
		{name: "bad execution id", request: StopRequest{ExecutionID: "../escape", Attempt: 1, SandboxID: "sbx-stop-1"}},
		{name: "bad sandbox id", request: StopRequest{ExecutionID: "exe_stop_1", Attempt: 1, SandboxID: "sbx/slash"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := f.stopper.StopAndRetain(context.Background(), tc.request); !errors.Is(err, ErrStopInput) {
				t.Fatalf("err = %v, want ErrStopInput", err)
			}
		})
	}
	if f.engine.stopCalls() != 0 {
		t.Errorf("engine calls = %v, want no engine calls", f.engine.calls)
	}
}

func TestStopAndRetainReportsWorkspaceNotRetained(t *testing.T) {
	t.Run("lookup fails", func(t *testing.T) {
		f := newStopFixture(t, true)
		f.lookupErr = errors.New("allocation missing")
		report, err := f.stopper.StopAndRetain(context.Background(), f.request())
		if !errors.Is(err, ErrWorkspaceNotRetained) {
			t.Fatalf("err = %v, want ErrWorkspaceNotRetained", err)
		}
		if report.WasRunning != true || f.engine.stopCalls() != 1 {
			t.Errorf("the runaway container must still be stopped: calls=%v", f.engine.calls)
		}
	})
	t.Run("directory removed during stop", func(t *testing.T) {
		f := newStopFixture(t, true)
		f.engine.onStop = func(e *stopTestEngine, ref string) {
			_ = os.RemoveAll(f.workspace)
			for name, info := range e.containers {
				if info.ID == ref {
					info.State.Running = false
					info.State.Status = "exited"
					info.State.ExitCode = 137
					info.State.FinishedAt = "2026-12-23T03:00:01Z"
					e.containers[name] = info
				}
			}
		}
		_, err := f.stopper.StopAndRetain(context.Background(), f.request())
		if !errors.Is(err, ErrWorkspaceNotRetained) {
			t.Fatalf("err = %v, want ErrWorkspaceNotRetained", err)
		}
	})
	t.Run("directory replaced by symlink", func(t *testing.T) {
		f := newStopFixture(t, true)
		decoy := t.TempDir()
		f.engine.onStop = func(e *stopTestEngine, ref string) {
			_ = os.Rename(f.workspace, f.workspace+".moved")
			_ = os.Symlink(decoy, f.workspace)
			for name, info := range e.containers {
				if info.ID == ref {
					info.State.Running = false
					info.State.Status = "exited"
					info.State.ExitCode = 137
					info.State.FinishedAt = "2026-12-23T03:00:01Z"
					e.containers[name] = info
				}
			}
		}
		_, err := f.stopper.StopAndRetain(context.Background(), f.request())
		if !errors.Is(err, ErrWorkspaceNotRetained) {
			t.Fatalf("err = %v, want ErrWorkspaceNotRetained", err)
		}
	})
	t.Run("allocation path changed", func(t *testing.T) {
		f := newStopFixture(t, true)
		f.lookupPath = t.TempDir()
		_, err := f.stopper.StopAndRetain(context.Background(), f.request())
		if !errors.Is(err, ErrWorkspaceNotRetained) && !errors.Is(err, ErrForeignContainer) {
			t.Fatalf("err = %v, want a retention or identity refusal", err)
		}
	})
}

func TestStopAndRetainRefusesWhileAnotherHolderLocksTheContainer(t *testing.T) {
	f := newStopFixture(t, true)
	lock, err := f.store.Lock(f.containerName())
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	defer lock.Release()
	if _, err := f.stopper.StopAndRetain(context.Background(), f.request()); !errors.Is(err, ErrLocked) {
		t.Fatalf("err = %v, want ErrLocked", err)
	}
	if len(f.engine.calls) != 0 {
		t.Errorf("engine calls = %v, want none while locked", f.engine.calls)
	}
}

func TestNewExecutionStopperValidatesDependencies(t *testing.T) {
	store := newTestStore(t)
	lookup := func(string) (workspace.Allocation, error) { return workspace.Allocation{}, nil }
	if _, err := NewExecutionStopper(nil, store, "node-a", lookup); !errors.Is(err, ErrStopInput) {
		t.Errorf("nil engine = %v, want ErrStopInput", err)
	}
	if _, err := NewExecutionStopper(newStopTestEngine(), nil, "node-a", lookup); !errors.Is(err, ErrStopInput) {
		t.Errorf("nil store = %v, want ErrStopInput", err)
	}
	if _, err := NewExecutionStopper(newStopTestEngine(), store, "node-a", nil); !errors.Is(err, ErrStopInput) {
		t.Errorf("nil lookup = %v, want ErrStopInput", err)
	}
	if _, err := NewExecutionStopper(newStopTestEngine(), store, "bad/node", lookup); err == nil {
		t.Error("invalid node id accepted")
	}
	var nilStopper *ExecutionStopper
	if _, err := nilStopper.StopAndRetain(context.Background(), StopRequest{}); !errors.Is(err, ErrStopInput) {
		t.Errorf("nil stopper = %v, want ErrStopInput", err)
	}
}
