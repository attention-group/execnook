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

// fakeEngine records the lifecycle calls a starter makes, and lets a test
// inspect the node's state at the moment Docker would be touched.
type fakeEngine struct {
	calls     []string
	createErr error
	startErr  error
	// onCreate runs just before Create returns, so a test can assert what was
	// durable at that instant.
	onCreate func()
}

func (f *fakeEngine) Create(_ context.Context, req runtime.ExecRequest) (*runtime.ContainerInfo, error) {
	f.calls = append(f.calls, "create:"+req.Name)
	if f.onCreate != nil {
		f.onCreate()
	}
	if f.createErr != nil {
		return nil, f.createErr
	}
	return &runtime.ContainerInfo{ID: "container-id", Name: req.Name}, nil
}

func (f *fakeEngine) Start(_ context.Context, ref string) error {
	f.calls = append(f.calls, "start:"+ref)
	return f.startErr
}

// newStarter returns a starter over a fresh store and fake engine.
func newStarter(t *testing.T) (*Starter, *DeadlineStore, *fakeEngine) {
	t.Helper()
	store := newTestStore(t)
	engine := &fakeEngine{}
	starter, err := NewStarter(store, engine, "node-a")
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}
	return starter, store, engine
}

// execRequest is a valid container request for one exec attempt.
func execRequest() runtime.ExecRequest {
	return runtime.ExecRequest{
		Kind:      runtime.KindExec,
		TaskID:    "task-1",
		Attempt:   1,
		Image:     "registry.example/execnook/go:1",
		Args:      []string{"go", "test", "./..."},
		Workspace: "/var/lib/execnook/workspaces/task-1",
	}
}

func TestStartWithoutDeadlineDoesNotTouchDocker(t *testing.T) {
	starter, store, engine := newStarter(t)

	if _, err := starter.Start(context.Background(), StartRequest{Container: execRequest()}); !errors.Is(err, ErrNoDeadline) {
		t.Fatalf("Start without a deadline returned %v, want ErrNoDeadline", err)
	}
	if len(engine.calls) != 0 {
		t.Fatalf("the engine was called without a deadline: %v", engine.calls)
	}
	records, err := store.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(records) != 0 {
		t.Fatalf("a refused attempt left a record behind: %+v", records)
	}
}

func TestStartRefusesPastDeadline(t *testing.T) {
	starter, store, engine := newStarter(t)
	past := time.Now().UTC().Add(-time.Second)

	if _, err := starter.Start(context.Background(), StartRequest{
		Deadline:  past,
		Container: execRequest(),
	}); !errors.Is(err, ErrDeadlinePassed) {
		t.Fatalf("Start with a past deadline returned %v, want ErrDeadlinePassed", err)
	}
	if len(engine.calls) != 0 {
		t.Fatalf("the engine was called for an expired attempt: %v", engine.calls)
	}
	if records, _ := store.List(); len(records) != 0 {
		t.Fatalf("an expired attempt left a record behind: %+v", records)
	}
}

func TestStartRefusesWhenDeadlineCannotBePersisted(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a root user can write to a read-only directory")
	}
	dir := filepath.Join(t.TempDir(), "deadlines")
	store, err := NewDeadlineStore(dir)
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })

	engine := &fakeEngine{}
	starter, err := NewStarter(store, engine, "node-a")
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}

	_, err = starter.Start(context.Background(), StartRequest{
		Deadline:  time.Now().UTC().Add(time.Minute),
		Container: execRequest(),
	})
	if err == nil {
		t.Fatal("Start must fail when the deadline cannot be persisted")
	}
	if !errors.Is(err, ErrNoDeadline) && !errors.Is(err, os.ErrPermission) {
		t.Fatalf("unexpected error %v", err)
	}
	if len(engine.calls) != 0 {
		t.Fatalf("the container was created without a durable deadline: %v", engine.calls)
	}
}

func TestStartRecordsDeadlineBeforeDocker(t *testing.T) {
	starter, store, engine := newStarter(t)
	deadline := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Second)

	var sawRecord bool
	var sawDeadline time.Time
	engine.onCreate = func() {
		name, err := runtime.ContainerName("task-1", runtime.KindExec, 1)
		if err != nil {
			t.Fatalf("ContainerName: %v", err)
		}
		rec, err := store.Load(name)
		if err != nil {
			t.Fatalf("Create ran before the deadline was durable: %v", err)
		}
		sawRecord = true
		sawDeadline = rec.Deadline
	}

	info, err := starter.Start(context.Background(), StartRequest{Deadline: deadline, Container: execRequest()})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !sawRecord {
		t.Fatal("Create ran before the deadline was durable")
	}
	if !sawDeadline.Equal(deadline) {
		t.Fatalf("recorded deadline = %s, want %s", sawDeadline, deadline)
	}
	if info == nil || info.ID != "container-id" {
		t.Fatalf("Start returned %+v", info)
	}
	want := []string{"create:exn-task-1-exec-1", "start:container-id"}
	if len(engine.calls) != len(want) {
		t.Fatalf("engine calls = %v, want %v", engine.calls, want)
	}
	for i := range want {
		if engine.calls[i] != want[i] {
			t.Fatalf("engine calls = %v, want %v", engine.calls, want)
		}
	}

	rec, err := store.Load("exn-task-1-exec-1")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if rec.NodeID != "node-a" {
		t.Fatalf("recorded node = %q, want node-a", rec.NodeID)
	}
	if rec.Workspace != execRequest().Workspace {
		t.Fatalf("recorded workspace = %q", rec.Workspace)
	}
	if rec.Kind != string(runtime.KindExec) || rec.Attempt != 1 || rec.TaskID != "task-1" {
		t.Fatalf("record identity is wrong: %+v", rec)
	}
}

func TestStartKeepsRecordWhenStartFails(t *testing.T) {
	starter, store, engine := newStarter(t)
	engine.startErr = errors.New("engine refused to start")

	_, err := starter.Start(context.Background(), StartRequest{
		Deadline:  time.Now().UTC().Add(time.Minute),
		Container: execRequest(),
	})
	if err == nil {
		t.Fatal("Start must report the engine failure")
	}
	// The container may exist: the record has to stay so the reaper and
	// reconciliation can find it. Dropping it here is how containers leak.
	if _, err := store.Load("exn-task-1-exec-1"); err != nil {
		t.Fatalf("the deadline record was dropped after a failed start: %v", err)
	}
}

func TestStartKeepsRecordWhenCreateFails(t *testing.T) {
	starter, store, engine := newStarter(t)
	engine.createErr = errors.New("no such image")

	if _, err := starter.Start(context.Background(), StartRequest{
		Deadline:  time.Now().UTC().Add(time.Minute),
		Container: execRequest(),
	}); err == nil {
		t.Fatal("Start must report the create failure")
	}
	if len(engine.calls) != 1 || engine.calls[0] != "create:exn-task-1-exec-1" {
		t.Fatalf("engine calls = %v, want only the create", engine.calls)
	}
	if _, err := store.Load("exn-task-1-exec-1"); err != nil {
		t.Fatalf("the deadline record was dropped after a failed create: %v", err)
	}
}

func TestStartRefusesWhileContainerIsLocked(t *testing.T) {
	starter, store, engine := newStarter(t)
	name, err := runtime.ContainerName("task-1", runtime.KindExec, 1)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	lock, err := store.Lock(name)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	defer lock.Release()

	_, err = starter.Start(context.Background(), StartRequest{
		Deadline:  time.Now().UTC().Add(time.Minute),
		Container: execRequest(),
	})
	if !errors.Is(err, ErrLocked) {
		t.Fatalf("Start returned %v, want ErrLocked", err)
	}
	if len(engine.calls) != 0 {
		t.Fatalf("the engine was called while the container was locked: %v", engine.calls)
	}
}

func TestStartRejectsMismatchedContainerName(t *testing.T) {
	starter, _, engine := newStarter(t)
	req := execRequest()
	req.Name = "exn-somebody-else-exec-1"

	if _, err := starter.Start(context.Background(), StartRequest{
		Deadline:  time.Now().UTC().Add(time.Minute),
		Container: req,
	}); err == nil {
		t.Fatal("Start must reject a container name that is not this attempt's")
	}
	if len(engine.calls) != 0 {
		t.Fatalf("the engine was called with a mismatched name: %v", engine.calls)
	}
}

func TestNewStarterRequiresItsDependencies(t *testing.T) {
	store := newTestStore(t)
	engine := &fakeEngine{}
	if _, err := NewStarter(nil, engine, "node-a"); err == nil {
		t.Fatal("a starter without a store must be rejected")
	}
	if _, err := NewStarter(store, nil, "node-a"); err == nil {
		t.Fatal("a starter without a lifecycle must be rejected")
	}
	if _, err := NewStarter(store, engine, "  "); err == nil {
		t.Fatal("a starter without a node id must be rejected")
	}
}
