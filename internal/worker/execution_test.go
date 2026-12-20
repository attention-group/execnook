package worker

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// recordingEngine is a lifecycle that remembers the container request it was
// asked to create, so tests can assert on what the node would have sent to
// Docker without putting it on the wire.
type recordingEngine struct {
	calls   []string
	created []runtime.ExecRequest
	// onCreate runs just before Create returns, for observing durable state.
	onCreate func()
}

func (r *recordingEngine) Create(_ context.Context, req runtime.ExecRequest) (*runtime.ContainerInfo, error) {
	r.calls = append(r.calls, "create:"+req.Name)
	r.created = append(r.created, req)
	if r.onCreate != nil {
		r.onCreate()
	}
	return &runtime.ContainerInfo{ID: "container-id", Name: req.Name}, nil
}

func (r *recordingEngine) Start(_ context.Context, ref string) error {
	r.calls = append(r.calls, "start:"+ref)
	return nil
}

func newExecutionStarter(t *testing.T) (*Starter, *DeadlineStore, *recordingEngine) {
	t.Helper()
	store := newTestStore(t)
	engine := &recordingEngine{}
	starter, err := NewStarter(store, engine, "node-a")
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}
	return starter, store, engine
}

// validExecutionSpec is the baseline that individual tests mutate.
func validExecutionSpec() runtime.ExecutionSpec {
	return runtime.ExecutionSpec{
		ExecutionID: "exe_01hzy",
		Attempt:     1,
		NodeID:      "node-a",
		Image:       "registry.internal/execnook/go-template:1.0.0",
		Workspace:   "/var/lib/execnook/workspaces/sbx_01",
		Command: runtime.Command{
			Argv: []string{"/bin/sh", "-c", "go test ./..."},
			CWD:  "proj/app",
			Env:  map[string]string{"GOFLAGS": "-mod=readonly", "CI": "true"},
		},
	}
}

// TestStartExecutionStartsTheConfirmedContainerAfterPersistingDeadline is the
// worker half of D12.1: the accepted command reaches the engine as a KindExec
// request with its argv, working directory and environment intact, and only
// after the absolute deadline is durable on the node.
func TestStartExecutionStartsTheConfirmedContainerAfterPersistingDeadline(t *testing.T) {
	starter, store, engine := newExecutionStarter(t)
	spec := validExecutionSpec()
	spec.NodeID = "" // the starting node is the node of the execution
	spec.Limits = runtime.Limits{TmpfsBytes: 4 << 20}
	deadline := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Second)

	var sawRecord bool
	engine.onCreate = func() {
		rec, err := store.Load("exn-exe_01hzy-exec-1")
		if err != nil {
			t.Fatalf("Create ran before the deadline record existed: %v", err)
		}
		sawRecord = true
		if !rec.Deadline.Equal(deadline) {
			t.Errorf("recorded deadline = %s, want %s", rec.Deadline, deadline)
		}
	}

	info, err := starter.StartExecution(context.Background(), spec, deadline)
	if err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	if !sawRecord {
		t.Fatal("Docker create happened before the deadline was durable")
	}
	if info == nil || info.ID != "container-id" || info.Name != "exn-exe_01hzy-exec-1" {
		t.Fatalf("StartExecution returned %+v", info)
	}

	wantCalls := []string{"create:exn-exe_01hzy-exec-1", "start:container-id"}
	if !reflect.DeepEqual(engine.calls, wantCalls) {
		t.Fatalf("engine calls = %v, want %v", engine.calls, wantCalls)
	}
	if len(engine.created) != 1 {
		t.Fatalf("created %d containers, want 1", len(engine.created))
	}
	got := engine.created[0]
	if got.Kind != runtime.KindExec {
		t.Errorf("kind = %q, want %q", got.Kind, runtime.KindExec)
	}
	if got.Name != "exn-exe_01hzy-exec-1" || got.TaskID != "exe_01hzy" || got.Attempt != 1 {
		t.Errorf("identity = (%q, %q, %d), want the deterministic exec identity", got.Name, got.TaskID, got.Attempt)
	}
	if got.NodeID != "node-a" {
		t.Errorf("node id = %q, want the starter's node node-a", got.NodeID)
	}
	if !reflect.DeepEqual(got.Args, spec.Command.Argv) {
		t.Errorf("args = %q, want argv verbatim %q", got.Args, spec.Command.Argv)
	}
	if got.WorkDir != "proj/app" {
		t.Errorf("work dir = %q, want proj/app", got.WorkDir)
	}
	if want := []string{"CI=true", "GOFLAGS=-mod=readonly"}; !reflect.DeepEqual(got.Env, want) {
		t.Errorf("env = %q, want sorted %q", got.Env, want)
	}
	if got.Workspace != spec.Workspace || got.Image != spec.Image || got.ReadOnly {
		t.Errorf("container = %+v, want the workspace mounted read-write with the template image", got)
	}
	if got.Limits != spec.Limits {
		t.Errorf("limits = %+v, want %+v", got.Limits, spec.Limits)
	}

	rec, err := store.Load("exn-exe_01hzy-exec-1")
	if err != nil {
		t.Fatalf("Load record: %v", err)
	}
	if rec.TaskID != "exe_01hzy" || rec.Kind != string(runtime.KindExec) || rec.Attempt != 1 || rec.NodeID != "node-a" {
		t.Errorf("record identity = %+v", rec)
	}
	if rec.Workspace != spec.Workspace {
		t.Errorf("record workspace = %q, want %q", rec.Workspace, spec.Workspace)
	}
}

// TestStartExecutionRefusesInvalidRequestsBeforeAnyStateOrEngineCall proves
// that a refused request leaves nothing behind: no deadline record, no lock
// file and no Docker call. The same holds for a missing or past deadline.
func TestStartExecutionRefusesInvalidRequestsBeforeAnyStateOrEngineCall(t *testing.T) {
	cases := []struct {
		name     string
		mutate   func(*runtime.ExecutionSpec)
		deadline func() time.Time
		wantErr  error
		field    string
	}{
		{name: "empty argv", mutate: func(s *runtime.ExecutionSpec) { s.Command.Argv = nil }, field: "argv"},
		{name: "absolute cwd", mutate: func(s *runtime.ExecutionSpec) { s.Command.CWD = "/etc" }, field: "cwd"},
		{name: "parent cwd", mutate: func(s *runtime.ExecutionSpec) { s.Command.CWD = "../out" }, field: "cwd"},
		{name: "bad env key", mutate: func(s *runtime.ExecutionSpec) { s.Command.Env = map[string]string{"1BAD": "x"} }, field: "env.1BAD"},
		{name: "missing image", mutate: func(s *runtime.ExecutionSpec) { s.Image = "" }, field: "image"},
		{name: "relative workspace", mutate: func(s *runtime.ExecutionSpec) { s.Workspace = "ws/sbx" }, field: "workspace"},
		{name: "zero attempt", mutate: func(s *runtime.ExecutionSpec) { s.Attempt = 0 }, field: "attempt"},
		{name: "negative limit", mutate: func(s *runtime.ExecutionSpec) { s.Limits = runtime.Limits{MemoryBytes: -1} }, field: "limits"},
		{name: "zero deadline", deadline: func() time.Time { return time.Time{} }, wantErr: ErrNoDeadline},
		{name: "past deadline", deadline: func() time.Time { return time.Now().UTC().Add(-time.Second) }, wantErr: ErrDeadlinePassed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			starter, store, engine := newExecutionStarter(t)
			spec := validExecutionSpec()
			if tc.mutate != nil {
				tc.mutate(&spec)
			}
			deadline := time.Now().UTC().Add(time.Minute)
			if tc.deadline != nil {
				deadline = tc.deadline()
			}

			_, err := starter.StartExecution(context.Background(), spec, deadline)
			if err == nil {
				t.Fatal("StartExecution succeeded for a request it must refuse")
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			if tc.field != "" {
				var cfgErr *runtime.ConfigError
				if !errors.As(err, &cfgErr) {
					t.Fatalf("error = %v, want a *runtime.ConfigError", err)
				}
				if cfgErr.Field != tc.field {
					t.Errorf("ConfigError field = %q, want %q", cfgErr.Field, tc.field)
				}
			}
			if len(engine.calls) != 0 {
				t.Errorf("the engine was called for a refused execution: %v", engine.calls)
			}
			records, err := store.List()
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if len(records) != 0 {
				t.Errorf("a refused execution left a deadline record behind: %+v", records)
			}
		})
	}
}

// TestStartExecutionRefusesAnotherNodesExecution keeps the node identity
// binding: a request naming a different worker must not start here.
func TestStartExecutionRefusesAnotherNodesExecution(t *testing.T) {
	starter, store, engine := newExecutionStarter(t)
	spec := validExecutionSpec()
	spec.NodeID = "node-b"

	_, err := starter.StartExecution(context.Background(), spec, time.Now().UTC().Add(time.Minute))
	if err == nil {
		t.Fatal("StartExecution accepted an execution assigned to another node")
	}
	if !strings.Contains(err.Error(), "node-b") || !strings.Contains(err.Error(), "node-a") {
		t.Errorf("error = %v, want both node ids named", err)
	}
	if len(engine.calls) != 0 {
		t.Errorf("the engine was called for another node's execution: %v", engine.calls)
	}
	if records, _ := store.List(); len(records) != 0 {
		t.Errorf("another node's execution left a record behind: %+v", records)
	}
}
