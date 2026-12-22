package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// exitInspectBody renders an inspect answer focused on the terminal state
// fields AwaitExit reads: status, running, exit code, OOM flag, state error
// and timestamps.
func exitInspectBody(t *testing.T, id, name, status string, running bool, exit int64, oom bool, stateErr, started, finished string) string {
	t.Helper()
	payload := map[string]any{
		"Id":   id,
		"Name": "/" + name,
		"Config": map[string]any{
			"Labels": map[string]string{LabelManagedBy: managedByValue},
		},
		"State": map[string]any{
			"Status":     status,
			"Running":    running,
			"ExitCode":   exit,
			"OOMKilled":  oom,
			"Error":      stateErr,
			"StartedAt":  started,
			"FinishedAt": finished,
		},
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal inspect body: %v", err)
	}
	return string(encoded)
}

func inspectStep(t *testing.T, body string) step {
	t.Helper()
	return step{status: http.StatusOK, body: body}
}

func waitStep(code int64) step {
	body, _ := json.Marshal(map[string]any{"StatusCode": code, "Error": nil})
	return step{status: http.StatusOK, body: string(body)}
}

const (
	exitStarted  = "2026-12-22T01:02:03.123456789Z"
	exitFinished = "2026-12-22T01:02:04.987654321Z"
)

func TestObserveExitConfirmsOnlyProvenTerminations(t *testing.T) {
	cases := []struct {
		name          string
		state         ContainerState
		wantConfirmed bool
		wantExit      int64
		wantOOM       bool
	}{
		{
			name: "user exit zero",
			state: ContainerState{Status: "exited", ExitCode: 0,
				StartedAt: exitStarted, FinishedAt: exitFinished},
			wantConfirmed: true, wantExit: 0,
		},
		{
			name: "user exit non-zero",
			state: ContainerState{Status: "exited", ExitCode: 5,
				StartedAt: exitStarted, FinishedAt: exitFinished},
			wantConfirmed: true, wantExit: 5,
		},
		{
			name: "oom kill keeps its flag and code",
			state: ContainerState{Status: "exited", ExitCode: 137, OOMKilled: true,
				StartedAt: exitStarted, FinishedAt: exitFinished},
			wantConfirmed: true, wantExit: 137, wantOOM: true,
		},
		{
			name: "running is not confirmed",
			state: ContainerState{Status: "running", Running: true, ExitCode: 0,
				StartedAt: exitStarted},
		},
		{
			name:  "created is not confirmed",
			state: ContainerState{Status: "created", StartedAt: "0001-01-01T00:00:00Z", FinishedAt: "0001-01-01T00:00:00Z"},
		},
		{
			name:  "dead is not confirmed",
			state: ContainerState{Status: "dead", ExitCode: 137, StartedAt: exitStarted, FinishedAt: exitFinished},
		},
		{
			name: "state error is not confirmed",
			state: ContainerState{Status: "exited", ExitCode: 128, Error: "OCI runtime error",
				StartedAt: exitStarted, FinishedAt: exitFinished},
		},
		{
			name: "negative exit code is not confirmed",
			state: ContainerState{Status: "exited", ExitCode: -1,
				StartedAt: exitStarted, FinishedAt: exitFinished},
		},
		{
			name: "exit code above 255 is not confirmed",
			state: ContainerState{Status: "exited", ExitCode: 300,
				StartedAt: exitStarted, FinishedAt: exitFinished},
		},
		{
			name: "missing start time is not confirmed",
			state: ContainerState{Status: "exited", ExitCode: 0,
				StartedAt: "0001-01-01T00:00:00Z", FinishedAt: exitFinished},
		},
		{
			name: "missing finish time is not confirmed",
			state: ContainerState{Status: "exited", ExitCode: 0,
				StartedAt: exitStarted, FinishedAt: "0001-01-01T00:00:00Z"},
		},
		{
			name: "finish before start is not confirmed",
			state: ContainerState{Status: "exited", ExitCode: 0,
				StartedAt: exitFinished, FinishedAt: exitStarted},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs := ObserveExit(&ContainerInfo{ID: "c1", Name: "/exn-exe-exec-1", State: tc.state})
			if obs.Confirmed != tc.wantConfirmed {
				t.Fatalf("Confirmed = %v, want %v (obs %+v)", obs.Confirmed, tc.wantConfirmed, obs)
			}
			if !tc.wantConfirmed {
				return
			}
			if obs.ExitCode != tc.wantExit || obs.OOMKilled != tc.wantOOM {
				t.Errorf("exit=%d oom=%v, want exit=%d oom=%v", obs.ExitCode, obs.OOMKilled, tc.wantExit, tc.wantOOM)
			}
			if obs.Name != "exn-exe-exec-1" || obs.ContainerID != "c1" || obs.Status != "exited" {
				t.Errorf("identity = %+v, want the container's own", obs)
			}
			if !obs.StartedAt.Equal(time.Date(2026, 12, 22, 1, 2, 3, 123456789, time.UTC)) {
				t.Errorf("StartedAt = %s, want the engine timestamp", obs.StartedAt)
			}
			if !obs.FinishedAt.Equal(time.Date(2026, 12, 22, 1, 2, 4, 987654321, time.UTC)) {
				t.Errorf("FinishedAt = %s, want the engine timestamp", obs.FinishedAt)
			}
		})
	}
}

func TestObserveExitTreatsDockerZeroTimeAsAbsent(t *testing.T) {
	obs := ObserveExit(&ContainerInfo{State: ContainerState{
		Status: "exited", ExitCode: 0,
		StartedAt:  "0001-01-01T00:00:00Z",
		FinishedAt: "0001-01-01T00:00:00Z",
	}})
	if !obs.StartedAt.IsZero() || !obs.FinishedAt.IsZero() {
		t.Fatalf("zero timestamps parsed as %s / %s, want zero times", obs.StartedAt, obs.FinishedAt)
	}
	if obs.Confirmed {
		t.Fatal("an exited container without timestamps was confirmed")
	}
}

func TestObserveExitHandlesNilInfo(t *testing.T) {
	if obs := ObserveExit(nil); obs.Confirmed || obs.Status != "" || obs.ContainerID != "" {
		t.Fatalf("ObserveExit(nil) = %+v, want an empty unconfirmed observation", obs)
	}
}

// TestAwaitExitReconcilesWaitAndInspect is the unit half of D12.3: the exit
// code from wait is only accepted after inspect confirms the container exited
// with the same code, and the OOM flag and timestamps come from that inspect.
func TestAwaitExitReconcilesWaitAndInspect(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/c0ffee/wait", waitStep(137))
	engine.on("GET /v1.44/containers/c0ffee/json",
		inspectStep(t, exitInspectBody(t, "c0ffee", "exn-exe_1-exec-1", "exited", false, 137, true, "", exitStarted, exitFinished)))
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	obs, err := lifecycle.AwaitExit(context.Background(), "c0ffee")
	if err != nil {
		t.Fatalf("AwaitExit: %v", err)
	}
	if !obs.Confirmed || obs.ExitCode != 137 || !obs.OOMKilled {
		t.Fatalf("observation = %+v, want confirmed exit 137 with OOMKilled", obs)
	}
	if obs.Name != "exn-exe_1-exec-1" {
		t.Errorf("name = %q, want the inspected container name without slash", obs.Name)
	}
	uris := engine.calls()
	if len(uris) != 2 || !strings.Contains(uris[0], "/wait") || !strings.Contains(uris[1], "/json") {
		t.Errorf("engine calls = %v, want wait followed by inspect", uris)
	}
}

func TestAwaitExitReportsAConflictingExitCode(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/c0ffee/wait", waitStep(5))
	engine.on("GET /v1.44/containers/c0ffee/json",
		inspectStep(t, exitInspectBody(t, "c0ffee", "c", "exited", false, 3, false, "", exitStarted, exitFinished)))
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	_, err := lifecycle.AwaitExit(context.Background(), "c0ffee")
	if !errors.Is(err, ErrExitConflict) {
		t.Fatalf("AwaitExit error = %v, want ErrExitConflict", err)
	}
}

func TestAwaitExitRejectsAnUnconfirmedState(t *testing.T) {
	cases := []struct {
		name  string
		body  string
		weird bool
	}{
		{
			name: "still running",
			body: exitInspectBody(t, "c0ffee", "c", "running", true, 0, false, "", exitStarted, "0001-01-01T00:00:00Z"),
		},
		{
			name: "state error",
			body: exitInspectBody(t, "c0ffee", "c", "exited", false, 128, false, "OCI runtime error", exitStarted, exitFinished),
		},
		{
			name: "dead",
			body: exitInspectBody(t, "c0ffee", "c", "dead", false, 137, false, "", exitStarted, exitFinished),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newFakeEngine(t)
			engine.on("POST /v1.44/containers/c0ffee/wait", waitStep(0))
			engine.on("GET /v1.44/containers/c0ffee/json", inspectStep(t, tc.body))
			lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

			obs, err := lifecycle.AwaitExit(context.Background(), "c0ffee")
			if !errors.Is(err, ErrExitUnconfirmed) {
				t.Fatalf("AwaitExit error = %v, want ErrExitUnconfirmed", err)
			}
			if obs.Confirmed {
				t.Fatalf("observation claims a confirmed exit: %+v", obs)
			}
		})
	}
}

func TestAwaitExitReportsAGoneContainer(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/gone/wait",
		step{status: http.StatusNotFound, body: `{"message":"No such container"}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	_, err := lifecycle.AwaitExit(context.Background(), "gone")
	if !IsNotFound(err) {
		t.Fatalf("AwaitExit error = %v, want not found", err)
	}
	if engine.count("GET /v1.44/containers/gone/json") != 0 {
		t.Error("inspect ran for a container the engine already reported gone")
	}
}

func TestAwaitExitReportsAContainerRemovedBetweenWaitAndInspect(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/c0ffee/wait", waitStep(0))
	engine.on("GET /v1.44/containers/c0ffee/json",
		step{status: http.StatusNotFound, body: `{"message":"No such container"}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	_, err := lifecycle.AwaitExit(context.Background(), "c0ffee")
	if !IsNotFound(err) {
		t.Fatalf("AwaitExit error = %v, want a wrapped not-found error", err)
	}
}

func TestAwaitExitRequiresAReference(t *testing.T) {
	lifecycle := testLifecycle(t, stubEngine(t, (&fakeEngine{}).ServeHTTP))
	if _, err := lifecycle.AwaitExit(context.Background(), "  "); err == nil {
		t.Fatal("AwaitExit accepted an empty container reference")
	}
}
