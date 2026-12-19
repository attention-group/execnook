package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// step is one scripted Engine answer.
type step struct {
	status int
	body   string
}

// fakeEngine is a scripted Docker Engine on a unix socket. Each method+path is
// answered with the steps registered for it, in order; the last step repeats so
// a test only has to describe the interesting part of a sequence. Unscripted
// calls fail the test instead of returning a plausible answer.
type fakeEngine struct {
	t      *testing.T
	mu     sync.Mutex
	steps  map[string][]step
	seen   map[string]int
	uris   []string
	bodies map[string][]byte
}

func newFakeEngine(t *testing.T) *fakeEngine {
	t.Helper()
	return &fakeEngine{
		t:      t,
		steps:  map[string][]step{},
		seen:   map[string]int{},
		bodies: map[string][]byte{},
	}
}

// on scripts answers for one method and path.
func (f *fakeEngine) on(key string, steps ...step) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.steps[key] = steps
}

func (f *fakeEngine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	key := r.Method + " " + r.URL.Path
	f.uris = append(f.uris, r.Method+" "+r.URL.RequestURI())
	if body, err := io.ReadAll(r.Body); err == nil {
		f.bodies[key] = body
	}

	scripted, ok := f.steps[key]
	if !ok || len(scripted) == 0 {
		f.t.Errorf("unexpected engine call: %s", key)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	index := f.seen[key]
	f.seen[key] = index + 1
	if index >= len(scripted) {
		index = len(scripted) - 1
	}
	answer := scripted[index]
	if answer.body != "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(answer.status)
	if answer.body != "" {
		_, _ = io.WriteString(w, answer.body)
	}
}

// count reports how often a method+path was called.
func (f *fakeEngine) count(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seen[key]
}

// calls returns the recorded request URIs.
func (f *fakeEngine) calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.uris...)
}

// body returns the last request body seen for a method+path.
func (f *fakeEngine) body(key string) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bodies[key]
}

// testLifecycle builds a Lifecycle against a scripted engine with retries that
// cost no wall-clock time.
func testLifecycle(t *testing.T, socket string) *Lifecycle {
	t.Helper()
	return &Lifecycle{
		client: newUnixClient(socket, 2*time.Second),
		socket: socket,
		policy: RetryPolicy{Attempts: 3, Base: time.Millisecond, Max: 2 * time.Millisecond},
		sleep:  func(context.Context, time.Duration) error { return nil },
	}
}

// inspectBody renders the inspect answer for a container.
func inspectBody(t *testing.T, id string, labels map[string]string, status string, running bool, exit int64) string {
	t.Helper()
	payload := map[string]any{
		"Id":   id,
		"Name": "/" + id,
		"Config": map[string]any{
			"Labels": labels,
		},
		"HostConfig": map[string]any{"Runtime": RequiredRuntime, "NetworkMode": NetworkNone},
		"State": map[string]any{
			"Status":   status,
			"Running":  running,
			"ExitCode": exit,
		},
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal inspect body: %v", err)
	}
	return string(encoded)
}

func execRequest(t *testing.T, task string, attempt int) ExecRequest {
	t.Helper()
	name, err := ContainerName(task, KindExec, attempt)
	if err != nil {
		t.Fatalf("container name: %v", err)
	}
	return ExecRequest{
		Name:      name,
		Kind:      KindExec,
		TaskID:    task,
		Attempt:   attempt,
		NodeID:    "node-a",
		Image:     "execnook/sandbox:latest",
		Args:      []string{"/bin/true"},
		Workspace: "/var/lib/execnook/workspaces/t1",
	}
}

func TestContainerNameIsDeterministicPerAttempt(t *testing.T) {
	first, err := ContainerName("task_1", KindExec, 1)
	if err != nil {
		t.Fatalf("name: %v", err)
	}
	again, err := ContainerName("task_1", KindExec, 1)
	if err != nil {
		t.Fatalf("name: %v", err)
	}
	if first != again {
		t.Fatalf("name is not deterministic: %q vs %q", first, again)
	}
	if want := "exn-task_1-exec-1"; first != want {
		t.Fatalf("name = %q, want %q", first, want)
	}

	second, err := ContainerName("task_1", KindExec, 2)
	if err != nil {
		t.Fatalf("name: %v", err)
	}
	if first == second {
		t.Fatalf("attempts 1 and 2 share the name %q", first)
	}
	if !strings.HasSuffix(second, "-exec-2") {
		t.Fatalf("attempt 2 name %q does not carry its counter", second)
	}

	files, err := ContainerName("task_1", KindFiles, 1)
	if err != nil {
		t.Fatalf("name: %v", err)
	}
	if files == first {
		t.Fatal("exec and files containers share a name")
	}
}

func TestContainerNameStaysBoundedAndDistinct(t *testing.T) {
	long1 := strings.Repeat("a", 120)
	long2 := strings.Repeat("a", 119) + "b"

	first, err := ContainerName(long1, KindExec, 1)
	if err != nil {
		t.Fatalf("name: %v", err)
	}
	second, err := ContainerName(long2, KindExec, 1)
	if err != nil {
		t.Fatalf("name: %v", err)
	}
	if len(first) > maxContainerNameLen || len(second) > maxContainerNameLen {
		t.Fatalf("names exceed the engine limit: %d and %d", len(first), len(second))
	}
	if first == second {
		t.Fatalf("two long task ids folded to the same name %q", first)
	}
	if !namePattern.MatchString(first) || !namePattern.MatchString(second) {
		t.Fatalf("names are not engine-safe: %q, %q", first, second)
	}
}

func TestContainerNameRejectsInvalidInput(t *testing.T) {
	cases := map[string]struct {
		task    string
		kind    Kind
		attempt int
	}{
		"empty task":  {task: "", kind: KindExec, attempt: 1},
		"bad kind":    {task: "task_1", kind: Kind("shell"), attempt: 1},
		"zero try":    {task: "task_1", kind: KindExec, attempt: 0},
		"negative go": {task: "task_1", kind: KindExec, attempt: -1},
		"bad task id": {task: "-lead", kind: KindExec, attempt: 1},
	}
	for name, tc := range cases {
		if _, err := ContainerName(tc.task, tc.kind, tc.attempt); err == nil {
			t.Errorf("%s: expected an error, got none", name)
		}
	}
}

func TestCreateSendsTheIsolatedProfile(t *testing.T) {
	engine := newFakeEngine(t)
	req := execRequest(t, "task_1", 1)
	engine.on("POST /v1.44/containers/create", step{status: http.StatusCreated, body: `{"Id":"c0ffee"}`})
	engine.on("GET /v1.44/containers/c0ffee/json",
		step{status: http.StatusOK, body: inspectBody(t, "c0ffee", profileLabels(req), "created", false, 0)})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	info, err := lifecycle.Create(context.Background(), req)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if info.ID != "c0ffee" {
		t.Fatalf("create returned id %q", info.ID)
	}

	var sent struct {
		ContainerConfig
		HostConfig HostConfig `json:"HostConfig"`
	}
	if err := json.Unmarshal(engine.body("POST /v1.44/containers/create"), &sent); err != nil {
		t.Fatalf("decode create body: %v", err)
	}
	if sent.HostConfig.Runtime != RequiredRuntime {
		t.Errorf("runtime = %q, want %q", sent.HostConfig.Runtime, RequiredRuntime)
	}
	if sent.HostConfig.NetworkMode != NetworkNone {
		t.Errorf("network = %q, want %q", sent.HostConfig.NetworkMode, NetworkNone)
	}
	if !sent.HostConfig.ReadonlyRootfs {
		t.Error("root filesystem is writable")
	}
	if sent.User != "65532:65532" {
		t.Errorf("user = %q, want the fixed non-root identity", sent.User)
	}
	if sent.Labels == nil {
		t.Fatal("no labels sent")
	}

	uris := engine.calls()
	if !strings.Contains(uris[0], "name="+url.QueryEscape(req.Name)) {
		t.Fatalf("create did not carry the deterministic name %q: %s", req.Name, uris[0])
	}
}

func TestCreateAdoptsItsOwnContainerOnConflict(t *testing.T) {
	engine := newFakeEngine(t)
	req := execRequest(t, "task_1", 1)
	engine.on("POST /v1.44/containers/create",
		step{status: http.StatusConflict, body: `{"message":"name already in use"}`})
	engine.on("GET /v1.44/containers/"+req.Name+"/json",
		step{status: http.StatusOK, body: inspectBody(t, "adopted", profileLabels(req), "created", false, 0)})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	info, err := lifecycle.Create(context.Background(), req)
	if err != nil {
		t.Fatalf("create should adopt the container it already made: %v", err)
	}
	if info.ID != "adopted" {
		t.Fatalf("adopted container id = %q", info.ID)
	}
	if got := engine.count("POST /v1.44/containers/create"); got != 1 {
		t.Fatalf("create was called %d times, want 1", got)
	}
}

func TestCreateRefusesAForeignContainerOnConflict(t *testing.T) {
	engine := newFakeEngine(t)
	req := execRequest(t, "task_1", 1)
	foreign := profileLabels(ExecRequest{
		Kind: KindExec, TaskID: "task_1", Attempt: 2, NodeID: "node-a",
	})
	engine.on("POST /v1.44/containers/create",
		step{status: http.StatusConflict, body: `{"message":"name already in use"}`})
	engine.on("GET /v1.44/containers/"+req.Name+"/json",
		step{status: http.StatusOK, body: inspectBody(t, "foreign", foreign, "created", false, 0)})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	if _, err := lifecycle.Create(context.Background(), req); err == nil {
		t.Fatal("create adopted a container belonging to another attempt")
	} else if !IsConflict(err) {
		t.Fatalf("create error = %v, want a conflict", err)
	}
}

func TestCreateRejectsAConflictingNameArgument(t *testing.T) {
	engine := newFakeEngine(t)
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))
	req := execRequest(t, "task_1", 1)
	req.Name = "something-else"

	if _, err := lifecycle.Create(context.Background(), req); err == nil {
		t.Fatal("create accepted a name that is not the deterministic one")
	}
}

func TestCreateRetriesTransientEngineFailures(t *testing.T) {
	engine := newFakeEngine(t)
	req := execRequest(t, "task_1", 1)
	engine.on("POST /v1.44/containers/create",
		step{status: http.StatusServiceUnavailable, body: `{"message":"daemon reloading"}`},
		step{status: http.StatusCreated, body: `{"Id":"c0ffee"}`})
	engine.on("GET /v1.44/containers/c0ffee/json",
		step{status: http.StatusOK, body: inspectBody(t, "c0ffee", profileLabels(req), "created", false, 0)})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	if _, err := lifecycle.Create(context.Background(), req); err != nil {
		t.Fatalf("create should retry a 503: %v", err)
	}
	if got := engine.count("POST /v1.44/containers/create"); got != 2 {
		t.Fatalf("create calls = %d, want 2", got)
	}
}

func TestCreateGivesUpOnABadRequest(t *testing.T) {
	engine := newFakeEngine(t)
	req := execRequest(t, "task_1", 1)
	engine.on("POST /v1.44/containers/create",
		step{status: http.StatusBadRequest, body: `{"message":"no such image"}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	_, err := lifecycle.Create(context.Background(), req)
	if err == nil {
		t.Fatal("create accepted a 400")
	}
	if got := engine.count("POST /v1.44/containers/create"); got != 1 {
		t.Fatalf("create retried a client error %d times", got)
	}
	var api *APIError
	if !errors.As(err, &api) || api.StatusCode != http.StatusBadRequest {
		t.Fatalf("error = %v, want a 400 APIError", err)
	}
	if !strings.Contains(err.Error(), "no such image") {
		t.Fatalf("error lost the engine message: %v", err)
	}
}

func TestStartIsIdempotent(t *testing.T) {
	cases := map[string]step{
		"started":    {status: http.StatusNoContent},
		"already up": {status: http.StatusNotModified},
	}
	for name, answer := range cases {
		engine := newFakeEngine(t)
		engine.on("POST /v1.44/containers/c0ffee/start", answer)
		lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))
		if err := lifecycle.Start(context.Background(), "c0ffee"); err != nil {
			t.Errorf("%s: start = %v, want success", name, err)
		}
	}
}

func TestStartReportsAMissingContainer(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/gone/start",
		step{status: http.StatusNotFound, body: `{"message":"No such container: gone"}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	err := lifecycle.Start(context.Background(), "gone")
	if !IsNotFound(err) {
		t.Fatalf("start error = %v, want not found", err)
	}
}

func TestWaitReturnsTheExitCode(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/c0ffee/wait",
		step{status: http.StatusOK, body: `{"StatusCode":137,"Error":null}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	result, err := lifecycle.Wait(context.Background(), "c0ffee")
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if result.StatusCode != 137 {
		t.Fatalf("exit code = %d, want 137", result.StatusCode)
	}
	uris := engine.calls()
	if !strings.Contains(uris[0], "condition=not-running") {
		t.Fatalf("wait did not pin its condition: %s", uris[0])
	}
}

func TestWaitRejectsAnImplausibleExitCode(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/c0ffee/wait",
		step{status: http.StatusOK, body: `{"StatusCode":300,"Error":null}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	if _, err := lifecycle.Wait(context.Background(), "c0ffee"); err == nil {
		t.Fatal("wait accepted an exit code outside 0-255")
	}
}

func TestWaitSurfacesAnEngineError(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/c0ffee/wait",
		step{status: http.StatusOK, body: `{"StatusCode":0,"Error":{"Message":"context canceled"}}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	if _, err := lifecycle.Wait(context.Background(), "c0ffee"); err == nil {
		t.Fatal("wait ignored the engine error envelope")
	}
}

func TestWaitReportsAGoneContainerAsNotFound(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/gone/wait",
		step{status: http.StatusNotFound, body: `{"message":"No such container"}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	_, err := lifecycle.Wait(context.Background(), "gone")
	if !IsNotFound(err) {
		t.Fatalf("wait error = %v, want not found so the attempt can be reported interrupted", err)
	}
}

func TestStopIsIdempotent(t *testing.T) {
	cases := map[string]step{
		"stopped":         {status: http.StatusNoContent},
		"stopped already": {status: http.StatusNotModified},
		"already removed": {status: http.StatusNotFound, body: `{"message":"No such container"}`},
	}
	for name, answer := range cases {
		engine := newFakeEngine(t)
		engine.on("POST /v1.44/containers/c0ffee/stop", answer)
		lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))
		if err := lifecycle.Stop(context.Background(), "c0ffee", 5*time.Second); err != nil {
			t.Errorf("%s: stop = %v, want success", name, err)
		}
	}
}

func TestStopPassesTheGracePeriod(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/c0ffee/stop", step{status: http.StatusNoContent})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	if err := lifecycle.Stop(context.Background(), "c0ffee", 5*time.Second); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if uris := engine.calls(); !strings.Contains(uris[0], "t=5") {
		t.Fatalf("stop did not pass a five second grace period: %s", uris[0])
	}
}

func TestRemoveIsIdempotent(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("DELETE /v1.44/containers/c0ffee", step{status: http.StatusNotFound, body: `{"message":"No such container"}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	if err := lifecycle.Remove(context.Background(), "c0ffee"); err != nil {
		t.Fatalf("removing an absent container = %v, want success", err)
	}
}

func TestRemoveReportsARunningContainer(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("DELETE /v1.44/containers/c0ffee",
		step{status: http.StatusConflict, body: `{"message":"container is running"}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	err := lifecycle.Remove(context.Background(), "c0ffee")
	if !IsConflict(err) {
		t.Fatalf("remove error = %v, want a conflict so the exit is confirmed first", err)
	}
}

func TestCleanupStillRemovesWhenStopFails(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/c0ffee/stop",
		step{status: http.StatusForbidden, body: `{"message":"cannot stop"}`})
	engine.on("DELETE /v1.44/containers/c0ffee", step{status: http.StatusNoContent})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	err := lifecycle.Cleanup(context.Background(), "c0ffee", time.Second)
	if err == nil {
		t.Fatal("cleanup hid the stop failure")
	}
	if got := engine.count("DELETE /v1.44/containers/c0ffee"); got != 1 {
		t.Fatalf("cleanup skipped removal after a failed stop (%d calls)", got)
	}
}

func TestInspectRequiresAReference(t *testing.T) {
	engine := newFakeEngine(t)
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	if _, err := lifecycle.Inspect(context.Background(), "  "); err == nil {
		t.Fatal("inspect accepted an empty reference")
	}
}

func TestInspectReportsAnUnmanagedContainer(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("GET /v1.44/containers/other/json",
		step{status: http.StatusOK, body: inspectBody(t, "other", map[string]string{"app": "unrelated"}, "running", true, 0)})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	info, err := lifecycle.Inspect(context.Background(), "other")
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if info.ManagedByExecnook() {
		t.Fatal("a container without execnook labels was reported as managed")
	}
	if !info.State.Running || info.State.Status != "running" {
		t.Fatalf("state = %+v, want running", info.State)
	}
}

func TestRetryPolicyBackoffDoublesAndCaps(t *testing.T) {
	policy := RetryPolicy{Attempts: 6, Base: 10 * time.Millisecond, Max: 40 * time.Millisecond}
	want := []time.Duration{0, 10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 40 * time.Millisecond}
	for retry, expected := range want {
		if got := policy.backoff(retry); got != expected {
			t.Errorf("backoff(%d) = %v, want %v", retry, got, expected)
		}
	}
}

func TestStopIsCanceledWithTheContext(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/c0ffee/stop",
		step{status: http.StatusServiceUnavailable, body: `{"message":"busy"}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))
	lifecycle.sleep = sleepContext

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := lifecycle.Stop(ctx, "c0ffee", time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("stop error = %v, want context canceled", err)
	}
}
