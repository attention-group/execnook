package runtime

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"
)

type callRecord struct {
	operation string
	duration  time.Duration
	err       error
}

type recordingObserver struct {
	mu    sync.Mutex
	calls []callRecord
}

func (o *recordingObserver) ObserveDockerCall(operation string, duration time.Duration, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, callRecord{operation: operation, duration: duration, err: err})
}

func startObserverEngine(t *testing.T, engine *fakeEngine) string {
	t.Helper()
	// Unix socket paths are limited to ~100 bytes on macOS, so use a short
	// directory instead of t.TempDir().
	dir, err := os.MkdirTemp("/tmp", "exnrt")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := dir + "/e.sock"
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	server := &http.Server{Handler: engine}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return socket
}

func TestDockerOperationMapsToBoundedSet(t *testing.T) {
	cases := map[string]string{
		"create":              OpCreate,
		"inspect":             OpInspect,
		"start":               OpStart,
		"wait":                OpWait,
		"stop":                OpStop,
		"remove":              OpRemove,
		"list":                OpList,
		"cleanup":             OpCleanup,
		"":                    OpOther,
		"exec":                OpOther,
		"inspect-sandbox-123": OpOther,
	}
	for input, want := range cases {
		if got := DockerOperation(input); got != want {
			t.Errorf("DockerOperation(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestLifecycleReportsEveryCallToObserver(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("GET /v1.44/containers/abc/json", step{status: 200, body: inspectBody(t, "abc", nil, "running", false, 0)})
	socket := startObserverEngine(t, engine)
	lifecycle := testLifecycle(t, socket)
	observer := &recordingObserver{}
	lifecycle.SetCallObserver(observer)

	if _, err := lifecycle.Inspect(context.Background(), "abc"); err != nil {
		t.Fatalf("inspect: %v", err)
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.calls) != 1 {
		t.Fatalf("observer got %d calls, want 1", len(observer.calls))
	}
	if observer.calls[0].operation != OpInspect || observer.calls[0].err != nil {
		t.Fatalf("call = %+v, want inspect ok", observer.calls[0])
	}
	if observer.calls[0].duration < 0 {
		t.Fatalf("duration = %s", observer.calls[0].duration)
	}
}

func TestLifecycleReportsTransportFailureToObserver(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "exnrt")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := dir + "/missing.sock"
	lifecycle := testLifecycle(t, socket)
	observer := &recordingObserver{}
	lifecycle.SetCallObserver(observer)

	if _, err := lifecycle.Inspect(context.Background(), "abc"); err == nil {
		t.Fatal("inspect against missing socket succeeded")
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.calls) != 1 {
		t.Fatalf("observer got %d calls, want 1 (retries collapse into one observation)", len(observer.calls))
	}
	if observer.calls[0].operation != OpInspect || observer.calls[0].err == nil {
		t.Fatalf("call = %+v, want inspect error", observer.calls[0])
	}
	var apiErr *APIError
	if errors.As(observer.calls[0].err, &apiErr) {
		t.Fatalf("transport failure must not be an APIError: %v", observer.calls[0].err)
	}
}

func TestLifecycleObserverCanBeCleared(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("GET /v1.44/containers/abc/json", step{status: 200, body: inspectBody(t, "abc", nil, "running", false, 0)})
	socket := startObserverEngine(t, engine)
	lifecycle := testLifecycle(t, socket)
	observer := &recordingObserver{}
	lifecycle.SetCallObserver(observer)
	lifecycle.SetCallObserver(nil)

	if _, err := lifecycle.Inspect(context.Background(), "abc"); err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if len(observer.calls) != 0 {
		t.Fatalf("cleared observer still got %d calls", len(observer.calls))
	}
}
