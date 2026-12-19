package files

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// helperEngine is a scripted Docker Engine on a unix socket that speaks the
// five calls a helper run makes (create, inspect, attach, start, wait, stop,
// remove). It records the order of calls and the create body so a test can
// assert the profile the helper actually runs with.
type helperEngine struct {
	t *testing.T

	mu           sync.Mutex
	calls        []string
	createBody   map[string]any
	exitCode     int64
	stdout       string
	stderr       string
	attachStatus int // non-zero answers attach with this HTTP status
	failStart    bool
	holdWait     bool
	holdAttach   bool
	stdin        string
	stopCh       chan struct{}
	stopOnce     sync.Once
}

func newHelperEngine(t *testing.T) *helperEngine {
	t.Helper()
	return &helperEngine{t: t, stopCh: make(chan struct{})}
}

func (e *helperEngine) record(entry string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, entry)
}

func (e *helperEngine) callList() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.calls...)
}

func (e *helperEngine) count(entry string) int {
	n := 0
	for _, call := range e.callList() {
		if call == entry {
			n++
		}
	}
	return n
}

func (e *helperEngine) body() map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.createBody
}

func (e *helperEngine) input() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stdin
}

func helperFrame(stream byte, payload string) []byte {
	header := make([]byte, 8)
	header[0] = stream
	binary.BigEndian.PutUint32(header[4:], uint32(len(payload)))
	return append(header, payload...)
}

func (e *helperEngine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const prefix = "/v1.44/containers/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		e.t.Errorf("unexpected engine path %s", r.URL.Path)
		http.NotFound(w, r)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, prefix)
	switch {
	case rest == "create" && r.Method == http.MethodPost:
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			e.t.Errorf("decode create body: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		e.mu.Lock()
		e.createBody = body
		e.mu.Unlock()
		e.record("create")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"Id":"helper-ctr-1"}`)
	case strings.HasSuffix(rest, "/json") && r.Method == http.MethodGet:
		body := e.body()
		labels, _ := body["Labels"].(map[string]any)
		hostConfig, _ := body["HostConfig"].(map[string]any)
		runtimeName, _ := hostConfig["Runtime"].(string)
		network, _ := hostConfig["NetworkMode"].(string)
		answer, _ := json.Marshal(map[string]any{
			"Id":         "helper-ctr-1",
			"Name":       "/helper-ctr-1",
			"Config":     map[string]any{"Labels": labels},
			"HostConfig": map[string]any{"Runtime": runtimeName, "NetworkMode": network},
			"State":      map[string]any{"Status": "created", "Running": false},
		})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(answer)
	case strings.HasSuffix(rest, "/attach") && r.Method == http.MethodPost:
		e.serveAttach(w, r)
	case strings.HasSuffix(rest, "/start") && r.Method == http.MethodPost:
		e.record("start")
		if e.failStart {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"message":"start refused by test"}`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case strings.HasSuffix(rest, "/wait") && r.Method == http.MethodPost:
		e.record("wait")
		if e.holdWait {
			select {
			case <-e.stopCh:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"StatusCode":%d}`, e.exitCode)
	case strings.HasSuffix(rest, "/stop") && r.Method == http.MethodPost:
		e.record("stop")
		e.stopOnce.Do(func() { close(e.stopCh) })
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodDelete:
		e.record("delete")
		w.WriteHeader(http.StatusNoContent)
	default:
		e.t.Errorf("unexpected engine call %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

func (e *helperEngine) serveAttach(w http.ResponseWriter, r *http.Request) {
	if e.attachStatus != 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(e.attachStatus)
		_, _ = io.WriteString(w, `{"message":"attach refused by test"}`)
		return
	}
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "no hijacker", http.StatusInternalServerError)
		return
	}
	conn, rw, err := hijacker.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	_, _ = rw.WriteString("HTTP/1.1 101 UPGRADED\r\nContent-Type: application/vnd.docker.raw-stream\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
	_ = rw.Flush()
	// The stream exists only after the 101: recording here proves the worker
	// waited for the upgrade before starting the container.
	e.record("attach-101")

	data, _ := io.ReadAll(rw.Reader)
	e.mu.Lock()
	e.stdin = string(data)
	e.mu.Unlock()
	if e.stdout != "" {
		_, _ = conn.Write(helperFrame(1, e.stdout))
	}
	if e.stderr != "" {
		_, _ = conn.Write(helperFrame(2, e.stderr))
	}
	if e.holdAttach {
		// Stay open until the client closes the connection (timeout path).
		buf := make([]byte, 1)
		for {
			if _, err := rw.Read(buf); err != nil {
				return
			}
		}
	}
}

// startHelperEngine serves the fake engine on a short unix socket path.
func startHelperEngine(t *testing.T, engine *helperEngine) (*runtime.Lifecycle, string) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "exn-files-")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "d.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := &http.Server{Handler: engine}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return runtime.NewLifecycle(socket, 2*time.Second), socket
}

func newTestHelper(t *testing.T, engine *helperEngine) *Helper {
	t.Helper()
	lifecycle, _ := startHelperEngine(t, engine)
	helper, err := NewHelper(HelperOptions{Lifecycle: lifecycle, NodeID: "node-a"})
	if err != nil {
		t.Fatalf("NewHelper: %v", err)
	}
	return helper
}

func TestHelperRunUsesTheIsolatedFilesProfile(t *testing.T) {
	engine := newHelperEngine(t)
	engine.stdout = "hello from helper"
	engine.stderr = "diagnostic"
	helper := newTestHelper(t, engine)

	var stdout, stderr bytes.Buffer
	result, err := helper.Run(context.Background(), "task-files-1", 1, "/srv/execnook-workspaces/ws1",
		[]string{"unpack", "imports/one"}, strings.NewReader("tar-bytes"), &stdout, &stderr)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if result.ExitCode != 0 || result.StdoutBytes != int64(len("hello from helper")) || result.StderrBytes != int64(len("diagnostic")) {
		t.Fatalf("result = %+v", result)
	}
	if stdout.String() != "hello from helper" || stderr.String() != "diagnostic" {
		t.Fatalf("streams = %q / %q", stdout.String(), stderr.String())
	}
	if result.Stderr != "diagnostic" {
		t.Errorf("captured stderr = %q, want diagnostic", result.Stderr)
	}
	if engine.input() != "tar-bytes" {
		t.Errorf("helper received stdin %q, want tar-bytes", engine.input())
	}

	// The profile: the same runsc isolation as an execution container, plus
	// the open stdin the helper reads its request from.
	body := engine.body()
	hostConfig, _ := body["HostConfig"].(map[string]any)
	if hostConfig["Runtime"] != runtime.RequiredRuntime {
		t.Errorf("runtime = %v, want %s", hostConfig["Runtime"], runtime.RequiredRuntime)
	}
	if hostConfig["NetworkMode"] != runtime.NetworkNone {
		t.Errorf("network = %v, want %s", hostConfig["NetworkMode"], runtime.NetworkNone)
	}
	if hostConfig["ReadonlyRootfs"] != true {
		t.Errorf("read-only root = %v, want true", hostConfig["ReadonlyRootfs"])
	}
	if hostConfig["Privileged"] != false {
		t.Errorf("privileged = %v, want false", hostConfig["Privileged"])
	}
	if body["User"] != "65532:65532" {
		t.Errorf("user = %v, want the fixed sandbox identity", body["User"])
	}
	if body["OpenStdin"] != true || body["StdinOnce"] != true || body["Tty"] != false {
		t.Errorf("stdin flags = open %v once %v tty %v, want true/true/false", body["OpenStdin"], body["StdinOnce"], body["Tty"])
	}
	entrypoint, _ := body["Entrypoint"].([]any)
	wantEntrypoint := []string{"/sandbox-fs", "unpack", "imports/one"}
	if len(entrypoint) != len(wantEntrypoint) {
		t.Fatalf("entrypoint = %v, want %v", entrypoint, wantEntrypoint)
	}
	for i, want := range wantEntrypoint {
		if entrypoint[i] != want {
			t.Errorf("entrypoint[%d] = %v, want %q", i, entrypoint[i], want)
		}
	}
	binds, _ := hostConfig["Binds"].([]any)
	if len(binds) != 1 || binds[0] != "/srv/execnook-workspaces/ws1:/workspace:rw" {
		t.Errorf("binds = %v, want the workspace mounted at /workspace", binds)
	}
	labels, _ := body["Labels"].(map[string]any)
	if labels[runtime.LabelKind] != string(runtime.KindFiles) || labels[runtime.LabelTask] != "task-files-1" || labels[runtime.LabelManagedBy] != "execnook" {
		t.Errorf("labels = %v, want the files kind and trusted identity", labels)
	}

	// Ordering: create, establish the attach stream, start, wait, and finally
	// remove the container.
	calls := engine.callList()
	order := []string{"create", "attach-101", "start", "wait", "delete"}
	next := 0
	for _, call := range calls {
		if next < len(order) && call == order[next] {
			next++
		}
	}
	if next != len(order) {
		t.Fatalf("calls = %v, want %v in order", calls, order)
	}
	if engine.count("delete") != 1 {
		t.Errorf("delete called %d times, want 1", engine.count("delete"))
	}
}

func TestHelperRunReportsNonZeroExitCode(t *testing.T) {
	engine := newHelperEngine(t)
	engine.exitCode = 5
	engine.stderr = "sandbox-fs: unpack limit exceeded: too deep\n"
	helper := newTestHelper(t, engine)

	result, err := helper.Run(context.Background(), "task-files-2", 1, "/ws", []string{"unpack", "x"}, strings.NewReader(""), nil, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if result.ExitCode != 5 {
		t.Errorf("exit code = %d, want 5", result.ExitCode)
	}
	if !strings.Contains(result.Stderr, "unpack limit exceeded") {
		t.Errorf("captured stderr = %q, want the helper diagnostics", result.Stderr)
	}
	if result.StdoutBytes != 0 {
		t.Errorf("stdout bytes = %d, want 0", result.StdoutBytes)
	}
	if engine.count("delete") != 1 {
		t.Errorf("container was not removed: %v", engine.callList())
	}
}

func TestHelperRunStopsAtTimeout(t *testing.T) {
	engine := newHelperEngine(t)
	engine.holdWait = true
	engine.holdAttach = true
	lifecycle, _ := startHelperEngine(t, engine)
	helper, err := NewHelper(HelperOptions{Lifecycle: lifecycle, NodeID: "node-a", Timeout: 150 * time.Millisecond, CleanupGrace: 50 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewHelper: %v", err)
	}

	started := time.Now()
	result, err := helper.Run(context.Background(), "task-files-3", 1, "/ws", []string{"write", "a.txt"}, strings.NewReader("x"), nil, nil)
	if !errors.Is(err, ErrHelperTimeout) {
		t.Fatalf("Run error = %v, want ErrHelperTimeout", err)
	}
	if !result.TimedOut {
		t.Error("result.TimedOut = false, want true")
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Errorf("Run took %s to honour the timeout", elapsed)
	}
	if engine.count("stop") != 1 {
		t.Errorf("stop called %d times, want 1: %v", engine.count("stop"), engine.callList())
	}
	if engine.count("delete") != 1 {
		t.Errorf("delete called %d times, want 1: %v", engine.count("delete"), engine.callList())
	}
}

func TestHelperRunCleansUpWhenStartFails(t *testing.T) {
	engine := newHelperEngine(t)
	engine.failStart = true
	helper := newTestHelper(t, engine)

	_, err := helper.Run(context.Background(), "task-files-4", 1, "/ws", []string{"read", "a.txt"}, nil, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "start refused by test") {
		t.Fatalf("Run error = %v, want the start failure", err)
	}
	if engine.count("delete") != 1 {
		t.Errorf("failed start left the container behind: %v", engine.callList())
	}
}

func TestHelperRunFailsWhenAttachIsRefused(t *testing.T) {
	engine := newHelperEngine(t)
	engine.attachStatus = http.StatusNotFound
	helper := newTestHelper(t, engine)

	_, err := helper.Run(context.Background(), "task-files-5", 1, "/ws", []string{"read", "a.txt"}, nil, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "attach refused by test") {
		t.Fatalf("Run error = %v, want the attach refusal", err)
	}
	if engine.count("start") != 0 {
		t.Errorf("container was started without an attach stream: %v", engine.callList())
	}
	if engine.count("delete") != 1 {
		t.Errorf("delete called %d times, want 1", engine.count("delete"))
	}
}

func TestHelperRunHonoursParentCancellation(t *testing.T) {
	engine := newHelperEngine(t)
	engine.holdWait = true
	engine.holdAttach = true
	helper := newTestHelper(t, engine)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	_, err := helper.Run(ctx, "task-files-6", 1, "/ws", []string{"read", "a.txt"}, nil, nil, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if engine.count("delete") != 1 {
		t.Errorf("delete called %d times, want 1", engine.count("delete"))
	}
}

func TestNewHelperAndRequestValidateInputs(t *testing.T) {
	if _, err := NewHelper(HelperOptions{}); err == nil {
		t.Error("NewHelper without a lifecycle succeeded")
	}
	engine := newHelperEngine(t)
	lifecycle, _ := startHelperEngine(t, engine)
	if _, err := NewHelper(HelperOptions{Lifecycle: lifecycle}); err == nil {
		t.Error("NewHelper without a node id succeeded")
	}
	if _, err := NewHelper(HelperOptions{Lifecycle: lifecycle, NodeID: "node-a", Image: "bad image"}); err == nil {
		t.Error("NewHelper accepted an invalid image reference")
	}
	helper, err := NewHelper(HelperOptions{Lifecycle: lifecycle, NodeID: "node-a"})
	if err != nil {
		t.Fatalf("NewHelper: %v", err)
	}
	if helper.Image() != DefaultHelperImage {
		t.Errorf("Image() = %q, want %q", helper.Image(), DefaultHelperImage)
	}
	if _, err := helper.Request("task", 1, "/ws", nil); err == nil {
		t.Error("Request accepted an empty helper command")
	}
	if _, err := helper.Request("task", 1, "/ws", []string{"read", ""}); err == nil {
		t.Error("Request accepted an empty argument")
	}
	req, err := helper.Request("task", 2, "/ws", []string{"read", "a.txt"})
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if req.Kind != runtime.KindFiles || req.Attempt != 2 || len(req.Args) != 3 || req.Args[0] != HelperBinary {
		t.Errorf("request = %+v", req)
	}
}

func TestHeadWriterKeepsPrefix(t *testing.T) {
	writer := &headWriter{limit: 5}
	if n, err := writer.Write([]byte("abc")); n != 3 || err != nil {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if n, err := writer.Write([]byte("defgh")); n != 5 || err != nil {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if writer.String() != "abcde" {
		t.Errorf("captured %q, want abcde", writer.String())
	}
}
