package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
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

	"github.com/attention-group/execnook/internal/objectstore"
	"github.com/attention-group/execnook/internal/runtime"
)

// importScript is what one helper container of a test scenario does.
type importScript struct {
	exitCode int64
	stdout   string
	stderr   string
	// earlyExit makes the attach stream answer and close without draining
	// stdin, which is what the real helper does when it rejects a request
	// before reading the stream.
	earlyExit bool
	// holdWait keeps the container "running" until the worker stops it, so
	// the helper timeout path can be exercised.
	holdWait bool
	// failStart refuses the start request.
	failStart bool
}

// importRun is what the fake engine observed for one helper run.
type importRun struct {
	args     []string
	stdin    []byte
	exitCode int64
	// binds is the HostConfig.Binds of the create request, so a test can see
	// the workspace mount mode.
	binds []string
}

// importEngine is a scripted Docker Engine on a unix socket that serves the
// create/attach/start/wait/stop/delete sequence of helper runs. Each create
// consumes the next scripted outcome; runs beyond the script succeed.
type importEngine struct {
	t       *testing.T
	mu      sync.Mutex
	scripts []importScript
	runs    []*importRun
	current *importRun
	script  importScript
	stopCh  chan struct{}
	stop    sync.Once
	nextID  int
	deletes int
}

func newImportEngine(t *testing.T, scripts ...importScript) *importEngine {
	return &importEngine{t: t, scripts: scripts}
}

func (e *importEngine) recordRun(run *importRun, script importScript) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.runs = append(e.runs, run)
	e.current = run
	e.script = script
	e.stopCh = make(chan struct{})
	e.nextID++
}

func (e *importEngine) observed() []importRun {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]importRun, 0, len(e.runs))
	for _, run := range e.runs {
		out = append(out, *run)
	}
	return out
}

func (e *importEngine) active() (*importRun, importScript, chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.current, e.script, e.stopCh
}

func importFrame(stream byte, payload string) []byte {
	header := make([]byte, 8)
	header[0] = stream
	binary.BigEndian.PutUint32(header[4:], uint32(len(payload)))
	return append(header, payload...)
}

func (e *importEngine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
		entrypoint, _ := body["Entrypoint"].([]any)
		args := make([]string, 0, len(entrypoint))
		for _, item := range entrypoint {
			if s, ok := item.(string); ok {
				args = append(args, s)
			}
		}
		var binds []string
		if hostConfig, ok := body["HostConfig"].(map[string]any); ok {
			if rawBinds, ok := hostConfig["Binds"].([]any); ok {
				for _, item := range rawBinds {
					if s, ok := item.(string); ok {
						binds = append(binds, s)
					}
				}
			}
		}
		e.mu.Lock()
		script := importScript{}
		if len(e.scripts) > 0 {
			script = e.scripts[0]
			e.scripts = e.scripts[1:]
		}
		e.mu.Unlock()
		e.recordRun(&importRun{args: args, binds: binds}, script)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"Id":"import-ctr-1"}`)
	case strings.HasSuffix(rest, "/json") && r.Method == http.MethodGet:
		_, script, _ := e.active()
		status := "exited"
		if script.holdWait {
			status = "running"
		}
		answer, _ := json.Marshal(map[string]any{
			"Id":         "import-ctr-1",
			"Name":       "/import-ctr-1",
			"Config":     map[string]any{"Labels": map[string]any{}},
			"HostConfig": map[string]any{"Runtime": runtime.RequiredRuntime, "NetworkMode": runtime.NetworkNone},
			"State":      map[string]any{"Status": status, "Running": script.holdWait},
		})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(answer)
	case strings.HasSuffix(rest, "/attach") && r.Method == http.MethodPost:
		e.serveAttach(w, r)
	case strings.HasSuffix(rest, "/start") && r.Method == http.MethodPost:
		_, script, _ := e.active()
		if script.failStart {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"message":"start refused by test"}`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case strings.HasSuffix(rest, "/wait") && r.Method == http.MethodPost:
		_, script, stopCh := e.active()
		if script.holdWait {
			select {
			case <-stopCh:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"StatusCode":%d}`, script.exitCode)
	case strings.HasSuffix(rest, "/stop") && r.Method == http.MethodPost:
		e.stop.Do(func() {})
		if _, _, stopCh := e.active(); stopCh != nil {
			select {
			case <-stopCh:
			default:
				close(stopCh)
			}
		}
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodDelete:
		e.mu.Lock()
		e.deletes++
		e.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		e.t.Errorf("unexpected engine call %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

func (e *importEngine) serveAttach(w http.ResponseWriter, r *http.Request) {
	run, script, _ := e.active()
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
	if !script.earlyExit {
		data, _ := io.ReadAll(rw.Reader)
		e.mu.Lock()
		run.stdin = data
		e.mu.Unlock()
	}
	if script.stdout != "" {
		_, _ = conn.Write(importFrame(1, script.stdout))
	}
	if script.stderr != "" {
		_, _ = conn.Write(importFrame(2, script.stderr))
	}
}

func startImportEngine(t *testing.T, engine *importEngine) *runtime.Lifecycle {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "exn-import-")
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
	return runtime.NewLifecycle(socket, 2*time.Second)
}

func newTestImporter(t *testing.T, engine *importEngine, opts ...func(*HelperOptions)) *Importer {
	t.Helper()
	lifecycle := startImportEngine(t, engine)
	helperOpts := HelperOptions{Lifecycle: lifecycle, NodeID: "node-a"}
	for _, opt := range opts {
		opt(&helperOpts)
	}
	helper, err := NewHelper(helperOpts)
	if err != nil {
		t.Fatalf("NewHelper: %v", err)
	}
	importer, err := NewImporter(helper)
	if err != nil {
		t.Fatalf("NewImporter: %v", err)
	}
	return importer
}

func payloadDigest(payload string) string {
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:])
}

func testImportRequest(target string, kind ImportKind, payload string) ImportRequest {
	return ImportRequest{
		TaskID:    "op-import-1",
		Attempt:   2,
		Workspace: "/srv/execnook-workspaces/sbx-1",
		Target:    target,
		Kind:      kind,
		Object: StagedObject{
			Key:       "staging/upl_1",
			SizeBytes: int64(len(payload)),
			SHA256:    payloadDigest(payload),
		},
	}
}

// fixedRandom returns a deterministic 16-byte reader so staging names are
// stable in tests.
func fixedRandom(seed byte) io.Reader {
	buf := make([]byte, 16)
	for i := range buf {
		buf[i] = seed
	}
	return bytes.NewReader(buf)
}

func TestImporterImportFileOrchestratesTheHelper(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 0})
	importer := newTestImporter(t, engine)
	importer.random = fixedRandom(0xab)

	payload := "hello import"
	req := testImportRequest("src/main.go", ImportFile, payload)
	result, err := importer.Import(context.Background(), req, strings.NewReader(payload))
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	if !result.Published {
		t.Fatal("result.Published = false, want true")
	}
	wantStaging := "src/.execnook-import-abababababababababababababababab.tmp"
	if result.StagingPath != wantStaging {
		t.Errorf("StagingPath = %q, want %q", result.StagingPath, wantStaging)
	}
	if result.Target != "src/main.go" || result.Kind != ImportFile || result.SizeBytes != int64(len(payload)) || result.SHA256 != req.Object.SHA256 {
		t.Errorf("result = %+v", result)
	}

	runs := engine.observed()
	if len(runs) != 1 {
		t.Fatalf("helper runs = %d, want 1", len(runs))
	}
	wantArgs := []string{HelperBinary, "import-file", "src/main.go", wantStaging, req.Object.SHA256, fmt.Sprintf("%d", len(payload))}
	if strings.Join(runs[0].args, " ") != strings.Join(wantArgs, " ") {
		t.Errorf("helper argv = %v, want %v", runs[0].args, wantArgs)
	}
	if string(runs[0].stdin) != payload {
		t.Errorf("helper stdin = %q, want %q", runs[0].stdin, payload)
	}
}

func TestImporterImportArchiveOrchestratesTheHelper(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 0})
	importer := newTestImporter(t, engine)
	importer.random = fixedRandom(0x01)

	archive := "tar-bytes"
	req := testImportRequest("imports/pkg", ImportArchive, archive)
	result, err := importer.Import(context.Background(), req, strings.NewReader(archive))
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	if !result.Published {
		t.Fatal("result.Published = false, want true")
	}
	wantStaging := "imports/.execnook-import-01010101010101010101010101010101.d"
	if result.StagingPath != wantStaging {
		t.Errorf("StagingPath = %q, want %q", result.StagingPath, wantStaging)
	}
	runs := engine.observed()
	if len(runs) != 1 {
		t.Fatalf("helper runs = %d, want 1", len(runs))
	}
	wantArgs := []string{HelperBinary, "import-archive", "imports/pkg", wantStaging, req.Object.SHA256, fmt.Sprintf("%d", len(archive))}
	if strings.Join(runs[0].args, " ") != strings.Join(wantArgs, " ") {
		t.Errorf("helper argv = %v, want %v", runs[0].args, wantArgs)
	}
}

func TestImporterStagingPathStaysWithinPathBound(t *testing.T) {
	importer := &Importer{}
	long := strings.Repeat("dir/", 245) + "file.txt"
	if len(long) > maxImportPathBytes {
		t.Fatalf("test target is %d bytes, longer than the bound", len(long))
	}
	importer.random = fixedRandom(0x02)
	staging, err := importer.stagingPathFor(long, ImportFile)
	if err != nil {
		t.Fatalf("stagingPathFor: %v", err)
	}
	if strings.Contains(staging, "/") {
		t.Errorf("staging path %q should fall back to the workspace root for a long target", staging)
	}
	if len(staging) > maxImportPathBytes || !strings.HasSuffix(staging, importFileStagingSuffix) {
		t.Errorf("staging path = %q", staging)
	}

	importer.random = fixedRandom(0x02)
	short, err := importer.stagingPathFor("a.txt", ImportArchive)
	if err != nil {
		t.Fatalf("stagingPathFor root target: %v", err)
	}
	if strings.Contains(short, "/") || !strings.HasSuffix(short, importArchiveStagingSuffix) {
		t.Errorf("root target staging path = %q, want a root-level staging directory", short)
	}

	// Two calls produce different staging paths.
	importer.random = nil
	first, err := importer.stagingPathFor("a.txt", ImportFile)
	if err != nil {
		t.Fatal(err)
	}
	second, err := importer.stagingPathFor("a.txt", ImportFile)
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Errorf("two staging paths collided: %q", first)
	}
}

func TestImporterClassifiesHelperOutcomes(t *testing.T) {
	cases := []struct {
		name     string
		exitCode int64
		stderr   string
		want     error
		generic  bool
	}{
		{"rejected path", 3, "sandbox-fs: invalid path", ErrImportRejected, false},
		{"unsupported entry", 4, "sandbox-fs: unsupported entry", ErrImportRejected, false},
		{"unpack limit", 5, "sandbox-fs: unpack limit exceeded", ErrImportRejected, false},
		{"not found", 9, "sandbox-fs: path not found", ErrImportRejected, false},
		{"conflict", 6, "sandbox-fs: import conflicts: target already exists", ErrImportConflict, false},
		{"resource exhausted", 7, "sandbox-fs: workspace resource limit exceeded", ErrImportResourceExhausted, false},
		{"digest mismatch", 10, "sandbox-fs: content mismatch", ErrImportDigestMismatch, false},
		{"usage", 2, "sandbox-fs: invalid request", nil, true},
		{"io failure", 8, "sandbox-fs: write failed", nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newImportEngine(t, importScript{exitCode: tc.exitCode, stderr: tc.stderr})
			importer := newTestImporter(t, engine)
			req := testImportRequest("dir/file.txt", ImportArchive, "payload")
			result, err := importer.Import(context.Background(), req, strings.NewReader("payload"))
			if err == nil {
				t.Fatal("Import succeeded, want an error")
			}
			if result.Published {
				t.Error("result.Published = true after a failed import")
			}
			if result.StagingPath == "" || result.Target != "dir/file.txt" {
				t.Errorf("failed result = %+v, want identity and staging path", result)
			}
			if tc.generic {
				for _, sentinel := range []error{ErrImportConflict, ErrImportResourceExhausted, ErrImportDigestMismatch, ErrImportRejected, ErrImportInvalidRequest} {
					if errors.Is(err, sentinel) {
						t.Errorf("error = %v unexpectedly matches %v", err, sentinel)
					}
				}
			} else if !errors.Is(err, tc.want) {
				t.Errorf("error = %v, want %v", err, tc.want)
			}
			if !strings.Contains(err.Error(), strings.TrimPrefix(tc.stderr, "sandbox-fs: ")) {
				t.Errorf("error %q does not carry the helper diagnostics %q", err, tc.stderr)
			}
			// A classified helper failure already cleaned its staging path, so
			// no discard container is started.
			if runs := engine.observed(); len(runs) != 1 {
				t.Errorf("helper runs = %d, want only the classified attempt", len(runs))
			}
		})
	}
}

func TestImporterValidationRejectsBadRequests(t *testing.T) {
	valid := testImportRequest("dir/file.txt", ImportFile, "x")
	cases := map[string]func(*ImportRequest){
		"missing task id":       func(r *ImportRequest) { r.TaskID = "" },
		"missing workspace":     func(r *ImportRequest) { r.Workspace = "" },
		"zero attempt":          func(r *ImportRequest) { r.Attempt = 0 },
		"empty target":          func(r *ImportRequest) { r.Target = "" },
		"root target":           func(r *ImportRequest) { r.Target = "." },
		"absolute target":       func(r *ImportRequest) { r.Target = "/etc/passwd" },
		"parent target":         func(r *ImportRequest) { r.Target = "a/../../escape" },
		"backslash target":      func(r *ImportRequest) { r.Target = `a\b` },
		"empty component":       func(r *ImportRequest) { r.Target = "a//b" },
		"control character":     func(r *ImportRequest) { r.Target = "a\x01b" },
		"long component":        func(r *ImportRequest) { r.Target = strings.Repeat("a", maxImportComponentBytes+1) },
		"unknown kind":          func(r *ImportRequest) { r.Kind = "symlink" },
		"negative size":         func(r *ImportRequest) { r.Object.SizeBytes = -1 },
		"uppercase digest":      func(r *ImportRequest) { r.Object.SHA256 = strings.ToUpper(r.Object.SHA256) },
		"short digest":          func(r *ImportRequest) { r.Object.SHA256 = "abc" },
		"staging equals target": func(r *ImportRequest) { r.StagingPath = r.Target },
		"invalid staging":       func(r *ImportRequest) { r.StagingPath = "../staging" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			engine := newImportEngine(t)
			importer := newTestImporter(t, engine)
			req := valid
			mutate(&req)
			_, err := importer.Import(context.Background(), req, strings.NewReader("x"))
			if !errors.Is(err, ErrImportInvalidRequest) {
				t.Fatalf("error = %v, want ErrImportInvalidRequest", err)
			}
			if runs := engine.observed(); len(runs) != 0 {
				t.Errorf("invalid request still started %d helper runs", len(runs))
			}
		})
	}
	if _, err := newTestImporter(t, newImportEngine(t)).Import(context.Background(), valid, nil); !errors.Is(err, ErrImportInvalidRequest) {
		t.Errorf("nil body error = %v, want ErrImportInvalidRequest", err)
	}
	if _, err := NewImporter(nil); err == nil {
		t.Error("NewImporter(nil) succeeded")
	}
}

func TestImporterDiscardsStagingAfterHelperTimeout(t *testing.T) {
	engine := newImportEngine(t,
		importScript{holdWait: true},
		importScript{exitCode: 0},
	)
	importer := newTestImporter(t, engine, func(opts *HelperOptions) {
		opts.Timeout = 150 * time.Millisecond
		opts.CleanupGrace = 50 * time.Millisecond
	})
	importer.random = fixedRandom(0x05)

	req := testImportRequest("dir/file.txt", ImportFile, "payload")
	result, err := importer.Import(context.Background(), req, strings.NewReader("payload"))
	if !errors.Is(err, ErrHelperTimeout) {
		t.Fatalf("error = %v, want ErrHelperTimeout", err)
	}
	if result.Published {
		t.Error("result.Published = true after a timeout")
	}
	wantStaging := "dir/.execnook-import-05050505050505050505050505050505.tmp"
	if result.StagingPath != wantStaging {
		t.Errorf("StagingPath = %q, want %q", result.StagingPath, wantStaging)
	}

	runs := engine.observed()
	if len(runs) != 2 {
		t.Fatalf("helper runs = %d, want the timed-out attempt and one discard", len(runs))
	}
	if runs[1].args[1] != "discard" || runs[1].args[2] != wantStaging {
		t.Errorf("cleanup run argv = %v, want discard %s", runs[1].args, wantStaging)
	}
}

func TestImporterKeepsTimeoutWhenDiscardFails(t *testing.T) {
	engine := newImportEngine(t,
		importScript{holdWait: true},
		importScript{exitCode: 7, stderr: "sandbox-fs: workspace resource limit exceeded"},
	)
	importer := newTestImporter(t, engine, func(opts *HelperOptions) {
		opts.Timeout = 150 * time.Millisecond
		opts.CleanupGrace = 50 * time.Millisecond
	})
	_, err := importer.Import(context.Background(), testImportRequest("a.txt", ImportFile, "x"), strings.NewReader("x"))
	if !errors.Is(err, ErrHelperTimeout) {
		t.Fatalf("error = %v, want ErrHelperTimeout even when the discard run fails", err)
	}
	if runs := engine.observed(); len(runs) != 2 {
		t.Errorf("helper runs = %d, want 2", len(runs))
	}
}

// fakeDownloader streams scripted bytes like objectstore.Client.Download.
type fakeDownloader struct {
	mu       sync.Mutex
	data     []byte
	failWith error
	// keys and digests record what ImportFromStore asked for.
	keys    []string
	digests []string
}

func (f *fakeDownloader) Download(ctx context.Context, key string, w io.Writer, opts objectstore.DownloadOptions) (objectstore.DownloadResult, error) {
	f.mu.Lock()
	f.keys = append(f.keys, key)
	f.digests = append(f.digests, opts.ExpectedSHA256)
	f.mu.Unlock()
	if f.failWith != nil {
		if len(f.data) > 0 {
			_, _ = w.Write(f.data)
		}
		return objectstore.DownloadResult{Key: key}, f.failWith
	}
	if _, err := w.Write(f.data); err != nil {
		return objectstore.DownloadResult{Key: key}, err
	}
	return objectstore.DownloadResult{Key: key, Size: int64(len(f.data)), SHA256: payloadDigest(string(f.data)), Verified: true}, nil
}

func TestImporterImportFromStoreStreamsThroughTheHelper(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 0})
	importer := newTestImporter(t, engine)
	importer.random = fixedRandom(0x07)

	payload := "streamed bytes from the store"
	req := testImportRequest("data/out.bin", ImportFile, payload)
	source := &fakeDownloader{data: []byte(payload)}
	result, err := importer.ImportFromStore(context.Background(), req, source)
	if err != nil {
		t.Fatalf("ImportFromStore: %v", err)
	}
	if !result.Published {
		t.Fatal("result.Published = false, want true")
	}
	if len(source.keys) != 1 || source.keys[0] != "staging/upl_1" {
		t.Errorf("downloaded keys = %v, want the staged object key", source.keys)
	}
	if len(source.digests) != 1 || source.digests[0] != req.Object.SHA256 {
		t.Errorf("download digests = %v, want the declared digest %s", source.digests, req.Object.SHA256)
	}
	runs := engine.observed()
	if len(runs) != 1 || string(runs[0].stdin) != payload {
		t.Fatalf("helper runs = %+v, want one run receiving the staged bytes", runs)
	}
}

func TestImporterImportFromStoreClassifiesChecksumMismatch(t *testing.T) {
	engine := newImportEngine(t,
		importScript{exitCode: 0},
		importScript{exitCode: 0}, // discard run after the aborted attempt
	)
	importer := newTestImporter(t, engine)
	importer.random = fixedRandom(0x08)

	req := testImportRequest("data/out.bin", ImportFile, "expected content")
	source := &fakeDownloader{
		data:     []byte("tampered"),
		failWith: fmt.Errorf("%w: staging/upl_1: read sha256 differs", objectstore.ErrChecksumMismatch),
	}
	result, err := importer.ImportFromStore(context.Background(), req, source)
	if !errors.Is(err, ErrImportDigestMismatch) {
		t.Fatalf("error = %v, want ErrImportDigestMismatch", err)
	}
	if !errors.Is(err, objectstore.ErrChecksumMismatch) {
		t.Errorf("error = %v does not wrap the store checksum failure", err)
	}
	if result.Published {
		t.Error("result.Published = true after a checksum failure")
	}
	if result.StagingPath == "" {
		t.Error("failed result lost the staging path")
	}
	runs := engine.observed()
	if len(runs) != 2 || runs[1].args[1] != "discard" {
		t.Errorf("helper runs = %+v, want the aborted attempt followed by a discard", runs)
	}
}

func TestImporterImportFromStorePropagatesDownloadFailure(t *testing.T) {
	engine := newImportEngine(t,
		importScript{exitCode: 0},
		importScript{exitCode: 0},
	)
	importer := newTestImporter(t, engine)
	req := testImportRequest("data/out.bin", ImportFile, "expected content")
	storeErr := errors.New("s3 gateway unreachable")
	source := &fakeDownloader{failWith: storeErr}
	_, err := importer.ImportFromStore(context.Background(), req, source)
	if !errors.Is(err, storeErr) {
		t.Fatalf("error = %v, want the store failure", err)
	}
	if errors.Is(err, ErrImportDigestMismatch) {
		t.Errorf("transport failure %v was misclassified as a digest mismatch", err)
	}
}

func TestImporterImportFromStoreAbortsDownloadOnConflict(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 6, stderr: "sandbox-fs: target path already exists", earlyExit: true})
	importer := newTestImporter(t, engine)
	req := testImportRequest("imports/taken", ImportArchive, "archive bytes")
	source := &fakeDownloader{data: []byte("archive bytes")}
	_, err := importer.ImportFromStore(context.Background(), req, source)
	if !errors.Is(err, ErrImportConflict) {
		t.Fatalf("error = %v, want ErrImportConflict", err)
	}
	if runs := engine.observed(); len(runs) != 1 {
		t.Errorf("helper runs = %d, want only the classified attempt", len(runs))
	}
}

func TestImporterImportFromStoreValidatesKeyAndSource(t *testing.T) {
	importer := newTestImporter(t, newImportEngine(t))
	req := testImportRequest("a.txt", ImportFile, "x")
	req.Object.Key = ""
	if _, err := importer.ImportFromStore(context.Background(), req, &fakeDownloader{}); !errors.Is(err, ErrImportInvalidRequest) {
		t.Errorf("missing key error = %v, want ErrImportInvalidRequest", err)
	}
	req.Object.Key = "staging/upl_1"
	if _, err := importer.ImportFromStore(context.Background(), req, nil); !errors.Is(err, ErrImportInvalidRequest) {
		t.Errorf("nil source error = %v, want ErrImportInvalidRequest", err)
	}
}

func TestNormalizeImportPath(t *testing.T) {
	valid := map[string]string{
		"a.txt":          "a.txt",
		"dir/file.txt":   "dir/file.txt",
		"./dir/file.txt": "dir/file.txt",
		"dir/./file.txt": "dir/file.txt",
		"深/层/文件.txt":     "深/层/文件.txt",
	}
	for input, want := range valid {
		got, err := normalizeImportPath(input)
		if err != nil || got != want {
			t.Errorf("normalizeImportPath(%q) = %q, %v; want %q", input, got, err, want)
		}
	}
	for _, input := range []string{"", ".", "/", "/etc/passwd", "..", "../x", "a/../b", "a//b", `a\b`, "a\x00b", "a\nb", strings.Repeat("a", maxImportComponentBytes+1), strings.Repeat("abcd/", 300) + "file"} {
		if _, err := normalizeImportPath(input); err == nil {
			t.Errorf("normalizeImportPath(%q) accepted an invalid path", input)
		}
	}
}
