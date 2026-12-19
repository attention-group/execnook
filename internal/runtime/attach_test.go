package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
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
)

// startAttachServer serves a raw HTTP endpoint on a short unix socket path. The
// socket lives under /tmp so the path stays inside the platform's sun_path
// limit regardless of how deep the test's temporary directory is.
func startAttachServer(t *testing.T, handler http.Handler) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "exn-attach-")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "d.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	server := &http.Server{Handler: handler}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return socket
}

// frame renders one multiplexed stream frame.
func frame(stream byte, payload []byte) []byte {
	header := make([]byte, streamHeaderLen)
	header[0] = stream
	binary.BigEndian.PutUint32(header[4:], uint32(len(payload)))
	return append(header, payload...)
}

// hijackedStream is the raw connection of a hijacked attach: writes go
// straight to the socket (framed by the caller) and reads drain whatever the
// client sent after the request, including bytes the HTTP server buffered.
type hijackedStream struct {
	conn   net.Conn
	reader *bufio.Reader
}

func (h *hijackedStream) Read(p []byte) (int, error)  { return h.reader.Read(p) }
func (h *hijackedStream) Write(p []byte) (int, error) { return h.conn.Write(p) }

// upgrade performs the engine side of an attach: validate the request, hijack,
// answer 101 and hand the raw stream to next. status non-zero answers with a
// plain HTTP error instead, the way the engine refuses a missing container.
func upgrade(w http.ResponseWriter, r *http.Request, status int, body string, next func(stream *hijackedStream)) {
	if status != 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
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
	next(&hijackedStream{conn: conn, reader: rw.Reader})
}

func TestAttachDemultiplexesStreamsAndForwardsStdin(t *testing.T) {
	var mu sync.Mutex
	var order []string
	var gotQuery string
	var gotStdin string
	var gotMethod string
	var gotPath string

	socket := startAttachServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotMethod, gotPath, gotQuery = r.Method, r.URL.Path, r.URL.RawQuery
		mu.Unlock()
		upgrade(w, r, 0, "", func(out *hijackedStream) {
			stdin, err := io.ReadAll(out)
			if err != nil {
				t.Errorf("read stdin: %v", err)
			}
			mu.Lock()
			gotStdin = string(stdin)
			order = append(order, "stdin-eof")
			mu.Unlock()
			_, _ = out.Write(frame(streamStdout, []byte("hello ")))
			_, _ = out.Write(frame(streamStderr, []byte("warn")))
			_, _ = out.Write(frame(streamStdout, []byte("world")))
		})
	}))
	lc := testLifecycle(t, socket)

	var stdout, stderr bytes.Buffer
	attached := false
	result, err := lc.Attach(context.Background(), "exn-task-files-1", AttachOptions{
		Stdin:  strings.NewReader("request-bytes"),
		Stdout: &stdout,
		Stderr: &stderr,
		OnAttached: func() {
			attached = true
			mu.Lock()
			order = append(order, "attached")
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if !attached {
		t.Fatal("OnAttached was not called")
	}
	if gotMethod != http.MethodPost || gotPath != "/v1.44/containers/exn-task-files-1/attach" {
		t.Fatalf("attach request = %s %s", gotMethod, gotPath)
	}
	for _, want := range []string{"stream=1", "stdin=1", "stdout=1", "stderr=1"} {
		if !strings.Contains(gotQuery, want) {
			t.Errorf("attach query %q is missing %s", gotQuery, want)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if gotStdin != "request-bytes" {
		t.Errorf("server received stdin %q, want request-bytes", gotStdin)
	}
	if len(order) < 2 || order[0] != "attached" || order[1] != "stdin-eof" {
		t.Errorf("order = %v, want attached then stdin-eof", order)
	}
	if stdout.String() != "hello world" {
		t.Errorf("stdout = %q, want hello world", stdout.String())
	}
	if stderr.String() != "warn" {
		t.Errorf("stderr = %q, want warn", stderr.String())
	}
	if result.StdoutBytes != int64(len("hello world")) || result.StderrBytes != 4 {
		t.Errorf("result = %+v, want 11 stdout bytes and 4 stderr bytes", result)
	}
}

func TestAttachWithNoInputHalfClosesAndDrainsLargeFrames(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789abcdef"), 6000) // 96 KiB, spans several reads
	socket := startAttachServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrade(w, r, 0, "", func(out *hijackedStream) {
			// With a nil Stdin the client must still close the write side so
			// the engine sees EOF and closes the stream after answering.
			if data, _ := io.ReadAll(out); len(data) != 0 {
				t.Errorf("unexpected stdin %q", data)
			}
			_, _ = out.Write(frame(streamStdout, payload))
		})
	}))
	lc := testLifecycle(t, socket)

	var stdout bytes.Buffer
	result, err := lc.Attach(context.Background(), "c1", AttachOptions{Stdout: &stdout})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if !bytes.Equal(stdout.Bytes(), payload) {
		t.Fatalf("stdout has %d bytes, want the %d-byte payload intact", stdout.Len(), len(payload))
	}
	if result.StdoutBytes != int64(len(payload)) {
		t.Fatalf("StdoutBytes = %d, want %d", result.StdoutBytes, len(payload))
	}
}

func TestAttachReportsEngineRefusal(t *testing.T) {
	socket := startAttachServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrade(w, r, http.StatusNotFound, `{"message":"No such container: missing"}`, nil)
	}))
	lc := testLifecycle(t, socket)

	_, err := lc.Attach(context.Background(), "missing", AttachOptions{})
	if err == nil {
		t.Fatal("Attach to a missing container succeeded")
	}
	if !IsNotFound(err) {
		t.Fatalf("Attach error = %v, want a not-found APIError", err)
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Op != "attach" || apiErr.StatusCode != http.StatusNotFound {
		t.Fatalf("Attach error = %#v, want op attach status 404", err)
	}
	if !strings.Contains(apiErr.Message, "No such container") {
		t.Errorf("message = %q, want the engine message", apiErr.Message)
	}
}

func TestAttachStopsOnContextCancel(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	socket := startAttachServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrade(w, r, 0, "", func(out *hijackedStream) {
			<-release
		})
	}))
	lc := testLifecycle(t, socket)

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := lc.Attach(ctx, "c1", AttachOptions{Stdin: strings.NewReader("x")})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Attach error = %v, want context deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("Attach took %s to honour cancellation", elapsed)
	}
}

func TestAttachRejectsTruncatedStream(t *testing.T) {
	socket := startAttachServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrade(w, r, 0, "", func(out *hijackedStream) {
			// A header that promises ten bytes followed by only three.
			partial := frame(streamStdout, []byte("0123456789"))
			_, _ = out.Write(partial[:streamHeaderLen+3])
		})
	}))
	lc := testLifecycle(t, socket)

	_, err := lc.Attach(context.Background(), "c1", AttachOptions{})
	if err == nil || !strings.Contains(err.Error(), "inside a frame payload") {
		t.Fatalf("Attach error = %v, want a truncated frame error", err)
	}
}

func TestAttachValidatesArguments(t *testing.T) {
	lc := testLifecycle(t, "/nonexistent/docker.sock")
	if _, err := lc.Attach(context.Background(), " ", AttachOptions{}); err == nil {
		t.Fatal("Attach accepted an empty container reference")
	}
	if _, err := lc.Attach(context.Background(), "c1", AttachOptions{}); err == nil {
		t.Fatal("Attach to an unreachable socket succeeded")
	}
	empty := &Lifecycle{}
	if _, err := empty.Attach(context.Background(), "c1", AttachOptions{}); err == nil {
		t.Fatal("Attach on a lifecycle without a socket succeeded")
	}
}

func TestAttachReturnsWriterErrors(t *testing.T) {
	socket := startAttachServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrade(w, r, 0, "", func(out *hijackedStream) {
			_, _ = out.Write(frame(streamStdout, []byte("data")))
		})
	}))
	lc := testLifecycle(t, socket)

	_, err := lc.Attach(context.Background(), "c1", AttachOptions{Stdout: failingWriter{}})
	if err == nil || !strings.Contains(err.Error(), "cannot deliver the stream") {
		t.Fatalf("Attach error = %v, want a delivery error", err)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, fmt.Errorf("disk full") }
