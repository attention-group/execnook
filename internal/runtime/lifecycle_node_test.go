package runtime

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The node tests are the only ones that run against a real Docker Engine on a
// Linux node instead of a stubbed unix socket. A stub can prove what the worker
// sends; it cannot prove that the container starts under gVisor, that the code
// the worker waits for is the one the process produced, that stop ends it, or
// that removal reclaims it. Those four facts are the acceptance of the node
// lifecycle, so they are asserted here and nowhere else.
//
// Both variables must name something the engine can use: the socket the node's
// Docker Engine listens on, and a directory on the node's own filesystem that
// containers may bind into a workspace.
//
//	EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
//	EXECNOOK_NODE_WORKSPACE=/srv/execnook-workspaces \
//	go test -count=1 -run TestNode -v ./internal/runtime/
//
// When either is unset the tests skip, so an ordinary developer run never claims
// a node verification that did not happen.
const (
	nodeSocketEnv    = "EXECNOOK_NODE_SOCKET"
	nodeWorkspaceEnv = "EXECNOOK_NODE_WORKSPACE"
	nodeImageEnv     = "EXECNOOK_NODE_IMAGE"
	defaultNodeImage = "alpine:3.20"
)

// nodeFixture is the environment one node test needs.
type nodeFixture struct {
	socket    string
	workspace string
	image     string
}

// newNodeFixture reads the node configuration or skips the test. A misconfigured
// variable is a failure rather than a skip: someone asked for a node run.
func newNodeFixture(t *testing.T) nodeFixture {
	t.Helper()

	rawSocket := strings.TrimSpace(os.Getenv(nodeSocketEnv))
	workspace := strings.TrimSpace(os.Getenv(nodeWorkspaceEnv))
	if rawSocket == "" || workspace == "" {
		t.Skipf("node test: set %s and %s to run against a real %s/%s node with %s registered",
			nodeSocketEnv, nodeWorkspaceEnv, RequiredOS, RequiredArchitecture, RequiredRuntime)
	}
	socket, err := nodeSocketPath(rawSocket)
	if err != nil {
		t.Fatalf("%s = %q: %v", nodeSocketEnv, rawSocket, err)
	}
	if !filepath.IsAbs(workspace) {
		t.Fatalf("%s = %q, want an absolute path", nodeWorkspaceEnv, workspace)
	}
	info, err := os.Stat(workspace)
	if err != nil {
		t.Fatalf("%s = %q is not readable: %v", nodeWorkspaceEnv, workspace, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s = %q is not a directory", nodeWorkspaceEnv, workspace)
	}
	image := strings.TrimSpace(os.Getenv(nodeImageEnv))
	if image == "" {
		image = defaultNodeImage
	}
	return nodeFixture{socket: socket, workspace: workspace, image: image}
}

// nodeSocketPath accepts either a bare socket path or a unix:// endpoint, the
// form DOCKER_HOST uses, and returns the path the client dials.
func nodeSocketPath(raw string) (string, error) {
	if !strings.Contains(raw, "://") {
		return raw, nil
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("not a valid endpoint: %v", err)
	}
	if parsed.Scheme != "unix" {
		return "", fmt.Errorf("scheme %q is not unix; a worker node talks to its local engine only", parsed.Scheme)
	}
	if parsed.Path == "" {
		return "", fmt.Errorf("endpoint names no socket path")
	}
	return parsed.Path, nil
}

// lifecycle returns a client for the node engine with a timeout generous enough
// for a fully emulated node.
func (f nodeFixture) lifecycle() *Lifecycle {
	return NewLifecycle(f.socket, 2*time.Minute)
}

// request builds the ExecRequest for one attempt in a fresh workspace directory.
// The directory is created on the node's filesystem, which is where the engine
// resolves the bind.
func (f nodeFixture) request(t *testing.T, kind Kind, attempt int, args []string) ExecRequest {
	t.Helper()

	workspace, err := os.MkdirTemp(f.workspace, "node-attempt-")
	if err != nil {
		t.Fatalf("create workspace under %q: %v", f.workspace, err)
	}
	t.Cleanup(func() { os.RemoveAll(workspace) })

	taskID := fmt.Sprintf("node.%s.%d", kind, time.Now().UnixNano())
	name, err := ContainerName(taskID, kind, attempt)
	if err != nil {
		t.Fatalf("container name for %q: %v", taskID, err)
	}
	return ExecRequest{
		Name:      name,
		Kind:      kind,
		TaskID:    taskID,
		Attempt:   attempt,
		NodeID:    "node.test",
		Image:     f.image,
		Args:      args,
		Workspace: workspace,
	}
}

// reclaim removes the container whatever the test did, so a failed assertion
// does not leave a container behind on the node. Removing what is already gone
// succeeds, so it is safe alongside an explicit remove.
func reclaim(t *testing.T, lc *Lifecycle, name string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := lc.Cleanup(ctx, name, 5*time.Second); err != nil {
			t.Errorf("reclaim %s: %v", name, err)
		}
	})
}

// TestNodePreflightProvesTheExecutionChain requires the node to satisfy the
// preflight before anything else is asserted: a lifecycle result from a node
// that is not linux/amd64 with runsc would not mean what the test claims.
func TestNodePreflightProvesTheExecutionChain(t *testing.T) {
	f := newNodeFixture(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	report, err := Preflight(ctx, Options{SocketPath: f.socket, Timeout: time.Minute})
	if err != nil {
		t.Fatalf("node does not satisfy the runtime baseline: %v\n%s", err, report.String())
	}
	if !report.OK() {
		t.Fatalf("preflight reported an unsatisfied requirement without an error:\n%s", report.String())
	}
	if got := normalizeArchitecture(report.Architecture); got != RequiredArchitecture {
		t.Fatalf("node architecture %q normalises to %q, want %q", report.Architecture, got, RequiredArchitecture)
	}
	if !contains(report.Runtimes, RequiredRuntime) {
		t.Fatalf("engine offers runtimes %v, want %s", report.Runtimes, RequiredRuntime)
	}
	t.Logf("node: %s/%s kernel %s engine %s default runtime %s",
		report.OSType, report.Architecture, report.KernelVersion, report.EngineVersion, report.DefaultRuntime)
}

// TestNodeLifecycleRecordsExitAndReclaims covers the first half of the node
// acceptance: a container starts under runsc, produces a specific exit code, is
// inspected after it stopped, and is removed so nothing is left running.
func TestNodeLifecycleRecordsExitAndReclaims(t *testing.T) {
	f := newNodeFixture(t)
	lc := f.lifecycle()
	req := f.request(t, KindExec, 1, []string{"/bin/sh", "-c", "echo node-exec; exit 7"})
	reclaim(t, lc, req.Name)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	created, err := lc.Create(ctx, req)
	if err != nil {
		t.Fatalf("create: %v (is %s present on the node?)", err, req.Image)
	}
	if created.ID == "" {
		t.Fatalf("create returned no container id")
	}
	if got := created.HostConfig.Runtime; got != RequiredRuntime {
		t.Fatalf("created container runtime = %q, want %q", got, RequiredRuntime)
	}

	// Creation must not start anything: the worker records the attempt first.
	if created.State.Running {
		t.Fatalf("container is running before start was called")
	}

	if err := lc.Start(ctx, req.Name); err != nil {
		t.Fatalf("start: %v", err)
	}

	wait, err := lc.Wait(ctx, req.Name)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if wait.StatusCode != 7 {
		t.Fatalf("exit code = %d, want the 7 the process exited with", wait.StatusCode)
	}

	stopped, err := lc.Inspect(ctx, req.Name)
	if err != nil {
		t.Fatalf("inspect after exit: %v", err)
	}
	if stopped.State.Running {
		t.Fatalf("container still running after wait returned")
	}
	if stopped.State.ExitCode != 7 {
		t.Fatalf("inspected exit code = %d, want 7", stopped.State.ExitCode)
	}
	if stopped.State.OOMKilled {
		t.Fatalf("container was OOM killed; the resource bounds are too tight for the image")
	}
	if got := stopped.HostConfig.Runtime; got != RequiredRuntime {
		t.Fatalf("inspected runtime = %q, want %q", got, RequiredRuntime)
	}
	if !stopped.MatchesAttempt(req.TaskID, req.Kind, req.Attempt, req.NodeID) {
		t.Fatalf("inspected container does not carry this attempt's labels: %v", stopped.Config.Labels)
	}

	// Stopping an exited container is a no-op, not an error: the worker may retry
	// a stop whose answer it lost.
	if err := lc.Stop(ctx, req.Name, 5*time.Second); err != nil {
		t.Fatalf("stop an exited container: %v", err)
	}
	if err := lc.Remove(ctx, req.Name); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := lc.Inspect(ctx, req.Name); !IsNotFound(err) {
		t.Fatalf("inspect after remove = %v, want not-found", err)
	}
}

// TestNodeStopEndsARunningContainer covers the second half: a container that is
// still running is stopped, observed as finished, and then reclaimed. The order
// matters — removal before a confirmed exit is what leaks a workspace.
func TestNodeStopEndsARunningContainer(t *testing.T) {
	f := newNodeFixture(t)
	lc := f.lifecycle()
	req := f.request(t, KindExec, 1, []string{"/bin/sh", "-c", "sleep 300"})
	reclaim(t, lc, req.Name)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	if _, err := lc.Create(ctx, req); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := lc.Start(ctx, req.Name); err != nil {
		t.Fatalf("start: %v", err)
	}

	// Wait until the engine reports the process running, so the stop below is
	// proven to end a live container rather than one that never started.
	deadline := time.Now().Add(2 * time.Minute)
	for {
		info, err := lc.Inspect(ctx, req.Name)
		if err != nil {
			t.Fatalf("inspect while starting: %v", err)
		}
		if info.State.Running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("container never reported running: %+v", info.State)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context ended while waiting for the container to run")
		case <-time.After(500 * time.Millisecond):
		}
	}

	// Removing a running container is refused, so a caller cannot skip the exit.
	if err := lc.Remove(ctx, req.Name); !IsConflict(err) {
		t.Fatalf("remove a running container = %v, want a conflict", err)
	}

	if err := lc.Stop(ctx, req.Name, 5*time.Second); err != nil {
		t.Fatalf("stop: %v", err)
	}
	stopped, err := lc.Inspect(ctx, req.Name)
	if err != nil {
		t.Fatalf("inspect after stop: %v", err)
	}
	if stopped.State.Running {
		t.Fatalf("container still running after stop: %+v", stopped.State)
	}
	if stopped.State.FinishedAt == "" {
		t.Fatalf("stopped container records no finish time: %+v", stopped.State)
	}

	// A wait started after the exit still answers with the recorded code, which
	// is how a restarted worker collects the result of a killed attempt.
	wait, err := lc.Wait(ctx, req.Name)
	if err != nil {
		t.Fatalf("wait after stop: %v", err)
	}
	if wait.StatusCode == 0 {
		t.Fatalf("exit code = 0 after a forced stop, want a non-zero code the control plane can distinguish")
	}

	if err := lc.Remove(ctx, req.Name); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := lc.Inspect(ctx, req.Name); !IsNotFound(err) {
		t.Fatalf("inspect after remove = %v, want not-found", err)
	}
}

// TestNodeRunsOnGVisor proves the runtime label is not just a field the worker
// asked for: the process sees gVisor's kernel, not the host kernel. A container
// that quietly fell back to runc would report the node kernel here and fail.
func TestNodeRunsOnGVisor(t *testing.T) {
	f := newNodeFixture(t)
	lc := f.lifecycle()
	req := f.request(t, KindExec, 1, []string{"/bin/sh", "-c", "uname -r | grep -q gvisor"})
	reclaim(t, lc, req.Name)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	if _, err := lc.Create(ctx, req); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := lc.Start(ctx, req.Name); err != nil {
		t.Fatalf("start: %v", err)
	}
	wait, err := lc.Wait(ctx, req.Name)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if wait.StatusCode != 0 {
		t.Fatalf("the container did not see a gVisor kernel (exit %d); it did not run on %s", wait.StatusCode, RequiredRuntime)
	}
}

// contains reports whether the slice holds the value.
func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
