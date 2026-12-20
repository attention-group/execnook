package runtime

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The execution node tests are the acceptance of D12.1: a command accepted by
// the control plane is started through the confirmed Docker + gVisor profile
// on a real Linux node, and the node proves the argv reached the process
// verbatim under that profile.
//
// A stub can prove which ExecRequest was built; it cannot prove that gVisor
// actually ran the process, that the entrypoint was not re-interpreted by a
// shell, that /tmp is a bounded noexec tmpfs, that the root filesystem is
// read-only while /workspace is writable, or that the container sees no
// network besides loopback. Those facts are asserted here, on the node, from
// inside the process and from the engine's own inspect answer.
//
// They run only when EXECNOOK_NODE_SOCKET and EXECNOOK_NODE_WORKSPACE name the
// node's engine socket and XFS workspace root; otherwise they skip.

// executionNodesScript is the command run inside the container. It writes its
// findings into the workspace and exits 7 so the caller also observes a
// non-zero user exit code coming back unchanged. Arguments after "sh" are the
// probe argv: spaces, a dollar sign, a glob and a semicolon must arrive
// untouched, which only holds when no shell parsed them on the way in.
const executionNodesScript = `
report=out/report.txt
mkdir -p out
{
  echo "uid=$(id -u) gid=$(id -g)"
  echo "kernel=$(uname -r)"
  echo "pwd=$(pwd)"
  echo "argc=$#"
  i=0
  for a in "$@"; do
    i=$((i+1))
    echo "arg$i=$a"
  done
  echo "greeting=$GREETING"
  echo "probe=$EXECNOOK_PROBE"
  if [ -n "${EXECNOOK_NODE_SENTINEL+x}" ]; then echo "sentinel=present"; else echo "sentinel=absent"; fi
  if touch /etc/execnook-should-fail 2>/dev/null; then echo "rootfs=writable"; else echo "rootfs=read-only"; fi
  echo "kept" > keep.txt
  echo "tmp-mount=$(grep ' /tmp ' /proc/mounts)"
  echo "root-mount=$(grep ' / ' /proc/mounts | head -n 1)"
  if cp /bin/busybox /tmp/probe-busybox 2>/dev/null && chmod +x /tmp/probe-busybox 2>/dev/null; then echo "tmp-copy=ok"; else echo "tmp-copy=failed"; fi
  if /tmp/probe-busybox true 2>/dev/null; then echo "tmp-exec=allowed"; else echo "tmp-exec=denied"; fi
  head -c 5000000 /dev/zero > /tmp/probe-big 2>/dev/null
  big=$(wc -c < /tmp/probe-big 2>/dev/null || echo 0)
  if [ "$big" -gt 0 ] && [ "$big" -le 4194304 ]; then echo "tmp-write=bounded:$big"; else echo "tmp-write=unbounded:$big"; fi
  rm -f /tmp/probe-big /tmp/probe-busybox
  echo "pid1=$(cat /proc/1/comm)"
  echo "netnames=$(awk -F: 'NR>2 {gsub(/ /,"",$1); printf "%s,", $1}' /proc/net/dev)"
  echo "memtotal=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)"
  echo "swaptotal=$(awk '/^SwapTotal:/ {print $2}' /proc/meminfo)"
} > "$report" 2>&1
exit 7
`

// newExecutionWorkspace creates a sandbox-like workspace directory under the
// node's workspace root, owned by the fixed container identity, optionally
// with a nested subdirectory. It is removed when the test ends.
func newExecutionWorkspace(t *testing.T, root, subdir string) string {
	t.Helper()
	ws, err := os.MkdirTemp(root, "node-exec-")
	if err != nil {
		t.Fatalf("create workspace under %q: %v", root, err)
	}
	t.Cleanup(func() { os.RemoveAll(ws) })
	if subdir != "" {
		if err := os.MkdirAll(filepath.Join(ws, subdir), 0o755); err != nil {
			t.Fatalf("create workspace subdirectory %q: %v", subdir, err)
		}
	}
	if err := chownTree(ws, SandboxUID, SandboxGID); err != nil {
		t.Fatalf("chown workspace: %v", err)
	}
	if err := os.Chmod(ws, 0o700); err != nil {
		t.Fatalf("chmod workspace: %v", err)
	}
	return ws
}

func chownTree(root string, uid, gid int) error {
	return filepath.WalkDir(root, func(path string, _ os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return os.Chown(path, uid, gid)
	})
}

// TestNodeExecutionRunsArgvUnderConfirmedProfile is the main acceptance of
// D12.1. One container started from an ExecutionSpec must:
//
//   - run argv verbatim, as the container entrypoint, not through a shell;
//   - run as 65532:65532 under gVisor's kernel (uname reports gvisor) with
//     docker-init as PID 1;
//   - start in the requested workspace-relative directory;
//   - receive the requested environment literally and nothing from the node;
//   - see /workspace writable and owned by 65532:65532, the root filesystem
//     read-only and /tmp a bounded, noexec, nosuid tmpfs;
//   - see no network interface besides loopback, and a 512 MiB memory ceiling
//     with no swap;
//   - return its exit code (7) unchanged.
//
// The engine's inspect answer is checked for the same profile fields so a
// container that ignored the request could not pass by behaving differently.
func TestNodeExecutionRunsArgvUnderConfirmedProfile(t *testing.T) {
	f := newNodeFixture(t)
	lc := f.lifecycle()

	const executionID = "exe_node_profile"
	const nodeID = "node.test"
	ws := newExecutionWorkspace(t, f.workspace, "proj/app")
	t.Setenv("EXECNOOK_NODE_SENTINEL", "must-not-leak")

	argv := []string{"/bin/sh", "-c", executionNodesScript, "sh", "a b", "$HOME", "*", "x;y"}
	spec := ExecutionSpec{
		ExecutionID: executionID,
		Attempt:     1,
		NodeID:      nodeID,
		Image:       f.image,
		Workspace:   ws,
		Command: Command{
			Argv: argv,
			CWD:  "proj/app",
			Env:  map[string]string{"GREETING": "hello world", "EXECNOOK_PROBE": "$(id)"},
		},
		Limits: Limits{TmpfsBytes: 4 << 20},
	}
	req, err := BuildExecution(spec)
	if err != nil {
		t.Fatalf("BuildExecution: %v", err)
	}
	reclaim(t, lc, req.Name)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	created, err := lc.Create(ctx, req)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.State.Running {
		t.Fatal("create started the container before the worker recorded the attempt")
	}
	if got := created.Config.WorkingDir; got != "/workspace/proj/app" {
		t.Errorf("created working dir = %q, want /workspace/proj/app", got)
	}
	if !reflect.DeepEqual(created.Config.Entrypoint, argv) {
		t.Errorf("created entrypoint = %q, want argv verbatim", created.Config.Entrypoint)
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

	info, err := lc.Inspect(ctx, req.Name)
	if err != nil {
		t.Fatalf("inspect after exit: %v", err)
	}
	assertExecutionProfile(t, info, req, argv)

	// The workspace is the only writable mount; everything the container wrote
	// is visible on the host, owned by the container identity.
	reportPath := filepath.Join(ws, "proj", "app", "out", "report.txt")
	raw, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read report written by the container: %v", err)
	}
	lines := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("report line without key=value: %q", line)
		}
		lines[key] = value
	}

	wantLines := map[string]string{
		"uid":       "65532 gid=65532",
		"pwd":       "/workspace/proj/app",
		"argc":      "4",
		"arg1":      "a b",
		"arg2":      "$HOME",
		"arg3":      "*",
		"arg4":      "x;y",
		"greeting":  "hello world",
		"probe":     "$(id)",
		"sentinel":  "absent",
		"rootfs":    "read-only",
		"tmp-copy":  "ok",
		"tmp-exec":  "denied",
		"pid1":      "docker-init",
		"netnames":  "lo,",
		"memtotal":  "524288",
		"swaptotal": "0",
	}
	for key, want := range wantLines {
		if got := lines[key]; got != want {
			t.Errorf("container report %s = %q, want %q", key, got, want)
		}
	}
	if !strings.Contains(lines["kernel"], "gvisor") {
		t.Errorf("container kernel = %q, want a gVisor kernel", lines["kernel"])
	}
	tmpMount := lines["tmp-mount"]
	for _, want := range []string{" rw", "noexec", "nosuid", "size=4096k"} {
		if !strings.Contains(tmpMount, want) {
			t.Errorf("/tmp mount = %q, want it to contain %q", tmpMount, want)
		}
	}
	rootMount := lines["root-mount"]
	if !strings.Contains(rootMount, " ro") || strings.Contains(rootMount, " rw") {
		t.Errorf("/ mount = %q, want a read-only root filesystem", rootMount)
	}
	if got := lines["tmp-write"]; !strings.HasPrefix(got, "bounded:") {
		t.Errorf("writing 5 MB into the 4 MiB /tmp tmpfs = %q, want it bounded at or below 4194304 bytes", got)
	}

	for _, name := range []string{filepath.Join("proj", "app", "out", "report.txt"), filepath.Join("proj", "app", "keep.txt")} {
		full := filepath.Join(ws, name)
		stat, err := os.Lstat(full)
		if err != nil {
			t.Fatalf("stat %s: %v", name, err)
		}
		unix := stat.Sys().(*syscall.Stat_t)
		if unix.Uid != SandboxUID || unix.Gid != SandboxGID {
			t.Errorf("%s owned by %d:%d, want %d:%d", name, unix.Uid, unix.Gid, SandboxUID, SandboxGID)
		}
	}
	kept, err := os.ReadFile(filepath.Join(ws, "proj", "app", "keep.txt"))
	if err != nil {
		t.Fatalf("read keep.txt: %v", err)
	}
	if got := strings.TrimSpace(string(kept)); got != "kept" {
		t.Errorf("keep.txt = %q, want kept", got)
	}
}

// TestNodeExecutionDefaultsToWorkspaceRoot checks the second shape of an
// execution request: an empty cwd places the process at /workspace, a file
// written by relative path lands at the workspace root, and a different
// non-zero exit code (3) comes back unchanged.
func TestNodeExecutionDefaultsToWorkspaceRoot(t *testing.T) {
	f := newNodeFixture(t)
	lc := f.lifecycle()
	ws := newExecutionWorkspace(t, f.workspace, "")

	spec := ExecutionSpec{
		ExecutionID: fmt.Sprintf("exe_node_root_%d", time.Now().UnixNano()),
		Attempt:     1,
		NodeID:      "node.test",
		Image:       f.image,
		Workspace:   ws,
		Command: Command{
			Argv: []string{"/bin/sh", "-c", "pwd > pwd.txt && echo kept > root-file.txt; exit 3"},
		},
	}
	req, err := BuildExecution(spec)
	if err != nil {
		t.Fatalf("BuildExecution: %v", err)
	}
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
	if wait.StatusCode != 3 {
		t.Fatalf("exit code = %d, want 3", wait.StatusCode)
	}
	info, err := lc.Inspect(ctx, req.Name)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if got := info.Config.WorkingDir; got != "/workspace" {
		t.Errorf("working dir = %q, want /workspace for an empty cwd", got)
	}
	pwd, err := os.ReadFile(filepath.Join(ws, "pwd.txt"))
	if err != nil {
		t.Fatalf("read pwd.txt: %v", err)
	}
	if got := strings.TrimSpace(string(pwd)); got != "/workspace" {
		t.Errorf("pwd = %q, want /workspace", got)
	}
	if _, err := os.Stat(filepath.Join(ws, "root-file.txt")); err != nil {
		t.Errorf("relative file did not land at the workspace root: %v", err)
	}
}

// assertExecutionProfile checks the engine's inspect answer against the
// confirmed profile: the runtime, isolation, identity, argv and resource
// bounds must be the ones the request asked for, and the container must have
// exited cleanly with exit code 7 and no OOM kill.
func assertExecutionProfile(t *testing.T, info *ContainerInfo, req ExecRequest, argv []string) {
	t.Helper()
	if info.State.Running {
		t.Errorf("container still running after wait")
	}
	if info.State.ExitCode != 7 {
		t.Errorf("inspected exit code = %d, want 7", info.State.ExitCode)
	}
	if info.State.OOMKilled {
		t.Errorf("container was OOM killed")
	}
	if info.State.FinishedAt == "" {
		t.Errorf("finished container has no finish time")
	}
	if !info.MatchesAttempt(req.TaskID, req.Kind, req.Attempt, req.NodeID) {
		t.Errorf("container labels do not match the attempt: %v", info.Config.Labels)
	}

	details := info.Config
	if details.User != "65532:65532" {
		t.Errorf("user = %q, want 65532:65532", details.User)
	}
	if details.Image != req.Image {
		t.Errorf("image = %q, want %q", details.Image, req.Image)
	}
	if !reflect.DeepEqual(details.Entrypoint, argv) {
		t.Errorf("entrypoint = %q, want argv verbatim %q", details.Entrypoint, argv)
	}
	if len(details.Cmd) != 0 {
		t.Errorf("cmd = %q, want empty so the image CMD is not appended", details.Cmd)
	}
	if details.WorkingDir != "/workspace/proj/app" {
		t.Errorf("working dir = %q, want /workspace/proj/app", details.WorkingDir)
	}
	if details.OpenStdin || details.StdinOnce {
		t.Errorf("execution container opened stdin: open=%v once=%v", details.OpenStdin, details.StdinOnce)
	}
	for _, want := range []string{"GREETING=hello world", "EXECNOOK_PROBE=$(id)"} {
		found := false
		for _, entry := range details.Env {
			if entry == want {
				found = true
			}
			if strings.HasPrefix(entry, "EXECNOOK_NODE_SENTINEL=") {
				t.Errorf("node environment leaked into the container: %q", entry)
			}
		}
		if !found {
			t.Errorf("requested env %q missing from container env %q", want, details.Env)
		}
	}

	host := info.HostConfig
	if host.Runtime != RequiredRuntime {
		t.Errorf("runtime = %q, want %q", host.Runtime, RequiredRuntime)
	}
	if host.NetworkMode != NetworkNone {
		t.Errorf("network mode = %q, want %q", host.NetworkMode, NetworkNone)
	}
	if !host.ReadonlyRootfs || host.Privileged {
		t.Errorf("readonly root = %v privileged = %v, want read-only and unprivileged", host.ReadonlyRootfs, host.Privileged)
	}
	if host.AutoRemove {
		t.Errorf("auto remove is on; the worker must inspect the exit state")
	}
	if len(host.CapDrop) != 1 || host.CapDrop[0] != "ALL" {
		t.Errorf("cap drop = %q, want [ALL]", host.CapDrop)
	}
	if len(host.SecurityOpt) != 1 || host.SecurityOpt[0] != "no-new-privileges" {
		t.Errorf("security opt = %q, want [no-new-privileges]", host.SecurityOpt)
	}
	if host.Memory != DefaultMemoryBytes || host.MemorySwap != host.Memory {
		t.Errorf("memory = %d swap = %d, want %d and swap equal to memory", host.Memory, host.MemorySwap, DefaultMemoryBytes)
	}
	if host.NanoCpus != DefaultNanoCPUs {
		t.Errorf("nano cpus = %d, want %d", host.NanoCpus, DefaultNanoCPUs)
	}
	if host.PidsLimit != DefaultPidsLimit {
		t.Errorf("pids limit = %d, want %d", host.PidsLimit, DefaultPidsLimit)
	}
	if host.Init == nil || !*host.Init {
		t.Errorf("init = %v, want true so PID 1 reaps zombies", host.Init)
	}
	if want := []string{req.Workspace + ":/workspace:rw"}; !reflect.DeepEqual(host.Binds, want) {
		t.Errorf("binds = %q, want %q", host.Binds, want)
	}
}
