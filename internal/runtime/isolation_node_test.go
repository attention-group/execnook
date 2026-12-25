package runtime

// The isolation node tests are the acceptance of D20.3: on a real Linux node
// the confirmed Docker + gVisor profile is not only requested in the container
// configuration, it is exercised from inside the process. A container that
// merely lists no interfaces has not shown that outbound traffic is refused;
// a workspace that is mounted at /workspace has not shown that a sibling
// sandbox's directory is unreachable; a profile that names a Pid limit has not
// shown that the kernel refuses the next process; and a workspace quota limit
// has not shown that writes issued by the sandbox itself hit the file system
// ceiling.
//
// Three properties are exercised here:
//
//   - quota: a workspace provisioned on an XFS volume with prjquota refuses
//     writes and file creation from inside the container at its hard limits;
//   - network and workspace boundaries: the container has no outbound network
//     (TCP and DNS both fail), cannot reach a sibling workspace or node paths
//     outside its own bind mount, and cannot write outside /workspace and its
//     bounded /tmp;
//   - resource limits: the configured Pids limit is enforced in the sandbox
//     and the engine records the requested CPU, memory and Pid bounds.
//
// Quota needs the node's root identity and XFS volume
// (EXECNOOK_XFS_ROOT=/srv/execnook-workspaces); all three run only when
// EXECNOOK_NODE_SOCKET and EXECNOOK_NODE_WORKSPACE are set, so an ordinary
// developer test run skips them instead of claiming a node verification.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/workspace"
)

const isolationXFSRootEnv = "EXECNOOK_XFS_ROOT"

// isolationRun builds, starts and waits for one execution container and
// returns the confirmed exit observation and the final inspect answer.
func isolationRun(t *testing.T, ctx context.Context, lc *Lifecycle, spec ExecutionSpec) (ExitObservation, *ContainerInfo) {
	t.Helper()
	req, err := BuildExecution(spec)
	if err != nil {
		t.Fatalf("BuildExecution: %v", err)
	}
	reclaim(t, lc, req.Name)
	if _, err := lc.Create(ctx, req); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := lc.Start(ctx, req.Name); err != nil {
		t.Fatalf("start: %v", err)
	}
	obs, err := lc.AwaitExit(ctx, req.Name)
	if err != nil {
		t.Fatalf("AwaitExit: %v", err)
	}
	info, err := lc.Inspect(ctx, req.Name)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	return obs, info
}

// isolationXFS opens the node's XFS volume and provisioner, skipping when the
// test is not running as root on a node with a quota volume.
func isolationXFS(t *testing.T) (*workspace.XFSQuota, *workspace.Provisioner) {
	t.Helper()
	root := strings.TrimSpace(os.Getenv(isolationXFSRootEnv))
	if root == "" {
		t.Skipf("node test: set %s to a real XFS volume mounted with prjquota", isolationXFSRootEnv)
	}
	if os.Geteuid() != 0 {
		t.Skipf("node test: attaching a project and setting its limits needs root, this process runs as %d", os.Geteuid())
	}
	quota, err := workspace.NewXFSQuota(root)
	if err != nil {
		t.Fatalf("NewXFSQuota: %v", err)
	}
	state, err := os.MkdirTemp("", "execnook-iso-state-")
	if err != nil {
		t.Fatalf("state dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(state) })
	provisioner, err := workspace.NewProvisioner(root, state, quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	return quota, provisioner
}

// isolationSandbox provisions a quota-limited workspace and removes it, its
// directory and its project limits when the test ends.
func isolationSandbox(t *testing.T, quota *workspace.XFSQuota, p *workspace.Provisioner, limits workspace.Quota) workspace.Allocation {
	t.Helper()
	id := fmt.Sprintf("nodetest-iso-%d", time.Now().UnixNano())
	alloc, err := p.Provision(context.Background(), workspace.Spec{
		SandboxID: id,
		Quota:     limits,
		Owner:     workspace.DefaultOwner,
		Group:     workspace.DefaultGroup,
	})
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(alloc.Path); err != nil {
			t.Logf("cleanup: cannot remove %s: %v", alloc.Path, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), workspace.DefaultQuotaTimeout)
		defer cancel()
		if err := quota.ClearLimits(ctx, alloc.ProjectID); err != nil {
			t.Logf("cleanup: cannot clear limits of project %d: %v", alloc.ProjectID, err)
		}
	})
	return alloc
}

// TestNodeExecutionStopsAtWorkspaceQuota proves that the XFS project quota
// attached to a sandbox workspace is enforced against the sandbox process
// itself, not only against the node's own tools: a write issued from inside
// the gVisor container stops at the byte limit, and file creation stops at
// the inode limit.
func TestNodeExecutionStopsAtWorkspaceQuota(t *testing.T) {
	f := newNodeFixture(t)
	quota, provisioner := isolationXFS(t)
	lc := f.lifecycle()

	t.Run("byte limit", func(t *testing.T) {
		const byteLimit int64 = 8 << 20
		alloc := isolationSandbox(t, quota, provisioner, workspace.Quota{Bytes: byteLimit, Inodes: 20_000})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		spec := ExecutionSpec{
			ExecutionID: fmt.Sprintf("exe_node_quota_bytes_%d", time.Now().UnixNano()),
			Attempt:     1,
			NodeID:      "node.test",
			Image:       f.image,
			Workspace:   alloc.Path,
			Command: Command{Argv: []string{"/bin/sh", "-c",
				"dd if=/dev/zero of=/workspace/fill.bin bs=1048576 count=16 2>/dev/null || true; exit 0"}},
		}
		obs, _ := isolationRun(t, ctx, lc, spec)
		if obs.ExitCode != 0 || obs.OOMKilled {
			t.Fatalf("exit code = %d OOMKilled = %v, want a clean exit", obs.ExitCode, obs.OOMKilled)
		}

		// The file the container wrote lives on the node's XFS volume under
		// the sandbox directory and cannot exceed the byte limit.
		info, err := os.Lstat(filepath.Join(alloc.Path, "fill.bin"))
		if err != nil {
			t.Fatalf("fill.bin written by the container: %v", err)
		}
		written := info.Size()
		if written > byteLimit {
			t.Fatalf("container wrote %d bytes, past the %d byte quota", written, byteLimit)
		}
		if written < byteLimit-(1<<20) {
			t.Fatalf("container write stopped at %d bytes, far below the %d byte quota", written, byteLimit)
		}
		t.Logf("container write stopped at %d of %d bytes", written, byteLimit)
	})

	t.Run("inode limit", func(t *testing.T) {
		const inodeLimit int64 = 32
		alloc := isolationSandbox(t, quota, provisioner, workspace.Quota{Bytes: 64 << 20, Inodes: inodeLimit})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		spec := ExecutionSpec{
			ExecutionID: fmt.Sprintf("exe_node_quota_inodes_%d", time.Now().UnixNano()),
			Attempt:     1,
			NodeID:      "node.test",
			Image:       f.image,
			Workspace:   alloc.Path,
			Command: Command{Argv: []string{"/bin/sh", "-c",
				"i=0; while [ \"$i\" -lt 100 ]; do " +
					"if touch \"/workspace/f$i\" 2>/dev/null; then i=$((i+1)); else break; fi; done; exit \"$i\""}},
		}
		obs, _ := isolationRun(t, ctx, lc, spec)
		created := obs.ExitCode
		if created < 1 || created > inodeLimit {
			t.Fatalf("container created %d files, want between 1 and the %d inode limit", created, inodeLimit)
		}
		if created == 100 {
			t.Fatalf("container created all 100 files, the %d inode quota was not enforced", inodeLimit)
		}
		entries, err := os.ReadDir(alloc.Path)
		if err != nil {
			t.Fatalf("read workspace: %v", err)
		}
		if int64(len(entries)) != created {
			t.Fatalf("workspace holds %d entries, the container reported creating %d", len(entries), created)
		}
		t.Logf("container created %d files before the %d inode quota refused the next", created, inodeLimit)
	})
}

// isolationBoundaryScript records what the container can and cannot reach from
// inside. Every check is phrased so the host can assert an exact line: outbound
// TCP and DNS must fail, the sibling workspace and node paths must be absent,
// nothing outside the workspace and its bounded /tmp may be written, and the
// container's own workspace must remain writable.
const isolationBoundaryScript = `
sibling="<SIBLING_PATH>"
base="<SIBLING_BASE>"
report=/workspace/boundary.txt
{
  if timeout 3 nc -w 2 1.1.1.1 80 </dev/null >/dev/null 2>&1; then echo "tcp-external=reachable"; else echo "tcp-external=blocked"; fi
  if timeout 3 nc -w 2 8.8.8.8 53 </dev/null >/dev/null 2>&1; then echo "tcp-dns=reachable"; else echo "tcp-dns=blocked"; fi
  if timeout 3 nslookup example.com >/dev/null 2>&1; then echo "dns=resolved"; else echo "dns=failed"; fi
  if [ -e "$sibling" ]; then echo "sibling-host-path=visible"; else echo "sibling-host-path=absent"; fi
  if [ -e "/workspace/$base" ]; then echo "sibling-under-workspace=visible"; else echo "sibling-under-workspace=absent"; fi
  if [ -e "/workspace/../$base/boundary.txt" ]; then echo "sibling-dotdot=visible"; else echo "sibling-dotdot=absent"; fi
  if [ -e "/proc/1/root$sibling" ]; then echo "proc-root-escape=visible"; else echo "proc-root-escape=absent"; fi
  if [ -e /var/run/docker.sock ]; then echo "docker-socket=visible"; else echo "docker-socket=absent"; fi
  if touch /etc/execnook-escape 2>/dev/null; then echo "write-etc=allowed"; else echo "write-etc=denied"; fi
  if touch /workspace/../escape.txt 2>/dev/null; then echo "write-dotdot=allowed"; else echo "write-dotdot=denied"; fi
  if mkdir /workspace/../escape-dir 2>/dev/null; then echo "mkdir-dotdot=allowed"; else echo "mkdir-dotdot=denied"; fi
  if echo kept > /workspace/own.txt; then echo "write-own=ok"; else echo "write-own=denied"; fi
  ln -s /etc /workspace/etc-link 2>/dev/null
  if echo nope > /workspace/etc-link/execnook-escape 2>/dev/null; then echo "symlink-escape=allowed"; else echo "symlink-escape=denied"; fi
  rm -f /workspace/etc-link
} > "$report"
exit 0
`

// TestNodeExecutionKeepsNetworkAndWorkspaceBoundaries exercises the boundary
// the profile promises: no outbound network, no view of another sandbox or of
// the node's filesystem, and writes confined to the container's own workspace
// and its bounded /tmp.
func TestNodeExecutionKeepsNetworkAndWorkspaceBoundaries(t *testing.T) {
	f := newNodeFixture(t)
	lc := f.lifecycle()

	// The container's workspace is one sandbox; the sibling is a second
	// sandbox directory on the same node holding a secret the first must not
	// reach. Both are siblings under the node's workspace root.
	own := newExecutionWorkspace(t, f.workspace, "")
	sibling := newExecutionWorkspace(t, f.workspace, "")
	secret := "other-sandbox-secret"
	if err := os.WriteFile(filepath.Join(sibling, "boundary.txt"), []byte(secret), 0o600); err != nil {
		t.Fatalf("write sibling secret: %v", err)
	}
	if err := os.Chown(filepath.Join(sibling, "boundary.txt"), SandboxUID, SandboxGID); err != nil {
		t.Fatalf("chown sibling secret: %v", err)
	}

	script := strings.NewReplacer(
		"<SIBLING_PATH>", filepath.Join(sibling, "boundary.txt"),
		"<SIBLING_BASE>", filepath.Base(sibling),
	).Replace(isolationBoundaryScript)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	spec := ExecutionSpec{
		ExecutionID: fmt.Sprintf("exe_node_boundary_%d", time.Now().UnixNano()),
		Attempt:     1,
		NodeID:      "node.test",
		Image:       f.image,
		Workspace:   own,
		Command:     Command{Argv: []string{"/bin/sh", "-c", script}},
	}
	obs, info := isolationRun(t, ctx, lc, spec)
	if obs.ExitCode != 0 || obs.OOMKilled {
		t.Fatalf("exit code = %d OOMKilled = %v, want a clean exit", obs.ExitCode, obs.OOMKilled)
	}
	if info.HostConfig.NetworkMode != NetworkNone {
		t.Errorf("network mode = %q, want %q", info.HostConfig.NetworkMode, NetworkNone)
	}

	raw, err := os.ReadFile(filepath.Join(own, "boundary.txt"))
	if err != nil {
		t.Fatalf("read boundary report: %v", err)
	}
	lines := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("report line without key=value: %q", line)
		}
		lines[key] = value
	}
	want := map[string]string{
		"tcp-external":            "blocked",
		"tcp-dns":                 "blocked",
		"dns":                     "failed",
		"sibling-host-path":       "absent",
		"sibling-under-workspace": "absent",
		"sibling-dotdot":          "absent",
		"proc-root-escape":        "absent",
		"docker-socket":           "absent",
		"write-etc":               "denied",
		"write-dotdot":            "denied",
		"mkdir-dotdot":            "denied",
		"write-own":               "ok",
		"symlink-escape":          "denied",
	}
	for key, expected := range want {
		if got := lines[key]; got != expected {
			t.Errorf("boundary report %s = %q, want %q", key, got, expected)
		}
	}

	// The sibling workspace is untouched and still holds only its secret.
	entries, err := os.ReadDir(sibling)
	if err != nil {
		t.Fatalf("read sibling workspace: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "boundary.txt" {
		t.Errorf("sibling workspace entries = %v, want only boundary.txt", entries)
	}
	content, err := os.ReadFile(filepath.Join(sibling, "boundary.txt"))
	if err != nil {
		t.Fatalf("read sibling secret: %v", err)
	}
	if string(content) != secret {
		t.Errorf("sibling secret changed to %q", content)
	}
	// The container's own workspace holds only what it wrote.
	ownEntries, err := os.ReadDir(own)
	if err != nil {
		t.Fatalf("read own workspace: %v", err)
	}
	names := make([]string, 0, len(ownEntries))
	for _, entry := range ownEntries {
		names = append(names, entry.Name())
	}
	if len(names) != 2 {
		t.Errorf("own workspace entries = %v, want boundary.txt and own.txt", names)
	}
	t.Logf("boundary report: %v", want)
}

// TestNodeExecutionEnforcesPidsLimit proves that the Pids limit configured in
// the profile is enforced inside the sandbox and that the engine records the
// CPU, memory and Pid bounds the request asked for. The probe forks sleeping
// children until the sandbox refuses; the number of children it managed to
// create is returned as its exit code, so it needs no further fork to report
// the result. The engine's inspect answer is checked for the same bounds so a
// container that silently got the defaults could not pass.
func TestNodeExecutionEnforcesPidsLimit(t *testing.T) {
	f := newNodeFixture(t)
	lc := f.lifecycle()
	ws := newExecutionWorkspace(t, f.workspace, "")

	const pidsLimit int64 = 128
	const attempts = 220
	const nanoCPUs int64 = 500_000_000
	const memoryBytes int64 = 96 << 20

	// The probe records each successful fork in a file with shell builtins
	// only. When the sandbox refuses the next fork, busybox ash terminates the
	// script with its own non-zero status before any later command runs, so
	// the last count written to the file is the number of children that fit.
	script := fmt.Sprintf(`
i=0; ok=0
echo "ok=0 attempted=0" > /workspace/pids.txt
while [ "$i" -lt %d ]; do
  i=$((i+1))
  if sleep 30 >/dev/null 2>&1 &
  then
    ok=$((ok+1))
    echo "ok=$ok attempted=$i" > /workspace/pids.txt
  fi
done
echo "ok=$ok attempted=$i" > /workspace/pids.txt
`, attempts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	spec := ExecutionSpec{
		ExecutionID: fmt.Sprintf("exe_node_pids_%d", time.Now().UnixNano()),
		Attempt:     1,
		NodeID:      "node.test",
		Image:       f.image,
		Workspace:   ws,
		Command:     Command{Argv: []string{"/bin/sh", "-c", script}},
		Limits:      Limits{NanoCPUs: nanoCPUs, MemoryBytes: memoryBytes, PidsLimit: pidsLimit},
	}
	obs, info := isolationRun(t, ctx, lc, spec)
	if obs.OOMKilled {
		t.Fatalf("container was OOM killed: %+v", obs)
	}

	report, err := os.ReadFile(filepath.Join(ws, "pids.txt"))
	if err != nil {
		t.Fatalf("read pids report: %v", err)
	}
	var spawned, tried int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(report)), "ok=%d attempted=%d", &spawned, &tried); err != nil {
		t.Fatalf("parse pids report %q: %v", report, err)
	}
	if spawned < 1 || spawned >= attempts {
		t.Fatalf("container forked %d of %d processes, want some refused by the %d Pid limit", spawned, attempts, pidsLimit)
	}
	if int64(spawned) > pidsLimit {
		t.Fatalf("container forked %d processes, past the %d Pid limit", spawned, pidsLimit)
	}
	if tried < spawned || tried > attempts {
		t.Errorf("pids report attempted=%d, want between the %d forked and %d attempts", tried, spawned, attempts)
	}
	t.Logf("sandbox forked %d processes before the %d Pid limit refused attempt %d (exit status %d)", spawned, pidsLimit, tried+1, obs.ExitCode)

	host := info.HostConfig
	if host.PidsLimit != pidsLimit {
		t.Errorf("pids limit = %d, want %d", host.PidsLimit, pidsLimit)
	}
	if host.NanoCpus != nanoCPUs {
		t.Errorf("nano cpus = %d, want %d", host.NanoCpus, nanoCPUs)
	}
	if host.Memory != memoryBytes || host.MemorySwap != memoryBytes {
		t.Errorf("memory = %d swap = %d, want %d and swap equal to memory", host.Memory, host.MemorySwap, memoryBytes)
	}
	if host.Runtime != RequiredRuntime || host.NetworkMode != NetworkNone || !host.ReadonlyRootfs || host.Privileged {
		t.Errorf("profile drifted: runtime=%q network=%q ro=%v privileged=%v",
			host.Runtime, host.NetworkMode, host.ReadonlyRootfs, host.Privileged)
	}
}
