package main

// The node test is the acceptance of the file helper on a real Linux node:
// the helper image runs as a KindFiles container through the same runsc profile
// as an execution, reads and writes workspace bytes over stdin and stdout, and
// its rejections hold against a real XFS project quota.
//
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
//	EXECNOOK_FS_IMAGE=execnook/sandbox-fs:1 \
//	go test -count=1 -run TestNodeFileHelper -v ./cmd/sandbox-fs/
//
// The test skips when the volume is unset or the process is not root.

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/files"
	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

const (
	nodeXFSRootEnv   = "EXECNOOK_XFS_ROOT"
	nodeSocketEnv    = "EXECNOOK_NODE_SOCKET"
	nodeImageEnv     = "EXECNOOK_FS_IMAGE"
	nodeDefaultImage = files.DefaultHelperImage
)

// nodeTar renders a tar stream for the node test.
func nodeTar(t *testing.T, entries ...tarEntry) []byte {
	t.Helper()
	return buildTar(t, entries...)
}

func TestNodeFileHelperRunsUnderRunscAgainstQuotaWorkspace(t *testing.T) {
	root := strings.TrimSpace(os.Getenv(nodeXFSRootEnv))
	if root == "" {
		t.Skipf("node test: set %s to a real XFS volume mounted with prjquota", nodeXFSRootEnv)
	}
	if os.Geteuid() != 0 {
		t.Skipf("node test: XFS project quotas and workspace ownership need root, this process runs as %d", os.Geteuid())
	}
	socket := strings.TrimSpace(os.Getenv(nodeSocketEnv))
	if socket == "" {
		if _, err := os.Stat("/var/run/docker.sock"); err != nil {
			t.Skipf("node test: set %s to the node's Docker socket", nodeSocketEnv)
		}
		socket = "/var/run/docker.sock"
	}
	image := strings.TrimSpace(os.Getenv(nodeImageEnv))
	if image == "" {
		image = nodeDefaultImage
	}
	quota, err := workspace.NewXFSQuota(root)
	if err != nil {
		t.Fatalf("NewXFSQuota: %v", err)
	}
	provisioner, err := workspace.NewProvisioner(root, t.TempDir(), quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	lifecycle := runtime.NewLifecycle(socket, 2*time.Minute)

	const nodeID = "node-fs-test"
	sandboxID := fmt.Sprintf("nodetest-fs-%d", time.Now().UnixNano())
	alloc, err := provisioner.Provision(context.Background(), workspace.Spec{
		SandboxID: sandboxID,
		Quota:     workspace.Quota{Bytes: 8 << 20, Inodes: 20000},
		Owner:     runtime.SandboxUID,
		Group:     runtime.SandboxGID,
	})
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = os.RemoveAll(alloc.Path)
		_ = quota.ClearLimits(cleanup, alloc.ProjectID)
	})

	helper, err := files.NewHelper(files.HelperOptions{
		Lifecycle: lifecycle,
		Image:     image,
		NodeID:    nodeID,
		Timeout:   90 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHelper: %v", err)
	}

	// The request must be a files-kind execution through the runsc profile.
	probe, err := helper.Request(sandboxID+"-probe", 1, alloc.Path, []string{"read", "probe.txt"})
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if probe.Kind != runtime.KindFiles || probe.Args[0] != files.HelperBinary {
		t.Fatalf("helper request = %+v, want a KindFiles execution of %s", probe, files.HelperBinary)
	}
	probeName, err := runtime.ContainerName(probe.TaskID, probe.Kind, probe.Attempt)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	probe.Name = probeName
	profile, err := runtime.BuildProfile(probe)
	if err != nil {
		t.Fatalf("BuildProfile: %v", err)
	}
	if profile.HostConfig.Runtime != runtime.RequiredRuntime || profile.HostConfig.NetworkMode != runtime.NetworkNone || !profile.HostConfig.ReadonlyRootfs {
		t.Fatalf("helper profile is not the isolated runsc profile: runtime=%q network=%q readonly=%v",
			profile.HostConfig.Runtime, profile.HostConfig.NetworkMode, profile.HostConfig.ReadonlyRootfs)
	}

	attempt := 0
	runHelperOp := func(args []string, stdin string) (files.HelperResult, string, string) {
		t.Helper()
		attempt++
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		var stdout, stderr bytes.Buffer
		result, runErr := helper.Run(ctx, sandboxID+"-fs", attempt, alloc.Path, args, strings.NewReader(stdin), &stdout, &stderr)
		if runErr != nil {
			t.Fatalf("helper %v: %v", args, runErr)
		}
		// Every run removes its container before returning.
		name, nameErr := runtime.ContainerName(sandboxID+"-fs", runtime.KindFiles, attempt)
		if nameErr != nil {
			t.Fatalf("ContainerName: %v", nameErr)
		}
		if _, inspectErr := lifecycle.Inspect(context.Background(), name); !runtime.IsNotFound(inspectErr) {
			t.Errorf("helper container %s still exists after the run: %v", name, inspectErr)
		}
		return result, stdout.String(), stderr.String()
	}

	// 1. write: stdin becomes a workspace file owned by the sandbox identity.
	result, _, stderr := runHelperOp([]string{"write", "hello.txt"}, "hello from sandbox-fs")
	if result.ExitCode != 0 {
		t.Fatalf("write exit %d, stderr %q", result.ExitCode, stderr)
	}
	written := filepath.Join(alloc.Path, "hello.txt")
	data, err := os.ReadFile(written)
	if err != nil || string(data) != "hello from sandbox-fs" {
		t.Fatalf("written file = %q err=%v", data, err)
	}
	info, err := os.Stat(written)
	if err != nil {
		t.Fatal(err)
	}
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		if stat.Uid != runtime.SandboxUID || stat.Gid != runtime.SandboxGID {
			t.Errorf("written file owner = %d:%d, want %d:%d", stat.Uid, stat.Gid, runtime.SandboxUID, runtime.SandboxGID)
		}
	}

	// 2. read: the bytes come back over stdout.
	result, stdout, stderr := runHelperOp([]string{"read", "hello.txt"}, "")
	if result.ExitCode != 0 || stdout != "hello from sandbox-fs" {
		t.Fatalf("read exit %d stdout %q stderr %q", result.ExitCode, stdout, stderr)
	}

	// 3. unpack: a directory archive lands in a fresh target.
	archive := nodeTar(t,
		tarEntry{name: "src/", typeflag: tar.TypeDir},
		tarEntry{name: "src/main.go", body: "package main\n"},
		tarEntry{name: "data/values.bin", body: "values"},
	)
	result, _, stderr = runHelperOp([]string{"unpack", "imports/one"}, string(archive))
	if result.ExitCode != 0 {
		t.Fatalf("unpack exit %d stderr %q", result.ExitCode, stderr)
	}
	if data, err := os.ReadFile(filepath.Join(alloc.Path, "imports", "one", "src", "main.go")); err != nil || string(data) != "package main\n" {
		t.Fatalf("unpacked file = %q err=%v", data, err)
	}

	// 4. a symbolic link entry is refused and nothing is left behind.
	linkArchive := nodeTar(t,
		tarEntry{name: "good.txt", body: "good"},
		tarEntry{name: "escape", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"},
	)
	result, _, stderr = runHelperOp([]string{"unpack", "rejected-link"}, string(linkArchive))
	if result.ExitCode != exitUnsupported || !strings.Contains(stderr, "symbolic link") {
		t.Fatalf("symlink archive exit %d stderr %q, want %d with a symbolic link diagnostic", result.ExitCode, stderr, exitUnsupported)
	}
	if _, err := os.Lstat(filepath.Join(alloc.Path, "rejected-link")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected symlink archive left its target behind: %v", err)
	}

	// 5. a parent reference is refused.
	escapeArchive := nodeTar(t, tarEntry{name: "../outside.txt", body: "escape"})
	result, _, stderr = runHelperOp([]string{"unpack", "rejected-escape"}, string(escapeArchive))
	if result.ExitCode != exitInvalidPath {
		t.Fatalf("traversal archive exit %d stderr %q, want %d", result.ExitCode, stderr, exitInvalidPath)
	}
	if _, err := os.Lstat(filepath.Join(filepath.Dir(alloc.Path), "outside.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("traversal archive wrote outside the workspace")
	}

	// 6. an archive that fits the unpack limits but not the user's 8 MiB XFS
	// quota must be refused as a resource outcome, with no partial target.
	big := strings.Repeat("q", 12<<20)
	result, _, stderr = runHelperOp([]string{"unpack", "over-quota"}, string(nodeTar(t, tarEntry{name: "big.bin", body: big})))
	if result.ExitCode != exitResource {
		t.Fatalf("over-quota archive exit %d stderr %q, want %d", result.ExitCode, stderr, exitResource)
	}
	if _, err := os.Lstat(filepath.Join(alloc.Path, "over-quota")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("over-quota unpack left a partial target behind: %v", err)
	}
	// The earlier files are untouched by the rejected unpack.
	if data, err := os.ReadFile(written); err != nil || string(data) != "hello from sandbox-fs" {
		t.Fatalf("earlier workspace file changed: %q err=%v", data, err)
	}

	// 7. a missing file is reported as not found.
	result, _, _ = runHelperOp([]string{"read", "missing.txt"}, "")
	if result.ExitCode != exitNotFound {
		t.Fatalf("missing read exit %d, want %d", result.ExitCode, exitNotFound)
	}
}
