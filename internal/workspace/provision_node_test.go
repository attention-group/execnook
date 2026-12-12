package workspace

// The node tests are the only ones that run against a real XFS volume mounted
// with prjquota. A recording runner can prove which commands the worker issues;
// it cannot prove that the kernel actually refuses the write. The acceptance of
// this package is exactly that refusal — a byte limit that stops a write at the
// limit and an inode limit that stops creation — so it is asserted here and
// nowhere else.
//
// The tests need root, because attaching a project and setting its limits is a
// privileged metadata operation, and they need a volume of their own: they
// write until the filesystem says no, then delete what they wrote.
//
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	EXECNOOK_XFS_STATE=/var/lib/execnook/workspace-state \
//	go test -count=1 -run TestNodeXFS -v ./internal/workspace/
//
// The state directory defaults to a temporary directory of the test binary, so
// only the volume has to be named. When the volume is unset the tests skip, so
// an ordinary developer run never claims a mount verification that did not
// happen.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	nodeXFSRootEnv  = "EXECNOOK_XFS_ROOT"
	nodeXFSStateEnv = "EXECNOOK_XFS_STATE"
)

// xfsNode is the node configuration one test needs.
type xfsNode struct {
	root  string
	state string
	quota *XFSQuota
}

// newXFSNode reads the node configuration or skips the test.
func newXFSNode(t *testing.T) xfsNode {
	t.Helper()

	root := strings.TrimSpace(os.Getenv(nodeXFSRootEnv))
	if root == "" {
		t.Skipf("node test: set %s to a real XFS volume mounted with prjquota", nodeXFSRootEnv)
	}
	if !filepath.IsAbs(root) {
		t.Fatalf("%s = %q, want an absolute path", nodeXFSRootEnv, root)
	}
	quota, err := NewXFSQuota(root)
	if err != nil {
		t.Fatalf("%s = %q: %v", nodeXFSRootEnv, root, err)
	}
	if os.Geteuid() != 0 {
		t.Skipf("node test: attaching a project and setting its limits needs root, this process runs as %d",
			os.Geteuid())
	}
	state := strings.TrimSpace(os.Getenv(nodeXFSStateEnv))
	if state == "" {
		state = t.TempDir()
	} else {
		if err := os.MkdirAll(state, 0o700); err != nil {
			t.Fatalf("%s = %q: %v", nodeXFSStateEnv, state, err)
		}
	}
	return xfsNode{root: root, state: state, quota: quota}
}

// provisioner opens the volume's provisioner.
func (n xfsNode) provisioner(t *testing.T) *Provisioner {
	t.Helper()
	p, err := NewProvisioner(n.root, n.state, n.quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	return p
}

// sandbox provisions a workspace for the test and schedules its removal. The
// project ID is unique per test so two tests never share a limit, and the
// limits are cleared afterwards so a repeated run starts from the same state.
func (n xfsNode) sandbox(t *testing.T, p *Provisioner, quota Quota) Allocation {
	t.Helper()
	id := fmt.Sprintf("nodetest-%d", time.Now().UnixNano())
	alloc, err := p.Provision(context.Background(), Spec{
		SandboxID: id,
		Quota:     quota,
		Owner:     DefaultOwner,
		Group:     DefaultGroup,
	})
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(alloc.Path); err != nil {
			t.Logf("cleanup: cannot remove %s: %v", alloc.Path, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), DefaultQuotaTimeout)
		defer cancel()
		if err := n.quota.ClearLimits(ctx, alloc.ProjectID); err != nil {
			t.Logf("cleanup: cannot clear the limits of project %d: %v", alloc.ProjectID, err)
		}
	})
	return alloc
}

// accounting asks the volume what it holds for a project.
//
// The output of `xfs_quota quota -p -b -i -N` is one line of columns:
//
//	filesystem blocks soft hard warn/grace files soft hard warn/grace mount
//
// The blocks column is in 1 KiB units and the files column is a count. This is
// the number the kernel enforces, so it is the reference the meter is checked
// against.
func (n xfsNode) accounting(t *testing.T, projectID uint32) (usedBytes, usedInodes, hardBytes, hardInodes int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), DefaultQuotaTimeout)
	defer cancel()

	binary := n.quota.Binary
	if binary == "" {
		binary = "xfs_quota"
	}
	out, err := exec.CommandContext(ctx, binary, "-x", "-c", fmt.Sprintf("quota -p -b -i -N %d", projectID), n.root).CombinedOutput()
	if err != nil {
		t.Fatalf("xfs_quota quota: %v: %s", err, strings.TrimSpace(string(out)))
	}
	line := strings.TrimSpace(string(out))
	if line == "" {
		t.Fatalf("xfs_quota quota reported nothing for project %d", projectID)
	}
	fields := strings.Fields(line)
	if len(fields) < 9 {
		t.Fatalf("cannot read %q as a quota line", line)
	}
	blocks := mustInt64(t, fields[1], line)
	files := mustInt64(t, fields[6], line)
	hardBlocks := mustInt64(t, fields[3], line)
	hardFiles := mustInt64(t, fields[8], line)
	return blocks * 1024, files, hardBlocks * 1024, hardFiles
}

func TestNodeXFSByteLimitStopsWrites(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)
	const limit = int64(8 << 20)
	alloc := n.sandbox(t, p, Quota{Bytes: limit, Inodes: 10000})

	file, err := os.OpenFile(filepath.Join(alloc.Path, "fill.bin"), os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("cannot create the file the test fills: %v", err)
	}
	chunk := make([]byte, 1<<20)
	var written int64
	var writeErr error
	for i := 0; i < 64; i++ {
		produced, err := file.Write(chunk)
		written += int64(produced)
		if err != nil {
			writeErr = err
			break
		}
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	t.Logf("wrote %d of %d bytes before the volume stopped the write: %v (sync %v, close %v)",
		written, limit, writeErr, syncErr, closeErr)

	if writeErr == nil {
		t.Fatalf("the volume accepted %d bytes into an 8 MiB workspace", written)
	}
	if !isDiskFull(writeErr) {
		t.Fatalf("the write failed with %v, want a full or over-quota error", writeErr)
	}
	if written > limit {
		t.Fatalf("the workspace grew to %d bytes, past its %d byte limit", written, limit)
	}
	// The last write may be cut short by one chunk, but it must not stop early:
	// a limit enforced at, say, half the quota would pass a loose assertion.
	if written < limit-(1<<20) {
		t.Fatalf("the write stopped at %d bytes, far below the %d byte limit", written, limit)
	}

	// A second write must fail as well: the limit is a hard limit, not a warning
	// that was consumed once.
	again, err := os.OpenFile(filepath.Join(alloc.Path, "fill.bin"), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("cannot reopen the full file: %v", err)
	}
	_, appendErr := again.Write(chunk)
	closeErr = again.Close()
	if appendErr == nil {
		t.Fatalf("the volume accepted more data into a workspace already at its limit")
	}
	if !isDiskFull(appendErr) {
		t.Fatalf("the second write failed with %v, want a full or over-quota error", appendErr)
	}
	if closeErr != nil {
		t.Logf("closing the full file reported %v", closeErr)
	}

	usage, err := p.Usage(alloc.SandboxID)
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	t.Logf("measured %d bytes / %d inodes of a %v quota", usage.Bytes, usage.Inodes, usage.Quota)
	if usage.Bytes > limit {
		t.Fatalf("Usage reports %d bytes, past the %d byte limit", usage.Bytes, limit)
	}

	usedBytes, usedInodes, hardBytes, hardInodes := n.accounting(t, alloc.ProjectID)
	t.Logf("the volume accounts %d bytes / %d inodes, hard %d bytes / %d inodes",
		usedBytes, usedInodes, hardBytes, hardInodes)
	if hardBytes != limit {
		t.Fatalf("the volume enforces %d bytes, want the requested %d", hardBytes, limit)
	}
	if usedBytes > limit {
		t.Fatalf("the volume accounts %d bytes, past the %d byte limit", usedBytes, limit)
	}
}

func TestNodeXFSInodeLimitStopsCreation(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)
	const limit = int64(100)
	alloc := n.sandbox(t, p, Quota{Bytes: 8 << 20, Inodes: limit})

	var created int
	var createErr error
	for i := 0; i < 200; i++ {
		path := filepath.Join(alloc.Path, fmt.Sprintf("f%03d", i))
		file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			createErr = err
			break
		}
		if err := file.Close(); err != nil {
			t.Fatalf("cannot close %s: %v", path, err)
		}
		created++
	}
	t.Logf("created %d files of a %d inode workspace before the volume refused: %v", created, limit, createErr)

	if createErr == nil {
		t.Fatalf("the volume accepted %d files into a %d inode workspace", created, limit)
	}
	if !isDiskFull(createErr) {
		t.Fatalf("creating a file failed with %v, want a full or over-quota error", createErr)
	}
	// XFS counts the workspace directory itself as one of the project's inodes,
	// so a 100 inode limit holds 99 files.
	if want := int(limit) - 1; created != want {
		t.Fatalf("the workspace holds %d files, want %d (the limit counts the directory)", created, want)
	}

	usage, err := p.Usage(alloc.SandboxID)
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	if !usage.AtInodeLimit() {
		t.Fatalf("Usage reports %d of %d inodes, want the limit reached", usage.Inodes, limit)
	}

	_, usedInodes, _, hardInodes := n.accounting(t, alloc.ProjectID)
	if hardInodes != limit {
		t.Fatalf("the volume enforces %d inodes, want the requested %d", hardInodes, limit)
	}
	if usedInodes != limit {
		t.Fatalf("the volume accounts %d inodes, want the %d the limit allows", usedInodes, limit)
	}
}

func TestNodeXFSMeterAgreesWithAccounting(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)
	const perFile = 100 << 10
	alloc := n.sandbox(t, p, Quota{Bytes: 32 << 20, Inodes: 2000})

	for i := 0; i < 100; i++ {
		path := filepath.Join(alloc.Path, fmt.Sprintf("chunk%03d.bin", i))
		file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatalf("cannot create %s: %v", path, err)
		}
		if _, err := file.Write(make([]byte, perFile)); err != nil {
			file.Close()
			t.Fatalf("cannot fill %s: %v", path, err)
		}
		// Flushing makes the delayed allocations real, so the meter and the quota
		// system are looking at the same blocks.
		if err := file.Sync(); err != nil {
			file.Close()
			t.Fatalf("cannot flush %s: %v", path, err)
		}
		if err := file.Close(); err != nil {
			t.Fatalf("cannot close %s: %v", path, err)
		}
	}

	usage, err := p.Usage(alloc.SandboxID)
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	usedBytes, usedInodes, _, _ := n.accounting(t, alloc.ProjectID)
	t.Logf("meter %d bytes / %d inodes, volume %d bytes / %d inodes",
		usage.Bytes, usage.Inodes, usedBytes, usedInodes)

	if usage.Inodes != usedInodes {
		t.Fatalf("the meter counts %d inodes, the volume %d", usage.Inodes, usedInodes)
	}
	// Allocation, not file length, is what quota counts: 100 files of 100 KiB
	// hold about 100 KiB more of content than a length-based meter would see.
	if diff := usedBytes - usage.Bytes; diff > 64<<10 || diff < -(64<<10) {
		t.Fatalf("the meter is %d bytes off the volume's accounting (meter %d, volume %d)",
			diff, usage.Bytes, usedBytes)
	}
	if usedBytes >= alloc.Quota.Bytes {
		t.Fatalf("the test wrote %d bytes into a %d byte quota, so it proves nothing",
			usedBytes, alloc.Quota.Bytes)
	}
}

func TestNodeXFSProvisionSurvivesARestart(t *testing.T) {
	n := newXFSNode(t)
	first := n.provisioner(t)
	id := fmt.Sprintf("nodetest-%d", time.Now().UnixNano())
	spec := Spec{SandboxID: id, Quota: Quota{Bytes: 16 << 20, Inodes: 1500}, Owner: DefaultOwner, Group: DefaultGroup}

	alloc, err := first.Provision(context.Background(), spec)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(alloc.Path); err != nil {
			t.Logf("cleanup: cannot remove %s: %v", alloc.Path, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), DefaultQuotaTimeout)
		defer cancel()
		if err := n.quota.ClearLimits(ctx, alloc.ProjectID); err != nil {
			t.Logf("cleanup: cannot clear the limits of project %d: %v", alloc.ProjectID, err)
		}
	})

	// A new worker process opens the same volume and state directory.
	restarted := n.provisioner(t)
	again, err := restarted.Provision(context.Background(), spec)
	if err != nil {
		t.Fatalf("Provision after restart: %v", err)
	}
	if again.ProjectID != alloc.ProjectID {
		t.Fatalf("the restart gave the sandbox project %d instead of %d", again.ProjectID, alloc.ProjectID)
	}
	if !again.CreatedAt.Equal(alloc.CreatedAt) {
		t.Fatalf("the restart changed the creation time from %s to %s", alloc.CreatedAt, again.CreatedAt)
	}

	// The limits are still in force after the restart, not merely recorded.
	_, _, hardBytes, hardInodes := n.accounting(t, alloc.ProjectID)
	if hardBytes != spec.Quota.Bytes || hardInodes != spec.Quota.Inodes {
		t.Fatalf("the volume enforces %d bytes / %d inodes, want %v", hardBytes, hardInodes, spec.Quota)
	}

	// The directory belongs to the identity the container runs as, or the
	// container cannot write to the mount it was given.
	info, err := os.Stat(alloc.Path)
	if err != nil {
		t.Fatalf("the workspace directory does not exist: %v", err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("cannot read the ownership of %s", alloc.Path)
	}
	if int(stat.Uid) != DefaultOwner || int(stat.Gid) != DefaultGroup {
		t.Fatalf("the workspace belongs to %d:%d, want the container identity %d:%d",
			stat.Uid, stat.Gid, DefaultOwner, DefaultGroup)
	}

	// Another sandbox must not share the project.
	other := n.sandbox(t, restarted, Quota{Bytes: 16 << 20, Inodes: 1500})
	if other.ProjectID == alloc.ProjectID {
		t.Fatalf("two sandboxes share project %d", other.ProjectID)
	}
	if _, err := restarted.Usage(id); err != nil {
		t.Fatalf("Usage after restart: %v", err)
	}
}

// isDiskFull reports whether an error is the filesystem refusing space. XFS
// reports a project quota as EDQUOT for block allocation, but a write that
// lands on an unreserved extent surfaces as ENOSPC, and both mean the workspace
// is at its limit.
func isDiskFull(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}

// mustInt64 reads a column of a quota line.
func mustInt64(t *testing.T, field, line string) int64 {
	t.Helper()
	var value int64
	if _, err := fmt.Sscanf(field, "%d", &value); err != nil {
		t.Fatalf("cannot read %q as a number in %q", field, line)
	}
	return value
}
