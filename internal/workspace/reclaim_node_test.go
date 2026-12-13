package workspace

// The reclaim tests that need a real volume and a real mount. A scripted mount
// probe can prove that a refusal happens; it cannot prove that a bind mount of a
// workspace is visible to the probe the node runs, and that is the half of the
// acceptance that decides whether a teardown may delete a directory.
//
// The container probe is deliberately scripted here: which containers belong to
// a sandbox is the worker's knowledge, so the real form of that check belongs to
// the worker's node tests. What is asserted here is that a scripted live container
// stops the sequence before the volume is touched.
//
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	EXECNOOK_XFS_STATE=/var/lib/execnook/workspace-state \
//	go test -count=1 -run TestNodeReclaim -v ./internal/workspace/

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// bindWorkspace bind-mounts src at dst and returns a function that releases it.
func bindWorkspace(t *testing.T, src, dst string) func() {
	t.Helper()
	if err := os.MkdirAll(dst, 0o700); err != nil {
		t.Fatalf("cannot create the mount point %s: %v", dst, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "mount", "--bind", src, dst).CombinedOutput(); err != nil {
		t.Fatalf("mount --bind %s %s: %v: %s", src, dst, err, strings.TrimSpace(string(out)))
	}
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if out, err := exec.CommandContext(ctx, "umount", dst).CombinedOutput(); err != nil {
			t.Fatalf("umount %s: %v: %s", dst, err, strings.TrimSpace(string(out)))
		}
	}
	t.Cleanup(release)
	return release
}

// projectReleased reports whether the volume still carries an entry for a
// project.
//
// It reads `xfs_quota report -p` rather than `quota -p <id>` because a project
// with no files and no limits disappears from the report: that absence is the
// release, and asking for the project by ID would fail instead of answering.
func (n xfsNode) projectReleased(t *testing.T, projectID uint32) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), DefaultQuotaTimeout)
	defer cancel()
	binary := n.quota.Binary
	if binary == "" {
		binary = "xfs_quota"
	}
	out, err := exec.CommandContext(ctx, binary, "-x", "-c", "report -p", n.root).CombinedOutput()
	if err != nil {
		t.Fatalf("xfs_quota report: %v: %s", err, strings.TrimSpace(string(out)))
	}
	// xfs_quota prefixes a numeric project with "#" when the volume's report is
	// name-aware, so the comparison strips it: matching the bare number would
	// never find the row and would report every project as released.
	want := fmt.Sprintf("%d", projectID)
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && strings.TrimPrefix(fields[0], "#") == want {
			return false
		}
	}
	return true
}

// reclaimNode builds the reclaimer a node runs, with the real mount table.
func reclaimNode(t *testing.T, n xfsNode, p *Provisioner, containers ContainerProbe) *Reclaimer {
	t.Helper()
	r, err := NewReclaimer(p, containers, ProcMounts{}, n.quota)
	if err != nil {
		t.Fatalf("NewReclaimer: %v", err)
	}
	return r
}

func TestNodeReclaimRefusesWhileTheWorkspaceIsMounted(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)
	alloc := n.sandbox(t, p, Quota{Bytes: 8 << 20, Inodes: 1000})
	if err := os.WriteFile(filepath.Join(alloc.Path, "held.bin"), make([]byte, 4096), 0o600); err != nil {
		t.Fatalf("cannot write into the workspace: %v", err)
	}

	staging := filepath.Join(t.TempDir(), "staging")
	release := bindWorkspace(t, alloc.Path, staging)

	r := reclaimNode(t, n, p, &fakeContainers{})
	_, err := r.Reclaim(context.Background(), alloc.SandboxID)
	if !errors.Is(err, ErrStillMounted) {
		t.Fatalf("Reclaim of a mounted workspace = %v, want ErrStillMounted", err)
	}
	if !strings.Contains(err.Error(), staging) {
		t.Fatalf("the refusal does not name the mount that blocks it: %v", err)
	}
	// Nothing was touched: the directory, its contents, the limits and the record
	// are all as they were.
	if _, statErr := os.Stat(filepath.Join(alloc.Path, "held.bin")); statErr != nil {
		t.Fatalf("the refused reclaim changed the workspace: %v", statErr)
	}
	if _, lookupErr := p.Lookup(alloc.SandboxID); lookupErr != nil {
		t.Fatalf("the refused reclaim dropped the allocation: %v", lookupErr)
	}
	_, _, hardBytes, hardInodes := n.accounting(t, alloc.ProjectID)
	if hardBytes != alloc.Quota.Bytes || hardInodes != alloc.Quota.Inodes {
		t.Fatalf("the refused reclaim released the limits: %d bytes / %d inodes", hardBytes, hardInodes)
	}

	// Once the mount is released the same reclaimer finishes the teardown.
	release()
	result, err := r.Reclaim(context.Background(), alloc.SandboxID)
	if err != nil {
		t.Fatalf("Reclaim after the release: %v", err)
	}
	t.Logf("reclaimed %s: %d bytes / %d inodes freed, directory removed %v, limits cleared %v",
		result.Path, result.Freed.Bytes, result.Freed.Inodes, result.DirectoryRemoved, result.LimitsCleared)
	if !result.DirectoryRemoved || !result.LimitsCleared || !result.RecordRemoved {
		t.Fatalf("the reclaim after the release reported %+v", result)
	}
	if _, statErr := os.Stat(alloc.Path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("the workspace directory still exists: %v", statErr)
	}
	if !n.projectReleased(t, alloc.ProjectID) {
		t.Fatalf("project %d still has an entry on the volume after the reclaim", alloc.ProjectID)
	}
	if _, lookupErr := p.Lookup(alloc.SandboxID); !errors.Is(lookupErr, ErrUnprovisioned) {
		t.Fatalf("the allocation survived the reclaim: %v", lookupErr)
	}
}

func TestNodeReclaimWaitsForAScriptedLiveContainer(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)
	alloc := n.sandbox(t, p, Quota{Bytes: 8 << 20, Inodes: 1000})

	r := reclaimNode(t, n, p, &fakeContainers{running: true})
	if _, err := r.Reclaim(context.Background(), alloc.SandboxID); !errors.Is(err, ErrContainerRunning) {
		t.Fatalf("Reclaim with a live container = %v, want ErrContainerRunning", err)
	}
	if _, statErr := os.Stat(alloc.Path); statErr != nil {
		t.Fatalf("the refused reclaim removed the workspace: %v", statErr)
	}
	_, _, hardBytes, _ := n.accounting(t, alloc.ProjectID)
	if hardBytes != alloc.Quota.Bytes {
		t.Fatalf("the refused reclaim released the byte limit to %d", hardBytes)
	}
}

func TestNodeReclaimFreesTheSpaceOfTheSandbox(t *testing.T) {
	n := newXFSNode(t)
	p := n.provisioner(t)
	alloc := n.sandbox(t, p, Quota{Bytes: 16 << 20, Inodes: 2000})

	// Fill a measurable part of the workspace and flush it, so the space the
	// teardown frees is allocated blocks rather than page cache.
	const perFile = 1 << 20
	for i := 0; i < 4; i++ {
		path := filepath.Join(alloc.Path, fmt.Sprintf("part%d.bin", i))
		file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatalf("cannot create %s: %v", path, err)
		}
		if _, err := file.Write(make([]byte, perFile)); err != nil {
			file.Close()
			t.Fatalf("cannot fill %s: %v", path, err)
		}
		if err := file.Sync(); err != nil {
			file.Close()
			t.Fatalf("cannot flush %s: %v", path, err)
		}
		if err := file.Close(); err != nil {
			t.Fatalf("cannot close %s: %v", path, err)
		}
	}
	usedBefore, _, _, _ := n.accounting(t, alloc.ProjectID)

	r := reclaimNode(t, n, p, &fakeContainers{})
	result, err := r.Reclaim(context.Background(), alloc.SandboxID)
	if err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	t.Logf("the volume accounted %d bytes before the reclaim, the meter reported %d freed",
		usedBefore, result.Freed.Bytes)
	if usedBefore < 4*perFile {
		t.Fatalf("the test wrote %d bytes, less than the %d it asked for, so it proves nothing",
			usedBefore, 4*perFile)
	}
	if result.Freed.Bytes < 4*perFile {
		t.Fatalf("the reclaim measured %d bytes freed, less than the %d written",
			result.Freed.Bytes, 4*perFile)
	}
	// A project with no files and no limits leaves the volume's report, so its
	// absence is the release. Asking for it by ID would fail instead of
	// answering, which is why the release is read from the report.
	if !n.projectReleased(t, alloc.ProjectID) {
		t.Fatalf("project %d still has an entry on the volume after the reclaim", alloc.ProjectID)
	}

	// A second reclaim of the same sandbox is a lookup that finds nothing, which
	// the caller treats as already done.
	if _, err := r.Reclaim(context.Background(), alloc.SandboxID); !errors.Is(err, ErrUnprovisioned) {
		t.Fatalf("the second reclaim = %v, want ErrUnprovisioned", err)
	}
}
