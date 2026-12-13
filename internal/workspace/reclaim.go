package workspace

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Reclaiming a workspace is the second half of the workspace model: the design
// fixes the order as confirmed container exit, released mount, cleaned
// workspace, and only then the quota. This file implements exactly that order
// and refuses at the first unmet precondition, because every step before the
// last one is destructive and none of them is safe to run while a container can
// still write or a mount still holds the directory.

var (
	// ErrContainerRunning means a container of the sandbox may still hold the
	// workspace. The reclaimer refuses before touching anything: a directory
	// removed under a running container is re-created by the next write, with
	// no project attached, and the sandbox then writes outside its quota.
	ErrContainerRunning = errors.New("workspace: a container of the sandbox may still hold the workspace")

	// ErrStillMounted means the workspace is still the source or the target of a
	// mount on the node.
	ErrStillMounted = errors.New("workspace: the workspace is still mounted")
)

// ContainerProbe reports whether a sandbox still has a live container.
//
// The worker supplies it, because only the worker knows which containers belong
// to a sandbox: a container runs one execution attempt, its name is derived from
// the task and the attempt, and the sandbox's executions are the platform's
// record, not the volume's. A probe that answers from a guess would turn the
// first check of the reclaim order into a formality.
type ContainerProbe interface {
	// Running reports whether any container of the sandbox may still write to
	// its workspace. An error is a refusal, never "probably not running".
	Running(ctx context.Context, sandboxID string) (bool, error)
}

// QuotaReleaser gives a project ID back to the volume. On a node it is
// XFSQuota; a test substitutes a recorder.
//
// The project ID itself stays reserved after the release: IDs are never reused,
// so clearing the limits is how the ID stops constraining anything, and a later
// allocation can never merge its accounting with this one.
type QuotaReleaser interface {
	ClearLimits(ctx context.Context, projectID uint32) error
}

// Reclaimer tears a workspace down on the node, in the order the design fixes.
//
// It is the node's single writer for the volume, like the Provisioner, and it
// holds the provisioner's lock for the whole sequence so a concurrent
// provisioning of the same sandbox cannot interleave with the teardown. The
// per-workspace lock the worker and the reaper share is the caller's: it covers
// the containers between processes, which this package cannot see.
type Reclaimer struct {
	provisioner *Provisioner
	containers  ContainerProbe
	mounts      MountProbe
	releaser    QuotaReleaser
}

// ReclaimResult records how far a reclaim got, so a failure says which step to
// resume instead of "cleanup failed".
type ReclaimResult struct {
	SandboxID string
	// Path is the directory that was reclaimed.
	Path string
	// ProjectID is the XFS project whose limits were released.
	ProjectID uint32
	// Freed is what the workspace held when the teardown started.
	Freed Usage
	// DirectoryRemoved reports whether this call removed the directory. It is
	// false when the directory was already gone, which is a retry, not a
	// problem.
	DirectoryRemoved bool
	// LimitsCleared reports whether the project's limits were released.
	LimitsCleared bool
	// RecordRemoved reports whether the allocation left the ledger.
	RecordRemoved bool
}

// NewReclaimer binds a teardown to one node's volume and its two probes.
func NewReclaimer(p *Provisioner, containers ContainerProbe, mounts MountProbe, releaser QuotaReleaser) (*Reclaimer, error) {
	if p == nil {
		return nil, errors.New("workspace: a provisioner is required")
	}
	if containers == nil {
		return nil, errors.New("workspace: a container probe is required, or the teardown cannot wait for an exit it cannot see")
	}
	if mounts == nil {
		return nil, errors.New("workspace: a mount probe is required, or the teardown cannot wait for a mount it cannot see")
	}
	if releaser == nil {
		return nil, errors.New("workspace: a quota releaser is required, or the project limits would leak")
	}
	return &Reclaimer{provisioner: p, containers: containers, mounts: mounts, releaser: releaser}, nil
}

// Reclaim removes one sandbox's workspace.
//
// The preconditions are checked before any step that changes something, and a
// refused reclaim leaves the allocation, the directory and the limits exactly as
// they were, so the next attempt starts from the same state. Once the directory
// is gone, a failure to release the quota or to forget the record is reported
// together with the steps that did succeed, and a retry resumes from there: the
// missing directory is not an error.
func (r *Reclaimer) Reclaim(ctx context.Context, sandboxID string) (ReclaimResult, error) {
	if !sandboxIDPattern.MatchString(sandboxID) {
		return ReclaimResult{}, fmt.Errorf("workspace: %q is not a usable sandbox id", sandboxID)
	}
	if err := ctx.Err(); err != nil {
		return ReclaimResult{}, err
	}

	r.provisioner.mu.Lock()
	defer r.provisioner.mu.Unlock()

	entry, ok := r.provisioner.ledger.lookup(sandboxID)
	if !ok {
		return ReclaimResult{}, fmt.Errorf("%w: %s", ErrUnprovisioned, sandboxID)
	}
	// The path is rebuilt from the volume and the ID rather than trusted from
	// the file: everything below deletes what this string names.
	path := filepath.Join(r.provisioner.root, sandboxID)
	if entry.Path != path {
		return ReclaimResult{}, fmt.Errorf("workspace: the ledger records %q for sandbox %s, this node holds %q",
			entry.Path, sandboxID, path)
	}
	result := ReclaimResult{
		SandboxID: sandboxID,
		Path:      path,
		ProjectID: entry.ProjectID,
		Freed:     Usage{SandboxID: sandboxID, Quota: entry.quota()},
	}

	// Step 1: confirmed container exit.
	running, err := r.containers.Running(ctx, sandboxID)
	if err != nil {
		return result, fmt.Errorf("workspace: cannot confirm that the containers of sandbox %s have exited: %w",
			sandboxID, err)
	}
	if running {
		return result, fmt.Errorf("%w: %s", ErrContainerRunning, sandboxID)
	}

	// Step 2: released mount.
	refs, err := r.mounts.References(path)
	if err != nil {
		return result, err
	}
	if len(refs) > 0 {
		return result, fmt.Errorf("%w: %s (%s)", ErrStillMounted, sandboxID, joinMountRefs(refs))
	}

	// Step 3: clean the workspace. The measurement is taken first because it is
	// the evidence of what the teardown freed, and it also tells a first attempt
	// (directory present) from a retry (directory already gone).
	bytes, inodes, measureErr := measure(path)
	switch {
	case measureErr == nil:
		result.Freed.Bytes = bytes
		result.Freed.Inodes = inodes
		if err := os.RemoveAll(path); err != nil {
			return result, fmt.Errorf("workspace: cannot remove the workspace %s: %w", path, err)
		}
		result.DirectoryRemoved = true
	case errors.Is(measureErr, fs.ErrNotExist):
		// Already removed by an earlier attempt.
	default:
		return result, fmt.Errorf("workspace: cannot measure the workspace %s before removing it: %w", path, measureErr)
	}
	if _, err := os.Lstat(path); err == nil {
		return result, fmt.Errorf("workspace: %s still exists after the removal", path)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return result, fmt.Errorf("workspace: cannot confirm the removal of %s: %w", path, err)
	}

	// Step 4: release the quota, last of the volume operations. Until the files
	// are gone the project's accounting is still in use, and clearing the limit
	// first would let a racing write into a directory that is about to vanish
	// grow without an upper bound.
	if err := r.releaser.ClearLimits(ctx, entry.ProjectID); err != nil {
		return result, fmt.Errorf("workspace: the workspace %s is gone but project %d still holds its limits: %w",
			path, entry.ProjectID, err)
	}
	result.LimitsCleared = true

	// Step 5: forget the allocation. This is the last step because the record is
	// what a retry looks up: forgetting it before the volume work would leave a
	// directory and a project nothing tracks.
	if err := r.provisioner.ledger.forget(sandboxID); err != nil {
		return result, err
	}
	result.RecordRemoved = true
	return result, nil
}

// joinMountRefs renders the mounts that block a reclaim.
func joinMountRefs(refs []MountRef) string {
	parts := make([]string, 0, len(refs))
	for _, ref := range refs {
		parts = append(parts, ref.String())
	}
	return "mounted at " + strings.Join(parts, ", ")
}
