package workspace

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// QuotaRunner applies a workspace's project quota on the volume. On a node it
// is XFSQuota, which shells out to xfs_quota; tests substitute a recording
// runner so the command shapes are asserted without a mounted XFS volume.
//
// The two steps are separate because they are separate commands with different
// failure meanings: a project that cannot be attached to the directory leaves
// the files unaccounted for, while limits that cannot be set leave a directory
// the volume will never stop filling.
type QuotaRunner interface {
	// AssignProject attaches projectID to path, so everything created under it
	// is accounted to that project.
	AssignProject(ctx context.Context, path string, projectID uint32) error
	// SetHardLimits sets the absolute byte and inode limits of projectID.
	SetHardLimits(ctx context.Context, projectID uint32, quota Quota) error
}

// Provisioner creates and measures sandboxes' workspaces on one node's volume.
//
// A Provisioner is the node's single writer for the volume: one worker per node
// is a design invariant, and the ledger is rewritten as a whole on every
// change, so concurrent use from several processes is not supported (crossing
// that line is what the per-workspace lock of the teardown path is for).
type Provisioner struct {
	root     string
	stateDir string
	runner   QuotaRunner
	now      func() time.Time
	mu       sync.Mutex
	ledger   *ledger
}

// NewProvisioner opens a node's workspace volume and its ledger. root is the
// XFS mount that carries the quota; stateDir is node state and must not be on
// that volume, or a wiped disk would take the record of its own projects with
// it.
func NewProvisioner(root, stateDir string, runner QuotaRunner) (*Provisioner, error) {
	if runner == nil {
		return nil, errors.New("workspace: a quota runner is required")
	}
	cleanRoot, err := cleanAbsoluteDir("workspace volume", root)
	if err != nil {
		return nil, err
	}
	cleanState, err := cleanAbsoluteDir("state directory", stateDir)
	if err != nil {
		return nil, err
	}
	if isInside(cleanRoot, cleanState) || cleanRoot == cleanState {
		return nil, fmt.Errorf("workspace: the state directory %q must not be on the workspace volume %q",
			cleanState, cleanRoot)
	}
	info, err := os.Stat(cleanRoot)
	if err != nil {
		return nil, fmt.Errorf("workspace: cannot use the volume %s: %w", cleanRoot, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("workspace: the volume %s is not a directory", cleanRoot)
	}
	led, err := openLedger(cleanState, cleanRoot)
	if err != nil {
		return nil, err
	}
	return &Provisioner{
		root:     cleanRoot,
		stateDir: cleanState,
		runner:   runner,
		now:      time.Now,
		ledger:   led,
	}, nil
}

// Root is the volume the provisioner manages, for diagnostics.
func (p *Provisioner) Root() string { return p.root }

// StateDir is where the ledger lives, for diagnostics.
func (p *Provisioner) StateDir() string { return p.stateDir }

// Provision creates the workspace of one sandbox, attaches its project and sets
// the hard limits, and records the allocation before returning.
//
// Provisioning the same sandbox again is expected, not an error: it is how a
// create that died between any two steps is resumed. The existing project ID is
// reused, the directory is given the right owner again, and the limits are
// re-applied, so the caller ends up with exactly the state it would have had if
// nothing had failed. A changed quota is applied and recorded.
func (p *Provisioner) Provision(ctx context.Context, spec Spec) (Allocation, error) {
	spec, err := spec.normalize()
	if err != nil {
		return Allocation{}, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if existing, ok := p.ledger.lookup(spec.SandboxID); ok {
		return p.reapply(ctx, spec, existing)
	}

	// The ID is made durable before it is used, so a crash cannot hand the same
	// ID to a second sandbox later.
	projectID, err := p.ledger.reserveProjectID()
	if err != nil {
		return Allocation{}, err
	}
	path := filepath.Join(p.root, spec.SandboxID)
	created, err := p.makeDir(path, spec.Owner, spec.Group)
	if err != nil {
		return Allocation{}, err
	}
	abandon := func(cause error) (Allocation, error) {
		return Allocation{}, p.abandon(path, created, cause)
	}
	if err := p.runner.AssignProject(ctx, path, projectID); err != nil {
		return abandon(err)
	}
	if err := p.runner.SetHardLimits(ctx, projectID, spec.Quota); err != nil {
		return abandon(err)
	}
	entry := ledgerProject{
		ProjectID: projectID,
		Path:      path,
		Bytes:     spec.Quota.Bytes,
		Inodes:    spec.Quota.Inodes,
		CreatedAt: p.now().UTC(),
	}
	if err := p.ledger.commit(spec.SandboxID, entry); err != nil {
		return abandon(err)
	}
	return allocationOf(spec.SandboxID, entry), nil
}

// reapply brings an already recorded workspace back to the state a successful
// provision leaves behind.
func (p *Provisioner) reapply(ctx context.Context, spec Spec, existing ledgerProject) (Allocation, error) {
	created, err := p.makeDir(existing.Path, spec.Owner, spec.Group)
	if err != nil {
		return Allocation{}, err
	}
	if err := p.runner.AssignProject(ctx, existing.Path, existing.ProjectID); err != nil {
		return Allocation{}, p.abandon(existing.Path, created, err)
	}
	if err := p.runner.SetHardLimits(ctx, existing.ProjectID, spec.Quota); err != nil {
		return Allocation{}, p.abandon(existing.Path, created, err)
	}
	if existing.quota() != spec.Quota {
		updated := existing
		updated.Bytes = spec.Quota.Bytes
		updated.Inodes = spec.Quota.Inodes
		if err := p.ledger.commit(spec.SandboxID, updated); err != nil {
			return Allocation{}, err
		}
		return allocationOf(spec.SandboxID, updated), nil
	}
	return allocationOf(spec.SandboxID, existing), nil
}

// Lookup returns the allocation recorded for a sandbox without touching the
// volume. The teardown path uses it to find the directory and the project it
// has to release.
func (p *Provisioner) Lookup(sandboxID string) (Allocation, error) {
	if !sandboxIDPattern.MatchString(sandboxID) {
		return Allocation{}, fmt.Errorf("workspace: %q is not a usable sandbox id", sandboxID)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, ok := p.ledger.lookup(sandboxID)
	if !ok {
		return Allocation{}, fmt.Errorf("%w: %s", ErrUnprovisioned, sandboxID)
	}
	return allocationOf(sandboxID, entry), nil
}

// Usage reports what the volume accounts to one workspace.
//
// It walks the directory instead of asking the quota system for a report: the
// walk needs no privileges, cannot be fooled by a project ID that is missing
// from the volume's report, and returns the same numbers XFS keeps because
// space is measured in allocated blocks.
func (p *Provisioner) Usage(sandboxID string) (Usage, error) {
	if !sandboxIDPattern.MatchString(sandboxID) {
		return Usage{}, fmt.Errorf("workspace: %q is not a usable sandbox id", sandboxID)
	}
	p.mu.Lock()
	entry, ok := p.ledger.lookup(sandboxID)
	p.mu.Unlock()
	if !ok {
		return Usage{}, fmt.Errorf("%w: %s", ErrUnprovisioned, sandboxID)
	}
	bytes, inodes, err := measure(entry.Path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return Usage{}, fmt.Errorf("workspace: the directory of sandbox %s is gone: %w", sandboxID, err)
		}
		return Usage{}, fmt.Errorf("workspace: cannot measure sandbox %s: %w", sandboxID, err)
	}
	return Usage{SandboxID: sandboxID, Bytes: bytes, Inodes: inodes, Quota: entry.quota()}, nil
}

// makeDir creates the workspace directory with the container's identity and
// reports whether it had to create it.
func (p *Provisioner) makeDir(path string, owner, group int) (bool, error) {
	created := false
	info, err := os.Stat(path)
	switch {
	case err == nil:
		if !info.IsDir() {
			return false, fmt.Errorf("workspace: %s exists and is not a directory", path)
		}
	case errors.Is(err, fs.ErrNotExist):
		if err := os.Mkdir(path, 0o700); err != nil {
			return false, fmt.Errorf("workspace: cannot create the workspace directory %s: %w", path, err)
		}
		created = true
	default:
		return false, fmt.Errorf("workspace: cannot inspect %s: %w", path, err)
	}
	if err := os.Chmod(path, 0o700); err != nil {
		return created, fmt.Errorf("workspace: cannot restrict %s: %w", path, err)
	}
	if err := os.Chown(path, owner, group); err != nil {
		return created, fmt.Errorf("workspace: cannot give %s to %d:%d: %w", path, owner, group, err)
	}
	return created, nil
}

// abandon undoes the filesystem half of a provision that failed before it was
// recorded.
//
// The directory is removed only if this call created it: an existing directory
// may hold the previous attempt's data, and a failed retry must not destroy it.
// The project ID and any limit already set are left alone on purpose. IDs are
// never reused, so a limit on a project with no files enforces nothing, while
// clearing it would need another privileged call that can also fail — the
// allocation is simply never recorded, and the next attempt receives a fresh
// ID.
func (p *Provisioner) abandon(path string, created bool, cause error) error {
	if !created {
		return cause
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w (and the partial workspace %s could not be removed: %v)", cause, path, err)
	}
	return cause
}

// allocationOf renders a recorded entry for a caller.
func allocationOf(sandboxID string, entry ledgerProject) Allocation {
	return Allocation{
		SandboxID: sandboxID,
		Path:      entry.Path,
		ProjectID: entry.ProjectID,
		Quota:     entry.quota(),
		CreatedAt: entry.CreatedAt,
	}
}

// cleanAbsoluteDir normalises a configured directory and rejects the shapes
// that would let a misconfiguration spread a workspace over a whole disk.
func cleanAbsoluteDir(label, dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", fmt.Errorf("workspace: a %s is required", label)
	}
	if !filepath.IsAbs(dir) {
		return "", fmt.Errorf("workspace: the %s %q must be absolute", label, dir)
	}
	clean := filepath.Clean(dir)
	if clean == string(filepath.Separator) {
		return "", fmt.Errorf("workspace: the %s must not be the filesystem root", label)
	}
	return clean, nil
}

// isInside reports whether child is under parent.
func isInside(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}
