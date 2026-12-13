// Package workspace owns the node's XFS workspace volume: one directory per
// sandbox, one XFS project ID per directory, and a hard byte and inode limit on
// that project.
//
// The limit has to be enforced by the filesystem, not by this process. A
// command that writes in a loop will outrun any accounting the worker does, so
// the kernel refuses the allocation at the point where the workspace is already
// full. This package therefore does three things and nothing else: it creates
// the directory with the identity the container runs as, it attaches the
// project ID and sets the hard limits through xfs_quota, and it reports what
// the volume currently accounts to the project.
//
// It deletes a workspace only through Reclaim, and only after the worker has
// confirmed that no container of the sandbox is left and the node's mount table
// no longer references the directory (design §9). Provisioning and teardown are
// the two directions of the same allocation, and neither is safe to fold into
// the other.
//
// The package talks to the volume through the QuotaRunner interface. On a node
// that is the xfs_quota command; tests substitute a recording runner, so the
// command shapes are asserted without a mounted XFS volume, and the real
// enforcement is asserted on a real one by the node tests.
package workspace

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"regexp"
	"syscall"
	"time"
)

const (
	// DefaultBytes and DefaultInodes are the workspace limits of the ordinary
	// template in the design (1 vCPU, 2 GiB memory, 2 GiB workspace, 20 000
	// inodes). A caller that states no quota gets these.
	DefaultBytes  int64 = 2 << 30
	DefaultInodes int64 = 20_000

	// DefaultOwner and DefaultGroup are the identity the container runs as:
	// runtime.BuildProfile fixes User=65532:65532 for every execution. The
	// workspace directory must belong to that identity, otherwise the container
	// cannot write to the mount it was given. The node test asserts this
	// ownership, so a change on either side shows up as a failure rather than as
	// a workspace the command cannot use.
	DefaultOwner = 65532
	DefaultGroup = 65532

	// firstProjectID is where allocation starts. IDs below it stay with manual
	// measurements on a node (2026-12-10 used 9001-9003 to prove the byte and
	// inode limits), and a probe that still carries a limit must never be merged
	// into a real workspace's accounting.
	firstProjectID uint32 = 10_000

	// maxProjectID is the largest ID XFS can hold. 0 is the volume's own
	// (unlimited) project, so the allocator stops before it wraps.
	maxProjectID uint32 = 1<<32 - 2
)

// sandboxIDPattern is the accepted shape of a sandbox ID. It is a single path
// component, so the ID reaches the filesystem and the xfs_quota command line as
// a name and can never escape the volume or be read as another argument.
var sandboxIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)

// ErrUnprovisioned means the ledger has no workspace for the sandbox. Callers
// treat it as "this node was never asked to hold this workspace", never as
// "nothing to do".
var ErrUnprovisioned = errors.New("workspace: no workspace is provisioned for this sandbox")

// Quota is a workspace's hard limit. Both fields are absolute limits rather
// than soft limits with a grace period: exceeding either one must fail the
// write immediately, because the node's disk is shared with every other
// sandbox on it.
type Quota struct {
	// Bytes is the hard limit on allocated bytes (xfs_quota bhard).
	Bytes int64
	// Inodes is the hard limit on the number of inodes (xfs_quota ihard). It
	// bounds both the file count and the directory fan-out of one workspace.
	Inodes int64
}

// withDefaults turns an unstated quota into the ordinary template's limits. A
// zero Quota is the caller saying "the template's numbers", which is the common
// case for a sandbox created from a template that did not override them.
func (q Quota) withDefaults() Quota {
	if q.Bytes == 0 {
		q.Bytes = DefaultBytes
	}
	if q.Inodes == 0 {
		q.Inodes = DefaultInodes
	}
	return q
}

// validate rejects a quota that cannot be enforced. A negative value is a bug
// in the caller; a value of zero after withDefaults would mean "no limit",
// which is exactly what a workspace may not have.
func (q Quota) validate() error {
	if q.Bytes < 0 || q.Inodes < 0 {
		return fmt.Errorf("workspace: a quota cannot be negative (bytes=%d inodes=%d)", q.Bytes, q.Inodes)
	}
	if q.Bytes == 0 {
		return errors.New("workspace: a workspace needs a byte limit")
	}
	if q.Inodes == 0 {
		return errors.New("workspace: a workspace needs an inode limit")
	}
	return nil
}

// String renders a quota for logs and evidence.
func (q Quota) String() string {
	return fmt.Sprintf("%d bytes / %d inodes", q.Bytes, q.Inodes)
}

// Spec is a request to provision one sandbox's workspace.
type Spec struct {
	// SandboxID is the platform identity and the directory name. It is the
	// stable key of the allocation, so a retried create reuses the same
	// directory and project.
	SandboxID string
	// Quota is the hard limit. Zero fields mean the ordinary template's limits.
	Quota Quota
	// Owner and Group are the identity the directory is given. A negative value
	// means the identity the execution profile fixes (DefaultOwner/DefaultGroup).
	Owner int
	Group int
}

// normalize fills in defaults and checks the parts of a spec that can be
// checked without touching the volume.
func (s Spec) normalize() (Spec, error) {
	if !sandboxIDPattern.MatchString(s.SandboxID) {
		return Spec{}, fmt.Errorf("workspace: %q is not a usable sandbox id", s.SandboxID)
	}
	s.Quota = s.Quota.withDefaults()
	if err := s.Quota.validate(); err != nil {
		return Spec{}, err
	}
	if s.Owner < 0 {
		s.Owner = DefaultOwner
	}
	if s.Group < 0 {
		s.Group = DefaultGroup
	}
	if s.Owner == 0 || s.Group == 0 {
		return Spec{}, errors.New("workspace: a workspace must not be owned by root, the container runs as its own identity")
	}
	return s, nil
}

// Allocation is a provisioned workspace. It is what the worker hands to the
// container as its writable mount and what the control plane is told the
// sandbox may consume.
type Allocation struct {
	// SandboxID is the platform identity the directory belongs to.
	SandboxID string
	// Path is the absolute directory on the node.
	Path string
	// ProjectID is the XFS project the directory's files are accounted to.
	ProjectID uint32
	// Quota is the hard limit in force for the project.
	Quota Quota
	// CreatedAt is when the allocation was first recorded. A retried create
	// keeps the original time, so an operator can tell a fresh workspace from
	// one that was provisioned before a crash.
	CreatedAt time.Time
}

// Usage is what the volume currently accounts to one workspace.
type Usage struct {
	SandboxID string
	// Bytes is the allocated space of everything under the workspace.
	Bytes int64
	// Inodes is the number of entries under the workspace, the directory
	// itself included, which is how XFS counts a project's files.
	Inodes int64
	// Quota is the limit in force, so a caller can report headroom without a
	// second lookup.
	Quota Quota
}

// BytesRemaining is the space the workspace may still allocate before the
// filesystem starts refusing writes.
func (u Usage) BytesRemaining() int64 {
	if u.Bytes >= u.Quota.Bytes {
		return 0
	}
	return u.Quota.Bytes - u.Bytes
}

// InodesRemaining is the number of entries the workspace may still create.
func (u Usage) InodesRemaining() int64 {
	if u.Inodes >= u.Quota.Inodes {
		return 0
	}
	return u.Quota.Inodes - u.Inodes
}

// AtByteLimit reports whether the workspace has reached its byte limit, which
// is the state a caller must not interpret as "the command failed on its own".
func (u Usage) AtByteLimit() bool { return u.Bytes >= u.Quota.Bytes }

// AtInodeLimit reports whether the workspace has reached its inode limit.
func (u Usage) AtInodeLimit() bool { return u.Inodes >= u.Quota.Inodes }

// measure walks a workspace directory and returns the space the filesystem
// allocated to it and the number of entries under it.
//
// Space is measured from the inode's allocated blocks rather than from the
// file length. Quota counts allocation, so a meter that summed sizes would
// under-report a workspace full of tiny files by up to one block each: 20 000
// two-byte files are 40 KiB of length and 80 MiB of disk.
func measure(path string) (bytes, inodes int64, err error) {
	walkErr := filepath.WalkDir(path, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		inodes++
		bytes += allocatedBytes(info)
		return nil
	})
	if walkErr != nil {
		return 0, 0, walkErr
	}
	return bytes, inodes, nil
}

// allocatedBytes is the disk space an inode occupies, in bytes.
func allocatedBytes(info fs.FileInfo) int64 {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		// A filesystem whose stat cannot report allocation is measured by
		// length. That under-counts, so it is only a fallback for tests on an
		// exotic volume, never the path a node takes.
		return info.Size()
	}
	return stat.Blocks * 512
}
