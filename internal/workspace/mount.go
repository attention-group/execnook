package workspace

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// MountDestination is where every container sees its workspace. The execution
// profile in internal/runtime fixes it, so a caller cannot ask for another path:
// the mount is the only writable place a command has, and a second location
// would widen what it can reach without any test noticing.
const MountDestination = "/workspace"

// ErrWorkspaceMissing means the ledger records a workspace whose directory is
// not on the volume. It is a distinct outcome from ErrUnprovisioned: the
// platform does have an allocation here, and the directory was removed or the
// volume was replaced underneath it.
var ErrWorkspaceMissing = errors.New("workspace: the workspace directory is missing")

// Access is how a container may use a workspace. Two modes exist because the
// design splits the paths that change a workspace from the ones that only read
// it: commands and imports write, exports read, and an export must not be able
// to modify the files it publishes.
type Access string

const (
	// ReadWrite is the mode of a command or an import: the only writable
	// mount a container gets.
	ReadWrite Access = "rw"
	// ReadOnly is the mode of an export: the same files, no writes.
	ReadOnly Access = "ro"
)

// valid reports whether the mode is one the engine understands.
func (a Access) valid() bool { return a == ReadWrite || a == ReadOnly }

// String renders the mode for logs and evidence.
func (a Access) String() string { return string(a) }

// Mount is a provisioned workspace as a container mount: the host directory,
// the destination fixed by the profile, and the access mode.
type Mount struct {
	// SandboxID is the sandbox whose workspace is mounted.
	SandboxID string
	// Source is the absolute host directory, taken from the ledger rather than
	// from a caller.
	Source string
	// Destination is always MountDestination.
	Destination string
	// Access is rw for commands and imports, ro for exports.
	Access Access
}

// ReadOnly reports whether the mount is the export form.
func (m Mount) ReadOnly() bool { return m.Access == ReadOnly }

// Bind renders the mount in the engine's host directory form,
// source:destination:rw. The worker passes the same string to
// runtime.ExecRequest.Workspace and ReadOnly, which rebuilds it from the
// validated profile; rendering it here keeps both sides of that contract
// checkable in one test.
func (m Mount) Bind() (string, error) {
	if err := m.validate(); err != nil {
		return "", err
	}
	return m.Source + ":" + m.Destination + ":" + string(m.Access), nil
}

// String renders a mount for logs and evidence.
func (m Mount) String() string {
	return fmt.Sprintf("%s:%s:%s", m.Source, m.Destination, m.Access)
}

// validate refuses a mount that is not exactly the workspace bind: a clean
// absolute source under no other destination, and one of the two modes.
func (m Mount) validate() error {
	if !sandboxIDPattern.MatchString(m.SandboxID) {
		return fmt.Errorf("workspace: %q is not a usable sandbox id", m.SandboxID)
	}
	if !m.Access.valid() {
		return fmt.Errorf("workspace: %q is not a workspace access mode (want %q or %q)",
			m.Access, ReadWrite, ReadOnly)
	}
	if m.Destination != MountDestination {
		return fmt.Errorf("workspace: a workspace mounts at %s, not %q", MountDestination, m.Destination)
	}
	if !filepath.IsAbs(m.Source) {
		return fmt.Errorf("workspace: the mount source %q must be absolute", m.Source)
	}
	if clean := filepath.Clean(m.Source); clean != m.Source || clean == string(filepath.Separator) {
		return fmt.Errorf("workspace: the mount source %q must be a clean path other than /", m.Source)
	}
	return nil
}

// Mount returns the mount of a sandbox's workspace.
//
// The source comes from the ledger, and the directory is checked before the
// mount is handed out: an engine that is told to bind a path which is not there
// creates the directory as root and mounts something the workspace never
// recorded, which is worse than failing the command.
func (p *Provisioner) Mount(sandboxID string, access Access) (Mount, error) {
	if !sandboxIDPattern.MatchString(sandboxID) {
		return Mount{}, fmt.Errorf("workspace: %q is not a usable sandbox id", sandboxID)
	}
	if !access.valid() {
		return Mount{}, fmt.Errorf("workspace: %q is not a workspace access mode (want %q or %q)",
			access, ReadWrite, ReadOnly)
	}
	p.mu.Lock()
	entry, ok := p.ledger.lookup(sandboxID)
	p.mu.Unlock()
	if !ok {
		return Mount{}, fmt.Errorf("%w: %s", ErrUnprovisioned, sandboxID)
	}
	mount := Mount{
		SandboxID:   sandboxID,
		Source:      entry.Path,
		Destination: MountDestination,
		Access:      access,
	}
	if err := mount.validate(); err != nil {
		return Mount{}, err
	}
	if err := p.checkMountSource(entry.Path); err != nil {
		return Mount{}, err
	}
	return mount, nil
}

// checkMountSource refuses a host path that is not this volume's workspace
// directory for the sandbox: outside the volume, the volume itself, or a
// directory that is gone or has been replaced by something else.
func (p *Provisioner) checkMountSource(path string) error {
	if path == p.root || !isInside(p.root, path) {
		return fmt.Errorf("workspace: %s is not a workspace under the volume %s", path, p.root)
	}
	// Lstat, not Stat: a symlink swapped in for the directory would make the
	// container write somewhere else entirely while every recorded path still
	// looked right.
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrWorkspaceMissing, path)
		}
		return fmt.Errorf("workspace: cannot inspect %s: %w", path, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("workspace: %s is not a directory", path)
	}
	return nil
}
