package workspace

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// MountRef is one mount that still references a workspace: either a mount point
// at or under the workspace, or a mount of the same filesystem whose root is the
// workspace or part of it, which is how a bind mount of the workspace somewhere
// else appears.
type MountRef struct {
	// MountPoint is where the mount appears.
	MountPoint string
	// Root is the part of the filesystem the mount exposes, as the kernel
	// reports it: relative to the filesystem's own mount, not to "/".
	Root string
}

// String renders a reference for a refusal message.
func (m MountRef) String() string {
	return m.MountPoint + " (filesystem root " + m.Root + ")"
}

// MountProbe reports the mounts that still reference a path. The reclaimer asks
// before it deletes anything: a directory that is still mounted is not free to
// remove, and removing the files underneath a mount leaves the mount pointing at
// a held-open inode instead of freeing the space.
type MountProbe interface {
	References(path string) ([]MountRef, error)
}

// ProcMounts reads the node's mount table from /proc/self/mountinfo.
//
// It reports the mounts visible in this process's namespace. A container's
// workspace bind is created in the container's own namespace and disappears with
// the container, so it never appears here — that is why the reclaimer confirms
// the container exit first and consults this table second. What this table does
// catch is a node-level mount an operator or an import path made, which the
// container check cannot see.
type ProcMounts struct {
	// File is the mount info to read; empty means /proc/self/mountinfo.
	File string
}

// defaultMountInfo is where Linux publishes the process's mount table.
const defaultMountInfo = "/proc/self/mountinfo"

// References reports the mounts that reference path.
func (p ProcMounts) References(target string) ([]MountRef, error) {
	file := p.File
	if file == "" {
		file = defaultMountInfo
	}
	payload, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("workspace: cannot read the mount table %s: %w", file, err)
	}
	refs, err := parseMountInfo(string(payload), target)
	if err != nil {
		return nil, fmt.Errorf("workspace: cannot read the mount table %s: %w", file, err)
	}
	return refs, nil
}

// mountEntry is one line of a mount info file, reduced to what decides whether a
// workspace is still mounted.
type mountEntry struct {
	// device is the major:minor of the mounted filesystem. Two mounts of the
	// same directory share it; a directory that only has the same name on
	// another filesystem does not.
	device string
	// root is the path inside the filesystem the mount exposes.
	root string
	// point is where the mount appears.
	point string
}

// parseMountInfo finds the mounts that reference target in the contents of a
// mount info file.
//
// A line is space separated fields; the fifth is the mount point and the fourth
// is the root of the mount, both escaped with octal sequences for space, tab,
// newline and backslash. The third field names the mounted filesystem.
//
// The root is relative to that filesystem's own mount, so a bind of
// /srv/workspaces/sbx-1 on an XFS volume mounted at /srv/workspaces reports the
// root /sbx-1. The comparison therefore works in filesystem coordinates: find
// the mount that contains target, express target inside that filesystem, and
// only then compare with the root of the other mounts of the same filesystem.
func parseMountInfo(payload, target string) ([]MountRef, error) {
	if !filepath.IsAbs(target) {
		return nil, fmt.Errorf("%q is not an absolute path", target)
	}
	clean := filepath.Clean(target)

	entries := make([]mountEntry, 0, 16)
	for number, line := range strings.Split(payload, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 6 {
			return nil, fmt.Errorf("line %d has %d fields, want at least 6", number+1, len(fields))
		}
		entries = append(entries, mountEntry{
			device: fields[2],
			root:   unescapeMountField(fields[3]),
			point:  unescapeMountField(fields[4]),
		})
	}

	holder, found := containingMount(entries, clean)
	device := ""
	inside := ""
	if found {
		device = holder.device
		if relative, err := filepath.Rel(holder.point, clean); err == nil {
			inside = path.Join(holder.root, filepath.ToSlash(relative))
		}
	}

	var refs []MountRef
	for _, entry := range entries {
		if entry.point == clean || isInside(clean, entry.point) {
			// Something is mounted on the workspace or inside it.
			refs = append(refs, MountRef{MountPoint: entry.point, Root: entry.root})
			continue
		}
		if !found || entry.device != device {
			continue
		}
		if entry.root == inside || isInside(inside, entry.root) {
			// The workspace, or part of it, is exposed by this mount.
			refs = append(refs, MountRef{MountPoint: entry.point, Root: entry.root})
		}
	}
	return refs, nil
}

// containingMount returns the mount whose point contains target, choosing the
// longest point so a workspace on its own volume is described by that volume and
// not by "/".
func containingMount(entries []mountEntry, target string) (mountEntry, bool) {
	var best mountEntry
	found := false
	for _, entry := range entries {
		if entry.point != target && !isInside(entry.point, target) {
			continue
		}
		if !found || len(entry.point) > len(best.point) {
			best = entry
			found = true
		}
	}
	return best, found
}

// unescapeMountField decodes the octal escapes the kernel writes for the
// characters that would otherwise split a mount info line.
func unescapeMountField(field string) string {
	if !strings.Contains(field, `\`) {
		return field
	}
	var out strings.Builder
	out.Grow(len(field))
	for i := 0; i < len(field); i++ {
		if field[i] == '\\' && i+3 < len(field) && isOctal(field[i+1]) && isOctal(field[i+2]) && isOctal(field[i+3]) {
			value := (field[i+1]-'0')<<6 | (field[i+2]-'0')<<3 | (field[i+3] - '0')
			out.WriteByte(value)
			i += 3
			continue
		}
		out.WriteByte(field[i])
	}
	return out.String()
}

// isOctal reports whether b is an octal digit.
func isOctal(b byte) bool { return b >= '0' && b <= '7' }
