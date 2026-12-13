package workspace

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The mount half of the workspace model: what the worker hands a container, and
// why it is not allowed to be anything else.

func TestMountRendersTheFixedWorkspaceBind(t *testing.T) {
	runner := &fakeRunner{}
	p, _ := testProvisioner(t, runner)
	alloc, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}

	mount, err := p.Mount("sbx-1", ReadWrite)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	if mount.Source != alloc.Path {
		t.Fatalf("the mount source is %q, want the recorded workspace %q", mount.Source, alloc.Path)
	}
	if mount.Destination != MountDestination || MountDestination != "/workspace" {
		t.Fatalf("the mount destination is %q, want /workspace", mount.Destination)
	}
	if mount.ReadOnly() {
		t.Fatal("a read-write mount reports read-only")
	}
	bind, err := mount.Bind()
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if want := alloc.Path + ":/workspace:rw"; bind != want {
		t.Fatalf("Bind() = %q, want %q", bind, want)
	}

	// The export form is the same directory with no write access, which is what
	// keeps an export from changing the files it publishes.
	reading, err := p.Mount("sbx-1", ReadOnly)
	if err != nil {
		t.Fatalf("Mount read-only: %v", err)
	}
	if !reading.ReadOnly() {
		t.Fatal("a read-only mount reports read-write")
	}
	roBind, err := reading.Bind()
	if err != nil {
		t.Fatalf("Bind read-only: %v", err)
	}
	if want := alloc.Path + ":/workspace:ro"; roBind != want {
		t.Fatalf("Bind() = %q, want %q", roBind, want)
	}
}

func TestMountRefusesWhatItCannotMount(t *testing.T) {
	runner := &fakeRunner{}
	p, _ := testProvisioner(t, runner)
	alloc, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}

	if _, err := p.Mount("never-asked", ReadWrite); !errors.Is(err, ErrUnprovisioned) {
		t.Fatalf("Mount of an unknown sandbox = %v, want ErrUnprovisioned", err)
	}
	if _, err := p.Mount("a/b", ReadWrite); err == nil {
		t.Fatal("Mount accepted a path separator in the sandbox id")
	}
	if _, err := p.Mount("sbx-1", "append"); err == nil {
		t.Fatalf("Mount accepted the access mode %q", "append")
	}
	// A mount is only ever the profile's destination. A caller that could name
	// another path would give a command a second writable location.
	bad := Mount{SandboxID: "sbx-1", Source: alloc.Path, Destination: "/tmp", Access: ReadWrite}
	if err := bad.validate(); err == nil {
		t.Fatal("a mount outside /workspace was accepted")
	}
	relative := Mount{SandboxID: "sbx-1", Source: "workspaces/sbx-1", Destination: MountDestination, Access: ReadWrite}
	if err := relative.validate(); err == nil {
		t.Fatal("a relative mount source was accepted")
	}
}

func TestMountRefusesAWorkspaceThatIsNotADirectory(t *testing.T) {
	runner := &fakeRunner{}
	p, _ := testProvisioner(t, runner)
	alloc, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}

	if err := os.RemoveAll(alloc.Path); err != nil {
		t.Fatalf("cannot remove the workspace: %v", err)
	}
	if _, err := p.Mount("sbx-1", ReadWrite); !errors.Is(err, ErrWorkspaceMissing) {
		t.Fatalf("Mount of a removed workspace = %v, want ErrWorkspaceMissing", err)
	}

	// A symlink standing in for the directory would make the container write to
	// whatever it points at while the ledger still recorded the right path.
	elsewhere := t.TempDir()
	if err := os.Symlink(elsewhere, alloc.Path); err != nil {
		t.Fatalf("cannot create the symlink: %v", err)
	}
	if _, err := p.Mount("sbx-1", ReadWrite); err == nil {
		t.Fatal("Mount accepted a symlink as the workspace")
	} else if !strings.Contains(err.Error(), "not a directory") {
		t.Fatalf("Mount rejected the symlink with %v, want a refusal that names the replacement", err)
	}
}

// The mount table is the node's own view, so the parser is exercised on the
// field shapes the kernel actually writes rather than on a live table.
func TestParseMountInfoFindsEveryReference(t *testing.T) {
	const workspacePath = "/srv/execnook-workspaces/sbx-1"
	table := strings.Join([]string{
		`23 1 0:21 / / rw,relatime - ext4 /dev/vda1 rw`,
		`74 23 0:31 / /srv/execnook-workspaces rw,relatime - xfs /dev/loop0 rw`,
		// A bind of the workspace itself, which is what an operator or an
		// unfinished import leaves behind. Its root is relative to the volume's
		// own mount, not to "/".
		`91 23 0:31 /sbx-1 /tmp/staging rw,relatime - xfs /dev/loop0 rw`,
		// A mount inside the workspace.
		`92 23 0:31 /sbx-1/data /srv/execnook-workspaces/sbx-1/data rw - xfs /dev/loop0 rw`,
		// A directory whose name only shares the prefix.
		`93 23 0:31 /sbx-10 /tmp/other rw - xfs /dev/loop0 rw`,
		// The same root on another filesystem: a name match is not a reference.
		`94 23 0:41 /sbx-1 /tmp/decoy rw - xfs /dev/loop1 rw`,
	}, "\n") + "\n"

	refs, err := parseMountInfo(table, workspacePath)
	if err != nil {
		t.Fatalf("parseMountInfo: %v", err)
	}
	want := map[string]string{
		"/tmp/staging":                        "/sbx-1",
		"/srv/execnook-workspaces/sbx-1/data": "/sbx-1/data",
	}
	seen := map[string]bool{}
	for _, ref := range refs {
		root, ok := want[ref.MountPoint]
		if !ok {
			t.Fatalf("the table reported %v, which does not reference the workspace", ref)
		}
		if ref.Root != root {
			t.Fatalf("the mount at %s has root %q, want %q", ref.MountPoint, ref.Root, root)
		}
		seen[ref.MountPoint] = true
	}
	if len(seen) != len(want) {
		t.Fatalf("the table reported %d references, want %d: %v", len(seen), len(want), refs)
	}
}

func TestParseMountInfoWhenNothingReferencesTheWorkspace(t *testing.T) {
	table := strings.Join([]string{
		`23 1 0:21 / / rw,relatime - ext4 /dev/vda1 rw`,
		`74 23 0:31 / /srv/execnook-workspaces rw,relatime - xfs /dev/loop0 rw`,
	}, "\n")
	refs, err := parseMountInfo(table, "/srv/execnook-workspaces/sbx-2")
	if err != nil {
		t.Fatalf("parseMountInfo: %v", err)
	}
	if len(refs) != 0 {
		t.Fatalf("an unmounted workspace was reported as %v", refs)
	}
}

func TestParseMountInfoDecodesEscapedNames(t *testing.T) {
	// The kernel escapes a space in a mount point as \040, so a probe that read
	// the raw field would miss exactly the directories whose names are unusual.
	table := "23 1 0:21 / / rw - ext4 /dev/vda1 rw\n" +
		"74 23 0:31 / /srv/execnook-workspaces rw - xfs /dev/loop0 rw\n" +
		"91 23 0:31 /sbx\\040one /tmp/stage\\040one rw - xfs /dev/loop0 rw\n"
	refs, err := parseMountInfo(table, "/srv/execnook-workspaces/sbx one")
	if err != nil {
		t.Fatalf("parseMountInfo: %v", err)
	}
	if len(refs) != 1 || refs[0].MountPoint != "/tmp/stage one" || refs[0].Root != "/sbx one" {
		t.Fatalf("the escaped fields decoded to %v", refs)
	}
}

func TestParseMountInfoRejectsWhatItCannotRead(t *testing.T) {
	if _, err := parseMountInfo("23 1 0:21 / /\n", "/srv/x"); err == nil {
		t.Fatal("a truncated mount table was accepted")
	}
	if _, err := parseMountInfo("23 1 0:21 / / rw - ext4 /dev/vda1 rw\n", "relative/path"); err == nil {
		t.Fatal("a relative path was accepted")
	}
}

func TestProcMountsReadsItsConfiguredTable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mountinfo")
	workspacePath := filepath.Join(dir, "sbx-7")
	table := "23 1 0:21 / / rw - ext4 /dev/vda1 rw\n" +
		"74 23 0:31 / " + dir + " rw - xfs /dev/loop0 rw\n" +
		"91 23 0:31 /sbx-7 /tmp/stage rw - xfs /dev/loop0 rw\n"
	if err := os.WriteFile(path, []byte(table), 0o600); err != nil {
		t.Fatalf("cannot write the table: %v", err)
	}

	refs, err := ProcMounts{File: path}.References(workspacePath)
	if err != nil {
		t.Fatalf("References: %v", err)
	}
	if len(refs) != 1 || refs[0].MountPoint != "/tmp/stage" {
		t.Fatalf("References reported %v, want the bind of the workspace", refs)
	}
	if _, err := (ProcMounts{File: filepath.Join(dir, "absent")}).References(workspacePath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a missing mount table = %v, want a not-exist error", err)
	}
}
