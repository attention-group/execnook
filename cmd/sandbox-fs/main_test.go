package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// newWorkspace returns a temporary workspace directory and the os.Root the
// helper works through.
func newWorkspace(t *testing.T) (string, *os.Root) {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("OpenRoot: %v", err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return dir, root
}

// runHelper runs one command against a workspace directory and captures the
// exit code and both streams.
func runHelper(t *testing.T, workspace string, stdin string, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := runAt(workspace, args, strings.NewReader(stdin), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestCleanRelativePath(t *testing.T) {
	valid := map[string]string{
		"a.txt":            "a.txt",
		"dir/file.txt":     "dir/file.txt",
		"./dir/file.txt":   "dir/file.txt",
		"dir/./file.txt":   "dir/file.txt",
		"a b/c-d_e.tar.gz": "a b/c-d_e.tar.gz",
		"深/层/文件.txt":       "深/层/文件.txt",
	}
	for input, want := range valid {
		got, err := cleanRequestPath(input)
		if err != nil {
			t.Errorf("cleanRequestPath(%q) = %v, want %q", input, err, want)
			continue
		}
		if got != want {
			t.Errorf("cleanRequestPath(%q) = %q, want %q", input, got, want)
		}
	}

	invalid := []string{
		"",
		".",
		"/",
		"/etc/passwd",
		"..",
		"../escape",
		"a/../../escape",
		"a/..",
		"a/",
		"a//b",
		`a\b`,
		"a\x00b",
		"a\nb",
		strings.Repeat("a", maxComponentBytes+1),
		strings.Repeat("abcd/", 300) + "file",
	}
	for _, input := range invalid {
		if _, err := cleanRequestPath(input); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("cleanRequestPath(%q) = %v, want ErrInvalidPath", input, err)
		}
	}
}

func TestRunUsage(t *testing.T) {
	workspace, _ := newWorkspace(t)
	code, _, stderr := runHelper(t, workspace, "")
	if code != exitUsage {
		t.Fatalf("no arguments: exit %d, want %d (%s)", code, exitUsage, stderr)
	}
	code, _, stderr = runHelper(t, workspace, "", "frobnicate", "x")
	if code != exitUsage {
		t.Fatalf("unknown command: exit %d, want %d (%s)", code, exitUsage, stderr)
	}
	code, _, stderr = runHelper(t, workspace, "", "read")
	if code != exitUsage {
		t.Fatalf("missing path: exit %d, want %d (%s)", code, exitUsage, stderr)
	}
	code, stdout, _ := runHelper(t, workspace, "", "--help")
	if code != exitOK || !strings.Contains(stdout, "sandbox-fs read") {
		t.Fatalf("help: exit %d stdout %q", code, stdout)
	}
}

func TestReadWorkspaceFile(t *testing.T) {
	workspace, _ := newWorkspace(t)
	if err := os.MkdirAll(filepath.Join(workspace, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "dir", "hello.txt"), []byte("hello workspace\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	code, stdout, stderr := runHelper(t, workspace, "", "read", "dir/hello.txt")
	if code != exitOK || stdout != "hello workspace\n" {
		t.Fatalf("read: exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	if stderr != "" {
		t.Errorf("read wrote diagnostics on success: %q", stderr)
	}

	if code, _, _ := runHelper(t, workspace, "", "read", "missing.txt"); code != exitNotFound {
		t.Errorf("read missing: exit %d, want %d", code, exitNotFound)
	}
	if code, _, _ := runHelper(t, workspace, "", "read", "dir"); code != exitUnsupported {
		t.Errorf("read directory: exit %d, want %d", code, exitUnsupported)
	}
	if code, _, _ := runHelper(t, workspace, "", "read", "../outside"); code != exitInvalidPath {
		t.Errorf("read traversal: exit %d, want %d", code, exitInvalidPath)
	}
}

func TestReadRejectsSymbolicLinks(t *testing.T) {
	workspace, _ := newWorkspace(t)
	if err := os.WriteFile(filepath.Join(workspace, "real.txt"), []byte("real"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real.txt", filepath.Join(workspace, "link.txt")); err != nil {
		t.Skipf("symbolic links unavailable: %v", err)
	}
	// A link that never leaves the workspace must still be refused: the
	// helper checks each component instead of trusting the target.
	if err := os.MkdirAll(filepath.Join(workspace, "real-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "real-dir", "inner.txt"), []byte("inner"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real-dir", filepath.Join(workspace, "linked-dir")); err != nil {
		t.Fatal(err)
	}

	if code, stdout, stderr := runHelper(t, workspace, "", "read", "link.txt"); code != exitInvalidPath {
		t.Errorf("read a symlinked file: exit %d stdout %q stderr %q, want %d", code, stdout, stderr, exitInvalidPath)
	}
	if code, stdout, stderr := runHelper(t, workspace, "", "read", "linked-dir/inner.txt"); code != exitInvalidPath {
		t.Errorf("read through a symlinked directory: exit %d stdout %q stderr %q, want %d", code, stdout, stderr, exitInvalidPath)
	}
}

func TestWriteWorkspaceFile(t *testing.T) {
	workspace, _ := newWorkspace(t)

	code, _, stderr := runHelper(t, workspace, "payload-1", "write", "imports/one/file.txt")
	if code != exitOK {
		t.Fatalf("write new file: exit %d stderr %q", code, stderr)
	}
	data, err := os.ReadFile(filepath.Join(workspace, "imports", "one", "file.txt"))
	if err != nil || string(data) != "payload-1" {
		t.Fatalf("written file = %q err=%v, want payload-1", data, err)
	}
	info, err := os.Stat(filepath.Join(workspace, "imports", "one", "file.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o644 {
		t.Errorf("written file mode = %o, want 644", mode)
	}

	if code, _, stderr := runHelper(t, workspace, "payload-2", "write", "imports/one/file.txt"); code != exitOK {
		t.Fatalf("overwrite file: exit %d stderr %q", code, stderr)
	}
	if data, _ := os.ReadFile(filepath.Join(workspace, "imports", "one", "file.txt")); string(data) != "payload-2" {
		t.Errorf("overwritten file = %q, want payload-2", data)
	}

	if code, _, _ := runHelper(t, workspace, "x", "write", "imports"); code != exitUnsupported {
		t.Errorf("write onto a directory: exit %d, want %d", code, exitUnsupported)
	}
	if code, _, _ := runHelper(t, workspace, "x", "write", "."); code != exitInvalidPath {
		t.Errorf("write to the workspace root: exit %d, want %d", code, exitInvalidPath)
	}
	if code, _, _ := runHelper(t, workspace, "x", "write", "../escape.txt"); code != exitInvalidPath {
		t.Errorf("write outside the workspace: exit %d, want %d", code, exitInvalidPath)
	}
}

func TestWriteRejectsSymbolicLinks(t *testing.T) {
	workspace, _ := newWorkspace(t)
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("untouched"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(workspace, "link.txt")); err != nil {
		t.Skipf("symbolic links unavailable: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(workspace, "real-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real-dir", filepath.Join(workspace, "linked-dir")); err != nil {
		t.Fatal(err)
	}

	if code, _, _ := runHelper(t, workspace, "overwritten", "write", "link.txt"); code != exitInvalidPath {
		t.Errorf("write through a symlinked file: exit %d, want %d", code, exitInvalidPath)
	}
	if data, _ := os.ReadFile(outside); string(data) != "untouched" {
		t.Fatalf("write through a symlink changed the target to %q", data)
	}
	if code, _, _ := runHelper(t, workspace, "x", "write", "linked-dir/new.txt"); code != exitInvalidPath {
		t.Errorf("write through a symlinked directory: exit %d, want %d", code, exitInvalidPath)
	}
	if _, err := os.Lstat(filepath.Join(workspace, "real-dir", "new.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("write through a symlinked directory created a file: %v", err)
	}
}

func TestExitCodeClassification(t *testing.T) {
	cases := []struct {
		err  error
		want int
	}{
		{nil, exitOK},
		{ErrUsage, exitUsage},
		{ErrInvalidPath, exitInvalidPath},
		{ErrUnsafeArchivePath, exitInvalidPath},
		{ErrInvalidArchive, exitInvalidPath},
		{ErrUnsupportedEntry, exitUnsupported},
		{ErrNotRegular, exitUnsupported},
		{ErrLimitExceeded, exitLimit},
		{ErrDuplicatePath, exitConflict},
		{ErrConflict, exitConflict},
		{ErrPathExists, exitConflict},
		{ErrResourceExceeded, exitResource},
		{ErrNotFound, exitNotFound},
		{errors.New("boom"), exitIO},
	}
	for _, tc := range cases {
		if got := exitCode(tc.err); got != tc.want {
			t.Errorf("exitCode(%v) = %d, want %d", tc.err, got, tc.want)
		}
	}
}

func TestWriteErrorClassifiesResourceExhaustion(t *testing.T) {
	for _, cause := range []error{syscall.ENOSPC, syscall.EDQUOT} {
		err := writeError("write", "a.txt", &os.PathError{Op: "write", Path: "a.txt", Err: cause})
		if !errors.Is(err, ErrResourceExceeded) {
			t.Errorf("writeError(%v) = %v, want ErrResourceExceeded", cause, err)
		}
		if got := exitCode(err); got != exitResource {
			t.Errorf("exit code for %v = %d, want %d", cause, got, exitResource)
		}
	}
	other := writeError("write", "a.txt", errors.New("broken pipe"))
	if errors.Is(other, ErrResourceExceeded) || exitCode(other) != exitIO {
		t.Errorf("writeError(other) = %v (exit %d), want an I/O error", other, exitCode(other))
	}
}
