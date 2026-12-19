package main

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// digestOf returns the lowercase hex SHA-256 of data.
func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// importArgsFor renders the four trailing arguments of an import command.
func importArgsFor(target, staging string, data []byte) []string {
	return []string{target, staging, digestOf(data), strconv.Itoa(len(data))}
}

// exists reports whether a workspace path is present, without following a
// final symbolic link.
func exists(t *testing.T, workspace, rel string) bool {
	t.Helper()
	_, err := os.Lstat(filepath.Join(workspace, filepath.FromSlash(rel)))
	if err == nil {
		return true
	}
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	t.Fatalf("Lstat %s: %v", rel, err)
	return false
}

func TestImportFilePublishesAfterVerification(t *testing.T) {
	workspace, _ := newWorkspace(t)
	payload := []byte("hello from the staged upload\n")
	args := append([]string{"import-file"}, importArgsFor("imports/one/file.txt", "imports/one/.execnook-import-abc.tmp", payload)...)
	code, _, stderr := runHelper(t, workspace, string(payload), args...)
	if code != exitOK {
		t.Fatalf("import-file exit %d stderr %q", code, stderr)
	}
	data, err := os.ReadFile(filepath.Join(workspace, "imports", "one", "file.txt"))
	if err != nil || string(data) != string(payload) {
		t.Fatalf("published file = %q err=%v", data, err)
	}
	if exists(t, workspace, "imports/one/.execnook-import-abc.tmp") {
		t.Error("staging file was left behind after publish")
	}
	info, err := os.Stat(filepath.Join(workspace, "imports", "one", "file.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Errorf("published file mode = %o, want 644", info.Mode().Perm())
	}

	// Replacing an existing regular file is atomic: the old content is gone
	// and the new bytes are in place with no staging name left.
	replacement := []byte("replacement bytes")
	args = append([]string{"import-file"}, importArgsFor("imports/one/file.txt", "imports/one/.execnook-import-def.tmp", replacement)...)
	if code, _, stderr := runHelper(t, workspace, string(replacement), args...); code != exitOK {
		t.Fatalf("replace import-file exit %d stderr %q", code, stderr)
	}
	if data, err := os.ReadFile(filepath.Join(workspace, "imports", "one", "file.txt")); err != nil || string(data) != string(replacement) {
		t.Fatalf("replaced file = %q err=%v", data, err)
	}
	if exists(t, workspace, "imports/one/.execnook-import-def.tmp") {
		t.Error("staging file was left behind after replace")
	}
}

func TestImportFileRejectsMismatchAndLeavesTargetUntouched(t *testing.T) {
	workspace, _ := newWorkspace(t)
	target := filepath.Join(workspace, "keep.txt")
	if err := os.WriteFile(target, []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name    string
		target  string
		staging string
		payload string
		digest  string
		size    int64
	}{
		{"wrong digest", "keep.txt", ".execnook-import-a.tmp", "new bytes", digestOf([]byte("other bytes")), int64(len("new bytes"))},
		{"short stream", "keep.txt", ".execnook-import-b.tmp", "short", digestOf([]byte("short")), 100},
		{"long stream", "keep.txt", ".execnook-import-c.tmp", "longer than declared", digestOf([]byte("longer than declared")), 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, _, stderr := runHelper(t, workspace, tc.payload, "import-file", tc.target, tc.staging, tc.digest, strconv.FormatInt(tc.size, 10))
			if code != exitMismatch {
				t.Fatalf("exit %d stderr %q, want %d", code, stderr, exitMismatch)
			}
			if !strings.Contains(stderr, "content mismatch") {
				t.Errorf("stderr = %q, want the content mismatch class", stderr)
			}
			if data, err := os.ReadFile(target); err != nil || string(data) != "keep me" {
				t.Errorf("existing target changed to %q err=%v", data, err)
			}
			if exists(t, workspace, tc.staging) {
				t.Errorf("staging path %s was left behind", tc.staging)
			}
		})
	}

	// A mismatching first import must not leave the target or the parents the
	// attempt created behind either.
	payload := []byte("partial")
	code, _, _ := runHelper(t, workspace, string(payload), "import-file", "fresh/sub/new.txt", "fresh/sub/.execnook-import-x.tmp", digestOf([]byte("wrong")), strconv.Itoa(len(payload)))
	if code != exitMismatch {
		t.Fatalf("first import mismatch exit %d, want %d", code, exitMismatch)
	}
	if exists(t, workspace, "fresh") {
		t.Error("failed import left its created parent directories behind")
	}
}

func TestImportFileConflicts(t *testing.T) {
	workspace, _ := newWorkspace(t)
	if err := os.MkdirAll(filepath.Join(workspace, "taken", "inner.txt"), 0o755); err != nil {
		t.Fatal(err)
	}
	payload := []byte("data")
	code, _, stderr := runHelper(t, workspace, string(payload),
		"import-file", "taken", ".execnook-import-1.tmp", digestOf(payload), strconv.Itoa(len(payload)))
	if code != exitConflict {
		t.Fatalf("import over a directory: exit %d stderr %q, want %d", code, stderr, exitConflict)
	}
	if !exists(t, workspace, "taken/inner.txt") {
		t.Error("conflicting import changed the existing directory")
	}
	if exists(t, workspace, ".execnook-import-1.tmp") {
		t.Error("conflicting import created a staging file")
	}

	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("untouched"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(workspace, "link.txt")); err != nil {
		t.Skipf("symbolic links unavailable: %v", err)
	}
	code, _, stderr = runHelper(t, workspace, string(payload),
		"import-file", "link.txt", ".execnook-import-2.tmp", digestOf(payload), strconv.Itoa(len(payload)))
	if code != exitConflict {
		t.Fatalf("import over a symbolic link: exit %d stderr %q, want %d", code, stderr, exitConflict)
	}
	if data, _ := os.ReadFile(outside); string(data) != "untouched" {
		t.Errorf("import through a symlink changed its target to %q", data)
	}

	if err := os.MkdirAll(filepath.Join(workspace, "real-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real-dir", filepath.Join(workspace, "linked-dir")); err != nil {
		t.Skipf("symbolic links unavailable: %v", err)
	}
	code, _, _ = runHelper(t, workspace, string(payload),
		"import-file", "linked-dir/new.txt", "linked-dir/.execnook-import-3.tmp", digestOf(payload), strconv.Itoa(len(payload)))
	if code != exitInvalidPath {
		t.Fatalf("import through a symlinked directory: exit %d, want %d", code, exitInvalidPath)
	}
	if exists(t, workspace, "real-dir/new.txt") {
		t.Error("import through a symlinked directory wrote inside it")
	}

	// An existing staging path is a conflict, not an overwrite.
	if err := os.WriteFile(filepath.Join(workspace, "occupied.tmp"), []byte("occupied"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, _, _ = runHelper(t, workspace, string(payload),
		"import-file", "out.txt", "occupied.tmp", digestOf(payload), strconv.Itoa(len(payload)))
	if code != exitConflict {
		t.Fatalf("occupied staging path: exit %d, want %d", code, exitConflict)
	}
	if data, _ := os.ReadFile(filepath.Join(workspace, "occupied.tmp")); string(data) != "occupied" {
		t.Errorf("occupied staging file changed to %q", data)
	}
}

func TestImportCommandLineValidation(t *testing.T) {
	workspace, _ := newWorkspace(t)
	digest := digestOf([]byte("x"))
	bad := [][]string{
		{"import-file", "a.txt"},
		{"import-file", "a.txt", "a.tmp", digest},
		{"import-file", "a.txt", "a.tmp", digest, "1", "extra"},
		{"import-file", "same.txt", "same.txt", digest, "1"},
		{"import-file", "a.txt", "a.tmp", strings.ToUpper(digest), "1"},
		{"import-file", "a.txt", "a.tmp", "abc", "1"},
		{"import-file", "a.txt", "a.tmp", digest, "-1"},
		{"import-file", "a.txt", "a.tmp", digest, "x"},
		{"import-archive", "dir", "dir", digest, "0"},
		{"discard", "a", "b"},
	}
	for _, args := range bad {
		code, _, stderr := runHelper(t, workspace, "", args...)
		if code != exitUsage {
			t.Errorf("%v: exit %d stderr %q, want %d", args, code, stderr, exitUsage)
		}
	}
	invalidPaths := [][]string{
		{"import-file", "../escape", "a.tmp", digest, "1"},
		{"import-file", "a.txt", "..", digest, "1"},
		{"discard", "."},
		{"discard", "../escape"},
	}
	for _, args := range invalidPaths {
		code, _, stderr := runHelper(t, workspace, "", args...)
		if code != exitInvalidPath {
			t.Errorf("%v: exit %d stderr %q, want %d", args, code, stderr, exitInvalidPath)
		}
	}
	if entries, err := os.ReadDir(workspace); err != nil || len(entries) != 0 {
		t.Errorf("rejected command lines wrote into the workspace: %v %v", entries, err)
	}
}

func TestImportArchivePublishesNewDirectory(t *testing.T) {
	workspace, _ := newWorkspace(t)
	archive := buildTar(t,
		tarEntry{name: ".", typeflag: tar.TypeDir},
		tarEntry{name: "main.go", body: "package main\n"},
		tarEntry{name: "sub/", typeflag: tar.TypeDir},
		tarEntry{name: "sub/data.txt", body: "values"},
	)
	args := append([]string{"import-archive"}, importArgsFor("imports/pkg", "imports/.execnook-import-dir.d", archive)...)
	code, _, stderr := runHelper(t, workspace, string(archive), args...)
	if code != exitOK {
		t.Fatalf("import-archive exit %d stderr %q", code, stderr)
	}
	if data, err := os.ReadFile(filepath.Join(workspace, "imports", "pkg", "main.go")); err != nil || string(data) != "package main\n" {
		t.Fatalf("published main.go = %q err=%v", data, err)
	}
	if data, err := os.ReadFile(filepath.Join(workspace, "imports", "pkg", "sub", "data.txt")); err != nil || string(data) != "values" {
		t.Fatalf("published data.txt = %q err=%v", data, err)
	}
	if exists(t, workspace, "imports/.execnook-import-dir.d") {
		t.Error("staging directory was left behind after publish")
	}
	if !exists(t, workspace, "imports") {
		t.Error("the published directory lost its parent")
	}

	// The same command can publish at the workspace root.
	rootArchive := buildTar(t, tarEntry{name: "top.txt", body: "top"})
	args = append([]string{"import-archive"}, importArgsFor("at-root", ".execnook-import-root.d", rootArchive)...)
	if code, _, stderr := runHelper(t, workspace, string(rootArchive), args...); code != exitOK {
		t.Fatalf("root-level import-archive exit %d stderr %q", code, stderr)
	}
	if data, err := os.ReadFile(filepath.Join(workspace, "at-root", "top.txt")); err != nil || string(data) != "top" {
		t.Fatalf("root-level published file = %q err=%v", data, err)
	}
}

func TestImportArchiveRejectsConflictAndMismatch(t *testing.T) {
	workspace, _ := newWorkspace(t)
	if err := os.MkdirAll(filepath.Join(workspace, "existing"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "existing", "old.txt"), []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	archive := buildTar(t, tarEntry{name: "new.txt", body: "new"})
	args := append([]string{"import-archive"}, importArgsFor("existing", ".execnook-import-e.d", archive)...)
	code, _, stderr := runHelper(t, workspace, string(archive), args...)
	if code != exitConflict {
		t.Fatalf("import over an existing directory: exit %d stderr %q, want %d", code, stderr, exitConflict)
	}
	if data, err := os.ReadFile(filepath.Join(workspace, "existing", "old.txt")); err != nil || string(data) != "old" {
		t.Fatalf("existing directory changed: %q err=%v", data, err)
	}
	if exists(t, workspace, ".execnook-import-e.d") {
		t.Error("conflicting archive import left its staging directory behind")
	}

	// An existing file is a conflict as well.
	if err := os.WriteFile(filepath.Join(workspace, "existing-file"), []byte("file"), 0o644); err != nil {
		t.Fatal(err)
	}
	args = append([]string{"import-archive"}, importArgsFor("existing-file", ".execnook-import-f.d", archive)...)
	if code, _, _ := runHelper(t, workspace, string(archive), args...); code != exitConflict {
		t.Fatalf("import over an existing file: exit %d, want %d", code, exitConflict)
	}
	if data, _ := os.ReadFile(filepath.Join(workspace, "existing-file")); string(data) != "file" {
		t.Errorf("existing file changed to %q", data)
	}

	// Digest mismatch: the unpacked staging tree is removed and target absent.
	args = []string{"import-archive", "fresh/nested/pkg", "fresh/nested/.execnook-import-g.d", digestOf([]byte("other")), strconv.Itoa(len(archive))}
	code, _, stderr = runHelper(t, workspace, string(archive), args...)
	if code != exitMismatch {
		t.Fatalf("archive digest mismatch: exit %d stderr %q, want %d", code, stderr, exitMismatch)
	}
	if exists(t, workspace, "fresh") {
		t.Error("mismatching archive import left target or created parents behind")
	}

	// Size mismatch with matching digest of the bytes that arrived.
	truncated := archive[:len(archive)-10]
	args = []string{"import-archive", "short", ".execnook-import-h.d", digestOf(truncated), strconv.Itoa(len(archive))}
	if code, _, _ := runHelper(t, workspace, string(truncated), args...); code == exitOK {
		t.Fatal("import-archive accepted a short stream")
	}
	if exists(t, workspace, "short") || exists(t, workspace, ".execnook-import-h.d") {
		t.Error("short archive import left a target or staging directory behind")
	}
}

func TestImportArchiveRejectsUnsafeEntries(t *testing.T) {
	workspace, _ := newWorkspace(t)
	linkArchive := buildTar(t,
		tarEntry{name: "good.txt", body: "good"},
		tarEntry{name: "escape", typeflag: 2, linkname: "/etc/passwd"},
	)
	args := append([]string{"import-archive"}, importArgsFor("pkg", ".execnook-import-i.d", linkArchive)...)
	code, _, stderr := runHelper(t, workspace, string(linkArchive), args...)
	if code != exitUnsupported {
		t.Fatalf("symlink archive exit %d stderr %q, want %d", code, stderr, exitUnsupported)
	}
	if exists(t, workspace, "pkg") || exists(t, workspace, ".execnook-import-i.d") {
		t.Error("rejected archive import left a target or staging directory behind")
	}

	escapeArchive := buildTar(t, tarEntry{name: "../outside.txt", body: "escape"})
	args = append([]string{"import-archive"}, importArgsFor("pkg2", ".execnook-import-j.d", escapeArchive)...)
	code, _, stderr = runHelper(t, workspace, string(escapeArchive), args...)
	if code != exitInvalidPath {
		t.Fatalf("traversal archive exit %d stderr %q, want %d", code, stderr, exitInvalidPath)
	}
	if exists(t, workspace, "pkg2") || exists(t, workspace, ".execnook-import-j.d") {
		t.Error("traversal archive import left a target or staging directory behind")
	}
}

func TestDiscardStagingPathIsIdempotent(t *testing.T) {
	workspace, _ := newWorkspace(t)
	if err := os.MkdirAll(filepath.Join(workspace, "imports", ".execnook-import-x.d", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "imports", ".execnook-import-x.d", "sub", "a.txt"), []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := runHelper(t, workspace, "", "discard", "imports/.execnook-import-x.d"); code != exitOK {
		t.Fatalf("discard directory: exit %d stderr %q", code, stderr)
	}
	if exists(t, workspace, "imports/.execnook-import-x.d") {
		t.Error("discard left the staging directory behind")
	}
	if !exists(t, workspace, "imports") {
		t.Error("discard removed the parent directory that was not staging")
	}
	if code, _, stderr := runHelper(t, workspace, "", "discard", "imports/.execnook-import-x.d"); code != exitOK {
		t.Fatalf("repeated discard: exit %d stderr %q, want success", code, stderr)
	}

	if err := os.WriteFile(filepath.Join(workspace, "stray.tmp"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := runHelper(t, workspace, "", "discard", "stray.tmp"); code != exitOK {
		t.Fatalf("discard file: exit %d stderr %q", code, stderr)
	}
	if exists(t, workspace, "stray.tmp") {
		t.Error("discard left the staging file behind")
	}
}

func TestImportErrorsMapToExitCodes(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want int
	}{
		{ErrContentMismatch, exitMismatch},
		{ErrPathExists, exitConflict},
		{ErrResourceExceeded, exitResource},
	} {
		if got := exitCode(tc.err); got != tc.want {
			t.Errorf("exitCode(%v) = %d, want %d", tc.err, got, tc.want)
		}
	}
}
