package main

import (
	"archive/tar"
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// tarEntry describes one archive member for the tests. The zero typeflag means
// a regular file.
type tarEntry struct {
	name     string
	body     string
	typeflag byte
	linkname string
	mode     int64
	size     int64 // overrides len(body) when non-zero, to forge a size
}

// buildTar renders the entries into an uncompressed tar stream. A nil entries
// slice yields an empty archive.
func buildTar(t *testing.T, entries ...tarEntry) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := tar.NewWriter(&buffer)
	for _, entry := range entries {
		kind := entry.typeflag
		if kind == 0 {
			kind = tar.TypeReg
		}
		size := entry.size
		if size == 0 && kind == tar.TypeReg {
			size = int64(len(entry.body))
		}
		mode := entry.mode
		if mode == 0 {
			if kind == tar.TypeDir {
				mode = 0o755
			} else {
				mode = 0o644
			}
		}
		header := &tar.Header{
			Name:     entry.name,
			Typeflag: kind,
			Mode:     mode,
			Size:     size,
			Linkname: entry.linkname,
		}
		if err := writer.WriteHeader(header); err != nil {
			t.Fatalf("write header %q: %v", entry.name, err)
		}
		if kind == tar.TypeReg {
			if _, err := writer.Write([]byte(entry.body)); err != nil {
				t.Fatalf("write body %q: %v", entry.name, err)
			}
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	return buffer.Bytes()
}

func TestUnpackExtractsRegularFilesAndDirectories(t *testing.T) {
	workspace, root := newWorkspace(t)
	if err := os.WriteFile(filepath.Join(workspace, "unrelated.txt"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	archive := buildTar(t,
		tarEntry{name: "./", typeflag: tar.TypeDir},
		tarEntry{name: "src/", typeflag: tar.TypeDir},
		tarEntry{name: "src/main.go", body: "package main\n", mode: 0o777},
		tarEntry{name: "README.md", body: "readme", mode: 0o4755},
		tarEntry{name: "nested/deep/dir/", typeflag: tar.TypeDir},
		tarEntry{name: "nested/deep/dir/data.bin", body: "binary-ish", mode: 0o666},
	)

	result, err := Unpack(root, "imports/one", bytes.NewReader(archive), UnpackOptions{})
	if err != nil {
		t.Fatalf("Unpack: %v", err)
	}
	if result.Files != 3 || result.Dirs != 4 || result.Bytes != int64(len("package main\n")+len("readme")+len("binary-ish")) {
		t.Fatalf("result = %+v, want 3 files, 4 directories and the payload byte count", result)
	}

	expectations := map[string]string{
		"imports/one/src/main.go":              "package main\n",
		"imports/one/README.md":                "readme",
		"imports/one/nested/deep/dir/data.bin": "binary-ish",
		"unrelated.txt":                        "keep",
	}
	for name, want := range expectations {
		data, err := os.ReadFile(filepath.Join(workspace, filepath.FromSlash(name)))
		if err != nil || string(data) != want {
			t.Errorf("%s = %q err=%v, want %q", name, data, err, want)
		}
	}
	for _, dir := range []string{"imports/one/src", "imports/one/nested/deep/dir"} {
		info, err := os.Stat(filepath.Join(workspace, filepath.FromSlash(dir)))
		if err != nil || !info.IsDir() {
			t.Errorf("%s is not a directory: %v", dir, err)
		}
	}
	// Modes from the archive are ignored: files are 0644 without setuid bits
	// and directories are 0755, whatever the archive claimed.
	for name, want := range map[string]os.FileMode{
		"imports/one/src/main.go": 0o644,
		"imports/one/README.md":   0o644,
		"imports/one/src":         0o755,
	} {
		info, err := os.Stat(filepath.Join(workspace, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%s mode = %o, want %o", name, got, want)
		}
		if info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 {
			t.Errorf("%s kept special mode bits: %v", name, info.Mode())
		}
	}
}

func TestUnpackEmptyArchiveCreatesEmptyTarget(t *testing.T) {
	workspace, root := newWorkspace(t)
	result, err := Unpack(root, "empty-target", bytes.NewReader(buildTar(t)), UnpackOptions{})
	if err != nil {
		t.Fatalf("Unpack: %v", err)
	}
	if result != (UnpackResult{}) {
		t.Errorf("result = %+v, want zero", result)
	}
	info, err := os.Stat(filepath.Join(workspace, "empty-target"))
	if err != nil || !info.IsDir() {
		t.Fatalf("target directory was not created: %v", err)
	}
}

func TestUnpackRefusesExistingTarget(t *testing.T) {
	workspace, root := newWorkspace(t)
	if err := os.MkdirAll(filepath.Join(workspace, "taken"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "taken", "keep.txt"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := Unpack(root, "taken", bytes.NewReader(buildTar(t, tarEntry{name: "new.txt", body: "x"})), UnpackOptions{})
	if !errors.Is(err, ErrPathExists) {
		t.Fatalf("Unpack into an existing directory = %v, want ErrPathExists", err)
	}
	if data, _ := os.ReadFile(filepath.Join(workspace, "taken", "keep.txt")); string(data) != "keep" {
		t.Fatalf("existing target was modified: %q", data)
	}
	if _, err := os.Stat(filepath.Join(workspace, "taken", "new.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected unpack wrote into the existing target: %v", err)
	}
}

func TestUnpackRejectsUnsafePaths(t *testing.T) {
	cases := []struct {
		name  string
		entry tarEntry
	}{
		{"parent reference", tarEntry{name: "../escape.txt", body: "x"}},
		{"nested parent reference", tarEntry{name: "a/../../escape.txt", body: "x"}},
		{"absolute path", tarEntry{name: "/escape.txt", body: "x"}},
		{"backslash path", tarEntry{name: `a\b.txt`, body: "x"}},
		{"control character", tarEntry{name: "a\x01b.txt", body: "x"}},
		{"overlong component", tarEntry{name: strings.Repeat("a", maxComponentBytes+1), body: "x"}},
		{"file named as root", tarEntry{name: ".", body: "x"}},
		{"absolute directory", tarEntry{name: "/etc/", typeflag: tar.TypeDir}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workspace, root := newWorkspace(t)
			_, err := Unpack(root, "target", bytes.NewReader(buildTar(t, tc.entry)), UnpackOptions{})
			if !errors.Is(err, ErrUnsafeArchivePath) {
				t.Fatalf("Unpack = %v, want ErrUnsafeArchivePath", err)
			}
			if code := exitCode(err); code != exitInvalidPath {
				t.Errorf("exit code = %d, want %d", code, exitInvalidPath)
			}
			if _, err := os.Lstat(filepath.Join(workspace, "target")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("rejected archive left its target behind: %v", err)
			}
			if _, err := os.Lstat(filepath.Join(workspace, "escape.txt")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("archive escaped the target directory")
			}
		})
	}
}

func TestUnpackRejectsNonRegularEntries(t *testing.T) {
	cases := []struct {
		name  string
		entry tarEntry
	}{
		{"symbolic link", tarEntry{name: "link", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}},
		{"relative symbolic link", tarEntry{name: "a/link", typeflag: tar.TypeSymlink, linkname: "../secret"}},
		{"hard link", tarEntry{name: "hard", typeflag: tar.TypeLink, linkname: "good.txt"}},
		{"character device", tarEntry{name: "char", typeflag: tar.TypeChar}},
		{"block device", tarEntry{name: "block", typeflag: tar.TypeBlock}},
		{"fifo", tarEntry{name: "pipe", typeflag: tar.TypeFifo}},
		{"unknown type", tarEntry{name: "weird", typeflag: 'Z'}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workspace, root := newWorkspace(t)
			// A valid file before the rejected entry proves the partial
			// extraction is discarded as a whole.
			archive := buildTar(t, tarEntry{name: "good.txt", body: "good"}, tc.entry)
			_, err := Unpack(root, "target", bytes.NewReader(archive), UnpackOptions{})
			if !errors.Is(err, ErrUnsupportedEntry) {
				t.Fatalf("Unpack = %v, want ErrUnsupportedEntry", err)
			}
			if code := exitCode(err); code != exitUnsupported {
				t.Errorf("exit code = %d, want %d", code, exitUnsupported)
			}
			if _, err := os.Lstat(filepath.Join(workspace, "target")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("rejected archive left its target behind: %v", err)
			}
		})
	}
}

func TestUnpackRejectsDuplicatesAndConflicts(t *testing.T) {
	cases := []struct {
		name    string
		entries []tarEntry
		want    error
	}{
		{
			"duplicate file",
			[]tarEntry{{name: "a.txt", body: "1"}, {name: "a.txt", body: "2"}},
			ErrDuplicatePath,
		},
		{
			"duplicate directory",
			[]tarEntry{{name: "d/", typeflag: tar.TypeDir}, {name: "./d/", typeflag: tar.TypeDir}},
			ErrDuplicatePath,
		},
		{
			"file then nested path",
			[]tarEntry{{name: "a", body: "file"}, {name: "a/b.txt", body: "under a file"}},
			ErrConflict,
		},
		{
			"nested path then file at the same name",
			[]tarEntry{{name: "a/b.txt", body: "child"}, {name: "a", body: "parent as file"}},
			ErrConflict,
		},
		{
			"file then directory with the same name",
			[]tarEntry{{name: "a", body: "file"}, {name: "a/", typeflag: tar.TypeDir}},
			ErrDuplicatePath,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workspace, root := newWorkspace(t)
			_, err := Unpack(root, "target", bytes.NewReader(buildTar(t, tc.entries...)), UnpackOptions{})
			if !errors.Is(err, tc.want) {
				t.Fatalf("Unpack = %v, want %v", err, tc.want)
			}
			if code := exitCode(err); code != exitConflict {
				t.Errorf("exit code = %d, want %d", code, exitConflict)
			}
			if _, err := os.Lstat(filepath.Join(workspace, "target")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("rejected archive left its target behind: %v", err)
			}
		})
	}
}

func TestUnpackEnforcesLimits(t *testing.T) {
	big := strings.Repeat("x", 101)
	cases := []struct {
		name    string
		entries []tarEntry
		limits  UnpackOptions
	}{
		{
			"single file too long",
			[]tarEntry{{name: "big.bin", body: big}},
			UnpackOptions{MaxFileBytes: 100},
		},
		{
			"total bytes exceeded across files",
			[]tarEntry{{name: "a", body: strings.Repeat("a", 60)}, {name: "b", body: strings.Repeat("b", 60)}},
			UnpackOptions{MaxTotalBytes: 100},
		},
		{
			"too many files",
			[]tarEntry{{name: "a", body: "1"}, {name: "b", body: "2"}, {name: "c", body: "3"}},
			UnpackOptions{MaxFiles: 2},
		},
		{
			"too deep",
			[]tarEntry{{name: "a/b/c.txt", body: "deep"}},
			UnpackOptions{MaxDepth: 2},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workspace, root := newWorkspace(t)
			_, err := Unpack(root, "target", bytes.NewReader(buildTar(t, tc.entries...)), tc.limits)
			if !errors.Is(err, ErrLimitExceeded) {
				t.Fatalf("Unpack = %v, want ErrLimitExceeded", err)
			}
			if code := exitCode(err); code != exitLimit {
				t.Errorf("exit code = %d, want %d", code, exitLimit)
			}
			if _, err := os.Lstat(filepath.Join(workspace, "target")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("over-limit archive left its target behind: %v", err)
			}
		})
	}
}

func TestUnpackAcceptsBoundaryValuesAndRejectsNegativeLimits(t *testing.T) {
	_, root := newWorkspace(t)
	archive := buildTar(t,
		tarEntry{name: "dir/file", body: strings.Repeat("x", 100)},
		tarEntry{name: "second", body: strings.Repeat("y", 50)},
	)
	result, err := Unpack(root, "boundary", bytes.NewReader(archive), UnpackOptions{
		MaxTotalBytes: 150,
		MaxFileBytes:  100,
		MaxFiles:      2,
		MaxDepth:      2,
	})
	if err != nil {
		t.Fatalf("Unpack at the exact limits: %v", err)
	}
	if result.Files != 2 || result.Bytes != 150 {
		t.Fatalf("result = %+v, want 2 files and 150 bytes", result)
	}

	_, err = Unpack(root, "negative", bytes.NewReader(buildTar(t)), UnpackOptions{MaxFiles: -1})
	if !errors.Is(err, ErrUsage) {
		t.Fatalf("negative limit = %v, want ErrUsage", err)
	}
}

func TestUnpackRejectsTruncatedOrGarbageArchive(t *testing.T) {
	workspace, root := newWorkspace(t)
	full := buildTar(t, tarEntry{name: "a.txt", body: strings.Repeat("data", 25)})
	truncated := full[:len(full)-20]

	_, err := Unpack(root, "short", bytes.NewReader(truncated), UnpackOptions{})
	if !errors.Is(err, ErrInvalidArchive) {
		t.Fatalf("truncated archive = %v, want ErrInvalidArchive", err)
	}
	if _, statErr := os.Lstat(filepath.Join(workspace, "short")); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("truncated archive left its target behind: %v", statErr)
	}

	_, err = Unpack(root, "garbage", strings.NewReader("this is not a tar archive"), UnpackOptions{})
	if !errors.Is(err, ErrInvalidArchive) {
		t.Fatalf("garbage archive = %v, want ErrInvalidArchive", err)
	}
	if _, statErr := os.Lstat(filepath.Join(workspace, "garbage")); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("garbage archive left its target behind: %v", statErr)
	}
}

func TestUnpackRejectionRemovesCreatedParentDirectories(t *testing.T) {
	workspace, root := newWorkspace(t)
	if err := os.WriteFile(filepath.Join(workspace, "keep.txt"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	archive := buildTar(t, tarEntry{name: "ok.txt", body: "ok"}, tarEntry{name: "evil", typeflag: tar.TypeSymlink, linkname: "/"})

	_, err := Unpack(root, "new-parent/sub/target", bytes.NewReader(archive), UnpackOptions{})
	if !errors.Is(err, ErrUnsupportedEntry) {
		t.Fatalf("Unpack = %v, want ErrUnsupportedEntry", err)
	}
	for _, gone := range []string{"new-parent/sub/target", "new-parent/sub", "new-parent"} {
		if _, err := os.Lstat(filepath.Join(workspace, gone)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("rejected unpack left %s behind: %v", gone, err)
		}
	}
	entries, err := os.ReadDir(workspace)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "keep.txt" {
		t.Errorf("workspace entries after rejected unpack = %v, want only keep.txt", entries)
	}
}

func TestUnpackRejectsTargetSymlinkInPath(t *testing.T) {
	workspace, root := newWorkspace(t)
	if err := os.MkdirAll(filepath.Join(workspace, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real", filepath.Join(workspace, "link")); err != nil {
		t.Skipf("symbolic links unavailable: %v", err)
	}
	_, err := Unpack(root, "link/target", bytes.NewReader(buildTar(t, tarEntry{name: "a", body: "a"})), UnpackOptions{})
	if !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("Unpack through a symlinked parent = %v, want ErrInvalidPath", err)
	}
	if _, statErr := os.Lstat(filepath.Join(workspace, "real", "target")); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("unpack followed a symlinked parent")
	}
}
