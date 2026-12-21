package main

import (
	"archive/tar"
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"
)

// tarEntryView is the part of a tar header the pack tests assert on.
type tarEntryView struct {
	name     string
	typeflag byte
	mode     int64
	size     int64
	body     string
}

// readTarEntries parses a tar stream and returns its entries in order.
func readTarEntries(t *testing.T, stream []byte) []tarEntryView {
	t.Helper()
	reader := tar.NewReader(bytes.NewReader(stream))
	var entries []tarEntryView
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read tar: %v", err)
		}
		body, err := io.ReadAll(reader)
		if err != nil {
			t.Fatalf("read tar body %s: %v", header.Name, err)
		}
		entries = append(entries, tarEntryView{
			name:     header.Name,
			typeflag: header.Typeflag,
			mode:     header.Mode,
			size:     header.Size,
			body:     string(body),
		})
	}
	return entries
}

// writeTestFile writes a workspace file, creating parents.
func writeTestFile(t *testing.T, workspace, rel, body string) {
	t.Helper()
	full := filepath.Join(workspace, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir for %s: %v", rel, err)
	}
	if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
}

func TestPackSingleFileRoundTripsThroughUnpack(t *testing.T) {
	workspace, _ := newWorkspace(t)
	writeTestFile(t, workspace, "src/report.txt", "hello export\n")

	code, stdout, stderr := runHelper(t, workspace, "", "pack", "src/report.txt")
	if code != exitOK {
		t.Fatalf("pack file: exit %d stderr %q", code, stderr)
	}
	entries := readTarEntries(t, []byte(stdout))
	if len(entries) != 1 {
		t.Fatalf("entries = %+v, want exactly one", entries)
	}
	got := entries[0]
	if got.name != "report.txt" || got.typeflag != tar.TypeReg || got.mode != 0o644 || got.body != "hello export\n" {
		t.Errorf("entry = %+v, want report.txt regular 0644 with the file bytes", got)
	}

	// The archive must unpack into a fresh directory and reproduce the file.
	target, _ := newWorkspace(t)
	if code, _, stderr := runHelper(t, target, stdout, "unpack", "restored"); code != exitOK {
		t.Fatalf("unpack exported file: exit %d stderr %q", code, stderr)
	}
	data, err := os.ReadFile(filepath.Join(target, "restored", "report.txt"))
	if err != nil || string(data) != "hello export\n" {
		t.Fatalf("restored file = %q err=%v", data, err)
	}
}

func TestPackEmptyFileIsAValidArchive(t *testing.T) {
	workspace, _ := newWorkspace(t)
	writeTestFile(t, workspace, "empty.bin", "")
	code, stdout, stderr := runHelper(t, workspace, "", "pack", "empty.bin")
	if code != exitOK {
		t.Fatalf("pack empty file: exit %d stderr %q", code, stderr)
	}
	entries := readTarEntries(t, []byte(stdout))
	if len(entries) != 1 || entries[0].name != "empty.bin" || entries[0].size != 0 || entries[0].body != "" {
		t.Fatalf("entries = %+v, want one empty file entry", entries)
	}
}

func TestPackDirectoryIsDeterministicAndRoundTrips(t *testing.T) {
	workspace, _ := newWorkspace(t)
	writeTestFile(t, workspace, "proj/main.go", "package main\n")
	writeTestFile(t, workspace, "proj/pkg/a.txt", "a")
	writeTestFile(t, workspace, "proj/pkg/b.txt", "bb")
	writeTestFile(t, workspace, "proj/z.txt", "z")
	if err := os.MkdirAll(filepath.Join(workspace, "proj", "empty"), 0o755); err != nil {
		t.Fatal(err)
	}

	code, first, stderr := runHelper(t, workspace, "", "pack", "proj")
	if code != exitOK {
		t.Fatalf("pack directory: exit %d stderr %q", code, stderr)
	}
	code, second, stderr := runHelper(t, workspace, "", "pack", "proj")
	if code != exitOK {
		t.Fatalf("second pack: exit %d stderr %q", code, stderr)
	}
	if first != second {
		t.Fatal("two packs of the same tree differ; entry order, modes or timestamps are not deterministic")
	}

	want := []tarEntryView{
		{name: "empty/", typeflag: tar.TypeDir, mode: 0o755},
		{name: "main.go", typeflag: tar.TypeReg, mode: 0o644, size: 13, body: "package main\n"},
		{name: "pkg/", typeflag: tar.TypeDir, mode: 0o755},
		{name: "pkg/a.txt", typeflag: tar.TypeReg, mode: 0o644, size: 1, body: "a"},
		{name: "pkg/b.txt", typeflag: tar.TypeReg, mode: 0o644, size: 2, body: "bb"},
		{name: "z.txt", typeflag: tar.TypeReg, mode: 0o644, size: 1, body: "z"},
	}
	entries := readTarEntries(t, []byte(first))
	if !reflect.DeepEqual(entries, want) {
		t.Fatalf("entries = %+v\nwant %+v", entries, want)
	}
	for i, entry := range entries {
		if entry.name == "./" || entry.name == "proj/" || entry.name == "proj" {
			t.Errorf("entry %d names the exported root: %q", i, entry.name)
		}
	}

	// The archive round-trips through Unpack into the same tree.
	target, _ := newWorkspace(t)
	if code, _, stderr := runHelper(t, target, first, "unpack", "restored"); code != exitOK {
		t.Fatalf("unpack exported directory: exit %d stderr %q", code, stderr)
	}
	for rel, body := range map[string]string{
		"restored/main.go":   "package main\n",
		"restored/pkg/a.txt": "a",
		"restored/pkg/b.txt": "bb",
		"restored/z.txt":     "z",
	} {
		data, err := os.ReadFile(filepath.Join(target, filepath.FromSlash(rel)))
		if err != nil || string(data) != body {
			t.Errorf("restored %s = %q err=%v, want %q", rel, data, err, body)
		}
	}
	info, err := os.Stat(filepath.Join(target, "restored", "empty"))
	if err != nil || !info.IsDir() {
		t.Errorf("restored empty directory missing: %v", err)
	}
}

func TestPackRejectsMissingInvalidAndSymlinkPaths(t *testing.T) {
	workspace, _ := newWorkspace(t)
	writeTestFile(t, workspace, "dir/real.txt", "real")
	if err := os.Symlink("real.txt", filepath.Join(workspace, "dir", "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("dir", filepath.Join(workspace, "dirlink")); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(workspace, "dir", "pipe"), 0o644); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	if err := os.Symlink("dir", filepath.Join(workspace, "linkparent")); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		args []string
		want int
	}{
		{"missing", []string{"pack", "nope.txt"}, exitNotFound},
		{"invalid path", []string{"pack", "../escape"}, exitInvalidPath},
		{"root path", []string{"pack", "."}, exitInvalidPath},
		{"symlink target", []string{"pack", "dirlink"}, exitInvalidPath},
		{"symlink parent", []string{"pack", "linkparent/real.txt"}, exitInvalidPath},
		{"symlink entry in directory", []string{"pack", "dir"}, exitUnsupported},
		{"fifo entry in directory", []string{"pack", "dir"}, exitUnsupported},
		{"not a directory parent", []string{"pack", "dir/real.txt/child"}, exitInvalidPath},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runHelper(t, workspace, "", tc.args...)
			if code != tc.want {
				t.Errorf("exit = %d, want %d (stdout %d bytes, stderr %q)", code, tc.want, len(stdout), stderr)
			}
			if stderr == "" {
				t.Errorf("no diagnostics on stderr")
			}
		})
	}
}

func TestPackEnforcesLimits(t *testing.T) {
	workspace, _ := newWorkspace(t)
	writeTestFile(t, workspace, "tree/big.bin", "0123456789")
	writeTestFile(t, workspace, "tree/a.txt", "aa")
	writeTestFile(t, workspace, "tree/deep/x/y.txt", "yy")
	root, err := os.OpenRoot(workspace)
	if err != nil {
		t.Fatalf("OpenRoot: %v", err)
	}
	defer root.Close()

	var discard bytes.Buffer
	cases := []struct {
		name string
		path string
		opts PackOptions
	}{
		{"single file limit", "tree", PackOptions{MaxFileBytes: 5}},
		{"total bytes limit", "tree", PackOptions{MaxTotalBytes: 12}},
		{"file count limit", "tree", PackOptions{MaxFiles: 2}},
		{"depth limit", "tree", PackOptions{MaxDepth: 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Pack(root, tc.path, &discard, tc.opts)
			if !errors.Is(err, ErrLimitExceeded) {
				t.Fatalf("Pack = %v, want ErrLimitExceeded", err)
			}
			// The same limits with a boundary value accept the tree.
		})
	}

	// Negative limits are a usage error.
	if _, err := Pack(root, "tree", &discard, PackOptions{MaxFiles: -1}); !errors.Is(err, ErrUsage) {
		t.Errorf("negative limit: %v, want ErrUsage", err)
	}

	// Exact boundaries are accepted: 3 files, 14 bytes, a 10-byte file, depth 3.
	var accepted bytes.Buffer
	result, err := Pack(root, "tree", &accepted, PackOptions{MaxFileBytes: 10, MaxTotalBytes: 14, MaxFiles: 3, MaxDepth: 3})
	if err != nil {
		t.Fatalf("boundary Pack: %v", err)
	}
	if result.Files != 3 || result.Bytes != 14 || result.Dirs != 2 {
		t.Errorf("result = %+v, want 3 files, 14 bytes, 2 dirs", result)
	}
}

func TestPackHeaderMetadataIsNormalised(t *testing.T) {
	workspace, _ := newWorkspace(t)
	writeTestFile(t, workspace, "file.txt", "data")
	full := filepath.Join(workspace, "file.txt")
	if err := os.Chmod(full, 0o600); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runHelper(t, workspace, "", "pack", "file.txt")
	if code != exitOK {
		t.Fatalf("pack: exit %d stderr %q", code, stderr)
	}
	reader := tar.NewReader(bytes.NewReader([]byte(stdout)))
	header, err := reader.Next()
	if err != nil {
		t.Fatalf("next: %v", err)
	}
	if header.Mode != 0o644 {
		t.Errorf("mode = %o, want normalised 0644", header.Mode)
	}
	if header.Uid != 0 || header.Gid != 0 {
		t.Errorf("uid/gid = %d/%d, want 0/0", header.Uid, header.Gid)
	}
	if !header.ModTime.Equal(time.Unix(0, 0)) {
		t.Errorf("modtime = %s, want zero time", header.ModTime)
	}
}
