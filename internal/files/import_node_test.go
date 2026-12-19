package files

// Node acceptance for atomic imports (D15.2): the importer drives the real
// file helper image as a KindFiles container through runsc against a real XFS
// project-quota workspace on a Linux node.
//
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
//	EXECNOOK_FS_IMAGE=execnook/sandbox-fs:1 \
//	go test -count=1 -run TestNodeAtomicImports -v ./internal/files/
//
// The test skips when the volume is unset or the process is not root.

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

const (
	nodeImportXFSRootEnv = "EXECNOOK_XFS_ROOT"
	nodeImportSocketEnv  = "EXECNOOK_NODE_SOCKET"
	nodeImportImageEnv   = "EXECNOOK_FS_IMAGE"
)

func nodeImportDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// nodeImportTar renders an uncompressed tar stream for the node test.
func nodeImportTar(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := tar.NewWriter(&buffer)
	for name, body := range files {
		header := &tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(body))}
		if err := writer.WriteHeader(header); err != nil {
			t.Fatalf("tar header %s: %v", name, err)
		}
		if _, err := writer.Write([]byte(body)); err != nil {
			t.Fatalf("tar body %s: %v", name, err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	return buffer.Bytes()
}

// importLeftovers lists staging paths still present in a workspace.
func importLeftovers(t *testing.T, workspacePath string) []string {
	t.Helper()
	var found []string
	err := filepath.WalkDir(workspacePath, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(entry.Name(), importStagingPrefix) {
			rel, relErr := filepath.Rel(workspacePath, path)
			if relErr != nil {
				return relErr
			}
			found = append(found, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk workspace: %v", err)
	}
	return found
}

func TestNodeAtomicImports(t *testing.T) {
	root := strings.TrimSpace(os.Getenv(nodeImportXFSRootEnv))
	if root == "" {
		t.Skipf("node test: set %s to a real XFS volume mounted with prjquota", nodeImportXFSRootEnv)
	}
	if os.Geteuid() != 0 {
		t.Skipf("node test: XFS project quotas and workspace ownership need root, this process runs as %d", os.Geteuid())
	}
	socket := strings.TrimSpace(os.Getenv(nodeImportSocketEnv))
	if socket == "" {
		if _, err := os.Stat("/var/run/docker.sock"); err != nil {
			t.Skipf("node test: set %s to the node's Docker socket", nodeImportSocketEnv)
		}
		socket = "/var/run/docker.sock"
	}
	image := strings.TrimSpace(os.Getenv(nodeImportImageEnv))
	if image == "" {
		image = DefaultHelperImage
	}
	quota, err := workspace.NewXFSQuota(root)
	if err != nil {
		t.Fatalf("NewXFSQuota: %v", err)
	}
	provisioner, err := workspace.NewProvisioner(root, t.TempDir(), quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	lifecycle := runtime.NewLifecycle(socket, 2*time.Minute)
	const nodeID = "node-import-test"
	sandboxID := fmt.Sprintf("nodetest-import-%d", time.Now().UnixNano())
	const quotaBytes = int64(8 << 20)
	alloc, err := provisioner.Provision(context.Background(), workspace.Spec{
		SandboxID: sandboxID,
		Quota:     workspace.Quota{Bytes: quotaBytes, Inodes: 20000},
		Owner:     runtime.SandboxUID,
		Group:     runtime.SandboxGID,
	})
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = os.RemoveAll(alloc.Path)
		_ = quota.ClearLimits(cleanup, alloc.ProjectID)
	})

	helper, err := NewHelper(HelperOptions{
		Lifecycle: lifecycle,
		Image:     image,
		NodeID:    nodeID,
		Timeout:   120 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHelper: %v", err)
	}
	importer, err := NewImporter(helper)
	if err != nil {
		t.Fatalf("NewImporter: %v", err)
	}

	attempt := 0
	nextAttempt := func() int {
		attempt++
		return attempt
	}
	assertNoLeftovers := func(stage string) {
		t.Helper()
		if leftovers := importLeftovers(t, alloc.Path); len(leftovers) != 0 {
			t.Fatalf("%s: staging paths left behind: %v", stage, leftovers)
		}
	}
	hostPath := func(rel string) string {
		return filepath.Join(alloc.Path, filepath.FromSlash(rel))
	}

	// 1. A single-file import creates the file and its parents inside the
	// quota workspace, owned by the sandbox identity.
	first := []byte("hello atomic import\n")
	req := ImportRequest{
		TaskID: sandboxID + "-imp1", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "imports/hello.txt", Kind: ImportFile,
		Object: StagedObject{SizeBytes: int64(len(first)), SHA256: nodeImportDigest(first)},
	}
	result, err := importer.Import(context.Background(), req, bytes.NewReader(first))
	if err != nil || !result.Published {
		t.Fatalf("file import: result=%+v err=%v", result, err)
	}
	if data, err := os.ReadFile(hostPath("imports/hello.txt")); err != nil || !bytes.Equal(data, first) {
		t.Fatalf("imported file = %q err=%v", data, err)
	}
	if info, err := os.Stat(hostPath("imports/hello.txt")); err != nil {
		t.Fatalf("stat imported file: %v", err)
	} else if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		if stat.Uid != runtime.SandboxUID || stat.Gid != runtime.SandboxGID {
			t.Errorf("imported file owner = %d:%d, want %d:%d", stat.Uid, stat.Gid, runtime.SandboxUID, runtime.SandboxGID)
		}
	}
	assertNoLeftovers("after file import")

	// 2. A second file import atomically replaces the existing regular file.
	second := []byte("replacement content\n")
	req = ImportRequest{
		TaskID: sandboxID + "-imp2", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "imports/hello.txt", Kind: ImportFile,
		Object: StagedObject{SizeBytes: int64(len(second)), SHA256: nodeImportDigest(second)},
	}
	if result, err := importer.Import(context.Background(), req, bytes.NewReader(second)); err != nil || !result.Published {
		t.Fatalf("file replace: result=%+v err=%v", result, err)
	}
	if data, err := os.ReadFile(hostPath("imports/hello.txt")); err != nil || !bytes.Equal(data, second) {
		t.Fatalf("replaced file = %q err=%v", data, err)
	}
	assertNoLeftovers("after file replace")

	// 3. Bytes that do not match the declaration are not published: the old
	// file stays intact and the staging file is removed.
	tampered := []byte("tampered bytes")
	req = ImportRequest{
		TaskID: sandboxID + "-imp3", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "imports/hello.txt", Kind: ImportFile,
		Object: StagedObject{SizeBytes: int64(len(tampered)), SHA256: nodeImportDigest([]byte("what was declared"))},
	}
	result, err = importer.Import(context.Background(), req, bytes.NewReader(tampered))
	if !errors.Is(err, ErrImportDigestMismatch) || result.Published {
		t.Fatalf("digest mismatch: result=%+v err=%v, want ErrImportDigestMismatch", result, err)
	}
	if data, err := os.ReadFile(hostPath("imports/hello.txt")); err != nil || !bytes.Equal(data, second) {
		t.Fatalf("failed import changed the existing file to %q err=%v", data, err)
	}
	assertNoLeftovers("after digest mismatch")

	// 4. A directory in the way is a conflict; nothing is replaced.
	if err := os.MkdirAll(hostPath("taken-dir/inner"), 0o755); err != nil {
		t.Fatalf("mkdir taken-dir: %v", err)
	}
	req = ImportRequest{
		TaskID: sandboxID + "-imp4", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "taken-dir", Kind: ImportFile,
		Object: StagedObject{SizeBytes: int64(len(first)), SHA256: nodeImportDigest(first)},
	}
	if _, err := importer.Import(context.Background(), req, bytes.NewReader(first)); !errors.Is(err, ErrImportConflict) {
		t.Fatalf("file import over a directory: err=%v, want ErrImportConflict", err)
	}
	if info, err := os.Stat(hostPath("taken-dir/inner")); err != nil || !info.IsDir() {
		t.Fatalf("conflicting file import changed taken-dir: %v", err)
	}
	assertNoLeftovers("after file conflict")

	// 5. A directory archive is unpacked in the workspace and published at a
	// new path.
	archive := nodeImportTar(t, map[string]string{
		"main.go":        "package main\n",
		"sub/values.txt": "values\n",
	})
	req = ImportRequest{
		TaskID: sandboxID + "-imp5", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "pkg/app", Kind: ImportArchive,
		Object: StagedObject{SizeBytes: int64(len(archive)), SHA256: nodeImportDigest(archive)},
	}
	if result, err := importer.Import(context.Background(), req, bytes.NewReader(archive)); err != nil || !result.Published {
		t.Fatalf("archive import: result=%+v err=%v", result, err)
	}
	if data, err := os.ReadFile(hostPath("pkg/app/main.go")); err != nil || string(data) != "package main\n" {
		t.Fatalf("published main.go = %q err=%v", data, err)
	}
	if data, err := os.ReadFile(hostPath("pkg/app/sub/values.txt")); err != nil || string(data) != "values\n" {
		t.Fatalf("published values.txt = %q err=%v", data, err)
	}
	assertNoLeftovers("after archive import")

	// 6. Publishing an archive at an existing path is a conflict and leaves the
	// published directory untouched.
	req = ImportRequest{
		TaskID: sandboxID + "-imp6", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "pkg/app", Kind: ImportArchive,
		Object: StagedObject{SizeBytes: int64(len(archive)), SHA256: nodeImportDigest(archive)},
	}
	if _, err := importer.Import(context.Background(), req, bytes.NewReader(archive)); !errors.Is(err, ErrImportConflict) {
		t.Fatalf("archive import over an existing directory: err=%v, want ErrImportConflict", err)
	}
	if data, err := os.ReadFile(hostPath("pkg/app/main.go")); err != nil || string(data) != "package main\n" {
		t.Fatalf("conflicting archive import changed the published directory: %q err=%v", data, err)
	}
	assertNoLeftovers("after archive conflict")

	// 7. An archive that mismatches its declaration is removed entirely.
	req = ImportRequest{
		TaskID: sandboxID + "-imp7", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "pkg/bad", Kind: ImportArchive,
		Object: StagedObject{SizeBytes: int64(len(archive)), SHA256: nodeImportDigest([]byte("other archive"))},
	}
	if _, err := importer.Import(context.Background(), req, bytes.NewReader(archive)); !errors.Is(err, ErrImportDigestMismatch) {
		t.Fatalf("archive digest mismatch: err=%v, want ErrImportDigestMismatch", err)
	}
	if _, err := os.Lstat(hostPath("pkg/bad")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mismatching archive left its target behind: %v", err)
	}
	assertNoLeftovers("after archive mismatch")

	// 8. A file larger than the remaining XFS quota is refused as resource
	// exhaustion: no target, no staging file, earlier files unchanged.
	big := bytes.Repeat([]byte("q"), int(quotaBytes)+1<<20)
	req = ImportRequest{
		TaskID: sandboxID + "-imp8", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "big.bin", Kind: ImportFile,
		Object: StagedObject{SizeBytes: int64(len(big)), SHA256: nodeImportDigest(big)},
	}
	if _, err := importer.Import(context.Background(), req, bytes.NewReader(big)); !errors.Is(err, ErrImportResourceExhausted) {
		t.Fatalf("over-quota file import: err=%v, want ErrImportResourceExhausted", err)
	}
	if _, err := os.Lstat(hostPath("big.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("over-quota file import left its target behind: %v", err)
	}
	if data, err := os.ReadFile(hostPath("imports/hello.txt")); err != nil || !bytes.Equal(data, second) {
		t.Fatalf("over-quota import changed an earlier file: %q err=%v", data, err)
	}
	assertNoLeftovers("after over-quota file import")

	// 9. An archive that exceeds the quota is removed with its staging tree.
	bigArchive := nodeImportTar(t, map[string]string{"big.bin": strings.Repeat("z", int(quotaBytes)+1<<20)})
	req = ImportRequest{
		TaskID: sandboxID + "-imp9", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "pkg/over-quota", Kind: ImportArchive,
		Object: StagedObject{SizeBytes: int64(len(bigArchive)), SHA256: nodeImportDigest(bigArchive)},
	}
	if _, err := importer.Import(context.Background(), req, bytes.NewReader(bigArchive)); !errors.Is(err, ErrImportResourceExhausted) {
		t.Fatalf("over-quota archive import: err=%v, want ErrImportResourceExhausted", err)
	}
	if _, err := os.Lstat(hostPath("pkg/over-quota")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("over-quota archive import left its target behind: %v", err)
	}
	assertNoLeftovers("after over-quota archive import")

	// 10. ImportFromStore streams a staged object through the bounded
	// downloader interface into a fresh directory.
	secondArchive := nodeImportTar(t, map[string]string{"readme.txt": "from the store\n"})
	req = ImportRequest{
		TaskID: sandboxID + "-imp10", Attempt: nextAttempt(), Workspace: alloc.Path,
		Target: "pkg/store", Kind: ImportArchive,
		Object: StagedObject{
			Key:       "staging/upl-node",
			SizeBytes: int64(len(secondArchive)),
			SHA256:    nodeImportDigest(secondArchive),
		},
	}
	source := &fakeDownloader{data: secondArchive}
	if result, err := importer.ImportFromStore(context.Background(), req, source); err != nil || !result.Published {
		t.Fatalf("store import: result=%+v err=%v", result, err)
	}
	if data, err := os.ReadFile(hostPath("pkg/store/readme.txt")); err != nil || string(data) != "from the store\n" {
		t.Fatalf("store archive content = %q err=%v", data, err)
	}
	if len(source.keys) != 1 || source.keys[0] != "staging/upl-node" {
		t.Errorf("downloader keys = %v", source.keys)
	}
	assertNoLeftovers("after store import")
}
