package files

// Node acceptance for import recovery (D16.1): a restarted worker reconciles
// imports that were interrupted by a crash, using the real file helper image
// in a KindFiles container (runsc) against a real XFS project-quota workspace.
//
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
//	EXECNOOK_FS_IMAGE=execnook/sandbox-fs:1 \
//	go test -count=1 -run TestNodeImportRecovery -v ./internal/files/
//
// The test skips when the volume is unset or the process is not root.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

func nodeRecoveryStaging(seed string, kind ImportKind) string {
	sum := nodeImportDigest([]byte(seed))
	name := importStagingPrefix + sum[:32]
	if kind == ImportArchive {
		return name + importArchiveStagingSuffix
	}
	return name + importFileStagingSuffix
}

func TestNodeImportRecovery(t *testing.T) {
	root := strings.TrimSpace(os.Getenv(nodeImportXFSRootEnv))
	if root == "" {
		t.Skipf("node test: set %s to a real XFS volume mounted with prjquota", nodeImportXFSRootEnv)
	}
	if os.Geteuid() != 0 {
		t.Skipf("node test: XFS quotas and workspace ownership need root, this process runs as %d", os.Geteuid())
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
	const nodeID = "node-recovery-test"
	sandboxID := fmt.Sprintf("nodetest-recover-%d", time.Now().UnixNano())
	alloc, err := provisioner.Provision(context.Background(), workspace.Spec{
		SandboxID: sandboxID,
		Quota:     workspace.Quota{Bytes: 8 << 20, Inodes: 20000},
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
	journal, err := NewRecoveryJournal(filepath.Join(t.TempDir(), "journal"))
	if err != nil {
		t.Fatalf("NewRecoveryJournal: %v", err)
	}
	lockDir := filepath.Join(t.TempDir(), "locks")
	recoverer, err := NewRecoverer(helper, lockDir, journal)
	if err != nil {
		t.Fatalf("NewRecoverer: %v", err)
	}
	hostPath := func(rel string) string {
		return filepath.Join(alloc.Path, filepath.FromSlash(rel))
	}
	// writeHostFile creates a file (and any missing parents) owned by the
	// sandbox identity, as the helper itself would have left it.
	writeHostFile := func(rel string, data []byte) {
		t.Helper()
		full := hostPath(rel)
		dir := filepath.Dir(full)
		var missing []string
		for current := dir; current != alloc.Path && len(current) > len(alloc.Path); current = filepath.Dir(current) {
			if _, err := os.Lstat(current); err == nil {
				break
			}
			missing = append(missing, current)
		}
		for i := len(missing) - 1; i >= 0; i-- {
			if err := os.Mkdir(missing[i], 0o755); err != nil && !errors.Is(err, os.ErrExist) {
				t.Fatalf("mkdir for %s: %v", rel, err)
			}
			if err := os.Chown(missing[i], runtime.SandboxUID, runtime.SandboxGID); err != nil {
				t.Fatalf("chown dir for %s: %v", rel, err)
			}
		}
		if err := os.WriteFile(full, data, 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
		if err := os.Chown(full, runtime.SandboxUID, runtime.SandboxGID); err != nil {
			t.Fatalf("chown %s: %v", rel, err)
		}
	}
	assertNoLeftovers := func(stage string) {
		t.Helper()
		if leftovers := importLeftovers(t, alloc.Path); len(leftovers) != 0 {
			t.Fatalf("%s: staging paths left behind: %v", stage, leftovers)
		}
	}

	// 1. Crash after the helper published a file: the target holds exactly the
	// declared bytes, so recovery confirms publication by digest and removes
	// the journal record.
	published := []byte("published before the worker died\n")
	publishedReq := ImportRequest{
		TaskID: sandboxID + "-pub", Attempt: 1, Workspace: alloc.Path,
		Target: "imports/report.txt", Kind: ImportFile,
		Object: StagedObject{SizeBytes: int64(len(published)), SHA256: nodeImportDigest(published)},
	}
	plainImporter, err := NewImporter(helper)
	if err != nil {
		t.Fatalf("NewImporter: %v", err)
	}
	plainResult, err := plainImporter.Import(context.Background(), publishedReq, bytes.NewReader(published))
	if err != nil || !plainResult.Published {
		t.Fatalf("real publish: result=%+v err=%v", plainResult, err)
	}
	publishedReq.StagingPath = nodeRecoveryStaging("pub", ImportFile)
	if publishedReq.StagingPath != plainResult.StagingPath {
		// The real importer picks its own random staging name; record the one it
		// actually used, which is what a crash between publish and forget leaves.
		publishedReq.StagingPath = plainResult.StagingPath
	}
	if err := journal.Record(publishedReq); err != nil {
		t.Fatalf("Record published: %v", err)
	}
	res, err := recoverer.Recover(context.Background(), publishedReq)
	if err != nil {
		t.Fatalf("Recover published: %v", err)
	}
	if res.Outcome != RecoveryPublished || !res.StagingRemoved {
		t.Fatalf("published recovery = %+v, want published with staging removed", res)
	}
	if res.ObservedSize != int64(len(published)) || res.ObservedDigest != nodeImportDigest(published) {
		t.Errorf("observed = %d bytes / %s, want %d / %s", res.ObservedSize, res.ObservedDigest, len(published), nodeImportDigest(published))
	}
	if data, err := os.ReadFile(hostPath("imports/report.txt")); err != nil || !bytes.Equal(data, published) {
		t.Fatalf("published target changed by recovery: %q err=%v", data, err)
	}
	assertNoLeftovers("after published recovery")

	// 2. Crash with a partial staging file and no target: nothing was
	// published, and the recorded staging path is reclaimed from the workspace.
	partial := []byte("this file was half staged when the worker died")
	partialReq := ImportRequest{
		TaskID: sandboxID + "-partial", Attempt: 1, Workspace: alloc.Path,
		Target: "imports/never.txt", Kind: ImportFile, StagingPath: nodeRecoveryStaging("partial", ImportFile),
		Object: StagedObject{SizeBytes: int64(len(partial)) + 100, SHA256: nodeImportDigest(partial)},
	}
	if err := journal.Record(partialReq); err != nil {
		t.Fatalf("Record partial: %v", err)
	}
	writeHostFile(partialReq.StagingPath, partial)
	res, err = recoverer.Recover(context.Background(), partialReq)
	if err != nil {
		t.Fatalf("Recover partial: %v", err)
	}
	if res.Outcome != RecoveryNotPublished || !res.StagingRemoved {
		t.Fatalf("partial recovery = %+v, want not_published with staging removed", res)
	}
	if _, err := os.Lstat(hostPath(partialReq.StagingPath)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("staging path still exists after recovery: %v", err)
	}
	if _, err := os.Lstat(hostPath("imports/never.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("target exists although recovery reported not_published: %v", err)
	}
	assertNoLeftovers("after partial recovery")

	// 3. The target changed after the crash and no longer matches the
	// declaration: recovery cannot confirm the import and reports unknown,
	// leaving the target for the user to inspect.
	mismatchReq := ImportRequest{
		TaskID: sandboxID + "-mismatch", Attempt: 1, Workspace: alloc.Path,
		Target: "imports/edited.txt", Kind: ImportFile, StagingPath: nodeRecoveryStaging("mismatch", ImportFile),
		Object: StagedObject{SizeBytes: int64(len("declared")), SHA256: nodeImportDigest([]byte("declared"))},
	}
	if err := journal.Record(mismatchReq); err != nil {
		t.Fatalf("Record mismatch: %v", err)
	}
	// Shorter than the declared object, so the whole target is read and the
	// mismatch is classified from its size and digest.
	edited := []byte("edited")
	writeHostFile("imports/edited.txt", edited)
	writeHostFile(mismatchReq.StagingPath, []byte("stray"))
	res, err = recoverer.Recover(context.Background(), mismatchReq)
	if err != nil {
		t.Fatalf("Recover mismatch: %v", err)
	}
	if res.Outcome != RecoveryUnknown || !res.StagingRemoved {
		t.Fatalf("mismatch recovery = %+v, want unknown with staging removed", res)
	}
	if res.ObservedDigest != nodeImportDigest(edited) || res.ObservedSize != int64(len(edited)) {
		t.Errorf("observed = %d / %s, want the edited target's %d / %s", res.ObservedSize, res.ObservedDigest, len(edited), nodeImportDigest(edited))
	}
	if data, err := os.ReadFile(hostPath("imports/edited.txt")); err != nil || !bytes.Equal(data, edited) {
		t.Fatalf("recovery modified the unknown target: %q err=%v", data, err)
	}
	assertNoLeftovers("after mismatch recovery")

	// 4. A target larger than the declared object is reported unknown without
	// streaming the whole file; the helper container is cleaned up.
	large := bytes.Repeat([]byte("L"), 64<<10)
	largeReq := ImportRequest{
		TaskID: sandboxID + "-large", Attempt: 1, Workspace: alloc.Path,
		Target: "imports/grown.bin", Kind: ImportFile, StagingPath: nodeRecoveryStaging("large", ImportFile),
		Object: StagedObject{SizeBytes: 2, SHA256: nodeImportDigest([]byte("ab"))},
	}
	if err := journal.Record(largeReq); err != nil {
		t.Fatalf("Record large: %v", err)
	}
	writeHostFile("imports/grown.bin", large)
	res, err = recoverer.Recover(context.Background(), largeReq)
	if err != nil {
		t.Fatalf("Recover oversized target: %v", err)
	}
	if res.Outcome != RecoveryUnknown || !strings.Contains(res.Detail, "larger than the declared") {
		t.Fatalf("oversized recovery = %+v, want unknown mentioning the declared size", res)
	}
	if data, err := os.ReadFile(hostPath("imports/grown.bin")); err != nil || len(data) != len(large) {
		t.Fatalf("oversized target changed: %d bytes err=%v", len(data), err)
	}

	// 5. An archive whose target directory exists cannot be confirmed by digest
	// with the v1 helper image: recovery reports unknown and leaves the
	// directory alone, while reclaiming a leftover staging directory.
	archiveReq := ImportRequest{
		TaskID: sandboxID + "-archive-unknown", Attempt: 1, Workspace: alloc.Path,
		Target: "pkg/app", Kind: ImportArchive, StagingPath: nodeRecoveryStaging("archive-unknown", ImportArchive),
		Object: StagedObject{SizeBytes: 1024, SHA256: nodeImportDigest([]byte("archive"))},
	}
	if err := journal.Record(archiveReq); err != nil {
		t.Fatalf("Record archive: %v", err)
	}
	writeHostFile("pkg/app/main.go", []byte("package main\n"))
	writeHostFile(archiveReq.StagingPath+"/nested/part.txt", []byte("half unpacked"))
	res, err = recoverer.Recover(context.Background(), archiveReq)
	if err != nil {
		t.Fatalf("Recover archive target: %v", err)
	}
	if res.Outcome != RecoveryUnknown || !res.StagingRemoved {
		t.Fatalf("archive recovery = %+v, want unknown with staging removed", res)
	}
	if data, err := os.ReadFile(hostPath("pkg/app/main.go")); err != nil || string(data) != "package main\n" {
		t.Fatalf("archive target modified: %q err=%v", data, err)
	}
	assertNoLeftovers("after archive unknown recovery")

	// 6. An archive with no target and a leftover staging directory is not
	// published: the whole staging tree is reclaimed.
	archiveAbsent := ImportRequest{
		TaskID: sandboxID + "-archive-absent", Attempt: 1, Workspace: alloc.Path,
		Target: "pkg/fresh", Kind: ImportArchive, StagingPath: nodeRecoveryStaging("archive-absent", ImportArchive),
		Object: StagedObject{SizeBytes: 1024, SHA256: nodeImportDigest([]byte("archive"))},
	}
	if err := journal.Record(archiveAbsent); err != nil {
		t.Fatalf("Record archive absent: %v", err)
	}
	writeHostFile(archiveAbsent.StagingPath+"/deep/tree/file.txt", []byte("leftover"))
	res, err = recoverer.Recover(context.Background(), archiveAbsent)
	if err != nil {
		t.Fatalf("Recover absent archive: %v", err)
	}
	if res.Outcome != RecoveryNotPublished || !res.StagingRemoved {
		t.Fatalf("absent archive recovery = %+v, want not_published with staging removed", res)
	}
	if _, err := os.Lstat(hostPath(archiveAbsent.StagingPath)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("staging directory still exists after recovery: %v", err)
	}
	assertNoLeftovers("after absent archive recovery")

	// 7. The workspace lock excludes concurrent recovery on the real node.
	locked, err := acquireWorkspaceLock(lockDir, alloc.Path)
	if err != nil {
		t.Fatalf("acquireWorkspaceLock: %v", err)
	}
	blocked := ImportRequest{
		TaskID: sandboxID + "-busy", Attempt: 1, Workspace: alloc.Path,
		Target: "imports/busy.txt", Kind: ImportFile, StagingPath: nodeRecoveryStaging("busy", ImportFile),
		Object: StagedObject{SizeBytes: 1, SHA256: nodeImportDigest([]byte("x"))},
	}
	if _, err := recoverer.Recover(context.Background(), blocked); !errors.Is(err, ErrRecoveryBusy) {
		t.Fatalf("Recover under lock error = %v, want ErrRecoveryBusy", err)
	}
	if err := locked.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if res, err := recoverer.Recover(context.Background(), blocked); err != nil || res.Outcome != RecoveryNotPublished {
		t.Fatalf("Recover after release = %+v, %v; want not_published", res, err)
	}

	// The journal is empty and no managed helper container is left behind.
	if pending, err := journal.Pending(); err != nil || len(pending) != 0 {
		t.Errorf("journal pending = %+v, %v; want empty", pending, err)
	}
	containers, err := lifecycle.ListManaged(context.Background(), nodeID)
	if err != nil {
		t.Fatalf("ListManaged: %v", err)
	}
	if len(containers) != 0 {
		t.Errorf("managed helper containers left behind: %+v", containers)
	}
	assertNoLeftovers("at the end of the node recovery test")
}
