package files

// Node acceptance for workspace exports (D16.3): the exporter drives the real
// file helper image as a KindFiles container through runsc against a real XFS
// project-quota workspace, with the workspace bind-mounted read-only.
//
//	EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
//	EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
//	EXECNOOK_FS_IMAGE=execnook/sandbox-fs:1 \
//	go test -count=1 -run TestNodeExport -v ./internal/files/
//
// The test skips when the volume is unset or the process is not root.

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

func TestNodeExport(t *testing.T) {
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
	const nodeID = "node-export-test"
	sandboxID := fmt.Sprintf("nodetest-export-%d", time.Now().UnixNano())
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
	exporter, err := NewExporter(helper)
	if err != nil {
		t.Fatalf("NewExporter: %v", err)
	}
	hostPath := func(rel string) string { return filepath.Join(alloc.Path, filepath.FromSlash(rel)) }
	writeHostFile := func(rel string, data []byte) {
		t.Helper()
		full := hostPath(rel)
		dir := filepath.Dir(full)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir for %s: %v", rel, err)
		}
		for current := dir; current != alloc.Path && strings.HasPrefix(current, alloc.Path+string(filepath.Separator)); current = filepath.Dir(current) {
			if err := os.Chown(current, runtime.SandboxUID, runtime.SandboxGID); err != nil {
				t.Fatalf("chown dir %s: %v", current, err)
			}
		}
		if err := os.WriteFile(full, data, 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
		if err := os.Chown(full, runtime.SandboxUID, runtime.SandboxGID); err != nil {
			t.Fatalf("chown %s: %v", rel, err)
		}
	}
	report := []byte("workspace report exported through runsc\n")
	writeHostFile("src/report.txt", report)
	writeHostFile("proj/main.go", []byte("package main\n"))
	writeHostFile("proj/sub/a.txt", []byte("alpha"))
	writeHostFile("big.bin", bytes.Repeat([]byte("B"), 64<<10))
	if err := os.MkdirAll(hostPath("proj/empty"), 0o755); err != nil {
		t.Fatalf("mkdir empty: %v", err)
	}
	if err := os.Chown(hostPath("proj/empty"), runtime.SandboxUID, runtime.SandboxGID); err != nil {
		t.Fatalf("chown empty: %v", err)
	}
	if err := os.Symlink("report.txt", hostPath("src/link.txt")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	writeHostFile("linked/real.txt", []byte("real"))
	if err := os.Symlink("real.txt", hostPath("linked/link")); err != nil {
		t.Fatalf("symlink in dir: %v", err)
	}

	// 1. A single file is exported byte for byte with a read-only mount.
	var out bytes.Buffer
	result, err := exporter.Export(context.Background(), ExportRequest{
		TaskID: sandboxID + "-file", Attempt: 1, Workspace: alloc.Path,
		Path: "src/report.txt", Kind: ExportFile,
	}, &out)
	if err != nil {
		t.Fatalf("Export file: %v", err)
	}
	if !bytes.Equal(out.Bytes(), report) {
		t.Fatalf("exported bytes = %q, want %q", out.Bytes(), report)
	}
	if result.SizeBytes != int64(len(report)) || result.SHA256 != nodeImportDigest(report) {
		t.Errorf("result = %+v, want %d bytes / %s", result, len(report), nodeImportDigest(report))
	}

	// 2. The mount really is read-only: the same helper writing through the
	// read-only profile fails and leaves nothing, while a read-write run of the
	// same command succeeds. This is what keeps an export from changing files.
	request, err := helper.RequestReadOnly(sandboxID+"-probe", 1, alloc.Path, []string{"write", "ro-probe.txt"})
	if err != nil || !request.ReadOnly {
		t.Fatalf("RequestReadOnly = %+v, %v; want ReadOnly", request, err)
	}
	var stderr bytes.Buffer
	roResult, roErr := helper.RunReadOnly(context.Background(), sandboxID+"-ro-probe", 1, alloc.Path, []string{"write", "ro-probe.txt"}, strings.NewReader("must not land"), nil, &stderr)
	if roErr != nil {
		t.Fatalf("read-only write run: %v", roErr)
	}
	if roResult.ExitCode == 0 {
		t.Fatalf("write through the read-only mount succeeded (stderr %q), want a refusal", roResult.Stderr)
	}
	if _, err := os.Lstat(hostPath("ro-probe.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("read-only write created a file: %v", err)
	}
	stderr.Reset()
	rwResult, rwErr := helper.Run(context.Background(), sandboxID+"-rw-probe", 1, alloc.Path, []string{"write", "rw-probe.txt"}, strings.NewReader("rw"), nil, &stderr)
	if rwErr != nil || rwResult.ExitCode != 0 {
		t.Fatalf("read-write write probe: exit %d err=%v stderr=%q, want success", rwResult.ExitCode, rwErr, rwResult.Stderr)
	}
	if data, err := os.ReadFile(hostPath("rw-probe.txt")); err != nil || string(data) != "rw" {
		t.Fatalf("read-write probe file = %q err=%v", data, err)
	}
	if err := os.Remove(hostPath("rw-probe.txt")); err != nil {
		t.Fatalf("remove rw probe: %v", err)
	}

	// 3. A file larger than MaxBytes is refused, the partial stream stays
	// within the bound and the helper container is removed.
	out.Reset()
	limited := ExportRequest{TaskID: sandboxID + "-limit", Attempt: 1, Workspace: alloc.Path, Path: "big.bin", Kind: ExportFile, MaxBytes: 1024}
	if _, err := exporter.Export(context.Background(), limited, &out); !errors.Is(err, ErrExportLimitExceeded) {
		t.Fatalf("oversized export = %v, want ErrExportLimitExceeded", err)
	}
	if out.Len() > 1024 {
		t.Errorf("oversized export delivered %d bytes past the 1024 byte bound", out.Len())
	}

	// 4. Missing path and symbolic link are classified, not streamed.
	out.Reset()
	missing := ExportRequest{TaskID: sandboxID + "-missing", Attempt: 1, Workspace: alloc.Path, Path: "nope.txt", Kind: ExportFile}
	if _, err := exporter.Export(context.Background(), missing, &out); !errors.Is(err, ErrExportNotFound) {
		t.Fatalf("missing export = %v, want ErrExportNotFound", err)
	}
	if out.Len() != 0 {
		t.Errorf("missing export delivered %d bytes", out.Len())
	}
	link := ExportRequest{TaskID: sandboxID + "-link", Attempt: 1, Workspace: alloc.Path, Path: "src/link.txt", Kind: ExportFile}
	if _, err := exporter.Export(context.Background(), link, &out); !errors.Is(err, ErrExportRejected) {
		t.Fatalf("symlink export = %v, want ErrExportRejected", err)
	}

	// 5. A directory is exported as a deterministic tar archive that round-trips
	// through the helper's own unpack command.
	out.Reset()
	archive := ExportRequest{TaskID: sandboxID + "-archive", Attempt: 1, Workspace: alloc.Path, Path: "proj", Kind: ExportArchive}
	archiveResult, err := exporter.Export(context.Background(), archive, &out)
	if err != nil {
		t.Fatalf("Export archive: %v", err)
	}
	if archiveResult.SizeBytes != int64(out.Len()) || archiveResult.SHA256 != nodeImportDigest(out.Bytes()) {
		t.Errorf("archive result = %+v, stream is %d bytes / %s", archiveResult, out.Len(), nodeImportDigest(out.Bytes()))
	}
	wantEntries := map[string]string{"main.go": "package main\n", "sub/a.txt": "alpha"}
	gotEntries := map[string]string{}
	reader := tar.NewReader(bytes.NewReader(out.Bytes()))
	dirs := map[string]bool{}
	for {
		header, nextErr := reader.Next()
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			t.Fatalf("read exported tar: %v", nextErr)
		}
		if header.Typeflag == tar.TypeDir {
			dirs[header.Name] = true
			continue
		}
		body, readErr := io.ReadAll(reader)
		if readErr != nil {
			t.Fatalf("read exported entry %s: %v", header.Name, readErr)
		}
		gotEntries[header.Name] = string(body)
	}
	for name, body := range wantEntries {
		if gotEntries[name] != body {
			t.Errorf("archive entry %s = %q, want %q", name, gotEntries[name], body)
		}
	}
	if len(gotEntries) != len(wantEntries) {
		t.Errorf("archive files = %v, want %v", gotEntries, wantEntries)
	}
	if !dirs["empty/"] || !dirs["sub/"] {
		t.Errorf("archive directories = %v, want empty/ and sub/", dirs)
	}

	// A directory holding a symbolic link is refused as a whole.
	linkedDir := ExportRequest{TaskID: sandboxID + "-archive-link", Attempt: 1, Workspace: alloc.Path, Path: "linked", Kind: ExportArchive}
	if _, err := exporter.Export(context.Background(), linkedDir, &out); !errors.Is(err, ErrExportRejected) {
		t.Fatalf("archive with symlink = %v, want ErrExportRejected", err)
	}

	// 6. The time limit is enforced: a deadline shorter than container startup
	// stops the export and reports a timeout.
	out.Reset()
	slow := ExportRequest{TaskID: sandboxID + "-timeout", Attempt: 1, Workspace: alloc.Path, Path: "big.bin", Kind: ExportFile, Timeout: 50 * time.Millisecond}
	if _, err := exporter.Export(context.Background(), slow, &out); !errors.Is(err, ErrExportTimeout) {
		t.Fatalf("timed export = %v, want ErrExportTimeout", err)
	}

	// 7. Exports left the workspace unchanged and no managed container behind.
	if data, err := os.ReadFile(hostPath("src/report.txt")); err != nil || !bytes.Equal(data, report) {
		t.Fatalf("workspace file changed by exports: %q err=%v", data, err)
	}
	if _, err := os.Lstat(hostPath("ro-probe.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("read-only probe left a file: %v", err)
	}
	containers, err := lifecycle.ListManaged(context.Background(), nodeID)
	if err != nil {
		t.Fatalf("ListManaged: %v", err)
	}
	if len(containers) != 0 {
		t.Errorf("managed helper containers left behind: %+v", containers)
	}
}
