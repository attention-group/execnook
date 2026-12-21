package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func testExportRequest(path string, kind ExportKind) ExportRequest {
	return ExportRequest{
		TaskID:    "op-export-1",
		Attempt:   3,
		Workspace: "/srv/execnook-workspaces/sbx-1",
		Path:      path,
		Kind:      kind,
	}
}

func newTestExporter(t *testing.T, engine *importEngine, opts ...func(*HelperOptions)) *Exporter {
	t.Helper()
	lifecycle := startImportEngine(t, engine)
	helperOpts := HelperOptions{Lifecycle: lifecycle, NodeID: "node-a"}
	for _, opt := range opts {
		opt(&helperOpts)
	}
	helper, err := NewHelper(helperOpts)
	if err != nil {
		t.Fatalf("NewHelper: %v", err)
	}
	exporter, err := NewExporter(helper)
	if err != nil {
		t.Fatalf("NewExporter: %v", err)
	}
	return exporter
}

func (e *importEngine) deleteCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.deletes
}

func TestExporterExportFileStreamsThroughReadOnlyHelper(t *testing.T) {
	payload := "exported workspace bytes\n"
	engine := newImportEngine(t, importScript{exitCode: 0, stdout: payload})
	exporter := newTestExporter(t, engine)

	var out bytes.Buffer
	result, err := exporter.Export(context.Background(), testExportRequest("src/report.txt", ExportFile), &out)
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if out.String() != payload {
		t.Errorf("output = %q, want %q", out.String(), payload)
	}
	if result.Path != "src/report.txt" || result.Kind != ExportFile {
		t.Errorf("result = %+v", result)
	}
	if result.SizeBytes != int64(len(payload)) || result.SHA256 != sha256Hex([]byte(payload)) {
		t.Errorf("size/digest = %d/%s, want %d/%s", result.SizeBytes, result.SHA256, len(payload), sha256Hex([]byte(payload)))
	}

	runs := engine.observed()
	if len(runs) != 1 {
		t.Fatalf("helper runs = %d, want 1", len(runs))
	}
	wantArgs := []string{HelperBinary, "read", "src/report.txt"}
	if strings.Join(runs[0].args, " ") != strings.Join(wantArgs, " ") {
		t.Errorf("helper argv = %v, want %v", runs[0].args, wantArgs)
	}
	if len(runs[0].binds) != 1 || runs[0].binds[0] != "/srv/execnook-workspaces/sbx-1:/workspace:ro" {
		t.Errorf("workspace bind = %v, want a read-only bind", runs[0].binds)
	}
	if len(runs[0].stdin) != 0 {
		t.Errorf("export sent %d stdin bytes, want none", len(runs[0].stdin))
	}
	if got := engine.deleteCount(); got != 1 {
		t.Errorf("container deletes = %d, want 1", got)
	}
}

func TestExporterExportArchiveUsesPack(t *testing.T) {
	payload := "tar-stream-bytes"
	engine := newImportEngine(t, importScript{exitCode: 0, stdout: payload})
	exporter := newTestExporter(t, engine)

	var out bytes.Buffer
	result, err := exporter.Export(context.Background(), testExportRequest("proj", ExportArchive), &out)
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if out.String() != payload || result.SizeBytes != int64(len(payload)) || result.SHA256 != sha256Hex([]byte(payload)) {
		t.Errorf("result = %+v output %q", result, out.String())
	}
	runs := engine.observed()
	if len(runs) != 1 || strings.Join(runs[0].args, " ") != HelperBinary+" pack proj" {
		t.Fatalf("helper argv = %v, want pack proj", runs)
	}
	if len(runs[0].binds) != 1 || !strings.HasSuffix(runs[0].binds[0], ":/workspace:ro") {
		t.Errorf("workspace bind = %v, want a read-only bind", runs[0].binds)
	}
}

func TestExporterExportEmptyOutputHasEmptyDigest(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 0})
	exporter := newTestExporter(t, engine)
	var out bytes.Buffer
	result, err := exporter.Export(context.Background(), testExportRequest("empty.bin", ExportFile), &out)
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if result.SizeBytes != 0 || result.SHA256 != sha256Hex(nil) {
		t.Errorf("result = %+v, want 0 bytes and the empty SHA-256", result)
	}
}

func TestExporterExportDefaultsAndValidation(t *testing.T) {
	req := testExportRequest("a/b.txt", ExportFile)
	normalized, err := req.normalize()
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if normalized.MaxBytes != DefaultExportMaxBytes || normalized.Timeout != DefaultExportTimeout {
		t.Errorf("defaults = %d / %s, want %d / %s", normalized.MaxBytes, normalized.Timeout, DefaultExportMaxBytes, DefaultExportTimeout)
	}
	if normalized.Path != "a/b.txt" {
		t.Errorf("path = %q", normalized.Path)
	}

	invalid := map[string]ExportRequest{
		"missing task":       {Attempt: 1, Workspace: "/w", Path: "a", Kind: ExportFile},
		"missing workspace":  {TaskID: "t", Attempt: 1, Path: "a", Kind: ExportFile},
		"zero attempt":       {TaskID: "t", Workspace: "/w", Path: "a", Kind: ExportFile},
		"empty path":         {TaskID: "t", Attempt: 1, Workspace: "/w", Kind: ExportFile},
		"absolute path":      {TaskID: "t", Attempt: 1, Workspace: "/w", Path: "/etc/passwd", Kind: ExportFile},
		"parent path":        {TaskID: "t", Attempt: 1, Workspace: "/w", Path: "../escape", Kind: ExportFile},
		"unknown kind":       {TaskID: "t", Attempt: 1, Workspace: "/w", Path: "a", Kind: "symlink"},
		"negative max bytes": {TaskID: "t", Attempt: 1, Workspace: "/w", Path: "a", Kind: ExportFile, MaxBytes: -1},
		"negative timeout":   {TaskID: "t", Attempt: 1, Workspace: "/w", Path: "a", Kind: ExportFile, Timeout: -time.Second},
	}
	for name, bad := range invalid {
		if _, err := bad.normalize(); !errors.Is(err, ErrExportInvalidRequest) {
			t.Errorf("%s: normalize = %v, want ErrExportInvalidRequest", name, err)
		}
	}

	engine := newImportEngine(t)
	exporter := newTestExporter(t, engine)
	if _, err := exporter.Export(context.Background(), req, nil); !errors.Is(err, ErrExportInvalidRequest) {
		t.Errorf("nil writer: %v, want ErrExportInvalidRequest", err)
	}
	if runs := engine.observed(); len(runs) != 0 {
		t.Errorf("invalid requests started %d helper runs, want 0", len(runs))
	}
	if _, err := NewExporter(nil); err == nil {
		t.Error("NewExporter(nil) accepted a nil helper")
	}
}

func TestExporterClassifiesHelperFailures(t *testing.T) {
	cases := []struct {
		name string
		code int64
		want error
	}{
		{"invalid path", 3, ErrExportRejected},
		{"symlink or non-regular", 4, ErrExportRejected},
		{"pack limit", 5, ErrExportLimitExceeded},
		{"not found", 9, ErrExportNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newImportEngine(t, importScript{exitCode: tc.code, stderr: "helper detail"})
			exporter := newTestExporter(t, engine)
			var out bytes.Buffer
			_, err := exporter.Export(context.Background(), testExportRequest("x", ExportFile), &out)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Export = %v, want %v", err, tc.want)
			}
			if !strings.Contains(err.Error(), "helper detail") {
				t.Errorf("error %q lost the helper diagnostics", err)
			}
			if out.Len() != 0 {
				t.Errorf("failed export wrote %d bytes", out.Len())
			}
			if got := engine.deleteCount(); got != 1 {
				t.Errorf("container deletes = %d, want 1", got)
			}
		})
	}

	// Exit 2 is a helper/image contract failure, not a workspace outcome.
	engine := newImportEngine(t, importScript{exitCode: 2, stderr: "unknown command"})
	exporter := newTestExporter(t, engine)
	var out bytes.Buffer
	_, err := exporter.Export(context.Background(), testExportRequest("x", ExportArchive), &out)
	if err == nil || errors.Is(err, ErrExportRejected) || errors.Is(err, ErrExportLimitExceeded) {
		t.Errorf("exit 2 error = %v, want an unclassified helper failure", err)
	}
}

func TestExporterSizeLimitStopsAndRemovesHelper(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 0, stdout: strings.Repeat("x", 64)})
	exporter := newTestExporter(t, engine)
	req := testExportRequest("big.bin", ExportFile)
	req.MaxBytes = 16
	var out bytes.Buffer
	_, err := exporter.Export(context.Background(), req, &out)
	if !errors.Is(err, ErrExportLimitExceeded) {
		t.Fatalf("Export = %v, want ErrExportLimitExceeded", err)
	}
	if out.Len() > 16 {
		t.Errorf("wrote %d bytes past the 16 byte bound", out.Len())
	}
	if got := engine.deleteCount(); got != 1 {
		t.Errorf("container deletes = %d, want 1", got)
	}
}

func TestExporterTimeoutStopsAndRemovesHelper(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 0, holdWait: true})
	exporter := newTestExporter(t, engine)
	req := testExportRequest("slow.bin", ExportFile)
	req.Timeout = 40 * time.Millisecond
	var out bytes.Buffer
	started := time.Now()
	_, err := exporter.Export(context.Background(), req, &out)
	if !errors.Is(err, ErrExportTimeout) {
		t.Fatalf("Export = %v, want ErrExportTimeout", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Errorf("timed-out export took %s", elapsed)
	}
	if got := engine.deleteCount(); got != 1 {
		t.Errorf("container deletes = %d, want 1", got)
	}
}

func TestExporterParentCancellationIsReported(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 0, holdWait: true})
	exporter := newTestExporter(t, engine)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	var out bytes.Buffer
	_, err := exporter.Export(ctx, testExportRequest("slow.bin", ExportFile), &out)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Export = %v, want context.Canceled", err)
	}
	if errors.Is(err, ErrExportTimeout) {
		t.Errorf("parent cancellation misreported as timeout: %v", err)
	}
	if got := engine.deleteCount(); got != 1 {
		t.Errorf("container deletes = %d, want 1", got)
	}
}

type failingWriter struct{ err error }

func (w failingWriter) Write(p []byte) (int, error) { return 0, w.err }

func TestExporterWriterFailureAbortsAndRemovesHelper(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 0, stdout: "some bytes"})
	exporter := newTestExporter(t, engine)
	writeErr := errors.New("disk went away")
	_, err := exporter.Export(context.Background(), testExportRequest("a.txt", ExportFile), failingWriter{err: writeErr})
	if !errors.Is(err, writeErr) {
		t.Fatalf("Export = %v, want the writer error", err)
	}
	if got := engine.deleteCount(); got != 1 {
		t.Errorf("container deletes = %d, want 1", got)
	}
}

func TestHelperRequestReadOnlyModes(t *testing.T) {
	lifecycle := startImportEngine(t, newImportEngine(t))
	helper, err := NewHelper(HelperOptions{Lifecycle: lifecycle, NodeID: "node-a"})
	if err != nil {
		t.Fatalf("NewHelper: %v", err)
	}
	readWrite, err := helper.Request("t", 1, "/srv/ws", []string{"read", "a"})
	if err != nil || readWrite.ReadOnly {
		t.Errorf("Request ReadOnly = %v err=%v, want read-write", readWrite.ReadOnly, err)
	}
	readOnly, err := helper.RequestReadOnly("t", 1, "/srv/ws", []string{"read", "a"})
	if err != nil || !readOnly.ReadOnly {
		t.Errorf("RequestReadOnly ReadOnly = %v err=%v, want read-only", readOnly.ReadOnly, err)
	}
	if strings.Join(readOnly.Args, " ") != HelperBinary+" read a" || readOnly.Kind != runtime.KindFiles {
		t.Errorf("RequestReadOnly = %+v", readOnly)
	}
}
