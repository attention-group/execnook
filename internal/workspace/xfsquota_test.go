package workspace

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// recordingScript writes every argument of every call to $STUB_LOG, one per
// line, and succeeds.
const recordingScript = `for a in "$@"; do printf '%s\n' "$a"; done >> "$STUB_LOG"
`

// stubQuota returns a runner whose xfs_quota is a shell script, plus an
// accessor for the arguments it recorded.
//
// The stub proves the command shape without a mounted XFS volume. What it
// cannot prove is enforcement; that is the node tests' job, and the split is
// deliberate so an ordinary `go test ./...` never claims a quota was applied.
func stubQuota(t *testing.T, body string) (*XFSQuota, func() []string) {
	t.Helper()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "calls.log")
	binary := filepath.Join(dir, "xfs_quota")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatalf("cannot write the stub xfs_quota: %v", err)
	}
	t.Setenv("STUB_LOG", logPath)
	return &XFSQuota{Mount: t.TempDir(), Binary: binary, Timeout: 5 * time.Second}, func() []string {
		payload, err := os.ReadFile(logPath)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			t.Fatalf("cannot read the stub log: %v", err)
		}
		trimmed := strings.TrimSpace(string(payload))
		if trimmed == "" {
			return nil
		}
		return strings.Split(trimmed, "\n")
	}
}

func TestXFSQuotaPassesByteLimitsWithoutASuffix(t *testing.T) {
	q, calls := stubQuota(t, recordingScript)
	if err := q.SetHardLimits(context.Background(), firstProjectID, Quota{Bytes: 2 << 20, Inodes: 20000}); err != nil {
		t.Fatalf("SetHardLimits: %v", err)
	}
	got := calls()
	want := []string{"-x", "-c", "limit -p bhard=2097152 ihard=20000 10000", q.Mount}
	if len(got) != len(want) {
		t.Fatalf("arguments = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("argument %d = %q, want %q (full call %v)", i, got[i], want[i], got)
		}
	}
	// A suffix would change the unit: xfsprogs reads a bare number as bytes and
	// "b" as filesystem blocks, so appending one silently multiplies the limit
	// by the block size.
	if strings.Contains(got[2], "bhard=2097152b") {
		t.Fatalf("the byte limit was sent with a block suffix: %q", got[2])
	}
}

func TestXFSQuotaAttachesTheProjectToTheDirectory(t *testing.T) {
	q, calls := stubQuota(t, recordingScript)
	path := filepath.Join(q.Mount, "sbx-1")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := q.AssignProject(context.Background(), path, 10042); err != nil {
		t.Fatalf("AssignProject: %v", err)
	}
	got := calls()
	if len(got) != 4 {
		t.Fatalf("arguments = %v, want four", got)
	}
	if want := "project -s -p " + path + " 10042"; got[2] != want {
		t.Fatalf("script = %q, want %q", got[2], want)
	}
	if got[3] != q.Mount {
		t.Fatalf("volume = %q, want %q", got[3], q.Mount)
	}
}

func TestXFSQuotaClearsLimitsWithZero(t *testing.T) {
	q, calls := stubQuota(t, recordingScript)
	if err := q.ClearLimits(context.Background(), 10007); err != nil {
		t.Fatalf("ClearLimits: %v", err)
	}
	got := calls()
	if want := "limit -p bhard=0 ihard=0 10007"; got[2] != want {
		t.Fatalf("script = %q, want %q", got[2], want)
	}
}

func TestXFSQuotaReportsWhatTheCommandSaid(t *testing.T) {
	q, _ := stubQuota(t, `echo "no such volume" >&2
exit 3
`)
	err := q.SetHardLimits(context.Background(), firstProjectID, Quota{Bytes: 1 << 20, Inodes: 10})
	if err == nil {
		t.Fatal("a failing xfs_quota was reported as success")
	}
	if !strings.Contains(err.Error(), "no such volume") {
		t.Fatalf("error %q does not carry the command's message", err)
	}
	if !strings.Contains(err.Error(), "limit -p bhard=1048576 ihard=10 10000") {
		t.Fatalf("error %q does not name the command that failed", err)
	}
}

func TestXFSQuotaRejectsPathsItMustNotActOn(t *testing.T) {
	q, calls := stubQuota(t, recordingScript)
	outside := filepath.Join(t.TempDir(), "sbx-1")
	if err := os.Mkdir(outside, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	cases := []struct {
		name string
		path string
		want string
	}{
		{name: "outside the volume", path: outside, want: "not inside the managed volume"},
		{name: "the volume itself", path: q.Mount, want: "is the volume itself"},
		{name: "relative", path: "sbx-1", want: "must be an absolute path"},
		{name: "whitespace", path: filepath.Join(q.Mount, "a b"), want: "must not contain whitespace"},
		{name: "escaping the volume", path: q.Mount + "/../sbx", want: "not inside the managed volume"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := q.AssignProject(context.Background(), tc.path, firstProjectID)
			if err == nil {
				t.Fatalf("%q was accepted", tc.path)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
	if got := calls(); len(got) != 0 {
		t.Fatalf("xfs_quota was called %v for paths it must refuse", got)
	}
}

func TestXFSQuotaRejectsProjectIDsOutsideTheManagedRange(t *testing.T) {
	q, calls := stubQuota(t, recordingScript)
	for _, id := range []uint32{0, 1, firstProjectID - 1} {
		if err := q.SetHardLimits(context.Background(), id, Quota{Bytes: 1 << 20, Inodes: 10}); err == nil {
			t.Fatalf("project id %d was accepted", id)
		}
		if err := q.ClearLimits(context.Background(), id); err == nil {
			t.Fatalf("project id %d was accepted by ClearLimits", id)
		}
	}
	if got := calls(); len(got) != 0 {
		t.Fatalf("xfs_quota was called %v for unmanaged ids", got)
	}
}

func TestXFSQuotaRejectsALimitItCannotEnforce(t *testing.T) {
	q, calls := stubQuota(t, recordingScript)
	if err := q.SetHardLimits(context.Background(), firstProjectID, Quota{Bytes: -1}); err == nil {
		t.Fatal("a negative byte limit was accepted")
	}
	if got := calls(); len(got) != 0 {
		t.Fatalf("xfs_quota was called %v for an invalid quota", got)
	}
}

func TestNewXFSQuotaRequiresAMountedVolume(t *testing.T) {
	if _, err := NewXFSQuota(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Fatal("a missing volume was accepted")
	}
	if _, err := NewXFSQuota("relative"); err == nil {
		t.Fatal("a relative volume was accepted")
	}
	q, err := NewXFSQuota(t.TempDir())
	if err != nil {
		t.Fatalf("NewXFSQuota: %v", err)
	}
	if q.Binary != "xfs_quota" || q.Timeout != DefaultQuotaTimeout {
		t.Fatalf("defaults = %q / %s, want xfs_quota / %s", q.Binary, q.Timeout, DefaultQuotaTimeout)
	}
}
