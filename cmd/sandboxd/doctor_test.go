package main

import (
	"bytes"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// stubEngine serves a fake Docker Engine /info response on a unix socket. Unix
// socket paths are length limited, hence the short temp directory name.
func stubEngine(t *testing.T, body string) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "exndoc")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	path := filepath.Join(dir, "d.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/info" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return path
}

const healthyInfo = `{
  "ServerVersion": "27.3.1",
  "OSType": "linux",
  "Architecture": "amd64",
  "KernelVersion": "6.8.0-45-generic",
  "DefaultRuntime": "runc",
  "Runtimes": {"runc": {"path": "runc"}, "runsc": {"path": "/usr/local/bin/runsc"}}
}`

func TestDoctorReportsReadyNode(t *testing.T) {
	socket := stubEngine(t, healthyInfo)

	var stdout, stderr bytes.Buffer
	if code := run([]string{"doctor", "-socket", socket}, &stdout, &stderr); code != 0 {
		t.Fatalf("doctor exited with %d: %s", code, stderr.String())
	}
	out := stdout.String()
	for _, want := range []string{"runtime preflight", "socket", "engine", "os", "runtime", "runsc", "sandbox runtime baseline"} {
		if !strings.Contains(out, want) {
			t.Fatalf("doctor output omits %q:\n%s", want, out)
		}
	}
}

func TestDoctorFailsWithoutSocket(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.sock")

	var stdout, stderr bytes.Buffer
	if code := run([]string{"doctor", "-socket", missing}, &stdout, &stderr); code != 1 {
		t.Fatalf("doctor exited with %d, want 1", code)
	}
	if !strings.Contains(stdout.String(), "failed") {
		t.Fatalf("doctor did not report the failed check:\n%s", stdout.String())
	}
	if !strings.Contains(stderr.String(), "runtime preflight failed: socket failed") {
		t.Fatalf("doctor stderr does not diagnose the socket: %s", stderr.String())
	}
}

func TestDoctorHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"doctor", "-h"}, &stdout, &stderr); code != 0 {
		t.Fatalf("doctor help exited with %d: %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "-socket") {
		t.Fatalf("doctor help did not include the socket option: %s", stderr.String())
	}
}

// stubXFSQuota puts an executable xfs_quota that prints body on PATH. The
// doctor check only needs the command to answer, so an empty body is a valid
// report with no projects.
func stubXFSQuota(t *testing.T, body string) {
	t.Helper()
	dir := t.TempDir()
	script := "#!/bin/sh\nprintf '%s' '" + body + "'\nexit 0\n"
	if err := os.WriteFile(filepath.Join(dir, "xfs_quota"), []byte(script), 0o755); err != nil {
		t.Fatalf("write xfs_quota stub: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestDoctorReportsNodeDirectoryChecks(t *testing.T) {
	socket := stubEngine(t, healthyInfo)
	stubXFSQuota(t, "")
	workspaceRoot := t.TempDir()
	stateDir := t.TempDir()

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"doctor", "-socket", socket,
		"-workspace-root", workspaceRoot, "-state-dir", stateDir,
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("doctor exited with %d: %s\n%s", code, stderr.String(), stdout.String())
	}
	out := stdout.String()
	for _, want := range []string{
		"workspace", "answers xfs_quota (0 projects)",
		"state", "is a writable directory",
		"sandbox runtime baseline",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("doctor output omits %q:\n%s", want, out)
		}
	}
	if entries, err := os.ReadDir(stateDir); err != nil || len(entries) != 0 {
		t.Fatalf("state directory kept probe files: entries=%v err=%v", entries, err)
	}
}

func TestDoctorFailsOnMissingWorkspaceAndUnwritableState(t *testing.T) {
	socket := stubEngine(t, healthyInfo)
	stubXFSQuota(t, "")
	missingWorkspace := filepath.Join(t.TempDir(), "absent")
	stateFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(stateFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("write state file: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"doctor", "-socket", socket,
		"-workspace-root", missingWorkspace, "-state-dir", stateFile,
	}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("doctor exited with %d, want 1\n%s", code, stdout.String())
	}
	out := stdout.String()
	for _, want := range []string{"workspace", "failed", "state", "is not a directory"} {
		if !strings.Contains(out, want) {
			t.Fatalf("doctor output omits %q:\n%s", want, out)
		}
	}
	if !strings.Contains(stderr.String(), "node diagnostics failed") {
		t.Fatalf("doctor stderr does not name the failed diagnostics: %s", stderr.String())
	}
}

func TestDoctorFailsWhenXFSQuotaErrors(t *testing.T) {
	socket := stubEngine(t, healthyInfo)
	bin := t.TempDir()
	script := "#!/bin/sh\necho 'xfs_quota: cannot open /proc/mounts' >&2\nexit 1\n"
	if err := os.WriteFile(filepath.Join(bin, "xfs_quota"), []byte(script), 0o755); err != nil {
		t.Fatalf("write failing xfs_quota stub: %v", err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"doctor", "-socket", socket, "-workspace-root", t.TempDir(),
	}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("doctor exited with %d, want 1\n%s", code, stdout.String())
	}
	if !strings.Contains(stdout.String(), "workspace") || !strings.Contains(stdout.String(), "failed") {
		t.Fatalf("doctor did not report the failed workspace check:\n%s", stdout.String())
	}
	if !strings.Contains(stderr.String(), "node diagnostics failed") {
		t.Fatalf("doctor stderr does not name the failed diagnostics: %s", stderr.String())
	}
}

func TestDoctorHelpListsNodeDirectoryFlags(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"doctor", "-h"}, &stdout, &stderr); code != 0 {
		t.Fatalf("doctor help exited with %d: %s", code, stderr.String())
	}
	for _, want := range []string{"-workspace-root", "-state-dir"} {
		if !strings.Contains(stderr.String(), want) {
			t.Fatalf("doctor help omits %q: %s", want, stderr.String())
		}
	}
}

func TestUnknownCommandShowsUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"no-such-command"}, &stdout, &stderr); code != 2 {
		t.Fatalf("unknown command exited with %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "api|doctor") {
		t.Fatalf("usage does not list the known commands: %s", stderr.String())
	}
}
