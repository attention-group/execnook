package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// stubEngine serves a fake Docker Engine on a unix socket in a short temp
// directory. Unix socket paths are length limited, so the directory name is
// kept short instead of using t.TempDir().
func stubEngine(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "exnrt")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	path := filepath.Join(dir, "d.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	server := &http.Server{Handler: handler}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return path
}

// infoHandler answers /info with the given body and status.
func infoHandler(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/info" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}
}

func engineBody(t *testing.T, mutate func(map[string]any)) string {
	t.Helper()
	info := map[string]any{
		"ID":             "FAKE:ENGINE",
		"ServerVersion":  "27.3.1",
		"OSType":         "linux",
		"Architecture":   "amd64",
		"KernelVersion":  "6.8.0-45-generic",
		"DefaultRuntime": "runc",
		"Runtimes": map[string]any{
			"runc":  map[string]any{"path": "runc"},
			"runsc": map[string]any{"path": "/usr/local/bin/runsc"},
		},
	}
	if mutate != nil {
		mutate(info)
	}
	raw, err := json.Marshal(info)
	if err != nil {
		t.Fatalf("marshal stub info: %v", err)
	}
	return string(raw)
}

func runPreflight(t *testing.T, opts Options) (*Report, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return Preflight(ctx, opts)
}

func checkByName(t *testing.T, report *Report, name string) Check {
	t.Helper()
	for _, check := range report.Checks {
		if check.Name == name {
			return check
		}
	}
	t.Fatalf("report has no %q check: %v", name, report.Checks)
	return Check{}
}

func TestPreflightAcceptsLinuxNodeWithRunsc(t *testing.T) {
	socket := stubEngine(t, infoHandler(http.StatusOK, engineBody(t, nil)))

	report, err := runPreflight(t, Options{SocketPath: socket})
	if err != nil {
		t.Fatalf("preflight rejected a healthy node: %v", err)
	}
	if !report.OK() {
		t.Fatalf("report not OK: %s", report.String())
	}
	if len(report.Checks) != 4 {
		t.Fatalf("want 4 checks, got %d: %s", len(report.Checks), report.String())
	}
	if report.EngineVersion != "27.3.1" || report.OSType != "linux" || report.Architecture != "amd64" {
		t.Fatalf("engine facts not recorded: %+v", report)
	}
	if got, want := strings.Join(report.Runtimes, ","), "runc,runsc"; got != want {
		t.Fatalf("runtime list = %q, want %q", got, want)
	}
	runtimeCheck := checkByName(t, report, CheckRuntime)
	if !strings.Contains(runtimeCheck.Detail, "/usr/local/bin/runsc") {
		t.Fatalf("runtime check omits the registered path: %q", runtimeCheck.Detail)
	}
}

func TestPreflightRejectsNonLinuxNode(t *testing.T) {
	body := engineBody(t, func(info map[string]any) { info["OSType"] = "windows" })
	socket := stubEngine(t, infoHandler(http.StatusOK, body))

	report, err := runPreflight(t, Options{SocketPath: socket})
	if err == nil {
		t.Fatal("preflight accepted a non-Linux node")
	}
	var preflightErr *PreflightError
	if !errors.As(err, &preflightErr) {
		t.Fatalf("error is not *PreflightError: %T", err)
	}
	if preflightErr.Report != report {
		t.Fatal("error does not carry the returned report")
	}
	osCheck := checkByName(t, report, CheckOS)
	if osCheck.Satisfied() {
		t.Fatal("os check passed on a windows engine")
	}
	if !strings.Contains(osCheck.Detail, "windows") || osCheck.Remedy == "" {
		t.Fatalf("os check is not diagnosable: %+v", osCheck)
	}
	if !checkByName(t, report, CheckSocket).Satisfied() {
		t.Fatal("socket check should still pass")
	}
}

func TestPreflightRejectsNonAmd64Node(t *testing.T) {
	body := engineBody(t, func(info map[string]any) { info["Architecture"] = "arm64" })
	socket := stubEngine(t, infoHandler(http.StatusOK, body))

	report, err := runPreflight(t, Options{SocketPath: socket})
	if err == nil {
		t.Fatal("preflight accepted an arm64 node")
	}
	osCheck := checkByName(t, report, CheckOS)
	if osCheck.Satisfied() || !strings.Contains(osCheck.Detail, "arm64") {
		t.Fatalf("os check = %+v", osCheck)
	}
}

func TestPreflightAcceptsEngineMachineTypeSpellings(t *testing.T) {
	// Docker answers /info with the machine type it reads from the node, so an
	// amd64 node reports "x86_64" rather than Go's "amd64". Both spellings name
	// the same required baseline and must be accepted; a real node was rejected
	// before this was normalised.
	for _, arch := range []string{"amd64", "x86_64", "X86_64", " amd64 "} {
		arch := arch
		t.Run(arch, func(t *testing.T) {
			body := engineBody(t, func(info map[string]any) { info["Architecture"] = arch })
			socket := stubEngine(t, infoHandler(http.StatusOK, body))

			report, err := runPreflight(t, Options{SocketPath: socket})
			if err != nil {
				t.Fatalf("architecture %q rejected: %v", arch, err)
			}
			if !report.OK() {
				t.Fatalf("architecture %q did not satisfy preflight: %s", arch, report.String())
			}
			// The raw engine value is still recorded verbatim as an observed fact.
			if report.Architecture != arch {
				t.Fatalf("recorded architecture = %q, want the raw %q", report.Architecture, arch)
			}
		})
	}
}

func TestPreflightRejectsForeignMachineTypes(t *testing.T) {
	for _, arch := range []string{"aarch64", "arm64", "armv7l", "i686", "riscv64", ""} {
		arch := arch
		t.Run(arch, func(t *testing.T) {
			body := engineBody(t, func(info map[string]any) { info["Architecture"] = arch })
			socket := stubEngine(t, infoHandler(http.StatusOK, body))

			report, err := runPreflight(t, Options{SocketPath: socket})
			if err == nil {
				t.Fatalf("preflight accepted architecture %q", arch)
			}
			osCheck := checkByName(t, report, CheckOS)
			if osCheck.Satisfied() {
				t.Fatalf("os check passed for architecture %q", arch)
			}
			if osCheck.Remedy == "" {
				t.Fatalf("os check for %q has no remedy: %+v", arch, osCheck)
			}
		})
	}
}

func TestPreflightRejectsEngineWithoutRunsc(t *testing.T) {
	body := engineBody(t, func(info map[string]any) {
		info["Runtimes"] = map[string]any{"runc": map[string]any{"path": "runc"}}
	})
	socket := stubEngine(t, infoHandler(http.StatusOK, body))

	report, err := runPreflight(t, Options{SocketPath: socket})
	if err == nil {
		t.Fatal("preflight accepted an engine without runsc")
	}
	runtimeCheck := checkByName(t, report, CheckRuntime)
	if runtimeCheck.Satisfied() {
		t.Fatal("runtime check passed without runsc")
	}
	if !strings.Contains(runtimeCheck.Detail, "not registered") || !strings.Contains(runtimeCheck.Detail, "runc") {
		t.Fatalf("runtime check does not name what is missing and what exists: %q", runtimeCheck.Detail)
	}
	if !strings.Contains(err.Error(), "runtime failed") {
		t.Fatalf("error does not name the failed check: %v", err)
	}
}

func TestPreflightRejectsEngineWithoutAnyRuntime(t *testing.T) {
	body := engineBody(t, func(info map[string]any) { info["Runtimes"] = map[string]any{} })
	socket := stubEngine(t, infoHandler(http.StatusOK, body))

	report, err := runPreflight(t, Options{SocketPath: socket})
	if err == nil {
		t.Fatal("preflight accepted an engine without runtimes")
	}
	if detail := checkByName(t, report, CheckRuntime).Detail; !strings.Contains(detail, "registered no container runtimes") {
		t.Fatalf("unexpected runtime detail: %q", detail)
	}
}

func TestPreflightReportsMissingSocket(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.sock")

	report, err := runPreflight(t, Options{SocketPath: missing})
	if err == nil {
		t.Fatal("preflight accepted a missing socket")
	}
	socketCheck := checkByName(t, report, CheckSocket)
	if socketCheck.Satisfied() || !strings.Contains(socketCheck.Detail, "no such file") {
		t.Fatalf("socket check = %+v", socketCheck)
	}
	for _, name := range []string{CheckEngine, CheckOS, CheckRuntime} {
		if got := checkByName(t, report, name).Status; got != StatusUnknown {
			t.Fatalf("%s check status = %q, want %q", name, got, StatusUnknown)
		}
	}
	if !strings.Contains(report.String(), "remedy:") {
		t.Fatalf("report prints no remedy:\n%s", report.String())
	}
}

func TestPreflightReportsNonSocketPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "regular.sock")
	if err := os.WriteFile(path, []byte("not a socket"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	report, err := runPreflight(t, Options{SocketPath: path})
	if err == nil {
		t.Fatal("preflight accepted a regular file as socket")
	}
	if detail := checkByName(t, report, CheckSocket).Detail; !strings.Contains(detail, "not a unix socket") {
		t.Fatalf("socket check detail = %q", detail)
	}
}

func TestPreflightReportsEngineHTTPFailure(t *testing.T) {
	socket := stubEngine(t, infoHandler(http.StatusInternalServerError, "engine is starting\n"))

	report, err := runPreflight(t, Options{SocketPath: socket})
	if err == nil {
		t.Fatal("preflight accepted a failing engine")
	}
	engineCheck := checkByName(t, report, CheckEngine)
	if engineCheck.Satisfied() || !strings.Contains(engineCheck.Detail, "HTTP 500") {
		t.Fatalf("engine check = %+v", engineCheck)
	}
	if !strings.Contains(engineCheck.Detail, "engine is starting") {
		t.Fatalf("engine check drops the engine message: %q", engineCheck.Detail)
	}
	if got := checkByName(t, report, CheckRuntime).Status; got != StatusUnknown {
		t.Fatalf("runtime check status = %q, want %q", got, StatusUnknown)
	}
}

func TestPreflightReportsMalformedEngineResponse(t *testing.T) {
	socket := stubEngine(t, infoHandler(http.StatusOK, "{not json"))

	report, err := runPreflight(t, Options{SocketPath: socket})
	if err == nil {
		t.Fatal("preflight accepted a malformed /info response")
	}
	if detail := checkByName(t, report, CheckEngine).Detail; !strings.Contains(detail, "not valid /info JSON") {
		t.Fatalf("engine check detail = %q", detail)
	}
}

func TestPreflightRejectsRemoteDockerHost(t *testing.T) {
	t.Setenv("DOCKER_HOST", "tcp://10.0.0.5:2375")

	report, err := runPreflight(t, Options{})
	if err == nil {
		t.Fatal("preflight accepted a remote docker endpoint")
	}
	if report.SocketPath != "tcp://10.0.0.5:2375" {
		t.Fatalf("report does not name the rejected endpoint: %q", report.SocketPath)
	}
	if detail := checkByName(t, report, CheckSocket).Detail; !strings.Contains(detail, "remote engine") {
		t.Fatalf("socket check detail = %q", detail)
	}
}

func TestPreflightUsesUnixDockerHost(t *testing.T) {
	path := stubEngine(t, infoHandler(http.StatusOK, engineBody(t, nil)))
	t.Setenv("DOCKER_HOST", "unix://"+path)

	report, err := runPreflight(t, Options{})
	if err != nil {
		t.Fatalf("preflight rejected DOCKER_HOST unix endpoint: %v", err)
	}
	if report.SocketPath != path {
		t.Fatalf("resolved socket = %q, want %q", report.SocketPath, path)
	}
}

func TestPreflightDefaultsToStandardSocketPath(t *testing.T) {
	t.Setenv("DOCKER_HOST", "")
	path, err := resolveSocket("")
	if err != nil {
		t.Fatalf("resolveSocket: %v", err)
	}
	if path != DefaultSocketPath {
		t.Fatalf("default socket = %q, want %q", path, DefaultSocketPath)
	}
}

func TestReportStringNamesEveryCheck(t *testing.T) {
	socket := stubEngine(t, infoHandler(http.StatusOK, engineBody(t, nil)))
	report, err := runPreflight(t, Options{SocketPath: socket})
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	rendered := report.String()
	for _, name := range []string{CheckSocket, CheckEngine, CheckOS, CheckRuntime} {
		if !strings.Contains(rendered, name) {
			t.Fatalf("report omits %q:\n%s", name, rendered)
		}
	}
	if !strings.Contains(rendered, socket) {
		t.Fatalf("report omits the socket path:\n%s", rendered)
	}
	if strings.Contains(rendered, "remedy:") {
		t.Fatalf("healthy report prints a remedy:\n%s", rendered)
	}
}
