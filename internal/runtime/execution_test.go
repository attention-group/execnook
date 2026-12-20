package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

// validExecutionSpec is the baseline that individual tests mutate. It must
// always build; a test that expects an error breaks exactly one field.
func validExecutionSpec() ExecutionSpec {
	return ExecutionSpec{
		ExecutionID: "exe_01hzy",
		Attempt:     1,
		NodeID:      "node-a",
		Image:       "registry.internal/execnook/go-template:1.0.0",
		Workspace:   "/srv/execnook/workspaces/sbx_01",
		Command: Command{
			Argv: []string{"/bin/sh", "-c", "go test ./..."},
			CWD:  "src/app",
			Env:  map[string]string{"GOFLAGS": "-mod=readonly", "CI": "true"},
		},
	}
}

// TestBuildExecutionBuildsTheConfirmedExecRequest is the unit half of D12.1:
// an accepted command becomes a KindExec request with the deterministic name
// and the user fields carried over, and nothing in it can widen the profile.
func TestBuildExecutionBuildsTheConfirmedExecRequest(t *testing.T) {
	spec := validExecutionSpec()
	spec.Limits = Limits{NanoCPUs: 2_000_000_000, MemoryBytes: 1 << 30, PidsLimit: 128, TmpfsBytes: 8 << 20}

	req, err := BuildExecution(spec)
	if err != nil {
		t.Fatalf("BuildExecution: %v", err)
	}
	if want := "exn-exe_01hzy-exec-1"; req.Name != want {
		t.Errorf("name = %q, want the deterministic %q", req.Name, want)
	}
	if req.Kind != KindExec {
		t.Errorf("kind = %q, want %q", req.Kind, KindExec)
	}
	if req.TaskID != spec.ExecutionID || req.Attempt != 1 || req.NodeID != "node-a" {
		t.Errorf("identity = (%q, %d, %q), want the execution's own", req.TaskID, req.Attempt, req.NodeID)
	}
	if req.ReadOnly {
		t.Error("an execution mounts its workspace read-write")
	}
	if !reflect.DeepEqual(req.Args, spec.Command.Argv) {
		t.Errorf("args = %q, want argv verbatim %q", req.Args, spec.Command.Argv)
	}
	if req.WorkDir != "src/app" {
		t.Errorf("work dir = %q, want src/app", req.WorkDir)
	}
	if want := []string{"CI=true", "GOFLAGS=-mod=readonly"}; !reflect.DeepEqual(req.Env, want) {
		t.Errorf("env = %q, want sorted %q", req.Env, want)
	}
	if req.Limits != spec.Limits {
		t.Errorf("limits = %+v, want %+v", req.Limits, spec.Limits)
	}

	profile, err := BuildProfile(req)
	if err != nil {
		t.Fatalf("BuildProfile(built request): %v", err)
	}
	if profile.User != "65532:65532" || profile.HostConfig.Runtime != RequiredRuntime {
		t.Errorf("profile lost isolation: user=%q runtime=%q", profile.User, profile.HostConfig.Runtime)
	}
	if profile.HostConfig.NetworkMode != NetworkNone || !profile.HostConfig.ReadonlyRootfs {
		t.Errorf("profile network=%q readonly=%v, want none and read-only root", profile.HostConfig.NetworkMode, profile.HostConfig.ReadonlyRootfs)
	}
	if profile.WorkingDir != "/workspace/src/app" {
		t.Errorf("container working dir = %q, want /workspace/src/app", profile.WorkingDir)
	}
	if !reflect.DeepEqual(profile.Entrypoint, spec.Command.Argv) {
		t.Errorf("entrypoint = %q, want argv verbatim", profile.Entrypoint)
	}
	if profile.Cmd == nil || len(profile.Cmd) != 0 {
		t.Errorf("cmd = %#v, want a non-nil empty slice so the image CMD is cleared", profile.Cmd)
	}
	if profile.OpenStdin || profile.StdinOnce {
		t.Error("an execution container must not open stdin")
	}
	if len(profile.HostConfig.Binds) != 1 || profile.HostConfig.Binds[0] != spec.Workspace+":/workspace:rw" {
		t.Errorf("binds = %q, want the workspace mounted read-write at /workspace", profile.HostConfig.Binds)
	}
	if profile.HostConfig.MemorySwap != profile.HostConfig.Memory {
		t.Errorf("memory swap = %d, want %d (swap disabled)", profile.HostConfig.MemorySwap, profile.HostConfig.Memory)
	}
}

// TestBuildExecutionNormalisesWorkingDirectory covers the canonical forms of
// cwd. Both "", "." and a trailing slash mean the workspace root or the same
// relative directory; ".." anywhere is refused before path.Clean can hide it.
func TestBuildExecutionNormalisesWorkingDirectory(t *testing.T) {
	cases := []struct {
		cwd      string
		want     string
		wantWork string
	}{
		{cwd: "", want: "", wantWork: "/workspace"},
		{cwd: ".", want: "", wantWork: "/workspace"},
		{cwd: "src/app", want: "src/app", wantWork: "/workspace/src/app"},
		{cwd: "src/./app/", want: "src/app", wantWork: "/workspace/src/app"},
		{cwd: "out", want: "out", wantWork: "/workspace/out"},
	}
	for _, tc := range cases {
		spec := validExecutionSpec()
		spec.Command.CWD = tc.cwd
		req, err := BuildExecution(spec)
		if err != nil {
			t.Errorf("BuildExecution(cwd=%q): %v", tc.cwd, err)
			continue
		}
		if req.WorkDir != tc.want {
			t.Errorf("cwd %q: work dir = %q, want %q", tc.cwd, req.WorkDir, tc.want)
		}
		profile, err := BuildProfile(req)
		if err != nil {
			t.Errorf("BuildProfile(cwd=%q): %v", tc.cwd, err)
			continue
		}
		if profile.WorkingDir != tc.wantWork {
			t.Errorf("cwd %q: container working dir = %q, want %q", tc.cwd, profile.WorkingDir, tc.wantWork)
		}
	}
}

// TestBuildExecutionEnvironmentIsDeterministic proves the create request is a
// function of the request: the same map renders the same sorted list every
// time, empty and nil maps render an empty list rather than nil.
func TestBuildExecutionEnvironmentIsDeterministic(t *testing.T) {
	spec := validExecutionSpec()
	spec.Command.Env = map[string]string{"ZED": "1", "ALPHA": "a=b c", "BETA": ""}
	first, err := BuildExecution(spec)
	if err != nil {
		t.Fatalf("BuildExecution: %v", err)
	}
	for i := 0; i < 8; i++ {
		again, err := BuildExecution(spec)
		if err != nil {
			t.Fatalf("BuildExecution #%d: %v", i, err)
		}
		if !reflect.DeepEqual(again.Env, first.Env) {
			t.Fatalf("env order changed between runs: %q vs %q", again.Env, first.Env)
		}
	}
	if want := []string{"ALPHA=a=b c", "BETA=", "ZED=1"}; !reflect.DeepEqual(first.Env, want) {
		t.Errorf("env = %q, want %q", first.Env, want)
	}

	spec.Command.Env = nil
	empty, err := BuildExecution(spec)
	if err != nil {
		t.Fatalf("BuildExecution(nil env): %v", err)
	}
	if empty.Env == nil || len(empty.Env) != 0 {
		t.Errorf("env = %#v, want a non-nil empty slice", empty.Env)
	}
}

// TestBuildExecutionRejectsUnsafeRequests covers every field a task could
// use to widen or break the execution. Each rejection must be a ConfigError
// naming the field and must not return a partial request.
func TestBuildExecutionRejectsUnsafeRequests(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*ExecutionSpec)
		field  string
	}{
		{"empty argv", func(s *ExecutionSpec) { s.Command.Argv = nil }, "argv"},
		{"empty executable", func(s *ExecutionSpec) { s.Command.Argv = []string{"", "x"} }, "argv[0]"},
		{"nul in later arg", func(s *ExecutionSpec) { s.Command.Argv = []string{"/bin/echo", "a\x00b"} }, "argv[1]"},
		{"invalid utf8 arg", func(s *ExecutionSpec) { s.Command.Argv = []string{"/bin/echo", "\xff"} }, "argv[1]"},
		{"absolute cwd", func(s *ExecutionSpec) { s.Command.CWD = "/etc" }, "cwd"},
		{"absolute workspace cwd", func(s *ExecutionSpec) { s.Command.CWD = "/workspace" }, "cwd"},
		{"parent traversal", func(s *ExecutionSpec) { s.Command.CWD = "../outside" }, "cwd"},
		{"nested traversal", func(s *ExecutionSpec) { s.Command.CWD = "src/../../etc" }, "cwd"},
		{"backslash cwd", func(s *ExecutionSpec) { s.Command.CWD = "src\\app" }, "cwd"},
		{"nul cwd", func(s *ExecutionSpec) { s.Command.CWD = "src\x00" }, "cwd"},
		{"invalid utf8 cwd", func(s *ExecutionSpec) { s.Command.CWD = "\xff" }, "cwd"},
		{"empty env key", func(s *ExecutionSpec) { s.Command.Env = map[string]string{"": "x"} }, "env."},
		{"numeric env key", func(s *ExecutionSpec) { s.Command.Env = map[string]string{"1BAD": "x"} }, "env.1BAD"},
		{"dashed env key", func(s *ExecutionSpec) { s.Command.Env = map[string]string{"A-B": "x"} }, "env.A-B"},
		{"space env key", func(s *ExecutionSpec) { s.Command.Env = map[string]string{"A B": "x"} }, "env.A B"},
		{"nul env value", func(s *ExecutionSpec) { s.Command.Env = map[string]string{"A": "x\x00y"} }, "env.A"},
		{"invalid utf8 env value", func(s *ExecutionSpec) { s.Command.Env = map[string]string{"A": "\xff"} }, "env.A"},
		{"empty execution id", func(s *ExecutionSpec) { s.ExecutionID = "" }, "execution id"},
		{"leading dash execution id", func(s *ExecutionSpec) { s.ExecutionID = "-lead" }, "execution id"},
		{"space execution id", func(s *ExecutionSpec) { s.ExecutionID = "exe 1" }, "execution id"},
		{"overlong execution id", func(s *ExecutionSpec) { s.ExecutionID = strings.Repeat("a", 129) }, "execution id"},
		{"zero attempt", func(s *ExecutionSpec) { s.Attempt = 0 }, "attempt"},
		{"negative attempt", func(s *ExecutionSpec) { s.Attempt = -1 }, "attempt"},
		{"empty node", func(s *ExecutionSpec) { s.NodeID = "" }, "node id"},
		{"bad node", func(s *ExecutionSpec) { s.NodeID = "node a" }, "node id"},
		{"empty image", func(s *ExecutionSpec) { s.Image = "" }, "image"},
		{"image with whitespace", func(s *ExecutionSpec) { s.Image = "go template:1" }, "image"},
		{"relative workspace", func(s *ExecutionSpec) { s.Workspace = "workspaces/sbx" }, "workspace"},
		{"workspace root", func(s *ExecutionSpec) { s.Workspace = "/" }, "workspace"},
		{"unclean workspace", func(s *ExecutionSpec) { s.Workspace = "/srv/execnook/../sbx" }, "workspace"},
		{"negative cpu limit", func(s *ExecutionSpec) { s.Limits = Limits{NanoCPUs: -1} }, "limits"},
		{"negative memory limit", func(s *ExecutionSpec) { s.Limits = Limits{MemoryBytes: -1} }, "limits"},
		{"negative pids limit", func(s *ExecutionSpec) { s.Limits = Limits{PidsLimit: -1} }, "limits"},
		{"negative tmpfs limit", func(s *ExecutionSpec) { s.Limits = Limits{TmpfsBytes: -1} }, "limits"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := validExecutionSpec()
			tc.mutate(&spec)
			req, err := BuildExecution(spec)
			if err == nil {
				t.Fatalf("BuildExecution succeeded for an invalid request, got %+v", req)
			}
			if req.Name != "" || req.Args != nil || req.Env != nil {
				t.Errorf("a rejected request must be zero, got %+v", req)
			}
			if tc.field == "env." {
				var cfgErr *ConfigError
				if !errors.As(err, &cfgErr) || !strings.HasPrefix(cfgErr.Field, "env.") {
					t.Fatalf("error = %v, want a ConfigError under env.", err)
				}
				return
			}
			assertConfigError(t, err, tc.field)
		})
	}
}

// TestBuildExecutionCopiesTheCommand proves the built request owns its slice
// and values: the caller editing its argv or env map after the call cannot
// change what was validated or what Docker will be asked to run.
func TestBuildExecutionCopiesTheCommand(t *testing.T) {
	spec := validExecutionSpec()
	spec.Command.Env = map[string]string{"CI": "true"}
	req, err := BuildExecution(spec)
	if err != nil {
		t.Fatalf("BuildExecution: %v", err)
	}

	spec.Command.Argv[0] = "/evil"
	spec.Command.Argv = append(spec.Command.Argv, "extra")
	spec.Command.Env["CI"] = "false"
	spec.Command.Env["INJECTED"] = "1"

	if want := []string{"/bin/sh", "-c", "go test ./..."}; !reflect.DeepEqual(req.Args, want) {
		t.Errorf("args aliased the caller's slice: %q", req.Args)
	}
	if want := []string{"CI=true"}; !reflect.DeepEqual(req.Env, want) {
		t.Errorf("env aliased the caller's map: %q", req.Env)
	}
}

// TestCreateSendsExecutionArgvVerbatim checks the wire form end to end: the
// JSON Docker receives carries the argv as the entrypoint, an empty cmd, the
// workspace-relative working directory, the sorted environment and the
// non-interactive flags, under the deterministic container name.
func TestCreateSendsExecutionArgvVerbatim(t *testing.T) {
	spec := validExecutionSpec()
	spec.Command = Command{
		Argv: []string{"/bin/sh", "-c", `printf '%s\n' "$@"`, "sh", "a b", "$HOME", "*"},
		CWD:  "proj/app",
		Env:  map[string]string{"GREETING": "hello world", "EXECNOOK_PROBE": "$(id)"},
	}
	spec.Limits = Limits{TmpfsBytes: 4 << 20}
	req, err := BuildExecution(spec)
	if err != nil {
		t.Fatalf("BuildExecution: %v", err)
	}

	engine := newFakeEngine(t)
	engine.on("POST /v1.44/containers/create", step{status: http.StatusCreated, body: `{"Id":"exec01"}`})
	engine.on("GET /v1.44/containers/exec01/json",
		step{status: http.StatusOK, body: inspectBody(t, "exec01", profileLabels(req), "created", false, 0)})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	if _, err := lifecycle.Create(context.Background(), req); err != nil {
		t.Fatalf("create: %v", err)
	}

	var sent ContainerConfig
	if err := json.Unmarshal(engine.body("POST /v1.44/containers/create"), &sent); err != nil {
		t.Fatalf("decode create body: %v", err)
	}
	if !reflect.DeepEqual(sent.Entrypoint, spec.Command.Argv) {
		t.Errorf("entrypoint = %q, want argv verbatim %q", sent.Entrypoint, spec.Command.Argv)
	}
	if sent.Cmd == nil || len(sent.Cmd) != 0 {
		t.Errorf("cmd = %#v, want a non-nil empty slice", sent.Cmd)
	}
	if sent.WorkingDir != "/workspace/proj/app" {
		t.Errorf("working dir = %q, want /workspace/proj/app", sent.WorkingDir)
	}
	for _, want := range []string{"GREETING=hello world", "EXECNOOK_PROBE=$(id)"} {
		found := false
		for _, entry := range sent.Env {
			if entry == want {
				found = true
			}
		}
		if !found {
			t.Errorf("env %q missing from create body: %q", want, sent.Env)
		}
	}
	if sent.OpenStdin || sent.StdinOnce || sent.Tty {
		t.Errorf("execution container is interactive: stdin=%v once=%v tty=%v", sent.OpenStdin, sent.StdinOnce, sent.Tty)
	}
	if sent.User != "65532:65532" {
		t.Errorf("user = %q, want 65532:65532", sent.User)
	}
	if sent.HostConfig == nil || sent.HostConfig.Runtime != RequiredRuntime || sent.HostConfig.NetworkMode != NetworkNone || !sent.HostConfig.ReadonlyRootfs {
		t.Fatalf("isolated host config not sent: %+v", sent.HostConfig)
	}
	if sent.HostConfig.MemorySwap != sent.HostConfig.Memory {
		t.Errorf("memory swap = %d, want memory %d", sent.HostConfig.MemorySwap, sent.HostConfig.Memory)
	}
	if !strings.Contains(sent.HostConfig.Tmpfs[TempPath], "size=4194304") {
		t.Errorf("tmpfs = %q, want size=4194304", sent.HostConfig.Tmpfs[TempPath])
	}
	if want := []string{spec.Workspace + ":/workspace:rw"}; !reflect.DeepEqual(sent.HostConfig.Binds, want) {
		t.Errorf("binds = %q, want %q", sent.HostConfig.Binds, want)
	}

	uris := engine.calls()
	if len(uris) == 0 || !strings.Contains(uris[0], "name="+url.QueryEscape("exn-exe_01hzy-exec-1")) {
		t.Fatalf("create did not carry the deterministic name: %v", uris)
	}
}
