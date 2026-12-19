package runtime

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// validRequest is the baseline that individual tests mutate. It must always
// produce a profile; a test that expects an error has to break exactly one field.
func validRequest() ExecRequest {
	return ExecRequest{
		Name:      "execnook-exec-task01-1",
		Kind:      KindExec,
		TaskID:    "task01",
		Attempt:   1,
		NodeID:    "node-a",
		Image:     "registry.internal/execnook/go-template:1.0.0",
		Args:      []string{"/bin/echo", "hello"},
		Env:       []string{"PATH=/usr/local/bin:/usr/bin:/bin"},
		Workspace: "/srv/execnook/workspaces/task01",
	}
}

func mustBuild(t *testing.T, req ExecRequest) *ContainerConfig {
	t.Helper()
	profile, err := BuildProfile(req)
	if err != nil {
		t.Fatalf("BuildProfile(%+v) returned error: %v", req, err)
	}
	return profile
}

// TestProfileFixesIsolation is the acceptance check of D02.1: a request cannot
// ask for a different runtime, a network, root, or a writable root filesystem.
func TestProfileFixesIsolation(t *testing.T) {
	profile := mustBuild(t, validRequest())
	host := profile.HostConfig

	checks := []struct {
		name string
		got  any
		want any
	}{
		{"runtime", host.Runtime, "runsc"},
		{"network mode", host.NetworkMode, "none"},
		{"user", profile.User, "65532:65532"},
		{"read-only root", host.ReadonlyRootfs, true},
		{"privileged", host.Privileged, false},
		{"cap drop", strings.Join(host.CapDrop, ","), "ALL"},
		{"security opt", strings.Join(host.SecurityOpt, ","), "no-new-privileges"},
		{"restart policy", host.RestartPolicy.Name, "no"},
		{"auto remove", host.AutoRemove, false},
	}
	for _, check := range checks {
		if check.got != check.want {
			t.Errorf("%s = %v, want %v", check.name, check.got, check.want)
		}
	}

	if host.Privileged {
		t.Error("container must not be privileged")
	}
	if strings.HasPrefix(profile.User, "0:") {
		t.Error("container must not run as uid 0")
	}
	if _, ok := host.Tmpfs[TempPath]; !ok {
		t.Errorf("no tmpfs at %s; a read-only root leaves no writable scratch space", TempPath)
	}
}

// TestProfileDisablesImageDefaults checks that what the image declares cannot
// add a second command, a volume, or a health probe to the execution.
func TestProfileDisablesImageDefaults(t *testing.T) {
	req := validRequest()
	req.Args = []string{"/bin/sh", "-c", "echo hi"}
	profile := mustBuild(t, req)

	if got, want := strings.Join(profile.Entrypoint, " "), "/bin/sh -c echo hi"; got != want {
		t.Errorf("entrypoint = %q, want %q", got, want)
	}
	if profile.Cmd == nil {
		t.Fatal("Cmd must be an empty slice, not nil: a nil Cmd lets the engine append the image CMD")
	}
	if len(profile.Cmd) != 0 {
		t.Errorf("cmd = %v, want empty", profile.Cmd)
	}
	if profile.Volumes == nil {
		t.Fatal("Volumes must be an empty map, not nil: a nil map keeps the image VOLUME declarations")
	}
	if len(profile.Volumes) != 0 {
		t.Errorf("volumes = %v, want none", profile.Volumes)
	}
	if profile.Healthcheck == nil || len(profile.Healthcheck.Test) != 1 || profile.Healthcheck.Test[0] != "NONE" {
		t.Errorf("healthcheck = %+v, want a disabled check", profile.Healthcheck)
	}
	if profile.OpenStdin || profile.Tty {
		t.Error("an execution container is not interactive")
	}
}

// TestProfileFilesHelperOpensStdin proves the file helper is the one container
// kind whose stdin stays open for the worker to stream bytes into, while an
// execution container remains non-interactive.
func TestProfileFilesHelperOpensStdin(t *testing.T) {
	req := validRequest()
	req.Kind = KindFiles
	req.Args = []string{"/sandbox-fs", "unpack", "imports/1"}
	files := mustBuild(t, req)
	if !files.OpenStdin || !files.StdinOnce {
		t.Errorf("files helper stdin = open %v once %v, want both true", files.OpenStdin, files.StdinOnce)
	}
	if !files.AttachStdin || !files.AttachStdout || !files.AttachStderr {
		t.Errorf("files helper attach flags = %v/%v/%v, want all true", files.AttachStdin, files.AttachStdout, files.AttachStderr)
	}
	if files.Tty {
		t.Error("files helper must keep the multiplexed stream protocol, not a TTY")
	}
	if got := files.HostConfig.Runtime; got != RequiredRuntime {
		t.Errorf("files helper runtime = %q, want %q", got, RequiredRuntime)
	}
	if got := files.User; got != "65532:65532" {
		t.Errorf("files helper user = %q, want the fixed sandbox identity", got)
	}
	if files.HostConfig.NetworkMode != NetworkNone || !files.HostConfig.ReadonlyRootfs {
		t.Errorf("files helper lost the isolated profile: network=%q readonly=%v", files.HostConfig.NetworkMode, files.HostConfig.ReadonlyRootfs)
	}

	exec := mustBuild(t, validRequest())
	if exec.OpenStdin || exec.StdinOnce {
		t.Error("an execution container must not open stdin")
	}
}

// TestProfileJSONKeepsClearingFields guards the wire form: omitempty on Cmd or
// Volumes would drop them and silently restore the image defaults.
func TestProfileJSONKeepsClearingFields(t *testing.T) {
	profile := mustBuild(t, validRequest())
	raw, err := json.Marshal(profile)
	if err != nil {
		t.Fatalf("marshal profile: %v", err)
	}
	body := string(raw)
	for _, want := range []string{`"Cmd":[]`, `"Volumes":{}`, `"Runtime":"runsc"`, `"NetworkMode":"none"`, `"ReadonlyRootfs":true`} {
		if !strings.Contains(body, want) {
			t.Errorf("container create body is missing %s\nbody: %s", want, body)
		}
	}
}

// TestProfileWorkspaceMount covers the two mount modes the execution chain uses.
func TestProfileWorkspaceMount(t *testing.T) {
	cases := []struct {
		name     string
		readOnly bool
		want     string
	}{
		{"exec mount is writable", false, "/srv/execnook/workspaces/task01:/workspace:rw"},
		{"export mount is read-only", true, "/srv/execnook/workspaces/task01:/workspace:ro"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := validRequest()
			req.ReadOnly = tc.readOnly
			profile := mustBuild(t, req)
			if len(profile.HostConfig.Binds) != 1 {
				t.Fatalf("binds = %v, want exactly one workspace mount", profile.HostConfig.Binds)
			}
			if got := profile.HostConfig.Binds[0]; got != tc.want {
				t.Errorf("bind = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestProfileResourceLimits checks that defaults apply and that swap is pinned to
// the memory limit so a container cannot exceed it through swap.
func TestProfileResourceLimits(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		host := mustBuild(t, validRequest()).HostConfig
		if host.NanoCPUs != DefaultNanoCPUs || host.Memory != DefaultMemoryBytes || host.PidsLimit != DefaultPidsLimit {
			t.Errorf("limits = %+v, want the documented defaults", host)
		}
		if host.MemorySwap != host.Memory {
			t.Errorf("memory swap = %d, want %d (equal to memory, so swap is disabled)", host.MemorySwap, host.Memory)
		}
		if !strings.Contains(host.Tmpfs[TempPath], "noexec") || !strings.Contains(host.Tmpfs[TempPath], "size=") {
			t.Errorf("tmpfs = %q, want noexec and a size bound", host.Tmpfs[TempPath])
		}
	})

	t.Run("explicit", func(t *testing.T) {
		req := validRequest()
		req.Limits = Limits{NanoCPUs: 2_000_000_000, MemoryBytes: 1 << 30, PidsLimit: 64, TmpfsBytes: 32 << 20}
		host := mustBuild(t, req).HostConfig
		if host.NanoCPUs != 2_000_000_000 || host.Memory != 1<<30 || host.PidsLimit != 64 {
			t.Errorf("limits = %+v, want the requested values", host)
		}
		if want := "size=33554432"; !strings.Contains(host.Tmpfs[TempPath], want) {
			t.Errorf("tmpfs = %q, want %s", host.Tmpfs[TempPath], want)
		}
	})
}

// TestProfileWorkDir keeps the working directory inside the workspace.
func TestProfileWorkDir(t *testing.T) {
	cases := []struct {
		name      string
		workDir   string
		want      string
		wantErr   bool
		wantField string
	}{
		{name: "default is workspace root", workDir: "", want: "/workspace"},
		{name: "relative directory", workDir: "src/app", want: "/workspace/src/app"},
		{name: "single segment", workDir: "out", want: "/workspace/out"},
		{name: "dot means root", workDir: ".", want: "/workspace"},
		{name: "absolute path rejected", workDir: "/etc", wantErr: true, wantField: "work dir"},
		{name: "parent traversal rejected", workDir: "../etc", wantErr: true, wantField: "work dir"},
		{name: "nested traversal rejected", workDir: "src/../../etc", wantErr: true, wantField: "work dir"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := validRequest()
			req.WorkDir = tc.workDir
			profile, err := BuildProfile(req)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("BuildProfile(%q) succeeded, want an error", tc.workDir)
				}
				assertConfigError(t, err, tc.wantField)
				return
			}
			if err != nil {
				t.Fatalf("BuildProfile(%q) returned error: %v", tc.workDir, err)
			}
			if profile.WorkingDir != tc.want {
				t.Errorf("working dir = %q, want %q", profile.WorkingDir, tc.want)
			}
		})
	}
}

// TestProfileRejectsInvalidRequests covers the field checks a task could trip.
func TestProfileRejectsInvalidRequests(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*ExecRequest)
		field  string
	}{
		{"empty argv", func(r *ExecRequest) { r.Args = nil }, "argv"},
		{"nul in argv", func(r *ExecRequest) { r.Args = []string{"echo", "a\x00b"} }, "argv"},
		{"empty name", func(r *ExecRequest) { r.Name = "" }, "name"},
		{"name with slash", func(r *ExecRequest) { r.Name = "task/1" }, "name"},
		{"missing kind", func(r *ExecRequest) { r.Kind = "" }, "kind"},
		{"unknown kind", func(r *ExecRequest) { r.Kind = "shell" }, "kind"},
		{"missing task", func(r *ExecRequest) { r.TaskID = "" }, "task id"},
		{"missing node", func(r *ExecRequest) { r.NodeID = "" }, "node id"},
		{"attempt zero", func(r *ExecRequest) { r.Attempt = 0 }, "attempt"},
		{"empty image", func(r *ExecRequest) { r.Image = "  " }, "image"},
		{"image with space", func(r *ExecRequest) { r.Image = "go template" }, "image"},
		{"relative workspace", func(r *ExecRequest) { r.Workspace = "workspaces/task01" }, "workspace"},
		{"workspace is root", func(r *ExecRequest) { r.Workspace = "/" }, "workspace"},
		{"unclean workspace", func(r *ExecRequest) { r.Workspace = "/srv/execnook/../task01" }, "workspace"},
		{"env without equals", func(r *ExecRequest) { r.Env = []string{"PATH"} }, "env"},
		{"env with bad key", func(r *ExecRequest) { r.Env = []string{"1BAD=x"} }, "env"},
		{"duplicate env key", func(r *ExecRequest) { r.Env = []string{"A=1", "A=2"} }, "env"},
		{"negative limit", func(r *ExecRequest) { r.Limits = Limits{MemoryBytes: -1} }, "limits"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := validRequest()
			tc.mutate(&req)
			profile, err := BuildProfile(req)
			if err == nil {
				t.Fatalf("BuildProfile succeeded for an invalid request, got %+v", profile)
			}
			if profile != nil {
				t.Error("a rejected request must not return a profile")
			}
			assertConfigError(t, err, tc.field)
		})
	}
}

// TestProfileLabels proves the trusted labels come from validated fields, so a
// reconciliation pass can find the container again.
func TestProfileLabels(t *testing.T) {
	req := validRequest()
	req.Kind = KindFiles
	req.Attempt = 3
	profile := mustBuild(t, req)

	want := map[string]string{
		LabelManagedBy: "execnook",
		LabelKind:      "files",
		LabelTask:      "task01",
		LabelAttempt:   "3",
		LabelNode:      "node-a",
	}
	for key, value := range want {
		if got := profile.Labels[key]; got != value {
			t.Errorf("label %s = %q, want %q", key, got, value)
		}
	}
}

// TestProfileDoesNotAliasRequest checks that mutating the request after the
// build cannot change the profile: the worker keeps a profile it can trust.
func TestProfileDoesNotAliasRequest(t *testing.T) {
	req := validRequest()
	profile := mustBuild(t, req)

	req.Env[0] = "PATH=/evil"
	req.Args[0] = "/evil"

	if profile.Env[0] != "PATH=/usr/local/bin:/usr/bin:/bin" {
		t.Errorf("env aliased the request: %v", profile.Env)
	}
	if profile.Entrypoint[0] != "/bin/echo" {
		t.Errorf("argv aliased the request: %v", profile.Entrypoint)
	}
}

func assertConfigError(t *testing.T, err error, wantField string) {
	t.Helper()
	var cfgErr *ConfigError
	if !errors.As(err, &cfgErr) {
		t.Fatalf("error %v is not a *ConfigError", err)
	}
	if cfgErr.Field != wantField {
		t.Errorf("error field = %q, want %q (error: %v)", cfgErr.Field, wantField, err)
	}
	if cfgErr.Reason == "" {
		t.Error("ConfigError carries no reason")
	}
}
