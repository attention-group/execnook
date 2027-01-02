package main

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const deployDir = "../../deploy"

// parseDeployUnit reads the subset of systemd syntax the units in deploy/
// actually use: sections, comments and Key=Value lines. A line the parser does
// not understand fails the test instead of being skipped silently.
func parseDeployUnit(t *testing.T, path string) map[string][]string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read unit %s: %v", path, err)
	}
	values := make(map[string][]string)
	section := ""
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = line[1 : len(line)-1]
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok || section == "" || key == "" {
			t.Fatalf("unit %s has an unsupported line %q", path, line)
		}
		full := section + "." + key
		values[full] = append(values[full], value)
	}
	return values
}

func firstUnitValue(t *testing.T, unit map[string][]string, key string) string {
	t.Helper()
	if got := unit[key]; len(got) > 0 {
		return got[0]
	}
	t.Fatalf("unit has no %s", key)
	return ""
}

var flagNamePattern = regexp.MustCompile(`(?m)^\s+-([a-z0-9][a-z0-9-]*)`)

// subcommandFlags returns the flags a sandboxd subcommand advertises through
// its own help output, so the units are checked against the binary and not
// against a copy of the flag list.
func subcommandFlags(t *testing.T, command string) map[string]bool {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if code := run([]string{command, "-h"}, &stdout, &stderr); code != 0 {
		t.Fatalf("sandboxd %s -h exited with %d: %s", command, code, stderr.String())
	}
	flags := make(map[string]bool)
	for _, match := range flagNamePattern.FindAllStringSubmatch(stderr.String(), -1) {
		flags[match[1]] = true
	}
	if len(flags) == 0 {
		t.Fatalf("sandboxd %s -h advertised no flags:\n%s", command, stderr.String())
	}
	return flags
}

// checkExecStart verifies that a command line starts at the installed binary,
// names a real sandboxd subcommand and only passes flags that subcommand
// accepts.
func checkExecStart(t *testing.T, line string, wantCommand string) {
	t.Helper()
	fields := strings.Fields(line)
	if len(fields) < 2 {
		t.Fatalf("ExecStart %q has no command and subcommand", line)
	}
	if fields[0] != "/usr/local/bin/sandboxd" {
		t.Fatalf("ExecStart uses %q, want /usr/local/bin/sandboxd", fields[0])
	}
	if fields[1] != wantCommand {
		t.Fatalf("ExecStart runs %q, want %q", fields[1], wantCommand)
	}
	accepted := subcommandFlags(t, fields[1])
	for _, arg := range fields[2:] {
		if !strings.HasPrefix(arg, "-") {
			continue
		}
		name := strings.TrimLeft(arg, "-")
		if key, _, ok := strings.Cut(name, "="); ok {
			name = key
		}
		if !accepted[name] {
			t.Fatalf("unit passes -%s to %s, which does not accept it (accepts %v)", name, fields[1], accepted)
		}
	}
}

func TestDeploySystemdUnitsMatchSandboxdCommands(t *testing.T) {
	type unitExpectation struct {
		file     string
		command  string
		required []string
	}
	expectations := []unitExpectation{
		{
			file:    "execnook-worker.service",
			command: "worker",
			required: []string{
				"EnvironmentFile=/etc/execnook/node.env",
				"ExecStartPre=/usr/local/bin/sandboxd doctor -socket /var/run/docker.sock -workspace-root /srv/execnook-workspaces -state-dir /srv/execnook-node-state",
				"-node ${EXECNOOK_NODE_ID}",
				"-disk-id ${EXECNOOK_DISK_ID}",
				"-socket /var/run/docker.sock",
				"-interval 1s",
				"Restart=on-failure",
				"KillSignal=SIGTERM",
			},
		},
		{
			file:    "execnook-import-worker.service",
			command: "import-worker",
			required: []string{
				"EnvironmentFile=/etc/execnook/node.env",
				"ExecStartPre=/usr/local/bin/sandboxd doctor -socket /var/run/docker.sock -workspace-root /srv/execnook-workspaces -state-dir /srv/execnook-node-state",
				"Restart=on-failure",
				"KillSignal=SIGTERM",
			},
		},
		{
			file:    "execnook-reaper.service",
			command: "reaper",
			required: []string{
				"EnvironmentFile=/etc/execnook/node.env",
				"-state-dir /srv/execnook-node-state/deadlines",
				"-interval 15s",
				"Restart=on-failure",
				"KillSignal=SIGTERM",
			},
		},
		{
			file:    "execnook-doctor.service",
			command: "doctor",
			required: []string{
				"-workspace-root /srv/execnook-workspaces",
				"-state-dir /srv/execnook-node-state",
			},
		},
	}

	for _, expectation := range expectations {
		path := filepath.Join(deployDir, "systemd", expectation.file)
		unit := parseDeployUnit(t, path)
		if desc := firstUnitValue(t, unit, "Unit.Description"); strings.TrimSpace(desc) == "" {
			t.Fatalf("%s has an empty Description", expectation.file)
		}
		execStart := firstUnitValue(t, unit, "Service.ExecStart")
		checkExecStart(t, execStart, expectation.command)
		for _, want := range expectation.required {
			if strings.Contains(want, "=") {
				if !unitContainsEntry(unit, want) {
					t.Fatalf("%s does not contain %q", expectation.file, want)
				}
				continue
			}
			if !strings.Contains(execStart, want) && !unitContainsValue(unit, want) {
				t.Fatalf("%s does not contain %q", expectation.file, want)
			}
		}
		// Any ExecStartPre must be a doctor invocation the binary accepts too.
		for _, pre := range unit["Service.ExecStartPre"] {
			checkExecStart(t, pre, "doctor")
		}
	}

	worker := parseDeployUnit(t, filepath.Join(deployDir, "systemd", "execnook-worker.service"))
	if unitCommand(worker, "Service.User") != "root" {
		t.Fatalf("execution worker must run as root for workspace ownership and xfs_quota, got %q", unitCommand(worker, "Service.User"))
	}
	if unitCommand(worker, "Service.Type") != "simple" {
		t.Fatalf("execution worker unit type changed: %q", unitCommand(worker, "Service.Type"))
	}
	reaper := parseDeployUnit(t, filepath.Join(deployDir, "systemd", "execnook-reaper.service"))
	if unitCommand(reaper, "Service.Type") != "simple" {
		t.Fatalf("reaper unit must run as a simple service, got %q", unitCommand(reaper, "Service.Type"))
	}
	doctor := parseDeployUnit(t, filepath.Join(deployDir, "systemd", "execnook-doctor.service"))
	if unitCommand(doctor, "Service.Type") != "oneshot" {
		t.Fatalf("doctor unit must be a one-shot check, got %q", unitCommand(doctor, "Service.Type"))
	}
	if len(doctor["Service.Restart"]) != 0 {
		t.Fatalf("doctor unit must not restart on its own: %v", doctor["Service.Restart"])
	}
}

func unitContainsEntry(unit map[string][]string, want string) bool {
	key, value, ok := strings.Cut(want, "=")
	if !ok {
		return false
	}
	for fullKey, values := range unit {
		_, name, found := strings.Cut(fullKey, ".")
		if !found || name != key {
			continue
		}
		for _, got := range values {
			if got == value {
				return true
			}
		}
	}
	return false
}

func unitContainsValue(unit map[string][]string, want string) bool {
	for _, values := range unit {
		for _, value := range values {
			if strings.Contains(value, want) {
				return true
			}
		}
	}
	return false
}

// unitCommand returns the last value set for key, or "" when the unit omits it.
func unitCommand(unit map[string][]string, key string) string {
	if values := unit[key]; len(values) > 0 {
		return values[len(values)-1]
	}
	return ""
}

func TestDeployEnvExampleCoversEveryUnitVariable(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(deployDir, "node.env.example"))
	if err != nil {
		t.Fatalf("read node.env.example: %v", err)
	}
	defined := make(map[string]string)
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok || key == "" {
			t.Fatalf("node.env.example has an unsupported line %q", line)
		}
		if value == "" {
			t.Fatalf("node.env.example leaves %s empty", key)
		}
		defined[key] = value
	}
	for _, key := range []string{
		"EXECNOOK_NODE_ID", "EXECNOOK_DISK_ID", "EXECNOOK_CONTROL_PLANE",
		"EXECNOOK_WORKER_TOKEN", "EXECNOOK_POSTGRES_DSN", "EXECNOOK_S3_ENDPOINT",
		"EXECNOOK_S3_BUCKET", "EXECNOOK_S3_REGION",
		"EXECNOOK_S3_ACCESS_KEY", "EXECNOOK_S3_SECRET_KEY",
	} {
		if defined[key] == "" {
			t.Fatalf("node.env.example does not define %s", key)
		}
	}

	// Every variable a unit expands must be present in the example file.
	variablePattern := regexp.MustCompile(`\$\{([A-Z][A-Z0-9_]+)\}`)
	entries, err := os.ReadDir(filepath.Join(deployDir, "systemd"))
	if err != nil {
		t.Fatalf("read deploy/systemd: %v", err)
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".service") {
			continue
		}
		rawUnit, err := os.ReadFile(filepath.Join(deployDir, "systemd", entry.Name()))
		if err != nil {
			t.Fatalf("read unit %s: %v", entry.Name(), err)
		}
		for _, match := range variablePattern.FindAllStringSubmatch(string(rawUnit), -1) {
			if defined[match[1]] == "" {
				t.Fatalf("unit %s expands ${%s}, which node.env.example does not define", entry.Name(), match[1])
			}
		}
	}
}

func TestDeployREADMEInstallsEveryUnitAndDiagnostic(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(deployDir, "README.md"))
	if err != nil {
		t.Fatalf("read deploy/README.md: %v", err)
	}
	readme := string(raw)
	for _, want := range []string{
		"execnook-worker.service",
		"execnook-import-worker.service",
		"execnook-reaper.service",
		"execnook-doctor.service",
		"deploy/systemd/*.service",
		"/etc/execnook/node.env",
		"/srv/execnook-workspaces",
		"/srv/execnook-node-state",
		"/usr/local/bin/sandboxd",
		"sandboxd doctor",
		"-workspace-root",
		"-state-dir",
		"execnook/sandbox-fs:1",
		"prjquota",
		"runsc",
		"xfs_quota",
		"systemctl enable --now",
		"journalctl",
	} {
		if !strings.Contains(readme, want) {
			t.Fatalf("deploy/README.md omits %q", want)
		}
	}
}

// TestDeployUnifiedWorkerReplacesTheSplitLayout pins the shipped layout to the
// unified node worker: execnook-worker.service must run `sandboxd worker`, and
// because the legacy import worker does not hold the worker instance lock it
// must be labelled legacy and the README must tell operators not to enable it
// next to the unified worker.
func TestDeployUnifiedWorkerReplacesTheSplitLayout(t *testing.T) {
	worker := parseDeployUnit(t, filepath.Join(deployDir, "systemd", "execnook-worker.service"))
	cmd := firstUnitValue(t, worker, "Service.ExecStart")
	if !strings.Contains(cmd, "sandboxd worker ") {
		t.Fatalf("execnook-worker.service must run the unified worker, got %q", cmd)
	}
	legacy := parseDeployUnit(t, filepath.Join(deployDir, "systemd", "execnook-import-worker.service"))
	if desc := firstUnitValue(t, legacy, "Unit.Description"); !strings.Contains(desc, "legacy") {
		t.Fatalf("import worker unit must be marked legacy, got %q", desc)
	}
	raw, err := os.ReadFile(filepath.Join(deployDir, "README.md"))
	if err != nil {
		t.Fatalf("read deploy/README.md: %v", err)
	}
	readme := string(raw)
	if !strings.Contains(readme, "enable --now execnook-worker.service execnook-reaper.service") {
		t.Fatalf("deploy/README.md does not enable the unified worker and reaper")
	}
	if !strings.Contains(readme, "不能同时启用") {
		t.Fatalf("deploy/README.md does not warn that the legacy import worker cannot run next to the unified worker")
	}
}
