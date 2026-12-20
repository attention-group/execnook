package runtime

import (
	"path"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

// An execution container runs one accepted command in a sandbox workspace.
// The command itself (argv, working directory, environment) is the only part
// a task controls; the container configuration around it is the fixed
// profile that BuildProfile produces. BuildExecution is the single
// translation from an accepted command into the ExecRequest that
// Lifecycle.Create and Start take, so a caller cannot hand-assemble a
// container request and drift from the confirmed Docker + gVisor profile.

// Command is the user-controlled part of one execution, as accepted by the
// control plane (execution.Request): the argv to run, the workspace-relative
// working directory, and the environment variables to add.
type Command struct {
	// Argv is passed to the container as its entrypoint, verbatim. No shell
	// is involved unless argv itself names one, so spaces, globs, quotes and
	// dollar signs in an argument reach the process unchanged.
	Argv []string
	// CWD is a workspace-relative POSIX path. Empty (or ".") means the
	// workspace root. Absolute paths, backslashes and ".." are refused.
	CWD string
	// Env holds extra environment variables. Keys must be POSIX names;
	// values reach the process literally, without shell expansion.
	Env map[string]string
}

// ExecutionSpec is one attempt to run a command in a sandbox workspace.
type ExecutionSpec struct {
	// ExecutionID is the control-plane execution identifier. It is the task
	// identity recorded in the container labels and, with KindExec and
	// Attempt, determines the deterministic container name.
	ExecutionID string
	// Attempt is the positive attempt counter of the execution.
	Attempt int
	// NodeID is the worker node that starts the container.
	NodeID string
	// Image is the template image reference to run.
	Image string
	// Workspace is the absolute host path of the sandbox workspace. It is
	// mounted read-write at WorkspacePath and is the only writable mount
	// besides the bounded /tmp tmpfs.
	Workspace string
	// Command is the accepted user request.
	Command Command
	// Limits overrides the default per-container resource bounds. The zero
	// value takes the profile defaults (one CPU, 512 MiB, 256 PIDs, 64 MiB
	// /tmp).
	Limits Limits
}

// BuildExecution validates an execution request and returns the container
// request to create and start.
//
// The returned request always has KindExec, a read-write workspace mount,
// the args exactly as given and the deterministic container name of the
// attempt. Everything that makes the container isolated comes from
// BuildProfile when the engine is called; this type has no field for runtime,
// network, identity, mounts or capabilities, so a task cannot reach them.
//
// Every rejection is a *ConfigError naming the field. The request is also
// run through BuildProfile before it is returned, so a request that could not
// be turned into a container fails here — before a worker records a deadline
// or asks Docker to create anything — rather than at the engine call.
func BuildExecution(spec ExecutionSpec) (ExecRequest, error) {
	if !labelValuePattern.MatchString(spec.ExecutionID) {
		return ExecRequest{}, configError("execution id", "%q is not a valid execution identifier", spec.ExecutionID)
	}
	if !labelValuePattern.MatchString(spec.NodeID) {
		return ExecRequest{}, configError("node id", "%q is not a valid node identifier", spec.NodeID)
	}
	argv, err := validateCommandArgv(spec.Command.Argv)
	if err != nil {
		return ExecRequest{}, err
	}
	cwd, err := validateCommandCWD(spec.Command.CWD)
	if err != nil {
		return ExecRequest{}, err
	}
	env, err := validateCommandEnv(spec.Command.Env)
	if err != nil {
		return ExecRequest{}, err
	}
	name, err := ContainerName(spec.ExecutionID, KindExec, spec.Attempt)
	if err != nil {
		return ExecRequest{}, err
	}

	req := ExecRequest{
		Name:      name,
		Kind:      KindExec,
		TaskID:    spec.ExecutionID,
		Attempt:   spec.Attempt,
		NodeID:    spec.NodeID,
		Image:     spec.Image,
		Args:      argv,
		Env:       env,
		WorkDir:   cwd,
		Workspace: spec.Workspace,
		ReadOnly:  false,
		Limits:    spec.Limits,
	}
	if _, err := BuildProfile(req); err != nil {
		return ExecRequest{}, err
	}
	return req, nil
}

// validateCommandArgv checks the executable request and returns a copy, so a
// caller mutating its slice after the call cannot change the container it
// started.
func validateCommandArgv(argv []string) ([]string, error) {
	if len(argv) == 0 {
		return nil, configError("argv", "at least one argument is required")
	}
	if argv[0] == "" {
		return nil, configError("argv[0]", "an executable is required")
	}
	out := make([]string, len(argv))
	for i, arg := range argv {
		if !validCommandText(arg) {
			return nil, configError("argv["+strconv.Itoa(i)+"]", "the argument must be UTF-8 without NUL bytes")
		}
		out[i] = arg
	}
	return out, nil
}

// validateCommandCWD checks a workspace-relative working directory and
// returns its canonical form: empty for the workspace root, otherwise a clean
// relative path without "." or ".." elements.
func validateCommandCWD(cwd string) (string, error) {
	if !validCommandText(cwd) {
		return "", configError("cwd", "the working directory must be UTF-8 without NUL bytes")
	}
	if path.IsAbs(cwd) {
		return "", configError("cwd", "%q must be relative to the workspace, not absolute", cwd)
	}
	if strings.ContainsRune(cwd, '\\') {
		return "", configError("cwd", "%q must be a POSIX path without backslashes", cwd)
	}
	for _, element := range strings.Split(cwd, "/") {
		if element == ".." {
			return "", configError("cwd", "%q must not contain parent traversal", cwd)
		}
	}
	cleaned := path.Clean(cwd)
	if cleaned == "." || cleaned == "/" {
		return "", nil
	}
	return cleaned, nil
}

// validateCommandEnv checks the environment map and renders it as the sorted
// KEY=VALUE list the container config carries. Sorting makes the create
// request deterministic for a given request, which the node tests rely on
// when they compare what the engine received with what was asked for.
func validateCommandEnv(env map[string]string) ([]string, error) {
	if len(env) == 0 {
		return []string{}, nil
	}
	keys := make([]string, 0, len(env))
	for key := range env {
		if !envKeyPattern.MatchString(key) {
			return nil, configError("env."+key, "%q is not a valid environment variable name", key)
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		value := env[key]
		if !validCommandText(value) {
			return nil, configError("env."+key, "the value must be UTF-8 without NUL bytes")
		}
		out = append(out, key+"="+value)
	}
	return out, nil
}

// validCommandText reports whether s is UTF-8 that the engine can carry as an
// argument, path or environment value.
func validCommandText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
