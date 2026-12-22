package runtime

import (
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
)

// The container profile is the fixed half of an execution. A task may choose
// its image, argv, environment and workspace-relative directory, but the
// container always runs on gVisor's runsc without a network, as a fixed
// non-root identity, with a read-only root filesystem, a bounded tmpfs, and
// exactly one writable bind mount. BuildProfile is the single place that turns
// such a request into a container configuration, so those properties cannot
// drift between call sites.
//
// The wire types below mirror the Docker Engine container-create API. They are
// declared here instead of imported so the worker's dependency surface stays
// limited to the standard library.

const (
	// SandboxUID and SandboxGID are the only identity a sandbox container runs
	// as. Images that need a different user are rejected at admission rather
	// than granted a different identity.
	SandboxUID = 65532
	SandboxGID = 65532

	// WorkspacePath is the single customer-writable directory in a container.
	WorkspacePath = "/workspace"

	// TempPath is the bounded tmpfs used as /tmp. The root filesystem is
	// read-only, so anything a task writes outside the workspace lands here and
	// is discarded when the container exits.
	TempPath = "/tmp"

	// NetworkNone is the only network mode a sandbox container may use.
	NetworkNone = "none"

	// Default resource bounds for one execution container. They are applied when
	// a request leaves the corresponding limit at zero; callers must not treat a
	// zero value as "unlimited".
	DefaultNanoCPUs    int64 = 1_000_000_000 // one CPU
	DefaultMemoryBytes int64 = 512 << 20     // 512 MiB
	// DefaultPidsLimit leaves runsc room for its own sandbox processes as well
	// as the command. Measured on runsc 20261102.0 (linux/amd64): a limit of 8
	// to 24 prevented the sandbox from starting at all, 32 failed to exec the
	// entrypoint (docker-init EAGAIN) and 64 started, so callers must not
	// lower a PidsLimit to the thread count they expect the command to need.
	DefaultPidsLimit  int64 = 256
	DefaultTmpfsBytes int64 = 64 << 20 // 64 MiB of /tmp
)

// Trusted labels identify a container to the local worker during reconciliation.
// They are set by BuildProfile from request fields, never taken from user
// environment or argv.
const (
	LabelManagedBy = "io.execnook.managed"
	LabelKind      = "io.execnook.kind"
	LabelTask      = "io.execnook.task"
	LabelAttempt   = "io.execnook.attempt"
	LabelNode      = "io.execnook.node"

	managedByValue = "execnook"
)

// Kind distinguishes the two container roles that share one execution chain.
type Kind string

const (
	// KindExec runs a user command in the sandbox workspace.
	KindExec Kind = "exec"
	// KindFiles runs the sandbox-fs helper to read or write workspace files.
	KindFiles Kind = "files"
)

// Limits are the hard resource bounds of one container. A zero field takes the
// corresponding default; a negative field is rejected.
type Limits struct {
	NanoCPUs    int64
	MemoryBytes int64
	PidsLimit   int64
	TmpfsBytes  int64
}

// withDefaults fills unset limits and rejects negative ones.
func (l Limits) withDefaults() (Limits, error) {
	if l.NanoCPUs < 0 || l.MemoryBytes < 0 || l.PidsLimit < 0 || l.TmpfsBytes < 0 {
		return Limits{}, configError("limits", "resource limits must not be negative")
	}
	if l.NanoCPUs == 0 {
		l.NanoCPUs = DefaultNanoCPUs
	}
	if l.MemoryBytes == 0 {
		l.MemoryBytes = DefaultMemoryBytes
	}
	if l.PidsLimit == 0 {
		l.PidsLimit = DefaultPidsLimit
	}
	if l.TmpfsBytes == 0 {
		l.TmpfsBytes = DefaultTmpfsBytes
	}
	return l, nil
}

// ExecRequest is everything a task may influence. Every other field of the
// resulting container configuration is fixed by BuildProfile.
type ExecRequest struct {
	// Name is the deterministic container name for this attempt.
	Name string
	// Kind is KindExec or KindFiles.
	Kind Kind
	// TaskID is the platform task identity recorded in the container labels.
	TaskID string
	// Attempt is the positive retry counter of the task.
	Attempt int
	// NodeID identifies the worker node that created the container.
	NodeID string
	// Image is the image reference to run.
	Image string
	// Args is the argv to execute. It is passed directly to the container, so a
	// shell only runs when the task explicitly asks for one.
	Args []string
	// Env holds validated KEY=VALUE pairs.
	Env []string
	// WorkDir is a directory relative to WorkspacePath. Empty means the
	// workspace root.
	WorkDir string
	// Workspace is the absolute host path of the workspace directory.
	Workspace string
	// ReadOnly mounts the workspace read-only. Read paths use it so a task
	// cannot change files through an export.
	ReadOnly bool
	// Limits overrides the default resource bounds.
	Limits Limits
}

// ConfigError reports a request field that cannot become a container profile.
type ConfigError struct {
	// Field is the request field at fault.
	Field string
	// Reason explains what is wrong with it.
	Reason string
}

func (e *ConfigError) Error() string { return "invalid " + e.Field + ": " + e.Reason }

func configError(field, format string, args ...any) error {
	return &ConfigError{Field: field, Reason: fmt.Sprintf(format, args...)}
}

// Validation patterns. Container names and label values are restricted by the
// engine; env keys are restricted by POSIX, and nothing may carry a NUL byte.
var (
	namePattern       = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$`)
	labelValuePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$`)
	envKeyPattern     = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// ContainerConfig is the container-create body sent to Docker Engine. The
// field set is deliberately small: it is everything BuildProfile needs and
// nothing a task can extend.
type ContainerConfig struct {
	User         string              `json:"User"`
	Env          []string            `json:"Env"`
	Entrypoint   []string            `json:"Entrypoint"`
	Cmd          []string            `json:"Cmd"`
	Image        string              `json:"Image"`
	WorkingDir   string              `json:"WorkingDir"`
	Labels       map[string]string   `json:"Labels"`
	Volumes      map[string]struct{} `json:"Volumes"`
	Healthcheck  *Healthcheck        `json:"Healthcheck"`
	AttachStdin  bool                `json:"AttachStdin"`
	AttachStdout bool                `json:"AttachStdout"`
	AttachStderr bool                `json:"AttachStderr"`
	OpenStdin    bool                `json:"OpenStdin"`
	StdinOnce    bool                `json:"StdinOnce"`
	Tty          bool                `json:"Tty"`
	HostConfig   *HostConfig         `json:"HostConfig"`
}

// Healthcheck disables the image health check. A sandbox container is observed
// through its exit status, not through a probe the image author chose.
type Healthcheck struct {
	Test []string `json:"Test"`
}

// HostConfig carries the isolation and resource fields of the profile.
type HostConfig struct {
	Runtime        string            `json:"Runtime"`
	NetworkMode    string            `json:"NetworkMode"`
	ReadonlyRootfs bool              `json:"ReadonlyRootfs"`
	Privileged     bool              `json:"Privileged"`
	CapDrop        []string          `json:"CapDrop"`
	SecurityOpt    []string          `json:"SecurityOpt"`
	AutoRemove     bool              `json:"AutoRemove"`
	Init           *bool             `json:"Init"`
	RestartPolicy  RestartPolicy     `json:"RestartPolicy"`
	Tmpfs          map[string]string `json:"Tmpfs"`
	Binds          []string          `json:"Binds"`
	NanoCPUs       int64             `json:"NanoCpus"`
	Memory         int64             `json:"Memory"`
	MemorySwap     int64             `json:"MemorySwap"`
	PidsLimit      int64             `json:"PidsLimit"`
	OomKillDisable bool              `json:"OomKillDisable"`
	LogConfig      LogConfig         `json:"LogConfig"`
}

// LogConfig bounds the engine's own log files as a secondary diagnostic source.
type LogConfig struct {
	Type   string            `json:"Type"`
	Config map[string]string `json:"Config"`
}

// RestartPolicy is always "no": the worker, not Docker, decides whether an
// execution is retried.
type RestartPolicy struct {
	Name string `json:"Name"`
}

// BuildProfile validates req and returns the container configuration to create.
// The returned value is a value copy of the fixed profile: no field depends on
// anything but req and the constants above.
func BuildProfile(req ExecRequest) (*ContainerConfig, error) {
	args, err := validateArgs(req.Args)
	if err != nil {
		return nil, err
	}
	env, err := validateEnv(req.Env)
	if err != nil {
		return nil, err
	}
	if err := validateRequestIdentity(req); err != nil {
		return nil, err
	}
	bind, err := workspaceBind(req.Workspace, req.ReadOnly)
	if err != nil {
		return nil, err
	}
	workDir, err := containerWorkDir(req.WorkDir)
	if err != nil {
		return nil, err
	}
	limits, err := req.Limits.withDefaults()
	if err != nil {
		return nil, err
	}

	initProcess := true
	return &ContainerConfig{
		// A fixed numeric identity, never a name the image could resolve
		// differently: the container must not run as root.
		User: fmt.Sprintf("%d:%d", SandboxUID, SandboxGID),
		Env:  env,
		// Entrypoint replaces the image entrypoint, and the explicit empty Cmd
		// clears the image CMD. Together they guarantee that exactly one command
		// starts: the requested argv.
		Entrypoint: args,
		Cmd:        []string{},
		Image:      req.Image,
		WorkingDir: workDir,
		Labels:     profileLabels(req),
		// An empty map clears VOLUME declarations inherited from the image, so
		// the workspace bind stays the only writable mount.
		Volumes: map[string]struct{}{},
		Healthcheck: &Healthcheck{
			Test: []string{"NONE"},
		},
		AttachStdin:  true,
		AttachStdout: true,
		AttachStderr: true,
		// The file helper reads its request from stdin, so its stdin stays
		// open until the attached worker half-closes the stream. An execution
		// container is never interactive.
		OpenStdin: req.Kind == KindFiles,
		StdinOnce: req.Kind == KindFiles,
		Tty:       false,
		HostConfig: &HostConfig{
			Runtime:        RequiredRuntime,
			NetworkMode:    NetworkNone,
			ReadonlyRootfs: true,
			Privileged:     false,
			CapDrop:        []string{"ALL"},
			// no-new-privileges stops setuid binaries inside the image from
			// gaining privileges the fixed identity does not have.
			SecurityOpt: []string{"no-new-privileges"},
			// The container is inspected after exit for its exit code and logs,
			// so Docker must not remove it.
			AutoRemove: false,
			Init:       &initProcess,
			RestartPolicy: RestartPolicy{
				Name: "no",
			},
			Tmpfs: map[string]string{
				TempPath: fmt.Sprintf("rw,noexec,nosuid,nodev,mode=1777,size=%d", limits.TmpfsBytes),
			},
			Binds:      []string{bind},
			NanoCPUs:   limits.NanoCPUs,
			Memory:     limits.MemoryBytes,
			MemorySwap: limits.MemoryBytes, // equal to Memory, so swap is not used
			PidsLimit:  limits.PidsLimit,
			LogConfig:  LogConfig{Type: "json-file", Config: map[string]string{"max-size": "8m", "max-file": "2"}},
		},
	}, nil
}

// validateRequestIdentity checks the fields that name and label the container.
func validateRequestIdentity(req ExecRequest) error {
	if !namePattern.MatchString(req.Name) {
		return configError("name", "%q is not a valid container name", req.Name)
	}
	switch req.Kind {
	case KindExec, KindFiles:
	default:
		return configError("kind", "%q is not a container kind", req.Kind)
	}
	if !labelValuePattern.MatchString(req.TaskID) {
		return configError("task id", "%q is not a valid task identifier", req.TaskID)
	}
	if !labelValuePattern.MatchString(req.NodeID) {
		return configError("node id", "%q is not a valid node identifier", req.NodeID)
	}
	if req.Attempt < 1 {
		return configError("attempt", "%d must be at least 1", req.Attempt)
	}
	if strings.TrimSpace(req.Image) == "" {
		return configError("image", "an image reference is required")
	}
	if strings.ContainsAny(req.Image, " \t\r\n\x00") {
		return configError("image", "%q contains whitespace or NUL", req.Image)
	}
	return nil
}

// validateArgs rejects an empty argv and any argument carrying a NUL byte, which
// the engine cannot pass to a process.
func validateArgs(args []string) ([]string, error) {
	if len(args) == 0 {
		return nil, configError("argv", "at least one argument is required")
	}
	out := make([]string, len(args))
	for i, arg := range args {
		if strings.ContainsRune(arg, 0) {
			return nil, configError("argv", "argument %d contains a NUL byte", i)
		}
		out[i] = arg
	}
	return out, nil
}

// validateEnv checks KEY=VALUE syntax, rejects duplicates and NUL bytes, and
// returns a copy. Whether a given key is allowed at all is decided by the
// template and API layers; the profile only guarantees a well-formed result.
func validateEnv(env []string) ([]string, error) {
	if len(env) == 0 {
		return []string{}, nil
	}
	seen := make(map[string]struct{}, len(env))
	out := make([]string, 0, len(env))
	for _, entry := range env {
		key, value, ok := strings.Cut(entry, "=")
		if !ok {
			return nil, configError("env", "%q is not a KEY=VALUE pair", entry)
		}
		if !envKeyPattern.MatchString(key) {
			return nil, configError("env", "%q is not a valid environment key", key)
		}
		if strings.ContainsRune(value, 0) {
			return nil, configError("env", "value of %s contains a NUL byte", key)
		}
		if _, dup := seen[key]; dup {
			return nil, configError("env", "%s is set more than once", key)
		}
		seen[key] = struct{}{}
		out = append(out, entry)
	}
	return out, nil
}

// workspaceBind builds the single bind mount. The host path must already be an
// absolute, clean path created by the worker; a relative or unclean path would
// silently widen what the container can reach.
func workspaceBind(hostPath string, readOnly bool) (string, error) {
	if !path.IsAbs(hostPath) {
		return "", configError("workspace", "%q must be an absolute host path", hostPath)
	}
	if cleaned := path.Clean(hostPath); cleaned != hostPath || cleaned == "/" {
		return "", configError("workspace", "%q must be a clean path other than /", hostPath)
	}
	mode := "rw"
	if readOnly {
		mode = "ro"
	}
	return hostPath + ":" + WorkspacePath + ":" + mode, nil
}

// containerWorkDir resolves the workspace-relative directory of the request and
// refuses anything that would escape the workspace.
func containerWorkDir(relative string) (string, error) {
	if relative == "" {
		return WorkspacePath, nil
	}
	if path.IsAbs(relative) {
		return "", configError("work dir", "%q must be relative to the workspace", relative)
	}
	for _, element := range strings.Split(relative, "/") {
		if element == ".." {
			return "", configError("work dir", "%q escapes the workspace", relative)
		}
	}
	cleaned := path.Clean(relative)
	if cleaned == "." {
		return WorkspacePath, nil
	}
	joined := path.Join(WorkspacePath, cleaned)
	if !strings.HasPrefix(joined, WorkspacePath+"/") {
		return "", configError("work dir", "%q is outside the workspace", relative)
	}
	return joined, nil
}

// profileLabels returns the trusted labels the worker uses to recognise its own
// containers during reconciliation. They are derived from validated fields, so
// a task cannot forge them through the environment.
func profileLabels(req ExecRequest) map[string]string {
	return map[string]string{
		LabelManagedBy: managedByValue,
		LabelKind:      string(req.Kind),
		LabelTask:      req.TaskID,
		LabelAttempt:   strconv.Itoa(req.Attempt),
		LabelNode:      req.NodeID,
	}
}
