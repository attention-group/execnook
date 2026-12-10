// Package runtime adapts the container execution platform of a node.
//
// Every container ExecNook starts runs on Docker Engine with the gVisor
// "runsc" runtime. Before a node accepts work its platform has to be inspected
// in read-only fashion: the local Docker unix socket must be reachable, the
// node must be Linux/amd64, and runsc has to be registered with the engine.
// Preflight reports every requirement separately so an operator can see which
// part of the platform is wrong instead of a single opaque failure.
package runtime

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// DefaultSocketPath is where Docker Engine listens on a stock Linux node.
const DefaultSocketPath = "/var/run/docker.sock"

// RequiredRuntime is the only container runtime ExecNook executes with.
const RequiredRuntime = "runsc"

// RequiredOS is the only operating system a worker node may run.
const RequiredOS = "linux"

// RequiredArchitecture is the node architecture the runtime baseline targets.
const RequiredArchitecture = "amd64"

// architectureAliases maps the spellings a Docker Engine may report to the
// names the preflight compares with. The engine reports the machine type it
// reads from the node (uname), so an amd64 node answers "x86_64" while the
// baseline above is named the way Go names it. Comparing the raw string would
// reject every real node.
var architectureAliases = map[string]string{
	"amd64":   "amd64",
	"x86_64":  "amd64",
	"x86-64":  "amd64",
	"arm64":   "arm64",
	"aarch64": "arm64",
	"armv7l":  "arm",
	"armv6l":  "arm",
	"386":     "386",
	"i386":    "386",
	"i686":    "386",
	"ppc64le": "ppc64le",
	"s390x":   "s390x",
	"riscv64": "riscv64",
}

// normalizeArchitecture maps an engine-reported machine type onto the name the
// preflight compares with. An unknown value is returned trimmed and lower-cased
// so the failure detail still shows what the engine actually said.
func normalizeArchitecture(arch string) string {
	normalized := strings.ToLower(strings.TrimSpace(arch))
	if canonical, ok := architectureAliases[normalized]; ok {
		return canonical
	}
	return normalized
}

// Check status values. A check is OK, failed, or unknown when a prerequisite
// failed first so the requirement could not be evaluated. Only OK satisfies a
// requirement.
const (
	StatusOK      = "ok"
	StatusFailed  = "failed"
	StatusUnknown = "unknown"
)

// Requirement names. They are stable identifiers used in reports and tests.
const (
	CheckSocket   = "socket"
	CheckEngine   = "engine"
	CheckOS       = "os"
	CheckRuntime  = "runtime"
	checkNotRun   = "not evaluated: %s"
	remedySocket  = "start Docker Engine on the node and grant the worker user access to the socket"
	remedyEngine  = "check docker daemon logs; the worker needs a responsive local engine"
	remedyOS      = "run the worker on a Linux amd64 node; ExecNook does not execute elsewhere"
	remedyRuntime = "register the gVisor runtime in /etc/docker/daemon.json (\"runtimes\": {\"runsc\": ...}) and restart Docker"
)

// Check is one independently diagnosable platform requirement.
type Check struct {
	// Name is the stable identifier of the requirement.
	Name string
	// Status is StatusOK, StatusFailed or StatusUnknown.
	Status string
	// Detail describes what was observed.
	Detail string
	// Remedy explains what an operator has to change when the check is not OK.
	Remedy string
}

// Satisfied reports whether the requirement is proven to hold.
func (c Check) Satisfied() bool { return c.Status == StatusOK }

// Report is the outcome of a preflight run. Checks is ordered and always holds
// the same requirements, so two runs are comparable.
type Report struct {
	// SocketPath is the Docker endpoint that was probed.
	SocketPath string
	// Checks holds every requirement in a stable order.
	Checks []Check
	// The remaining fields record what the engine reported. They stay empty
	// when the engine could not be queried.
	EngineVersion  string
	OSType         string
	Architecture   string
	KernelVersion  string
	DefaultRuntime string
	Runtimes       []string
}

// OK reports whether every requirement is proven to hold.
func (r *Report) OK() bool {
	for _, check := range r.Checks {
		if !check.Satisfied() {
			return false
		}
	}
	return true
}

// Unsatisfied returns the checks that are not proven to hold, in report order.
func (r *Report) Unsatisfied() []Check {
	var out []Check
	for _, check := range r.Checks {
		if !check.Satisfied() {
			out = append(out, check)
		}
	}
	return out
}

// String renders one line per check plus a remedy line per unsatisfied check.
func (r *Report) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "runtime preflight (docker socket %s)\n", r.SocketPath)
	for _, check := range r.Checks {
		fmt.Fprintf(&b, "  %-8s %-8s %s\n", check.Name, check.Status, check.Detail)
		if !check.Satisfied() && check.Remedy != "" {
			fmt.Fprintf(&b, "  %-8s %-8s remedy: %s\n", "", "", check.Remedy)
		}
	}
	return b.String()
}

// PreflightError is returned when at least one requirement is not satisfied. It
// keeps the full report so callers can print the per-check diagnosis or map
// individual failures onto their own health model.
type PreflightError struct {
	Report *Report
}

func (e *PreflightError) Error() string {
	unsatisfied := e.Report.Unsatisfied()
	parts := make([]string, 0, len(unsatisfied))
	for _, check := range unsatisfied {
		parts = append(parts, check.Name+" "+check.Status+": "+check.Detail)
	}
	return "runtime preflight failed: " + strings.Join(parts, "; ")
}

// Options configures a preflight run.
type Options struct {
	// SocketPath is the Docker unix socket. When empty, DOCKER_HOST is honoured
	// if it names a unix endpoint, otherwise DefaultSocketPath is used.
	SocketPath string
	// Timeout bounds every individual engine round trip. Defaults to 5s.
	Timeout time.Duration
	// HTTPClient overrides the transport used to reach the engine. Tests point
	// it at a stub endpoint; production leaves it nil.
	HTTPClient *http.Client
}

func (o Options) timeout() time.Duration {
	if o.Timeout > 0 {
		return o.Timeout
	}
	return 5 * time.Second
}

// Preflight inspects the node platform without changing it. A report is always
// returned; when any requirement is not proven to hold the error is a
// *PreflightError carrying the same report.
func Preflight(ctx context.Context, opts Options) (*Report, error) {
	report := &Report{}

	socketPath, socketCheck := checkSocket(opts.SocketPath)
	report.SocketPath = socketPath
	report.Checks = append(report.Checks, socketCheck)

	if socketCheck.Satisfied() {
		client := opts.HTTPClient
		if client == nil {
			client = newUnixClient(socketPath, opts.timeout())
		}
		info, engineCheck := probeEngine(ctx, client, opts.timeout())
		report.Checks = append(report.Checks, engineCheck)
		if engineCheck.Satisfied() {
			report.EngineVersion = info.ServerVersion
			report.OSType = info.OSType
			report.Architecture = info.Architecture
			report.KernelVersion = info.KernelVersion
			report.DefaultRuntime = info.DefaultRuntime
			report.Runtimes = info.runtimeNames()
		} else {
			info = nil
		}
		report.Checks = append(report.Checks, platformChecks(info)...)
	} else {
		reason := "docker socket is not usable"
		report.Checks = append(report.Checks, notEvaluated(CheckEngine, reason, remedyEngine))
		report.Checks = append(report.Checks, platformChecks(nil)...)
	}

	if !report.OK() {
		return report, &PreflightError{Report: report}
	}
	return report, nil
}

// platformChecks evaluates the node OS and the registered container runtime.
// A nil info marks the engine as unavailable, so both checks stay unknown.
func platformChecks(info *engineInfo) []Check {
	if info == nil {
		const reason = "docker engine is unavailable"
		return []Check{
			notEvaluated(CheckOS, reason, remedyOS),
			notEvaluated(CheckRuntime, reason, remedyRuntime),
		}
	}
	return []Check{checkOS(info), checkRuntime(info)}
}

func checkOS(info *engineInfo) Check {
	check := Check{Name: CheckOS, Status: StatusOK}
	observed := fmt.Sprintf("%s/%s kernel %s", info.OSType, info.Architecture, info.KernelVersion)
	check.Detail = observed
	switch {
	case info.OSType != RequiredOS:
		check.Status = StatusFailed
		check.Remedy = remedyOS
		check.Detail = "engine reports " + observed + ", want " + RequiredOS + "/" + RequiredArchitecture
	case normalizeArchitecture(info.Architecture) != RequiredArchitecture:
		check.Status = StatusFailed
		check.Remedy = remedyOS
		check.Detail = "engine reports " + observed + ", want " + RequiredOS + "/" + RequiredArchitecture
	}
	return check
}

func checkRuntime(info *engineInfo) Check {
	check := Check{Name: CheckRuntime, Status: StatusOK}
	names := info.runtimeNames()
	if len(names) == 0 {
		check.Status = StatusFailed
		check.Remedy = remedyRuntime
		check.Detail = "engine registered no container runtimes"
		return check
	}
	if !info.hasRuntime(RequiredRuntime) {
		check.Status = StatusFailed
		check.Remedy = remedyRuntime
		check.Detail = fmt.Sprintf("%s is not registered; engine offers %s", RequiredRuntime, strings.Join(names, ", "))
		return check
	}
	detail := RequiredRuntime + " is registered"
	if path := info.Runtimes[RequiredRuntime].Path; path != "" {
		detail += " (" + path + ")"
	}
	if info.DefaultRuntime != RequiredRuntime {
		detail += "; default runtime is " + info.DefaultRuntime
	}
	check.Detail = detail
	return check
}

func notEvaluated(name, reason, remedy string) Check {
	return Check{
		Name:   name,
		Status: StatusUnknown,
		Detail: fmt.Sprintf(checkNotRun, reason),
		Remedy: remedy,
	}
}
