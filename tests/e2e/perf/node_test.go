package perf

// Node-level performance baseline for D25.2.
//
// The test measures the same representative command twice against a real
// Linux node (Docker Engine + gVisor runsc on an XFS prjquota volume):
//
//   - cold: a fresh workspace is provisioned for the iteration, the execution
//     runs in its own container, and the workspace is reclaimed afterwards.
//     Provision, start, run, cleanup and reclaim are measured separately.
//   - warm: one workspace is provisioned once before the loop and every
//     iteration runs a further execution attempt in it, with the image already
//     present. Start, run and cleanup are measured separately.
//
// The harness drives the worker and runtime components directly, so there is
// no control-plane queue in the window; queueing belongs to the scheduler and
// is reported as not measured rather than as a fabricated zero. Image-pull cold
// start is not measured either: the validation node cannot pull from a
// registry, and claiming a cold-image latency without a pull would be false.
//
// It runs only when EXECNOOK_NODE_SOCKET and EXECNOOK_NODE_WORKSPACE name the
// node's engine socket and XFS workspace root and the process is root.
//
// Optional environment:
//
//	EXECNOOK_NODE_IMAGE        image reference (default alpine:3.20)
//	EXECNOOK_PERF_COLD         cold iterations (default 10)
//	EXECNOOK_PERF_WARM         warm iterations (default 20)
//	EXECNOOK_PERF_REPORT_DIR   directory to write perf-baseline.{json,md}

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	rt "github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/worker"
	"github.com/attention-group/execnook/internal/workspace"
)

const (
	perfNodeSocketEnv    = "EXECNOOK_NODE_SOCKET"
	perfNodeWorkspaceEnv = "EXECNOOK_NODE_WORKSPACE"
	perfNodeImageEnv     = "EXECNOOK_NODE_IMAGE"
	perfColdEnv          = "EXECNOOK_PERF_COLD"
	perfWarmEnv          = "EXECNOOK_PERF_WARM"
	perfReportDirEnv     = "EXECNOOK_PERF_REPORT_DIR"

	perfDefaultImage = "alpine:3.20"
	perfDefaultCold  = 10
	perfDefaultWarm  = 20
	perfNodeID       = "node.perf"
)

// perfBenchmarkArgv is the representative task: a small, deterministic shell
// loop followed by one small write into the workspace. It exercises container
// start, the shell itself and a workspace write without depending on network,
// clock or host load.
var perfBenchmarkArgv = []string{
	"/bin/sh", "-c",
	fmt.Sprintf("i=0; while [ $i -lt 200 ]; do i=$((i+1)); done; printf 'done\\n' > %s/perf.txt", rt.WorkspacePath),
}

func perfEnvInt(name string, def int) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

func perfMS(d time.Duration) float64 {
	return RoundMS(float64(d) / float64(time.Millisecond))
}

func readTrimmed(path string) string {
	payload, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(payload))
}

func cpuModel() string {
	payload, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(payload), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if ok && strings.TrimSpace(key) == "model name" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func memoryTotalBytes() int64 {
	payload, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(payload), "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kib, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kib * 1024
	}
	return 0
}

func osPrettyName() string {
	payload, err := os.ReadFile("/etc/os-release")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(payload), "\n") {
		if strings.HasPrefix(line, "PRETTY_NAME=") {
			return strings.Trim(strings.TrimPrefix(line, "PRETTY_NAME="), `"`)
		}
	}
	return ""
}

func virtualizationType(ctx context.Context) string {
	cmd := exec.CommandContext(ctx, "systemd-detect-virt")
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func collectDevice(ctx context.Context) Device {
	hostname, _ := os.Hostname()
	return Device{
		Hostname:       hostname,
		CPUModel:       cpuModel(),
		CPUs:           runtime.NumCPU(),
		MemoryBytes:    memoryTotalBytes(),
		OS:             osPrettyName(),
		Kernel:         readTrimmed("/proc/sys/kernel/osrelease"),
		Architecture:   runtime.GOARCH,
		Virtualization: virtualizationType(ctx),
		DMIVendor:      readTrimmed("/sys/class/dmi/id/sys_vendor"),
		DMIProduct:     readTrimmed("/sys/class/dmi/id/product_name"),
	}
}

// runscVersion reads the version of the gVisor binary the daemon was pointed
// at. It is best-effort: the report says "not recorded" rather than guessing.
func runscVersion(ctx context.Context) string {
	candidates := []string{"/usr/local/bin/runsc"}
	if path, err := exec.LookPath("runsc"); err == nil {
		candidates = append(candidates, path)
	}
	for _, path := range candidates {
		if _, err := os.Stat(path); err != nil {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		out, err := exec.CommandContext(callCtx, path, "--version").CombinedOutput()
		cancel()
		if err != nil {
			continue
		}
		line, _, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
		if line = strings.TrimSpace(line); line != "" {
			return line
		}
	}
	return ""
}

// inspectImage asks the Docker Engine over its unix socket for the image's ID
// and size, so the report records the real image rather than what the node
// owner believes is cached.
func inspectImage(ctx context.Context, socket, image string) (id string, size int64, err error) {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "unix", socket)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 15 * time.Second}
	endpoint := "http://docker/v1.44/images/" + url.PathEscape(image) + "/json"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("image inspect returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var parsed struct {
		ID   string `json:"Id"`
		Size int64  `json:"Size"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", 0, err
	}
	return parsed.ID, parsed.Size, nil
}

type perfHarness struct {
	socket        string
	workspaceRoot string
	image         string
	quota         *workspace.XFSQuota
	provisioner   *workspace.Provisioner
	store         *worker.DeadlineStore
	lifecycle     *rt.Lifecycle
	starter       *worker.Starter
	collector     *worker.OutcomeCollector
	terminator    *worker.SandboxTerminator
	reclaimer     *workspace.Reclaimer
}

func newPerfHarness(t *testing.T, socket, workspaceRoot, image string) *perfHarness {
	t.Helper()
	quota, err := workspace.NewXFSQuota(workspaceRoot)
	if err != nil {
		t.Fatalf("NewXFSQuota: %v", err)
	}
	provisioner, err := workspace.NewProvisioner(workspaceRoot, filepath.Join(t.TempDir(), "ledger"), quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	store, err := worker.NewDeadlineStore(filepath.Join(t.TempDir(), "deadlines"))
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	lifecycle := rt.NewLifecycle(socket, 2*time.Minute)
	starter, err := worker.NewStarter(store, lifecycle, perfNodeID)
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}
	collector, err := worker.NewOutcomeCollector(lifecycle, perfNodeID)
	if err != nil {
		t.Fatalf("NewOutcomeCollector: %v", err)
	}
	terminator, err := worker.NewSandboxTerminator(store, lifecycle, perfNodeID, workspaceRoot, 2*time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	reclaimer, err := workspace.NewReclaimer(provisioner, terminator, workspace.ProcMounts{}, quota)
	if err != nil {
		t.Fatalf("NewReclaimer: %v", err)
	}
	return &perfHarness{
		socket:        socket,
		workspaceRoot: workspaceRoot,
		image:         image,
		quota:         quota,
		provisioner:   provisioner,
		store:         store,
		lifecycle:     lifecycle,
		starter:       starter,
		collector:     collector,
		terminator:    terminator,
		reclaimer:     reclaimer,
	}
}

func (h *perfHarness) provision(ctx context.Context, sandboxID string, quotaBytes, quotaInodes int64) (workspace.Allocation, error) {
	return h.provisioner.Provision(ctx, workspace.Spec{
		SandboxID: sandboxID,
		Quota:     workspace.Quota{Bytes: quotaBytes, Inodes: quotaInodes},
		Owner:     -1,
		Group:     -1,
	})
}

// runIteration executes the representative command once in workspacePath and
// measures start, run and cleanup. Provision and reclaim are timed by the
// caller for the cold scenario.
func (h *perfHarness) runIteration(ctx context.Context, mode Mode, iteration int, workspacePath string) Sample {
	sample := Sample{Mode: mode, Iteration: iteration}
	executionID := fmt.Sprintf("perf.%s.%d.%d", mode, time.Now().UnixNano(), iteration)
	name, err := rt.ContainerName(executionID, rt.KindExec, 1)
	if err != nil {
		sample.Error = fmt.Sprintf("container name: %v", err)
		return sample
	}
	spec := rt.ExecutionSpec{
		ExecutionID: executionID,
		Attempt:     1,
		NodeID:      perfNodeID,
		Image:       h.image,
		Workspace:   workspacePath,
		Command:     rt.Command{Argv: perfBenchmarkArgv},
	}
	deadline := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Second)

	started := time.Now()
	_, startErr := h.starter.StartExecution(ctx, spec, deadline)
	sample.StartMS = perfMS(time.Since(started))
	if startErr != nil {
		sample.Error = fmt.Sprintf("start: %v", startErr)
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		_ = h.lifecycle.Cleanup(cleanupCtx, name, 2*time.Second)
		_ = h.store.Remove(name)
		cancel()
		return sample
	}

	waitStarted := time.Now()
	outcome, waitErr := h.collector.Wait(ctx, executionID, 1, worker.StopReasonNone, worker.LogStatusComplete)
	sample.RunMS = perfMS(time.Since(waitStarted))
	if waitErr != nil {
		sample.Error = fmt.Sprintf("wait: %v", waitErr)
	} else {
		sample.Status = outcome.Status
		if outcome.Status != "succeeded" {
			sample.Error = fmt.Sprintf("outcome: status=%s reason=%s log=%s", outcome.Status, outcome.Reason, outcome.LogStatus)
		}
	}

	cleanupStarted := time.Now()
	cleanupErr := h.lifecycle.Cleanup(ctx, name, 2*time.Second)
	removeErr := h.store.Remove(name)
	sample.CleanupMS = perfMS(time.Since(cleanupStarted))
	if cleanupErr != nil || removeErr != nil {
		detail := fmt.Sprintf("cleanup: container=%v record=%v", cleanupErr, removeErr)
		if sample.Error == "" {
			sample.Error = detail
		} else {
			sample.Error += "; " + detail
		}
	}
	sample.TotalMS = RoundMS(sample.StartMS + sample.RunMS + sample.CleanupMS)
	sample.OK = sample.Error == "" && sample.Status == "succeeded"
	return sample
}

func TestNodeExecutionPerformanceBaseline(t *testing.T) {
	rawSocket := strings.TrimSpace(os.Getenv(perfNodeSocketEnv))
	workspaceRoot := strings.TrimSpace(os.Getenv(perfNodeWorkspaceEnv))
	if rawSocket == "" || workspaceRoot == "" {
		t.Skipf("node perf baseline: set %s and %s to run against a real Linux node", perfNodeSocketEnv, perfNodeWorkspaceEnv)
	}
	if os.Geteuid() != 0 {
		t.Skipf("node perf baseline: XFS project quotas and workspace ownership need root, this process runs as %d", os.Geteuid())
	}
	socket := strings.TrimPrefix(rawSocket, "unix://")
	if strings.Contains(socket, "://") {
		t.Fatalf("%s = %q, want a local unix socket", perfNodeSocketEnv, rawSocket)
	}
	if !filepath.IsAbs(workspaceRoot) {
		t.Fatalf("%s = %q, want an absolute path", perfNodeWorkspaceEnv, workspaceRoot)
	}
	image := strings.TrimSpace(os.Getenv(perfNodeImageEnv))
	if image == "" {
		image = perfDefaultImage
	}
	coldRuns := perfEnvInt(perfColdEnv, perfDefaultCold)
	warmRuns := perfEnvInt(perfWarmEnv, perfDefaultWarm)

	const (
		quotaBytes  int64 = 64 << 20
		quotaInodes int64 = 20000
	)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	preflight, err := rt.Preflight(ctx, rt.Options{SocketPath: socket})
	if err != nil {
		t.Fatalf("runtime preflight failed: %v\n%s", err, preflight)
	}

	h := newPerfHarness(t, socket, workspaceRoot, image)

	// Every sandbox this test provisions is tracked so a failed iteration can
	// never leave a workspace or quota entry behind.
	var provisioned []string
	reclaimAll := func() {
		for i := len(provisioned) - 1; i >= 0; i-- {
			id := provisioned[i]
			if _, err := h.provisioner.Lookup(id); err != nil {
				continue
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
			if _, err := h.reclaimer.Reclaim(cleanupCtx, id); err != nil {
				t.Errorf("cleanup: reclaim %s: %v", id, err)
			}
			cleanupCancel()
		}
		provisioned = nil
	}
	t.Cleanup(reclaimAll)

	imageID, imageSize, imageErr := inspectImage(ctx, socket, image)
	if imageErr != nil {
		t.Logf("image inspect: %v (image id and size will be empty)", imageErr)
	}

	stamp := time.Now().UnixNano()
	var samples []Sample

	// Warm: one workspace, provisioned once before the loop, then warmRuns
	// further execution attempts in it.
	warmSandbox := fmt.Sprintf("perf-warm-%d", stamp)
	warmAlloc, err := h.provision(ctx, warmSandbox, quotaBytes, quotaInodes)
	if err != nil {
		t.Fatalf("provision warm workspace: %v", err)
	}
	provisioned = append(provisioned, warmSandbox)
	for i := 0; i < warmRuns; i++ {
		samples = append(samples, h.runIteration(ctx, ModeWarm, i, warmAlloc.Path))
	}
	reclaimAll()

	// Cold: every iteration provisions its own workspace and reclaims it.
	for i := 0; i < coldRuns; i++ {
		sample := Sample{Mode: ModeCold, Iteration: i}
		sandboxID := fmt.Sprintf("perf-cold-%d-%d", stamp, i)
		provisionStarted := time.Now()
		alloc, provisionErr := h.provision(ctx, sandboxID, quotaBytes, quotaInodes)
		provisionMS := perfMS(time.Since(provisionStarted))
		sample.ProvisionMS = provisionMS
		if provisionErr != nil {
			sample.Error = fmt.Sprintf("provision: %v", provisionErr)
			samples = append(samples, sample)
			continue
		}
		provisioned = append(provisioned, sandboxID)

		sample = h.runIteration(ctx, ModeCold, i, alloc.Path)
		// runIteration returns a fresh sample; keep the provision phase that
		// this cold iteration measured before it started.
		sample.ProvisionMS = provisionMS
		reclaimStarted := time.Now()
		reclaimCtx, reclaimCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		_, reclaimErr := h.reclaimer.Reclaim(reclaimCtx, sandboxID)
		reclaimCancel()
		sample.ReclaimMS = perfMS(time.Since(reclaimStarted))
		if reclaimErr != nil {
			if sample.Error == "" {
				sample.Error = fmt.Sprintf("reclaim: %v", reclaimErr)
			} else {
				sample.Error += fmt.Sprintf("; reclaim: %v", reclaimErr)
			}
			sample.OK = false
		} else {
			provisioned = provisioned[:len(provisioned)-1]
		}
		// Recompute the full cold total, including provision and reclaim.
		sample.TotalMS = RoundMS(sample.ProvisionMS + sample.StartMS + sample.RunMS + sample.CleanupMS + sample.ReclaimMS)
		if sample.Error != "" {
			sample.OK = false
		}
		samples = append(samples, sample)
	}
	reclaimAll()

	device := collectDevice(ctx)
	report := Report{
		SchemaVersion: SchemaVersion,
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339),
		Scenario: Scenario{
			Name:        "tiny-shell-task",
			Command:     strings.Join(perfBenchmarkArgv, " "),
			Concurrency: 1,
			ColdRuns:    coldRuns,
			WarmRuns:    warmRuns,
			QuotaBytes:  quotaBytes,
			QuotaInodes: quotaInodes,
		},
		Device: device,
		Versions: Versions{
			Engine:         preflight.EngineVersion,
			OSType:         preflight.OSType,
			EngineArch:     preflight.Architecture,
			EngineKernel:   preflight.KernelVersion,
			DefaultRuntime: preflight.DefaultRuntime,
			Runtimes:       preflight.Runtimes,
			RunscVersion:   runscVersion(ctx),
			GoVersion:      runtime.Version(),
		},
		Image: Image{Ref: image, ID: imageID, SizeBytes: imageSize},
		Cold:  Summarize(ModeCold, samples),
		Warm:  Summarize(ModeWarm, samples),
		Notes: []string{
			"Node-local harness: executions are started directly through the worker starter, outcome collector and runtime lifecycle. Control-plane queueing, API and authorization latency are not part of the measured window, so the queue phase is reported as not measured instead of 0 ms.",
			"cold = a freshly provisioned XFS workspace for the iteration plus one execution; warm = a further execution attempt in an already provisioned workspace with the image cached. Cold-image pull start is not measured because the validation node has no registry access; no cold-image figure is claimed.",
			"Percentiles use the nearest-rank method over successful samples only; failed iterations are reflected in the error rate and listed under Errors.",
			"Device virtualization field: " + displayOr(device.Virtualization, "unknown") + " (CPU: " + displayOr(device.CPUModel, "unknown") + "). If this is an emulated/virtualized host, absolute values reflect that host and must not be published as physical-hardware service levels; re-run on target hardware for release performance commitments.",
		},
	}

	jsonPayload, err := report.JSON()
	if err != nil {
		t.Fatalf("render JSON report: %v", err)
	}
	markdown := report.Markdown()
	t.Logf("\n%s", markdown)

	if reportDir := strings.TrimSpace(os.Getenv(perfReportDirEnv)); reportDir != "" {
		if err := os.MkdirAll(reportDir, 0o755); err != nil {
			t.Fatalf("create report dir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(reportDir, "perf-baseline.json"), jsonPayload, 0o644); err != nil {
			t.Fatalf("write JSON report: %v", err)
		}
		if err := os.WriteFile(filepath.Join(reportDir, "perf-baseline.md"), []byte(markdown), 0o644); err != nil {
			t.Fatalf("write Markdown report: %v", err)
		}
		t.Logf("reports written to %s", reportDir)
	}

	if report.Cold.Succeeded == 0 || report.Warm.Succeeded == 0 {
		t.Fatalf("no successful samples: cold=%d/%d warm=%d/%d", report.Cold.Succeeded, report.Cold.Iterations, report.Warm.Succeeded, report.Warm.Iterations)
	}

	// The shared volume must be left as it was found: no managed container of
	// this harness and no workspace directory for its sandboxes.
	leftovers, err := h.lifecycle.ListManaged(ctx, perfNodeID)
	if err != nil {
		t.Fatalf("list managed containers: %v", err)
	}
	if len(leftovers) != 0 {
		names := make([]string, 0, len(leftovers))
		for _, c := range leftovers {
			names = append(names, c.Name())
		}
		t.Fatalf("harness left %d managed container(s) behind: %v", len(leftovers), names)
	}
	entries, err := os.ReadDir(workspaceRoot)
	if err != nil {
		t.Fatalf("read workspace root: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "perf-warm-") || strings.HasPrefix(entry.Name(), "perf-cold-") {
			t.Errorf("harness left workspace directory %s behind", entry.Name())
		}
	}
}

func displayOr(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
