package worker

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

// ErrCapacityUnavailable means the node could not measure one of its resource
// ceilings. The worker reports itself unhealthy instead of publishing guessed
// numbers.
var ErrCapacityUnavailable = errors.New("worker: cannot measure host capacity")

// CapacityProvider returns the node's total capacity ceilings for heartbeat
// reports. It is an interface so the registrar can be tested with fixed values
// and so future probes (cgroup limits, volume quotas) can replace the default.
type CapacityProvider interface {
	Capacity() (WorkerCapacity, error)
}

// CapacityFunc adapts a function to CapacityProvider.
type CapacityFunc func() (WorkerCapacity, error)

// Capacity calls f.
func (f CapacityFunc) Capacity() (WorkerCapacity, error) { return f() }

// HostCapacityOptions configures the default host probe. ProcRoot exists so
// tests can supply fixture files; WorkspaceRoot is the XFS volume mount point
// (or any directory on it). Reserve fields are pointers so an explicit zero
// reserve is distinguishable from "use the default".
type HostCapacityOptions struct {
	ProcRoot              string
	WorkspaceRoot         string
	CPUReserveMillicores  *int64
	MemoryReserveBytes    *int64
	WorkspaceReserveBytes *int64
	PIDsReserve           *int64
	// StatFS overrides the total-size probe of WorkspaceRoot (tests only).
	StatFS func(path string) (totalBytes int64, err error)
}

// HostCapacity reads total host resources and sets aside a reserve for the
// operating system, Docker and the agent itself. The reported values are total
// ceilings: the control plane subtracts its own reservations, so reserving
// twice would make the node look smaller than it is.
type HostCapacity struct {
	procRoot              string
	workspaceRoot         string
	cpuReserveMillicores  int64
	memoryReserveBytes    int64
	workspaceReserveBytes int64
	pidsReserve           int64
	statFS                func(path string) (int64, error)
}

// DefaultHostCapacityOptions returns the defaults used on a Linux node: a
// 1 GiB memory reserve, one CPU kept for the host, 2 GiB of workspace left
// unallocated and 256 PIDs kept free.
func DefaultHostCapacityOptions(workspaceRoot string) HostCapacityOptions {
	return HostCapacityOptions{WorkspaceRoot: workspaceRoot}
}

// NewHostCapacity validates the options and returns the provider.
func NewHostCapacity(opts HostCapacityOptions) (*HostCapacity, error) {
	procRoot := opts.ProcRoot
	if procRoot == "" {
		procRoot = "/proc"
	}
	if opts.WorkspaceRoot == "" || !filepath.IsAbs(opts.WorkspaceRoot) {
		return nil, fmt.Errorf("%w: workspace root %q must be an absolute path", ErrInvalidInput, opts.WorkspaceRoot)
	}
	info, err := os.Stat(opts.WorkspaceRoot)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot stat workspace root %q: %v", ErrInvalidInput, opts.WorkspaceRoot, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: workspace root %q is not a directory", ErrInvalidInput, opts.WorkspaceRoot)
	}
	statFS := opts.StatFS
	if statFS == nil {
		statFS = diskTotalBytes
	}
	choose := func(given *int64, fallback int64) (int64, error) {
		if given == nil {
			return fallback, nil
		}
		if *given < 0 {
			return 0, fmt.Errorf("%w: a capacity reserve must not be negative", ErrInvalidInput)
		}
		return *given, nil
	}
	cpuReserve, err := choose(opts.CPUReserveMillicores, 1000)
	if err != nil {
		return nil, err
	}
	memReserve, err := choose(opts.MemoryReserveBytes, 1<<30)
	if err != nil {
		return nil, err
	}
	wsReserve, err := choose(opts.WorkspaceReserveBytes, 2<<30)
	if err != nil {
		return nil, err
	}
	pidsReserve, err := choose(opts.PIDsReserve, 256)
	if err != nil {
		return nil, err
	}
	return &HostCapacity{
		procRoot:              filepath.Clean(procRoot),
		workspaceRoot:         filepath.Clean(opts.WorkspaceRoot),
		cpuReserveMillicores:  cpuReserve,
		memoryReserveBytes:    memReserve,
		workspaceReserveBytes: wsReserve,
		pidsReserve:           pidsReserve,
		statFS:                statFS,
	}, nil
}

// Capacity measures the host and applies the reserves. Every value is clamped
// at zero: a zero ceiling makes the control plane allocate nothing that needs
// the resource, which is safer than a negative or invented number.
func (h *HostCapacity) Capacity() (WorkerCapacity, error) {
	cpus, err := readCPUCount(h.procRoot)
	if err != nil {
		return WorkerCapacity{}, err
	}
	memory, err := readMemTotal(h.procRoot)
	if err != nil {
		return WorkerCapacity{}, err
	}
	pids, err := readPIDMax(h.procRoot)
	if err != nil {
		return WorkerCapacity{}, err
	}
	workspace, err := h.statFS(h.workspaceRoot)
	if err != nil {
		return WorkerCapacity{}, fmt.Errorf("%w: cannot measure workspace volume: %v", ErrCapacityUnavailable, err)
	}
	return WorkerCapacity{
		CPUMillicores:  clampNonNegative(int64(cpus)*1000 - h.cpuReserveMillicores),
		MemoryBytes:    clampNonNegative(memory - h.memoryReserveBytes),
		WorkspaceBytes: clampNonNegative(workspace - h.workspaceReserveBytes),
		PIDsLimit:      clampNonNegative(pids - h.pidsReserve),
	}, nil
}

func clampNonNegative(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func readCPUCount(procRoot string) (int, error) {
	file, err := os.Open(filepath.Join(procRoot, "cpuinfo"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// Non-Linux development hosts have no procfs; runtime.NumCPU is
			// the same count the engine would see.
			return runtime.NumCPU(), nil
		}
		return 0, fmt.Errorf("%w: cannot read cpuinfo: %v", ErrCapacityUnavailable, err)
	}
	defer file.Close()
	count := 0
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if strings.HasPrefix(strings.TrimSpace(scanner.Text()), "processor") {
			count++
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("%w: cannot read cpuinfo: %v", ErrCapacityUnavailable, err)
	}
	if count == 0 {
		return 0, fmt.Errorf("%w: cpuinfo lists no processors", ErrCapacityUnavailable)
	}
	return count, nil
}

func readMemTotal(procRoot string) (int64, error) {
	file, err := os.Open(filepath.Join(procRoot, "meminfo"))
	if err != nil {
		return 0, fmt.Errorf("%w: cannot read meminfo: %v", ErrCapacityUnavailable, err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(strings.TrimPrefix(line, "MemTotal:"))
		if len(fields) < 2 || fields[1] != "kB" {
			return 0, fmt.Errorf("%w: unexpected MemTotal line %q", ErrCapacityUnavailable, line)
		}
		kib, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || kib <= 0 {
			return 0, fmt.Errorf("%w: unexpected MemTotal value %q", ErrCapacityUnavailable, line)
		}
		return kib * 1024, nil
	}
	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("%w: cannot read meminfo: %v", ErrCapacityUnavailable, err)
	}
	return 0, fmt.Errorf("%w: meminfo has no MemTotal line", ErrCapacityUnavailable)
}

func readPIDMax(procRoot string) (int64, error) {
	// The kernel exposes pid_max under procfs (/proc/sys/kernel/pid_max), not
	// sysfs; reading it from /sys made every real node fail its capacity probe
	// and report itself unhealthy with zero capacity.
	raw, err := os.ReadFile(filepath.Join(procRoot, "sys", "kernel", "pid_max"))
	if err != nil {
		return 0, fmt.Errorf("%w: cannot read pid_max: %v", ErrCapacityUnavailable, err)
	}
	value, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%w: pid_max %q is not a positive integer", ErrCapacityUnavailable, strings.TrimSpace(string(raw)))
	}
	return value, nil
}

// diskTotalBytes is the total size of the filesystem holding path. On the
// target node this is the XFS volume mounted for workspaces.
func diskTotalBytes(path string) (int64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return 0, err
	}
	return int64(stat.Blocks) * int64(stat.Bsize), nil
}
