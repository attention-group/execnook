package worker

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeHostFixtures(t *testing.T, processors int, memTotalKiB string, pidMax string) (procRoot, sysRoot string) {
	t.Helper()
	procRoot = filepath.Join(t.TempDir(), "proc")
	sysRoot = filepath.Join(t.TempDir(), "sys")
	if err := os.MkdirAll(filepath.Join(sysRoot, "kernel"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(procRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	var cpu strings.Builder
	for i := 0; i < processors; i++ {
		cpu.WriteString("processor\t: ")
		cpu.WriteString(string(rune('0' + i%10)))
		cpu.WriteString("\nmodel name\t: Test CPU\n\n")
	}
	if err := os.WriteFile(filepath.Join(procRoot, "cpuinfo"), []byte(cpu.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	mem := "MemTotal:       " + memTotalKiB + " kB\nMemFree:        1024 kB\n"
	if err := os.WriteFile(filepath.Join(procRoot, "meminfo"), []byte(mem), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sysRoot, "kernel", "pid_max"), []byte(pidMax+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return procRoot, sysRoot
}

func int64Ptr(v int64) *int64 { return &v }

func TestHostCapacityAppliesReservesToTotals(t *testing.T) {
	procRoot, sysRoot := writeHostFixtures(t, 8, "16777216", "4096") // 16 GiB, 8 CPUs
	workspace := t.TempDir()
	capacity, err := NewHostCapacity(HostCapacityOptions{
		ProcRoot:              procRoot,
		SysRoot:               sysRoot,
		WorkspaceRoot:         workspace,
		CPUReserveMillicores:  int64Ptr(1500),
		MemoryReserveBytes:    int64Ptr(4 << 30),
		WorkspaceReserveBytes: int64Ptr(3 << 30),
		PIDsReserve:           int64Ptr(96),
		StatFS:                func(string) (int64, error) { return 100 << 30, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := capacity.Capacity()
	if err != nil {
		t.Fatal(err)
	}
	want := WorkerCapacity{
		CPUMillicores:  6500,
		MemoryBytes:    12 << 30,
		WorkspaceBytes: 97 << 30,
		PIDsLimit:      4000,
	}
	if got != want {
		t.Fatalf("Capacity() = %+v, want %+v", got, want)
	}
}

func TestHostCapacityDefaultsAndZeroClamp(t *testing.T) {
	procRoot, sysRoot := writeHostFixtures(t, 2, "524288", "512") // 512 MiB, 2 CPUs
	capacity, err := NewHostCapacity(HostCapacityOptions{
		ProcRoot:              procRoot,
		SysRoot:               sysRoot,
		WorkspaceRoot:         t.TempDir(),
		WorkspaceReserveBytes: int64Ptr(0),
		StatFS:                func(string) (int64, error) { return 1 << 40, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := capacity.Capacity()
	if err != nil {
		t.Fatal(err)
	}
	// Defaults: 1000m CPU reserve, 1 GiB memory reserve, 256 PIDs reserve.
	// Small hosts clamp at zero rather than reporting negative ceilings.
	if got.CPUMillicores != 1000 || got.MemoryBytes != 0 || got.PIDsLimit != 256 || got.WorkspaceBytes != 1<<40 {
		t.Fatalf("Capacity() with defaults = %+v", got)
	}
	if err := got.validate(); err != nil {
		t.Fatalf("zero-clamped capacity is invalid: %v", err)
	}
}

func TestHostCapacityReportsUnreadableHost(t *testing.T) {
	workspace := t.TempDir()
	newProvider := func(t *testing.T, procRoot, sysRoot string, statFS func(string) (int64, error)) *HostCapacity {
		t.Helper()
		if statFS == nil {
			statFS = func(string) (int64, error) { return 10 << 30, nil }
		}
		provider, err := NewHostCapacity(HostCapacityOptions{ProcRoot: procRoot, SysRoot: sysRoot, WorkspaceRoot: workspace, StatFS: statFS})
		if err != nil {
			t.Fatal(err)
		}
		return provider
	}

	t.Run("missing meminfo", func(t *testing.T) {
		procRoot, sysRoot := writeHostFixtures(t, 4, "1048576", "4096")
		if err := os.Remove(filepath.Join(procRoot, "meminfo")); err != nil {
			t.Fatal(err)
		}
		if _, err := newProvider(t, procRoot, sysRoot, nil).Capacity(); !errors.Is(err, ErrCapacityUnavailable) {
			t.Fatalf("got %v, want ErrCapacityUnavailable", err)
		}
	})
	t.Run("meminfo without MemTotal", func(t *testing.T) {
		procRoot, sysRoot := writeHostFixtures(t, 4, "1048576", "4096")
		if err := os.WriteFile(filepath.Join(procRoot, "meminfo"), []byte("MemFree: 10 kB\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := newProvider(t, procRoot, sysRoot, nil).Capacity(); !errors.Is(err, ErrCapacityUnavailable) {
			t.Fatalf("got %v, want ErrCapacityUnavailable", err)
		}
	})
	t.Run("bad pid max", func(t *testing.T) {
		procRoot, sysRoot := writeHostFixtures(t, 4, "1048576", "not-a-number")
		if _, err := newProvider(t, procRoot, sysRoot, nil).Capacity(); !errors.Is(err, ErrCapacityUnavailable) {
			t.Fatalf("got %v, want ErrCapacityUnavailable", err)
		}
	})
	t.Run("empty cpuinfo", func(t *testing.T) {
		procRoot, sysRoot := writeHostFixtures(t, 4, "1048576", "4096")
		if err := os.WriteFile(filepath.Join(procRoot, "cpuinfo"), []byte("model name: nothing\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := newProvider(t, procRoot, sysRoot, nil).Capacity(); !errors.Is(err, ErrCapacityUnavailable) {
			t.Fatalf("got %v, want ErrCapacityUnavailable", err)
		}
	})
	t.Run("workspace statfs error", func(t *testing.T) {
		procRoot, sysRoot := writeHostFixtures(t, 4, "1048576", "4096")
		statFS := func(string) (int64, error) { return 0, errors.New("input/output error") }
		if _, err := newProvider(t, procRoot, sysRoot, statFS).Capacity(); !errors.Is(err, ErrCapacityUnavailable) {
			t.Fatalf("got %v, want ErrCapacityUnavailable", err)
		}
	})
}

func TestNewHostCapacityValidation(t *testing.T) {
	if _, err := NewHostCapacity(HostCapacityOptions{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("missing workspace root: got %v", err)
	}
	if _, err := NewHostCapacity(HostCapacityOptions{WorkspaceRoot: "relative"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("relative workspace root: got %v", err)
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewHostCapacity(HostCapacityOptions{WorkspaceRoot: file}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("workspace root is a file: got %v", err)
	}
	if _, err := NewHostCapacity(HostCapacityOptions{WorkspaceRoot: t.TempDir(), PIDsReserve: int64Ptr(-1)}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative reserve: got %v", err)
	}
}

func TestHostCapacityMeasuresRealFilesystem(t *testing.T) {
	// Exercises the default statfs path on the host running the tests.
	procRoot, sysRoot := writeHostFixtures(t, 4, "8388608", "4096")
	capacity, err := NewHostCapacity(HostCapacityOptions{
		ProcRoot:              procRoot,
		SysRoot:               sysRoot,
		WorkspaceRoot:         t.TempDir(),
		WorkspaceReserveBytes: int64Ptr(0),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := capacity.Capacity()
	if err != nil {
		t.Fatal(err)
	}
	if got.WorkspaceBytes <= 0 {
		t.Fatalf("real filesystem total = %d, want > 0", got.WorkspaceBytes)
	}
}

func TestCapacityFuncAdapter(t *testing.T) {
	want := WorkerCapacity{CPUMillicores: 1, MemoryBytes: 2, WorkspaceBytes: 3, PIDsLimit: 4}
	provider := CapacityFunc(func() (WorkerCapacity, error) { return want, nil })
	got, err := provider.Capacity()
	if err != nil || got != want {
		t.Fatalf("CapacityFunc = %+v, %v", got, err)
	}
}
