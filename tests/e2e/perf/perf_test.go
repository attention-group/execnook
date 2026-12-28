package perf

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestPercentileNearestRank(t *testing.T) {
	ten := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	twenty := make([]float64, 20)
	for i := range twenty {
		twenty[i] = float64(i + 1)
	}
	cases := []struct {
		name   string
		sorted []float64
		p      float64
		want   float64
	}{
		{"empty slice", nil, 50, 0},
		{"single sample p50", []float64{7}, 50, 7},
		{"single sample p95", []float64{7}, 95, 7},
		{"n=10 p50 is 5th", ten, 50, 5},
		{"n=10 p95 is 10th", ten, 95, 10},
		{"n=10 p99 is 10th", ten, 99, 10},
		{"n=20 p95 is 19th", twenty, 95, 19},
		{"n=20 p50 is 10th", twenty, 50, 10},
		{"zero percentile clamps to min", ten, 0, 1},
		{"above 100 clamps to max", ten, 150, 10},
		{"fractional rank rounds up", ten, 15, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Percentile(tc.sorted, tc.p); got != tc.want {
				t.Fatalf("Percentile(%v, %v) = %v, want %v", tc.sorted, tc.p, got, tc.want)
			}
		})
	}
}

func TestRoundMS(t *testing.T) {
	if got := RoundMS(1.23456); got != 1.235 {
		t.Fatalf("RoundMS(1.23456) = %v, want 1.235", got)
	}
	if got := RoundMS(0.0004); got != 0 {
		t.Fatalf("RoundMS(0.0004) = %v, want 0", got)
	}
}

func TestSummarizeSplitsModesAndCountsErrors(t *testing.T) {
	samples := []Sample{
		// cold: three good, one failed in the middle, one failed before start.
		{Mode: ModeCold, Iteration: 0, ProvisionMS: 10, StartMS: 100, RunMS: 200, CleanupMS: 30, ReclaimMS: 20, TotalMS: 360, OK: true, Status: "succeeded"},
		{Mode: ModeCold, Iteration: 1, ProvisionMS: 12, StartMS: 110, RunMS: 220, CleanupMS: 32, ReclaimMS: 24, TotalMS: 398, OK: true, Status: "succeeded"},
		{Mode: ModeCold, Iteration: 2, ProvisionMS: 14, StartMS: 120, RunMS: 240, CleanupMS: 34, ReclaimMS: 26, TotalMS: 434, OK: true, Status: "succeeded"},
		{Mode: ModeCold, Iteration: 3, ProvisionMS: 11, StartMS: 105, RunMS: 0, CleanupMS: 31, ReclaimMS: 21, TotalMS: 168, OK: false, Status: "failed", Error: "wait: container gone"},
		{Mode: ModeCold, Iteration: 4, ProvisionMS: 0, StartMS: 0, RunMS: 0, CleanupMS: 0, ReclaimMS: 0, TotalMS: 0, OK: false, Error: "provision: quota busy"},
		// warm: two good samples, no provision/reclaim phases.
		{Mode: ModeWarm, Iteration: 0, StartMS: 50, RunMS: 80, CleanupMS: 10, TotalMS: 140, OK: true, Status: "succeeded"},
		{Mode: ModeWarm, Iteration: 1, StartMS: 70, RunMS: 120, CleanupMS: 20, TotalMS: 210, OK: true, Status: "succeeded"},
	}
	cold := Summarize(ModeCold, samples)
	if cold.Iterations != 5 || cold.Succeeded != 3 || cold.Failed != 2 {
		t.Fatalf("cold counts = %+v, want 5/3/2", cold)
	}
	if cold.ErrorRate != 0.4 {
		t.Fatalf("cold error rate = %v, want 0.4", cold.ErrorRate)
	}
	if cold.ErrorRatePct != 40 {
		t.Fatalf("cold error rate percent = %v, want 40", cold.ErrorRatePct)
	}
	if len(cold.Errors) != 2 {
		t.Fatalf("cold errors = %v, want 2 entries", cold.Errors)
	}
	// Percentiles only use the three good samples.
	if cold.Start.Samples != 3 || cold.Start.P50MS != 110 || cold.Start.P95MS != 120 || cold.Start.MinMS != 100 || cold.Start.MaxMS != 120 {
		t.Fatalf("cold start summary = %+v, want samples=3 p50=110 p95=120 min=100 max=120", cold.Start)
	}
	if cold.Run.Samples != 3 || cold.Run.P50MS != 220 || cold.Run.P95MS != 240 {
		t.Fatalf("cold run summary = %+v", cold.Run)
	}
	if cold.Provision.Samples != 3 || cold.Provision.P50MS != 12 {
		t.Fatalf("cold provision summary = %+v", cold.Provision)
	}
	if cold.Reclaim.Samples != 3 || cold.Reclaim.P95MS != 26 {
		t.Fatalf("cold reclaim summary = %+v", cold.Reclaim)
	}
	if cold.Total.Samples != 3 || cold.Total.P50MS != 398 || cold.Total.P95MS != 434 {
		t.Fatalf("cold total summary = %+v", cold.Total)
	}

	warm := Summarize(ModeWarm, samples)
	if warm.Iterations != 2 || warm.Succeeded != 2 || warm.Failed != 0 || warm.ErrorRate != 0 {
		t.Fatalf("warm counts = %+v, want 2/2/0", warm)
	}
	if warm.Provision.Samples != 0 || warm.Reclaim.Samples != 0 {
		t.Fatalf("warm must not report provision/reclaim samples: %+v", warm)
	}
	if warm.Total.P50MS != 140 || warm.Total.P95MS != 210 {
		t.Fatalf("warm total summary = %+v, want p50=140 p95=210", warm.Total)
	}
}

func TestSummarizeEmptyMode(t *testing.T) {
	sum := Summarize(ModeCold, nil)
	if sum.Iterations != 0 || sum.ErrorRate != 0 || sum.Total.Samples != 0 {
		t.Fatalf("empty summary = %+v, want zero values", sum)
	}
	if math.IsNaN(sum.ErrorRate) {
		t.Fatal("empty summary divided by zero")
	}
}

func sampleReport() Report {
	samples := []Sample{
		{Mode: ModeCold, Iteration: 0, ProvisionMS: 10, StartMS: 100, RunMS: 200, CleanupMS: 30, ReclaimMS: 20, TotalMS: 360, OK: true, Status: "succeeded"},
		{Mode: ModeCold, Iteration: 1, ProvisionMS: 12, StartMS: 110, RunMS: 220, CleanupMS: 32, ReclaimMS: 24, TotalMS: 398, OK: true, Status: "succeeded"},
		{Mode: ModeWarm, Iteration: 0, StartMS: 50, RunMS: 80, CleanupMS: 10, TotalMS: 140, OK: true, Status: "succeeded"},
		{Mode: ModeWarm, Iteration: 1, StartMS: 70, RunMS: 120, CleanupMS: 20, TotalMS: 210, OK: true, Status: "succeeded"},
		{Mode: ModeWarm, Iteration: 2, StartMS: 60, RunMS: 0, CleanupMS: 15, TotalMS: 75, OK: false, Error: "wait: timeout"},
	}
	return Report{
		SchemaVersion: SchemaVersion,
		GeneratedAt:   "2026-12-28T03:20:00Z",
		Scenario: Scenario{
			Name:        "tiny-shell-task",
			Command:     "/bin/sh -c true",
			Concurrency: 1,
			ColdRuns:    2,
			WarmRuns:    3,
			QuotaBytes:  64 << 20,
			QuotaInodes: 20000,
		},
		Device: Device{
			Hostname:       "node-perf",
			CPUModel:       "QEMU Virtual CPU version 2.5+",
			CPUs:           4,
			MemoryBytes:    8 << 30,
			OS:             "Ubuntu 24.04.4 LTS",
			Kernel:         "6.8.0-117-generic",
			Architecture:   "amd64",
			Virtualization: "qemu",
		},
		Versions: Versions{
			Engine:         "29.5.2",
			OSType:         "linux",
			EngineArch:     "x86_64",
			EngineKernel:   "6.8.0-117-generic",
			DefaultRuntime: "runc",
			Runtimes:       []string{"runc", "runsc"},
			RunscVersion:   "runsc version release-20261102.0",
			GoVersion:      "go1.24.0",
		},
		Image: Image{Ref: "alpine:3.20", ID: "sha256:abc", SizeBytes: 8 << 20},
		Cold:  Summarize(ModeCold, samples),
		Warm:  Summarize(ModeWarm, samples),
		Notes: []string{"node-local harness"},
	}
}

func TestReportMarkdownCarriesContextAndNumbers(t *testing.T) {
	md := sampleReport().Markdown()
	for _, want := range []string{
		"# ExecNook execution performance baseline",
		"generated: 2026-12-28T03:20:00Z",
		"command: `/bin/sh -c true`",
		"QEMU Virtual CPU version 2.5+",
		"Ubuntu 24.04.4 LTS",
		"29.5.2",
		"runsc version release-20261102.0",
		"alpine:3.20",
		"### Cold",
		"### Warm",
		"| start | 100.000 | 110.000 | 100.000 | 110.000 | 2 |",
		"error rate: 33.33% (1/3)",
		"wait: timeout",
		"provision",
		"queue phase: not measured",
	} {
		if !strings.Contains(md, want) {
			t.Fatalf("Markdown report is missing %q\n%s", want, md)
		}
	}
	// A phase a mode does not exercise must be rendered as n/a, not as 0 ms.
	if !strings.Contains(md, "| provision | n/a | n/a | n/a | n/a | 0 |") {
		t.Fatalf("warm provision row should be n/a:\n%s", md)
	}
}

func TestReportJSONRoundTrip(t *testing.T) {
	report := sampleReport()
	payload, err := report.JSON()
	if err != nil {
		t.Fatalf("JSON: %v", err)
	}
	if !strings.HasSuffix(string(payload), "\n") {
		t.Fatal("JSON report should end with a newline")
	}
	var decoded Report
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.SchemaVersion != SchemaVersion || decoded.Device.CPUModel != report.Device.CPUModel {
		t.Fatalf("decoded report lost fields: %+v", decoded)
	}
	if decoded.Cold.Total.P50MS != report.Cold.Total.P50MS || decoded.Warm.ErrorRatePct != report.Warm.ErrorRatePct {
		t.Fatalf("decoded summary differs: cold=%+v warm=%+v", decoded.Cold, decoded.Warm)
	}
	if len(decoded.Versions.Runtimes) != 2 {
		t.Fatalf("decoded runtimes = %v", decoded.Versions.Runtimes)
	}
}
