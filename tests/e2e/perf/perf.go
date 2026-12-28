// Package perf measures node-local execution latency for D25.2.
//
// The measurement is deliberately split in two layers:
//
//   - This file is pure bookkeeping: durations are collected per phase and
//     reduced into P50/P95 percentiles and an error rate, then rendered as a
//     machine-readable JSON report and a Markdown summary. It never touches a
//     container, a clock or the network, so its tests run anywhere.
//   - node_test.go drives a real Linux node (Docker Engine + gVisor runsc on an
//     XFS prjquota volume) and fills the report with what the node actually
//     did. It skips unless the node environment is supplied.
//
// The report always records the device, the component versions, the image and
// the load it was produced under, because a percentile without those facts
// cannot be compared to anything.
package perf

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
)

// SchemaVersion identifies the JSON report layout. Bump it when a field is
// renamed or removed, not when one is added.
const SchemaVersion = 1

// Mode names the two latency scenarios the design asks for.
type Mode string

const (
	// ModeCold runs one execution in a freshly provisioned sandbox workspace:
	// provisioning, container creation, the command itself and the full
	// teardown are all inside the measured window.
	ModeCold Mode = "cold"
	// ModeWarm runs one execution in a sandbox whose workspace already exists
	// and whose image is already present on the node.
	ModeWarm Mode = "warm"
)

// Sample is the timing of one execution attempt, in milliseconds.
//
// Zero-valued phases that a mode does not exercise stay zero and are left out
// of that mode's percentile table. Failed samples count toward the error rate
// and never enter the latency percentiles.
type Sample struct {
	Mode      Mode `json:"mode"`
	Iteration int  `json:"iteration"`
	// ProvisionMS is the cost of provisioning a fresh workspace (cold only).
	ProvisionMS float64 `json:"provision_ms"`
	// StartMS covers persisting the deadline record and Docker create+start.
	StartMS float64 `json:"start_ms"`
	// RunMS covers the time from a started container to a confirmed exit
	// observation classified as succeeded.
	RunMS float64 `json:"run_ms"`
	// CleanupMS covers stopping/removing the container and retiring its
	// deadline record.
	CleanupMS float64 `json:"cleanup_ms"`
	// ReclaimMS is the cost of tearing the workspace down (cold only).
	ReclaimMS float64 `json:"reclaim_ms"`
	// TotalMS is the wall-clock sum of the measured phases for this sample.
	TotalMS float64 `json:"total_ms"`
	// OK reports whether every measured step succeeded with no error and the
	// command finished as succeeded.
	OK     bool   `json:"ok"`
	Status string `json:"status,omitempty"`
	Error  string `json:"error,omitempty"`
}

// PhaseSummary is the distribution of one measured phase over successful
// samples. Percentiles use the nearest-rank method on the sorted sample.
type PhaseSummary struct {
	Samples int     `json:"samples"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	MinMS   float64 `json:"min_ms"`
	MaxMS   float64 `json:"max_ms"`
}

// ModeSummary is the result of one mode: the error accounting plus one phase
// summary per measured phase.
type ModeSummary struct {
	Mode         string       `json:"mode"`
	Iterations   int          `json:"iterations"`
	Succeeded    int          `json:"succeeded"`
	Failed       int          `json:"failed"`
	ErrorRate    float64      `json:"error_rate"`
	ErrorRatePct float64      `json:"error_rate_percent"`
	Provision    PhaseSummary `json:"provision"`
	Start        PhaseSummary `json:"start"`
	Run          PhaseSummary `json:"run"`
	Cleanup      PhaseSummary `json:"cleanup"`
	Reclaim      PhaseSummary `json:"reclaim"`
	Total        PhaseSummary `json:"total"`
	Errors       []string     `json:"errors,omitempty"`
}

// Scenario describes the workload the numbers belong to.
type Scenario struct {
	Name        string `json:"name"`
	Command     string `json:"command"`
	Concurrency int    `json:"concurrency"`
	ColdRuns    int    `json:"cold_runs"`
	WarmRuns    int    `json:"warm_runs"`
	QuotaBytes  int64  `json:"workspace_quota_bytes"`
	QuotaInodes int64  `json:"workspace_quota_inodes"`
}

// Device records the hardware and kernel the numbers were produced on.
type Device struct {
	Hostname       string `json:"hostname,omitempty"`
	CPUModel       string `json:"cpu_model,omitempty"`
	CPUs           int    `json:"cpus,omitempty"`
	MemoryBytes    int64  `json:"memory_bytes,omitempty"`
	OS             string `json:"os,omitempty"`
	Kernel         string `json:"kernel,omitempty"`
	Architecture   string `json:"architecture,omitempty"`
	Virtualization string `json:"virtualization,omitempty"`
	DMIVendor      string `json:"dmi_vendor,omitempty"`
	DMIProduct     string `json:"dmi_product,omitempty"`
}

// Versions records every component whose behaviour shapes execution latency.
type Versions struct {
	Engine         string   `json:"engine,omitempty"`
	OSType         string   `json:"os_type,omitempty"`
	EngineArch     string   `json:"engine_arch,omitempty"`
	EngineKernel   string   `json:"engine_kernel,omitempty"`
	DefaultRuntime string   `json:"default_runtime,omitempty"`
	Runtimes       []string `json:"runtimes,omitempty"`
	RunscVersion   string   `json:"runsc_version,omitempty"`
	GoVersion      string   `json:"go_version,omitempty"`
}

// Image records the image the scenario ran.
type Image struct {
	Ref       string `json:"ref"`
	ID        string `json:"id,omitempty"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
}

// Report is the saved performance baseline. Device, Versions, Image and
// Scenario are mandatory context; the numbers are meaningless without them.
type Report struct {
	SchemaVersion int         `json:"schema_version"`
	GeneratedAt   string      `json:"generated_at"`
	Scenario      Scenario    `json:"scenario"`
	Device        Device      `json:"device"`
	Versions      Versions    `json:"versions"`
	Image         Image       `json:"image"`
	Cold          ModeSummary `json:"cold"`
	Warm          ModeSummary `json:"warm"`
	Notes         []string    `json:"notes,omitempty"`
}

// RoundMS rounds a duration in milliseconds to the microsecond so reports from
// different runs do not differ only in float noise.
func RoundMS(ms float64) float64 {
	return math.Round(ms*1000) / 1000
}

// Percentile returns the nearest-rank percentile of an already sorted slice:
// the smallest sample that is >= p% of the data. p is clamped to (0, 100]. An
// empty slice returns 0.
func Percentile(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p > 100 {
		p = 100
	}
	rank := int(math.Ceil(p / 100 * float64(n)))
	if rank < 1 {
		rank = 1
	}
	if rank > n {
		rank = n
	}
	return sorted[rank-1]
}

// summarizePhase reduces one phase's values to its distribution. A phase with
// no samples (one a mode does not exercise) reports Samples 0 and zeroes.
func summarizePhase(values []float64) PhaseSummary {
	if len(values) == 0 {
		return PhaseSummary{}
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	last := sorted[len(sorted)-1]
	return PhaseSummary{
		Samples: len(sorted),
		P50MS:   RoundMS(Percentile(sorted, 50)),
		P95MS:   RoundMS(Percentile(sorted, 95)),
		MinMS:   RoundMS(sorted[0]),
		MaxMS:   RoundMS(last),
	}
}

// Summarize reduces the samples of one mode into its summary. Samples of the
// other mode are ignored, so a caller cannot mix scenarios into one table.
// Percentiles are computed over successful samples only, with phases that were
// not measured for that mode left empty (Samples 0).
func Summarize(mode Mode, samples []Sample) ModeSummary {
	summary := ModeSummary{Mode: string(mode)}
	var provision, start, run, cleanup, reclaim, total []float64
	for _, s := range samples {
		if s.Mode != mode {
			continue
		}
		summary.Iterations++
		if !s.OK {
			summary.Failed++
			if s.Error != "" {
				summary.Errors = append(summary.Errors, fmt.Sprintf("iteration %d: %s", s.Iteration, s.Error))
			}
			continue
		}
		summary.Succeeded++
		if s.ProvisionMS > 0 {
			provision = append(provision, s.ProvisionMS)
		}
		start = append(start, s.StartMS)
		run = append(run, s.RunMS)
		cleanup = append(cleanup, s.CleanupMS)
		if s.ReclaimMS > 0 {
			reclaim = append(reclaim, s.ReclaimMS)
		}
		total = append(total, s.TotalMS)
	}
	if summary.Iterations > 0 {
		summary.ErrorRate = float64(summary.Failed) / float64(summary.Iterations)
	}
	summary.ErrorRatePct = RoundMS(summary.ErrorRate * 100)
	summary.Provision = summarizePhase(provision)
	summary.Start = summarizePhase(start)
	summary.Run = summarizePhase(run)
	summary.Cleanup = summarizePhase(cleanup)
	summary.Reclaim = summarizePhase(reclaim)
	summary.Total = summarizePhase(total)
	return summary
}

// JSON renders the report as indented JSON with a trailing newline.
func (r Report) JSON() ([]byte, error) {
	payload, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(payload, '\n'), nil
}

func phaseRow(name string, p PhaseSummary) string {
	if p.Samples == 0 {
		return fmt.Sprintf("| %s | n/a | n/a | n/a | n/a | 0 |", name)
	}
	return fmt.Sprintf("| %s | %.3f | %.3f | %.3f | %.3f | %d |", name, p.P50MS, p.P95MS, p.MinMS, p.MaxMS, p.Samples)
}

func writeMode(b *strings.Builder, title string, m ModeSummary) {
	fmt.Fprintf(b, "### %s\n\n", title)
	fmt.Fprintf(b, "- iterations: %d, succeeded: %d, failed: %d\n", m.Iterations, m.Succeeded, m.Failed)
	fmt.Fprintf(b, "- error rate: %.2f%% (%d/%d)\n\n", m.ErrorRatePct, m.Failed, m.Iterations)
	b.WriteString("| Phase | P50 (ms) | P95 (ms) | Min (ms) | Max (ms) | Samples |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: |\n")
	b.WriteString(phaseRow("provision", m.Provision) + "\n")
	b.WriteString(phaseRow("start", m.Start) + "\n")
	b.WriteString(phaseRow("run", m.Run) + "\n")
	b.WriteString(phaseRow("cleanup", m.Cleanup) + "\n")
	b.WriteString(phaseRow("reclaim", m.Reclaim) + "\n")
	b.WriteString(phaseRow("total", m.Total) + "\n")
	if len(m.Errors) > 0 {
		b.WriteString("\nErrors:\n")
		for _, e := range m.Errors {
			fmt.Fprintf(b, "- %s\n", e)
		}
	}
	b.WriteString("\n")
}

// Markdown renders the report as a human-readable baseline. It always prints
// the context first so a copied table can never be separated from the device
// and versions it was measured on.
func (r Report) Markdown() string {
	var b strings.Builder
	b.WriteString("# ExecNook execution performance baseline\n\n")
	fmt.Fprintf(&b, "- generated: %s\n", r.GeneratedAt)
	fmt.Fprintf(&b, "- scenario: %s\n", r.Scenario.Name)
	fmt.Fprintf(&b, "- command: `%s`\n", r.Scenario.Command)
	fmt.Fprintf(&b, "- concurrency: %d (sequential iterations)\n", r.Scenario.Concurrency)
	b.WriteString("- queue phase: not measured at the node layer; the harness starts executions directly, so scheduling/queue latency belongs to the control-plane measurement\n\n")

	b.WriteString("## Device\n\n| Field | Value |\n| --- | --- |\n")
	fmt.Fprintf(&b, "| hostname | %s |\n", r.Device.Hostname)
	fmt.Fprintf(&b, "| cpu model | %s |\n", r.Device.CPUModel)
	fmt.Fprintf(&b, "| cpus | %d |\n", r.Device.CPUs)
	fmt.Fprintf(&b, "| memory bytes | %d |\n", r.Device.MemoryBytes)
	fmt.Fprintf(&b, "| os | %s |\n", r.Device.OS)
	fmt.Fprintf(&b, "| kernel | %s |\n", r.Device.Kernel)
	fmt.Fprintf(&b, "| architecture | %s |\n", r.Device.Architecture)
	fmt.Fprintf(&b, "| virtualization | %s |\n", r.Device.Virtualization)
	fmt.Fprintf(&b, "| dmi | %s / %s |\n\n", r.Device.DMIVendor, r.Device.DMIProduct)

	b.WriteString("## Versions\n\n| Component | Value |\n| --- | --- |\n")
	fmt.Fprintf(&b, "| Docker Engine | %s |\n", r.Versions.Engine)
	fmt.Fprintf(&b, "| OS type / engine arch | %s / %s |\n", r.Versions.OSType, r.Versions.EngineArch)
	fmt.Fprintf(&b, "| engine kernel | %s |\n", r.Versions.EngineKernel)
	fmt.Fprintf(&b, "| default runtime | %s |\n", r.Versions.DefaultRuntime)
	fmt.Fprintf(&b, "| registered runtimes | %s |\n", strings.Join(r.Versions.Runtimes, ", "))
	fmt.Fprintf(&b, "| gVisor runsc | %s |\n", r.Versions.RunscVersion)
	fmt.Fprintf(&b, "| Go | %s |\n\n", r.Versions.GoVersion)

	b.WriteString("## Image\n\n| Field | Value |\n| --- | --- |\n")
	fmt.Fprintf(&b, "| ref | %s |\n", r.Image.Ref)
	fmt.Fprintf(&b, "| id | %s |\n", r.Image.ID)
	fmt.Fprintf(&b, "| size bytes | %d |\n\n", r.Image.SizeBytes)

	b.WriteString("## Results\n\n")
	writeMode(&b, fmt.Sprintf("Cold (new workspace per iteration, quota %d bytes / %d inodes, n=%d)", r.Scenario.QuotaBytes, r.Scenario.QuotaInodes, r.Scenario.ColdRuns), r.Cold)
	writeMode(&b, fmt.Sprintf("Warm (reused workspace, cached image, n=%d)", r.Scenario.WarmRuns), r.Warm)

	if len(r.Notes) > 0 {
		b.WriteString("## Notes\n\n")
		for _, n := range r.Notes {
			fmt.Fprintf(&b, "- %s\n", n)
		}
	}
	return b.String()
}
