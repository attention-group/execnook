package worker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

func mustTelemetry(t *testing.T, opts TelemetryOptions) *Telemetry {
	t.Helper()
	tel, err := NewTelemetry(opts)
	if err != nil {
		t.Fatalf("new telemetry: %v", err)
	}
	return tel
}

func findSeries(t *testing.T, snap TelemetrySnapshot, name string, labels map[string]string) MetricSnapshot {
	t.Helper()
	for _, m := range snap.Metrics {
		if m.Name != name || len(m.Labels) != len(labels) {
			continue
		}
		match := true
		for k, v := range labels {
			if m.Labels[k] != v {
				match = false
				break
			}
		}
		if match {
			return m
		}
	}
	t.Fatalf("series %s%v not found in %d metrics", name, labels, len(snap.Metrics))
	return MetricSnapshot{}
}

func TestTelemetryObservesStageDurations(t *testing.T) {
	t0 := time.Date(2026, 12, 24, 3, 0, 0, 0, time.UTC)
	tel := mustTelemetry(t, TelemetryOptions{Now: func() time.Time { return t0 }})
	for _, d := range []time.Duration{5 * time.Millisecond, 80 * time.Millisecond, 800 * time.Millisecond} {
		if err := tel.ObserveStage(StageContainerCreate, OutcomeOK, d); err != nil {
			t.Fatalf("observe: %v", err)
		}
	}
	if err := tel.ObserveStage(StageQueueWait, OutcomeTimeout, 12*time.Second); err != nil {
		t.Fatalf("observe: %v", err)
	}
	snap := tel.Snapshot()
	create := findSeries(t, snap, MetricStageDuration, map[string]string{"stage": "container_create", "outcome": "ok"})
	if create.Type != "histogram" || create.Count != 3 {
		t.Fatalf("create series = %+v", create)
	}
	if diff := create.Sum - 0.885; diff < -1e-9 || diff > 1e-9 {
		t.Fatalf("sum = %v, want 0.885", create.Sum)
	}
	// Buckets are cumulative: 5ms and 80ms are <= 0.1, all three are <= 1.
	buckets := map[float64]uint64{}
	for _, b := range create.Buckets {
		buckets[b.UpperBound] = b.Count
	}
	if buckets[0.005] != 1 || buckets[0.05] != 1 || buckets[0.1] != 2 || buckets[1] != 3 || buckets[60] != 3 {
		t.Fatalf("buckets = %v", buckets)
	}
	wait := findSeries(t, snap, MetricStageDuration, map[string]string{"stage": "queue_wait", "outcome": "timeout"})
	if wait.Count != 1 || wait.Sum != 12 {
		t.Fatalf("wait series = %+v", wait)
	}
}

func TestTelemetryRejectsInvalidObservations(t *testing.T) {
	tel := mustTelemetry(t, TelemetryOptions{})
	if err := tel.ObserveStage(StageContainerCreate, OutcomeOK, -time.Second); !errors.Is(err, ErrInvalidTelemetry) {
		t.Fatalf("negative duration error = %v", err)
	}
	// Identifiers are not stage names and must never become label values.
	for _, bad := range []Stage{"sandbox-123", "project_abc", "argv=/bin/sh", ""} {
		if err := tel.ObserveStage(bad, OutcomeOK, time.Millisecond); !errors.Is(err, ErrInvalidTelemetry) {
			t.Fatalf("stage %q error = %v, want ErrInvalidTelemetry", bad, err)
		}
	}
	if err := tel.ObserveStage(StageContainerCreate, StageOutcome("weird"), time.Millisecond); !errors.Is(err, ErrInvalidTelemetry) {
		t.Fatalf("outcome error = %v", err)
	}
	if err := tel.RecordNodeFailure(NodeFailureKind("project-123")); !errors.Is(err, ErrInvalidTelemetry) {
		t.Fatalf("failure kind error = %v", err)
	}
	if err := tel.SetCleanupBacklog(BacklogFailedRecords, -1); !errors.Is(err, ErrInvalidTelemetry) {
		t.Fatalf("negative backlog error = %v", err)
	}
	if err := tel.SetCleanupBacklog(BacklogKind("cmd"), 1); !errors.Is(err, ErrInvalidTelemetry) {
		t.Fatalf("backlog kind error = %v", err)
	}
	if snap := tel.Snapshot(); len(snap.Metrics) != 0 {
		t.Fatalf("invalid observations created metrics: %+v", snap.Metrics)
	}
}

func TestTelemetryRejectsBadOptions(t *testing.T) {
	if _, err := NewTelemetry(TelemetryOptions{Buckets: []float64{}}); !errors.Is(err, ErrInvalidTelemetry) {
		t.Fatalf("empty buckets error = %v", err)
	}
	if _, err := NewTelemetry(TelemetryOptions{Buckets: []float64{0.5, 0.1}}); !errors.Is(err, ErrInvalidTelemetry) {
		t.Fatalf("unsorted buckets error = %v", err)
	}
	if _, err := NewTelemetry(TelemetryOptions{Buckets: []float64{1, 1}}); !errors.Is(err, ErrInvalidTelemetry) {
		t.Fatalf("duplicate buckets error = %v", err)
	}
	if _, err := NewTelemetry(TelemetryOptions{MaxSeries: -1}); !errors.Is(err, ErrInvalidTelemetry) {
		t.Fatalf("negative max series error = %v", err)
	}
}

func TestTelemetryCapsSeriesAndCountsDrops(t *testing.T) {
	tel := mustTelemetry(t, TelemetryOptions{MaxSeries: 2})
	if err := tel.ObserveStage(StageQueueWait, OutcomeOK, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := tel.RecordNodeFailure(FailureDockerUnreachable); err != nil {
		t.Fatal(err)
	}
	if err := tel.ObserveStage(StageQueueWait, OutcomeOK, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := tel.ObserveStage(StageImport, OutcomeOK, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := tel.RecordNodeFailure(FailureDockerError); err != nil {
		t.Fatal(err)
	}
	snap := tel.Snapshot()
	if len(snap.Metrics) != 2 || snap.Dropped != 2 {
		t.Fatalf("metrics=%d dropped=%d, want 2 and 2", len(snap.Metrics), snap.Dropped)
	}
	existing := findSeries(t, snap, MetricNodeFailures, map[string]string{"kind": "docker_unreachable"})
	if existing.Value != 1 {
		t.Fatalf("existing series value = %v, want 1", existing.Value)
	}
}

func TestTelemetryCountsFailuresAndBacklog(t *testing.T) {
	tel := mustTelemetry(t, TelemetryOptions{})
	if err := tel.RecordNodeFailure(FailureDockerUnreachable); err != nil {
		t.Fatal(err)
	}
	if err := tel.RecordNodeFailure(FailureDockerUnreachable); err != nil {
		t.Fatal(err)
	}
	if err := tel.RecordNodeFailure(FailureCleanupFailed); err != nil {
		t.Fatal(err)
	}
	if err := tel.SetCleanupBacklog(BacklogFailedRecords, 3); err != nil {
		t.Fatal(err)
	}
	if err := tel.SetCleanupBacklog(BacklogFailedRecords, 1); err != nil {
		t.Fatal(err)
	}
	snap := tel.Snapshot()
	failures := findSeries(t, snap, MetricNodeFailures, map[string]string{"kind": "docker_unreachable"})
	if failures.Value != 2 {
		t.Fatalf("docker failures = %v, want 2", failures.Value)
	}
	backlog := findSeries(t, snap, MetricCleanupBacklog, map[string]string{"kind": "failed_records"})
	if backlog.Value != 1 {
		t.Fatalf("failed_records backlog = %v, want 1 (gauges are set, not incremented)", backlog.Value)
	}
}

func TestTelemetryHeartbeatAge(t *testing.T) {
	now := time.Date(2026, 12, 24, 3, 0, 0, 0, time.UTC)
	tel := mustTelemetry(t, TelemetryOptions{Now: func() time.Time { return now }})
	if snap := tel.Snapshot(); len(snap.Metrics) != 0 {
		t.Fatalf("heartbeat age appears before any heartbeat: %+v", snap.Metrics)
	}
	tel.RecordHeartbeat(now.Add(-15 * time.Second))
	age := findSeries(t, tel.Snapshot(), MetricHeartbeatAge, map[string]string{})
	if age.Value != 15 {
		t.Fatalf("heartbeat age = %v, want 15", age.Value)
	}
	// A clock that went backwards must not publish a negative age.
	tel.RecordHeartbeat(now.Add(5 * time.Second))
	if age := findSeries(t, tel.Snapshot(), MetricHeartbeatAge, map[string]string{}); age.Value != 0 {
		t.Fatalf("future heartbeat age = %v, want 0", age.Value)
	}
}

func TestTelemetryObservesDockerCallsAndNodeFailures(t *testing.T) {
	tel := mustTelemetry(t, TelemetryOptions{})
	tel.ObserveDockerCall(runtime.OpCreate, 120*time.Millisecond, nil)
	apiFailure := &runtime.APIError{Op: "start", StatusCode: 500, Message: "engine reloading"}
	tel.ObserveDockerCall(runtime.OpStart, 300*time.Millisecond, apiFailure)
	tel.ObserveDockerCall(runtime.OpInspect, 2*time.Millisecond, errors.New("dial unix: connection refused"))
	tel.ObserveDockerCall(runtime.OpWait, 10*time.Second, context.DeadlineExceeded)
	// Unknown op strings must collapse onto the bounded "other" label.
	tel.ObserveDockerCall("container-with-secret-name", time.Millisecond, nil)

	snap := tel.Snapshot()
	okCreate := findSeries(t, snap, MetricDockerDuration, map[string]string{"operation": "create", "result": "ok"})
	if okCreate.Count != 1 {
		t.Fatalf("create ok count = %d", okCreate.Count)
	}
	errStart := findSeries(t, snap, MetricDockerDuration, map[string]string{"operation": "start", "result": "error"})
	if errStart.Count != 1 {
		t.Fatalf("start error count = %d", errStart.Count)
	}
	findSeries(t, snap, MetricDockerDuration, map[string]string{"operation": "other", "result": "ok"})
	if failures := findSeries(t, snap, MetricNodeFailures, map[string]string{"kind": string(FailureDockerError)}); failures.Value != 1 {
		t.Fatalf("docker_error failures = %v, want 1", failures.Value)
	}
	if failures := findSeries(t, snap, MetricNodeFailures, map[string]string{"kind": string(FailureDockerUnreachable)}); failures.Value != 1 {
		t.Fatalf("docker_unreachable failures = %v, want 1", failures.Value)
	}
	// A canceled wait is recorded as a duration but is not a node failure;
	// only the two failure kinds above may be present.
	for _, m := range snap.Metrics {
		if m.Name == MetricNodeFailures && m.Labels["kind"] != string(FailureDockerError) && m.Labels["kind"] != string(FailureDockerUnreachable) {
			t.Fatalf("unexpected node failure recorded: %+v", m)
		}
	}
}

func TestTelemetryConsumesReapReconcileCleanupReports(t *testing.T) {
	tel := mustTelemetry(t, TelemetryOptions{})
	reap := ReapReport{Entries: []Reaped{
		{Status: ReapStopped}, {Status: ReapHeld}, {Status: ReapFailed}, {Status: ReapNotDue}, {Status: ReapFailed},
	}}
	if err := reap.RecordTelemetry(tel); err != nil {
		t.Fatal(err)
	}
	reconcile := Report{Unknown: []Reconciled{{Status: StatusUnknown}}}
	if err := reconcile.RecordTelemetry(tel); err != nil {
		t.Fatal(err)
	}
	if err := (CleanupResult{Outcome: CleanupFailed}).RecordTelemetry(tel); err != nil {
		t.Fatal(err)
	}
	if err := (CleanupResult{Outcome: CleanupSucceeded}).RecordTelemetry(tel); err != nil {
		t.Fatal(err)
	}
	snap := tel.Snapshot()
	if got := findSeries(t, snap, MetricCleanupBacklog, map[string]string{"kind": string(BacklogExpiredContainers)}).Value; got != 3 {
		t.Fatalf("expired_containers = %v, want 3 (held + failed)", got)
	}
	if got := findSeries(t, snap, MetricCleanupBacklog, map[string]string{"kind": string(BacklogFailedRecords)}).Value; got != 2 {
		t.Fatalf("failed_records = %v, want 2", got)
	}
	if got := findSeries(t, snap, MetricCleanupBacklog, map[string]string{"kind": string(BacklogUnknownContainers)}).Value; got != 1 {
		t.Fatalf("unknown_containers = %v, want 1", got)
	}
	if got := findSeries(t, snap, MetricNodeFailures, map[string]string{"kind": string(FailureReconcileAttention)}).Value; got != 1 {
		t.Fatalf("reconcile_attention = %v, want 1", got)
	}
	if got := findSeries(t, snap, MetricNodeFailures, map[string]string{"kind": string(FailureCleanupFailed)}).Value; got != 1 {
		t.Fatalf("cleanup_failed = %v, want 1 (succeeded result must not count)", got)
	}
	// Nil telemetry is a no-op so reports can be recorded unconditionally.
	if err := reap.RecordTelemetry(nil); err != nil {
		t.Fatal(err)
	}
	if err := reconcile.RecordTelemetry(nil); err != nil {
		t.Fatal(err)
	}
	if err := (CleanupResult{Outcome: CleanupFailed}).RecordTelemetry(nil); err != nil {
		t.Fatal(err)
	}
}

func TestTelemetryPrometheusExpositionIsStable(t *testing.T) {
	tel := mustTelemetry(t, TelemetryOptions{
		Buckets: []float64{0.1, 1},
		Now:     func() time.Time { return time.Date(2026, 12, 24, 3, 0, 10, 0, time.UTC) },
	})
	if err := tel.ObserveStage(StageCommandStart, OutcomeOK, 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := tel.ObserveStage(StageCommandStart, OutcomeOK, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := tel.RecordNodeFailure(FailureLeaseLost); err != nil {
		t.Fatal(err)
	}
	tel.RecordHeartbeat(time.Date(2026, 12, 24, 3, 0, 7, 0, time.UTC))
	snap := tel.Snapshot()
	text := snap.ExposePrometheus()
	if text != snap.ExposePrometheus() {
		t.Fatal("exposition is not deterministic")
	}
	for _, want := range []string{
		"# HELP " + MetricStageDuration,
		"# TYPE " + MetricStageDuration + " histogram",
		`execnook_stage_duration_seconds_bucket{le="0.1",outcome="ok",stage="command_start"} 0`,
		`execnook_stage_duration_seconds_bucket{le="1",outcome="ok",stage="command_start"} 1`,
		`execnook_stage_duration_seconds_bucket{le="+Inf",outcome="ok",stage="command_start"} 2`,
		`execnook_stage_duration_seconds_sum{outcome="ok",stage="command_start"} 2.2`,
		`execnook_stage_duration_seconds_count{outcome="ok",stage="command_start"} 2`,
		`execnook_node_failures_total{kind="lease_lost"} 1`,
		`execnook_worker_heartbeat_age_seconds 3`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("exposition missing %q\n%s", want, text)
		}
	}
	// Metric families must be grouped with one HELP/TYPE per metric name and
	// sorted deterministically.
	if strings.Count(text, "# TYPE "+MetricStageDuration) != 1 {
		t.Fatalf("duplicate TYPE lines:\n%s", text)
	}
	if !strings.HasPrefix(text, "# HELP "+MetricCleanupBacklog) && strings.Index(text, MetricNodeFailures) > strings.Index(text, MetricStageDuration) {
		t.Fatalf("metrics not sorted:\n%s", text)
	}
}

func TestTelemetryConcurrentRecording(t *testing.T) {
	tel := mustTelemetry(t, TelemetryOptions{})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_ = tel.ObserveStage(StageContainerCreate, OutcomeOK, time.Duration(i)*time.Microsecond)
				_ = tel.RecordNodeFailure(FailureDockerUnreachable)
				_ = tel.SetCleanupBacklog(BacklogFailedRecords, int64(i))
				tel.ObserveDockerCall(runtime.OpInspect, time.Microsecond, nil)
				if g == 0 && i%20 == 0 {
					_ = tel.Snapshot().ExposePrometheus()
				}
			}
		}(g)
	}
	wg.Wait()
	snap := tel.Snapshot()
	if got := findSeries(t, snap, MetricStageDuration, map[string]string{"stage": "container_create", "outcome": "ok"}); got.Count != 1600 {
		t.Fatalf("stage count = %d, want 1600", got.Count)
	}
	if got := findSeries(t, snap, MetricNodeFailures, map[string]string{"kind": "docker_unreachable"}); got.Value != 1600 {
		t.Fatalf("failures = %v, want 1600", got.Value)
	}
}
