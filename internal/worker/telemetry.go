package worker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// Telemetry collects the bounded-label worker and runtime metrics operators
// need to see stage durations, node failures and cleanup backlog (design
// §12.17): queue wait, container creation and start, cancel confirmation,
// Docker call latency, heartbeat freshness and how much cleanup work is
// waiting.
//
// Every metric has a fixed name, fixed label names and fixed label values.
// Project, sandbox, task and container identifiers, argv and file paths are
// never accepted as labels: the recorded values are enumerated constants, so a
// busy or hostile workload cannot grow the label space. A series cap bounds
// memory even if a caller keeps inventing valid label combinations.

// ErrInvalidTelemetry means a metric name, label or value is outside the fixed
// bounded set this package exposes.
var ErrInvalidTelemetry = errors.New("worker: invalid telemetry observation")

// Metric names. They are stable identifiers for dashboards and alerts.
const (
	MetricStageDuration       = "execnook_stage_duration_seconds"
	MetricDockerDuration      = "execnook_runtime_docker_duration_seconds"
	MetricNodeFailures        = "execnook_node_failures_total"
	MetricCleanupBacklog      = "execnook_cleanup_backlog"
	MetricHeartbeatAge        = "execnook_worker_heartbeat_age_seconds"
	metricKindCounter         = "counter"
	metricKindGauge           = "gauge"
	metricKindHistogram       = "histogram"
	defaultTelemetryMaxSeries = 512
)

// Stage names for the duration histogram.
type Stage string

const (
	StageQueueWait        Stage = "queue_wait"
	StageSandboxProvision Stage = "sandbox_provision"
	StageContainerCreate  Stage = "container_create"
	StageCommandStart     Stage = "command_start"
	StageCancelConfirm    Stage = "cancel_confirm"
	StageCleanupTerminate Stage = "cleanup_terminate"
	StageCleanupReclaim   Stage = "cleanup_reclaim"
	StageReconcile        Stage = "reconcile"
	StageImport           Stage = "import"
	StageExport           Stage = "export"
	StageLogFlush         Stage = "log_flush"
)

var stageValues = map[string]bool{
	string(StageQueueWait): true, string(StageSandboxProvision): true, string(StageContainerCreate): true,
	string(StageCommandStart): true, string(StageCancelConfirm): true, string(StageCleanupTerminate): true,
	string(StageCleanupReclaim): true, string(StageReconcile): true, string(StageImport): true,
	string(StageExport): true, string(StageLogFlush): true,
}

// StageOutcome classifies how a timed stage ended.
type StageOutcome string

const (
	OutcomeOK       StageOutcome = "ok"
	OutcomeError    StageOutcome = "error"
	OutcomeTimeout  StageOutcome = "timeout"
	OutcomeCanceled StageOutcome = "canceled"
)

var outcomeValues = map[string]bool{
	string(OutcomeOK): true, string(OutcomeError): true, string(OutcomeTimeout): true, string(OutcomeCanceled): true,
}

// NodeFailureKind classifies why a node failed to make progress. The set is
// closed: a new cause requires a new constant and a metric definition.
type NodeFailureKind string

const (
	FailureDockerUnreachable      NodeFailureKind = "docker_unreachable"
	FailureDockerError            NodeFailureKind = "docker_error"
	FailureRuntimeUnavailable     NodeFailureKind = "runtime_unavailable"
	FailureDatabaseUnreachable    NodeFailureKind = "database_unreachable"
	FailureObjectStoreUnreachable NodeFailureKind = "objectstore_unreachable"
	FailureWorkspaceUnavailable   NodeFailureKind = "workspace_unavailable"
	FailureDiskPressure           NodeFailureKind = "disk_pressure"
	FailureHeartbeatFailed        NodeFailureKind = "heartbeat_failed"
	FailureLeaseLost              NodeFailureKind = "lease_lost"
	FailureReconcileAttention     NodeFailureKind = "reconcile_attention"
	FailureCleanupFailed          NodeFailureKind = "cleanup_failed"
)

var failureValues = map[string]bool{
	string(FailureDockerUnreachable): true, string(FailureDockerError): true, string(FailureRuntimeUnavailable): true,
	string(FailureDatabaseUnreachable): true, string(FailureObjectStoreUnreachable): true,
	string(FailureWorkspaceUnavailable): true, string(FailureDiskPressure): true,
	string(FailureHeartbeatFailed): true, string(FailureLeaseLost): true,
	string(FailureReconcileAttention): true, string(FailureCleanupFailed): true,
}

// BacklogKind names a gauge of cleanup work waiting on this node.
type BacklogKind string

const (
	// BacklogExpiredContainers counts deadlines that have passed but whose
	// container end is not yet confirmed (held or failed on the last pass).
	BacklogExpiredContainers BacklogKind = "expired_containers"
	// BacklogFailedRecords counts deadline records the last reaper pass could
	// not retire; they are retried on the next pass.
	BacklogFailedRecords BacklogKind = "failed_records"
	// BacklogUnknownContainers counts managed containers reconciliation found
	// without a trusted record; they need an operator decision.
	BacklogUnknownContainers BacklogKind = "unknown_containers"
)

var backlogValues = map[string]bool{
	string(BacklogExpiredContainers): true, string(BacklogFailedRecords): true, string(BacklogUnknownContainers): true,
}

var dockerResultValues = map[string]bool{"ok": true, "error": true}

type metricDef struct {
	name       string
	kind       string
	help       string
	labelNames []string
	// allowed maps each label name to its permitted values.
	allowed map[string]map[string]bool
}

var telemetryDefs = map[string]metricDef{
	MetricStageDuration: {
		name: MetricStageDuration, kind: metricKindHistogram,
		help:       "Duration of worker and runtime stages in seconds.",
		labelNames: []string{"outcome", "stage"},
		allowed: map[string]map[string]bool{
			"stage":   stageValues,
			"outcome": outcomeValues,
		},
	},
	MetricDockerDuration: {
		name: MetricDockerDuration, kind: metricKindHistogram,
		help:       "Duration of Docker Engine calls made by a worker in seconds.",
		labelNames: []string{"operation", "result"},
		allowed: map[string]map[string]bool{
			"operation": dockerOperationValues(),
			"result":    dockerResultValues,
		},
	},
	MetricNodeFailures: {
		name: MetricNodeFailures, kind: metricKindCounter,
		help:       "Node failures by bounded cause.",
		labelNames: []string{"kind"},
		allowed: map[string]map[string]bool{
			"kind": failureValues,
		},
	},
	MetricCleanupBacklog: {
		name: MetricCleanupBacklog, kind: metricKindGauge,
		help:       "Cleanup work waiting on this node.",
		labelNames: []string{"kind"},
		allowed: map[string]map[string]bool{
			"kind": backlogValues,
		},
	},
	MetricHeartbeatAge: {
		name: MetricHeartbeatAge, kind: metricKindGauge,
		help:       "Seconds since the last confirmed worker heartbeat.",
		labelNames: []string{},
		allowed:    map[string]map[string]bool{},
	},
}

func dockerOperationValues() map[string]bool {
	return map[string]bool{
		runtime.OpCreate: true, runtime.OpInspect: true, runtime.OpStart: true, runtime.OpWait: true,
		runtime.OpStop: true, runtime.OpRemove: true, runtime.OpList: true,
		runtime.OpCleanup: true, runtime.OpOther: true,
	}
}

// defaultStageBuckets bounds histogram memory and covers calls from a few
// milliseconds (a local inspect) to a minute (a slow stop or cold start).
var defaultStageBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

type series struct {
	def     metricDef
	labels  map[string]string
	key     string
	value   float64
	count   uint64
	sum     float64
	buckets []uint64 // cumulative counts per upper bound
}

// TelemetryOptions configures a Telemetry registry. Zero values are valid:
// Now defaults to time.Now, Buckets to the defaults and MaxSeries to 512.
type TelemetryOptions struct {
	Now       func() time.Time
	Buckets   []float64
	MaxSeries int
}

// Telemetry is a concurrency-safe bounded-label metric registry. The zero
// value is not usable; create one with NewTelemetry.
type Telemetry struct {
	now       func() time.Time
	buckets   []float64
	maxSeries int

	mu            sync.Mutex
	series        map[string]*series
	dropped       uint64
	hasHeartbeat  bool
	lastHeartbeat time.Time
}

// NewTelemetry validates options and returns an empty registry.
func NewTelemetry(opts TelemetryOptions) (*Telemetry, error) {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	buckets := opts.Buckets
	if buckets == nil {
		buckets = defaultStageBuckets
	}
	if len(buckets) == 0 {
		return nil, fmt.Errorf("%w: at least one histogram bucket is required", ErrInvalidTelemetry)
	}
	for i, b := range buckets {
		if math.IsNaN(b) || math.IsInf(b, 0) || b <= 0 {
			return nil, fmt.Errorf("%w: bucket %v must be a positive finite number", ErrInvalidTelemetry, b)
		}
		if i > 0 && b <= buckets[i-1] {
			return nil, fmt.Errorf("%w: buckets must be strictly increasing", ErrInvalidTelemetry)
		}
	}
	maxSeries := opts.MaxSeries
	if maxSeries == 0 {
		maxSeries = defaultTelemetryMaxSeries
	}
	if maxSeries < 0 {
		return nil, fmt.Errorf("%w: max series must not be negative", ErrInvalidTelemetry)
	}
	return &Telemetry{
		now:       now,
		buckets:   append([]float64(nil), buckets...),
		maxSeries: maxSeries,
		series:    map[string]*series{},
	}, nil
}

// seriesKey renders a canonical, deterministic key for labels.
func seriesKey(metric string, labels map[string]string, names []string) string {
	var b strings.Builder
	b.WriteString(metric)
	for _, name := range names {
		b.WriteByte(0)
		b.WriteString(name)
		b.WriteByte('=')
		b.WriteString(labels[name])
	}
	return b.String()
}

// findOrCreate validates labels against the metric definition and returns the
// series. It reports false when the series cap was reached (the observation is
// counted as dropped instead of growing memory).
func (t *Telemetry) findOrCreate(metric string, labels map[string]string) (*series, error) {
	def, ok := telemetryDefs[metric]
	if !ok {
		return nil, fmt.Errorf("%w: unknown metric %q", ErrInvalidTelemetry, metric)
	}
	if len(labels) != len(def.labelNames) {
		return nil, fmt.Errorf("%w: metric %s wants labels %v, got %v", ErrInvalidTelemetry, metric, def.labelNames, labels)
	}
	for name, value := range labels {
		allowed, ok := def.allowed[name]
		if !ok {
			return nil, fmt.Errorf("%w: label %q is not allowed on %s", ErrInvalidTelemetry, name, metric)
		}
		if !allowed[value] {
			return nil, fmt.Errorf("%w: value %q is not allowed for label %q on %s", ErrInvalidTelemetry, value, name, metric)
		}
	}
	key := seriesKey(metric, labels, def.labelNames)

	t.mu.Lock()
	defer t.mu.Unlock()
	if existing, ok := t.series[key]; ok {
		return existing, nil
	}
	if t.maxSeries > 0 && len(t.series) >= t.maxSeries {
		t.dropped++
		return nil, nil
	}
	s := &series{def: def, labels: cloneLabels(labels), key: key}
	if def.kind == metricKindHistogram {
		s.buckets = make([]uint64, len(t.buckets))
	}
	t.series[key] = s
	return s, nil
}

func cloneLabels(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		out[k] = v
	}
	return out
}

// ObserveStage records how long a worker or runtime stage took. Negative
// durations are rejected rather than recorded as nonsense.
func (t *Telemetry) ObserveStage(stage Stage, outcome StageOutcome, duration time.Duration) error {
	if duration < 0 {
		return fmt.Errorf("%w: stage duration %s is negative", ErrInvalidTelemetry, duration)
	}
	s, err := t.findOrCreate(MetricStageDuration, map[string]string{"stage": string(stage), "outcome": string(outcome)})
	if err != nil || s == nil {
		return err
	}
	t.observeHistogram(s, duration.Seconds())
	return nil
}

// RecordNodeFailure increments the counter for a bounded failure cause.
func (t *Telemetry) RecordNodeFailure(kind NodeFailureKind) error {
	s, err := t.findOrCreate(MetricNodeFailures, map[string]string{"kind": string(kind)})
	if err != nil || s == nil {
		return err
	}
	t.mu.Lock()
	s.value++
	t.mu.Unlock()
	return nil
}

// SetCleanupBacklog sets a backlog gauge to a non-negative count.
func (t *Telemetry) SetCleanupBacklog(kind BacklogKind, count int64) error {
	if count < 0 {
		return fmt.Errorf("%w: cleanup backlog %s cannot be negative", ErrInvalidTelemetry, kind)
	}
	s, err := t.findOrCreate(MetricCleanupBacklog, map[string]string{"kind": string(kind)})
	if err != nil || s == nil {
		return err
	}
	t.mu.Lock()
	s.value = float64(count)
	t.mu.Unlock()
	return nil
}

// RecordHeartbeat marks a confirmed heartbeat at the given local time. The
// heartbeat-age gauge is computed from this timestamp at snapshot time.
func (t *Telemetry) RecordHeartbeat(at time.Time) {
	t.mu.Lock()
	t.hasHeartbeat = true
	t.lastHeartbeat = at
	t.mu.Unlock()
}

func (t *Telemetry) observeHistogram(s *series, seconds float64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s.count++
	s.sum += seconds
	for i, bound := range t.buckets {
		if seconds <= bound {
			s.buckets[i]++
		}
	}
}

// ObserveDockerCall implements runtime.DockerCallObserver and turns Engine
// call timings and transport failures into runtime metrics. Cancellations
// caused by the caller are recorded as canceled durations, not node failures.
func (t *Telemetry) ObserveDockerCall(operation string, duration time.Duration, err error) {
	if duration < 0 {
		duration = 0
	}
	if !dockerOperationValues()[operation] {
		operation = runtime.OpOther
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	if s, createErr := t.findOrCreate(MetricDockerDuration, map[string]string{"operation": operation, "result": result}); createErr == nil && s != nil {
		t.observeHistogram(s, duration.Seconds())
	}
	if err == nil {
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	var apiErr *runtime.APIError
	if errors.As(err, &apiErr) {
		_ = t.RecordNodeFailure(FailureDockerError)
		return
	}
	_ = t.RecordNodeFailure(FailureDockerUnreachable)
}

// RecordReapReport publishes the cleanup backlog implied by one reaper pass.
func (r ReapReport) RecordTelemetry(t *Telemetry) error {
	if t == nil {
		return nil
	}
	expired := int64(0)
	for _, entry := range r.Entries {
		if entry.Status == ReapHeld || entry.Status == ReapFailed {
			expired++
		}
	}
	if err := t.SetCleanupBacklog(BacklogExpiredContainers, expired); err != nil {
		return err
	}
	return t.SetCleanupBacklog(BacklogFailedRecords, int64(r.Failed()))
}

// RecordReconcileReport publishes how many containers reconciliation could not
// account for and flags attention as a node failure.
func (r Report) RecordTelemetry(t *Telemetry) error {
	if t == nil {
		return nil
	}
	if err := t.SetCleanupBacklog(BacklogUnknownContainers, int64(len(r.Unknown))); err != nil {
		return err
	}
	if r.NeedsAttention() {
		return t.RecordNodeFailure(FailureReconcileAttention)
	}
	return nil
}

// RecordCleanupResult flags a failed cleanup job as a node failure.
func (c CleanupResult) RecordTelemetry(t *Telemetry) error {
	if t == nil || c.Outcome != CleanupFailed {
		return nil
	}
	return t.RecordNodeFailure(FailureCleanupFailed)
}

// BucketCount is one cumulative histogram bucket.
type BucketCount struct {
	UpperBound float64
	Count      uint64
}

// MetricSnapshot is one series at a point in time. Value is set for counters
// and gauges; Count, Sum and Buckets for histograms.
type MetricSnapshot struct {
	Name    string
	Type    string
	Help    string
	Labels  map[string]string
	Value   float64
	Count   uint64
	Sum     float64
	Buckets []BucketCount
}

// TelemetrySnapshot is a consistent copy of every recorded series.
type TelemetrySnapshot struct {
	At      time.Time
	Metrics []MetricSnapshot
	// Dropped counts observations refused because the series cap was reached.
	Dropped uint64
}

// Snapshot returns a consistent, sorted copy of the registry. Series are
// ordered by metric name then canonical labels so exposition is stable.
func (t *Telemetry) Snapshot() TelemetrySnapshot {
	now := t.now()
	t.mu.Lock()
	out := TelemetrySnapshot{At: now.UTC(), Dropped: t.dropped}
	if t.hasHeartbeat {
		age := now.Sub(t.lastHeartbeat).Seconds()
		if age < 0 {
			age = 0
		}
		out.Metrics = append(out.Metrics, MetricSnapshot{
			Name: MetricHeartbeatAge, Type: metricKindGauge,
			Help: telemetryDefs[MetricHeartbeatAge].help, Labels: map[string]string{}, Value: age,
		})
	}
	for _, s := range t.series {
		m := MetricSnapshot{
			Name: s.def.name, Type: s.def.kind, Help: s.def.help,
			Labels: cloneLabels(s.labels), Value: s.value, Count: s.count, Sum: s.sum,
		}
		if s.def.kind == metricKindHistogram {
			m.Buckets = make([]BucketCount, len(s.buckets))
			for i, c := range s.buckets {
				m.Buckets[i] = BucketCount{UpperBound: t.buckets[i], Count: c}
			}
		}
		out.Metrics = append(out.Metrics, m)
	}
	t.mu.Unlock()
	sort.Slice(out.Metrics, func(i, j int) bool {
		if out.Metrics[i].Name != out.Metrics[j].Name {
			return out.Metrics[i].Name < out.Metrics[j].Name
		}
		return labelString(out.Metrics[i].Labels) < labelString(out.Metrics[j].Labels)
	})
	return out
}

// ExposePrometheus renders the snapshot in the Prometheus text exposition
// format. Output is deterministic for identical snapshots.
func (s TelemetrySnapshot) ExposePrometheus() string {
	var b strings.Builder
	seen := map[string]bool{}
	for _, m := range s.Metrics {
		if !seen[m.Name] {
			seen[m.Name] = true
			fmt.Fprintf(&b, "# HELP %s %s\n", m.Name, escapeHelp(m.Help))
			fmt.Fprintf(&b, "# TYPE %s %s\n", m.Name, m.Type)
		}
		if m.Type == metricKindHistogram {
			for i, bucket := range m.Buckets {
				fmt.Fprintf(&b, "%s_bucket%s %d\n", m.Name,
					labelString(withLabel(m.Labels, "le", formatFloat(bucket.UpperBound))), bucket.Count)
				if i == len(m.Buckets)-1 {
					fmt.Fprintf(&b, "%s_bucket%s %d\n", m.Name,
						labelString(withLabel(m.Labels, "le", "+Inf")), m.Count)
				}
			}
			fmt.Fprintf(&b, "%s_sum%s %s\n", m.Name, labelString(m.Labels), formatFloat(m.Sum))
			fmt.Fprintf(&b, "%s_count%s %d\n", m.Name, labelString(m.Labels), m.Count)
			continue
		}
		fmt.Fprintf(&b, "%s%s %s\n", m.Name, labelString(m.Labels), formatFloat(m.Value))
	}
	return b.String()
}

func withLabel(labels map[string]string, name, value string) map[string]string {
	out := cloneLabels(labels)
	out[name] = value
	return out
}

func labelString(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	names := make([]string, 0, len(labels))
	for name := range labels {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, name+"=\""+escapeLabel(labels[name])+"\"")
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func escapeLabel(v string) string {
	r := strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n")
	return r.Replace(v)
}

func escapeHelp(v string) string {
	r := strings.NewReplacer("\\", "\\\\", "\n", "\\n")
	return r.Replace(v)
}

func formatFloat(v float64) string {
	if math.IsNaN(v) {
		return "NaN"
	}
	if math.IsInf(v, 1) {
		return "+Inf"
	}
	if math.IsInf(v, -1) {
		return "-Inf"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}
