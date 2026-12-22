package worker

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/execution"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/runtime"
)

// confirmedObs builds the inspect-derived facts of a confirmed exited
// container. Tests mutate the returned value to describe OOM or other cases.
func confirmedObs(code int64) runtime.ExitObservation {
	started := time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC)
	return runtime.ExitObservation{
		ContainerID: "c0ffee",
		Name:        "exn-exe_01hzy-exec-1",
		Status:      "exited",
		Confirmed:   true,
		ExitCode:    code,
		StartedAt:   started,
		FinishedAt:  started.Add(2 * time.Second),
	}
}

func TestClassifyOutcomeDistinguishesUserExitFromPlatformFailures(t *testing.T) {
	obs := confirmedObs(137)
	oom := confirmedObs(137)
	oom.OOMKilled = true
	dead := runtime.ExitObservation{ContainerID: "c0ffee", Name: "n", Status: "dead", ExitCode: 137}
	stateErr := confirmedObs(128)
	stateErr.Confirmed = false
	stateErr.StateError = "OCI runtime error"

	cases := []struct {
		name       string
		facts      ExitFacts
		wantStatus string
		wantReason string
		wantExit   *int
		wantLog    string
	}{
		{
			name:       "confirmed zero is success and carries exit code 0",
			facts:      ExitFacts{Observation: ptrObs(confirmedObs(0))},
			wantStatus: "succeeded", wantReason: "", wantExit: intPtr(0), wantLog: LogStatusPending,
		},
		{
			name:       "non-zero user exit",
			facts:      ExitFacts{Observation: &obs},
			wantStatus: "failed", wantReason: "user_exit", wantExit: intPtr(137), wantLog: LogStatusPending,
		},
		{
			name:       "oom kill is a platform error, not the user's exit",
			facts:      ExitFacts{Observation: &oom},
			wantStatus: "failed", wantReason: "platform_error", wantExit: intPtr(137), wantLog: LogStatusPending,
		},
		{
			name:       "state error is a platform error",
			facts:      ExitFacts{Observation: &stateErr},
			wantStatus: "failed", wantReason: "platform_error", wantExit: nil, wantLog: LogStatusPending,
		},
		{
			name:       "dead container is a platform error without a claimed code",
			facts:      ExitFacts{Observation: &dead},
			wantStatus: "failed", wantReason: "platform_error", wantExit: nil, wantLog: LogStatusPending,
		},
		{
			name:       "gone container is result_unknown with interrupted logs",
			facts:      ExitFacts{Observation: nil},
			wantStatus: "interrupted", wantReason: "result_unknown", wantExit: nil, wantLog: LogStatusInterrupted,
		},
		{
			name:       "platform timeout stop",
			facts:      ExitFacts{Observation: ptrObs(confirmedObs(137)), StopReason: StopReasonTimeout, StoppedByPlatform: true},
			wantStatus: "timed_out", wantReason: "timeout", wantExit: intPtr(137), wantLog: LogStatusPending,
		},
		{
			name:       "platform cancel stop",
			facts:      ExitFacts{Observation: ptrObs(confirmedObs(143)), StopReason: StopReasonCanceled, StoppedByPlatform: true},
			wantStatus: "canceled", wantReason: "canceled", wantExit: intPtr(143), wantLog: LogStatusPending,
		},
		{
			name:       "stop signal without attribution keeps the natural exit",
			facts:      ExitFacts{Observation: ptrObs(confirmedObs(0)), StopReason: StopReasonCanceled, StoppedByPlatform: false},
			wantStatus: "succeeded", wantReason: "", wantExit: intPtr(0), wantLog: LogStatusPending,
		},
		{
			name:       "explicit log status is preserved",
			facts:      ExitFacts{Observation: &obs, LogStatus: LogStatusTruncated},
			wantStatus: "failed", wantReason: "user_exit", wantExit: intPtr(137), wantLog: LogStatusTruncated,
		},
		{
			name:       "explicit log status is preserved for a gone container",
			facts:      ExitFacts{Observation: nil, LogStatus: LogStatusComplete},
			wantStatus: "interrupted", wantReason: "result_unknown", wantExit: nil, wantLog: LogStatusComplete,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ClassifyOutcome(tc.facts)
			if err != nil {
				t.Fatalf("ClassifyOutcome: %v", err)
			}
			if got.Status != tc.wantStatus || got.Reason != tc.wantReason || got.LogStatus != tc.wantLog {
				t.Errorf("outcome = %+v, want status=%q reason=%q log=%q", got, tc.wantStatus, tc.wantReason, tc.wantLog)
			}
			if !equalExit(got.ExitCode, tc.wantExit) {
				t.Errorf("exit code = %v, want %v", derefExit(got.ExitCode), derefExit(tc.wantExit))
			}
		})
	}
}

func TestClassifyOutcomeRejectsContradictoryFacts(t *testing.T) {
	cases := []struct {
		name  string
		facts ExitFacts
	}{
		{name: "unknown stop reason", facts: ExitFacts{Observation: ptrObs(confirmedObs(0)), StopReason: "exploded"}},
		{name: "attribution without stop reason", facts: ExitFacts{Observation: ptrObs(confirmedObs(0)), StoppedByPlatform: true}},
		{name: "unknown log status", facts: ExitFacts{Observation: ptrObs(confirmedObs(0)), LogStatus: "lost"}},
		{name: "unknown stop reason on gone container", facts: ExitFacts{Observation: nil, StopReason: "paused"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ClassifyOutcome(tc.facts); !errors.Is(err, ErrOutcomeInput) {
				t.Fatalf("ClassifyOutcome error = %v, want ErrOutcomeInput", err)
			}
		})
	}
}

func intPtr(v int) *int                                         { return &v }
func ptrObs(o runtime.ExitObservation) *runtime.ExitObservation { return &o }
func derefExit(p *int) any {
	if p == nil {
		return nil
	}
	return *p
}
func equalExit(a, b *int) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// fakeOutcomeEngine is a scripted ExecutionEngine for the collector tests.
type fakeOutcomeEngine struct {
	awaited    []string
	inspected  []string
	obs        runtime.ExitObservation
	awaitErr   error
	info       *runtime.ContainerInfo
	inspectErr error
}

func (f *fakeOutcomeEngine) AwaitExit(_ context.Context, ref string) (runtime.ExitObservation, error) {
	f.awaited = append(f.awaited, ref)
	return f.obs, f.awaitErr
}

func (f *fakeOutcomeEngine) Inspect(_ context.Context, ref string) (*runtime.ContainerInfo, error) {
	f.inspected = append(f.inspected, ref)
	return f.info, f.inspectErr
}

func execLabels(executionID string, attempt int, nodeID string) map[string]string {
	return map[string]string{
		runtime.LabelManagedBy: "execnook",
		runtime.LabelKind:      string(runtime.KindExec),
		runtime.LabelTask:      executionID,
		runtime.LabelAttempt:   strconv.Itoa(attempt),
		runtime.LabelNode:      nodeID,
	}
}

func exitedInfo(executionID string, attempt int, nodeID, status string, running bool, code int64, oom bool, stateErr string) *runtime.ContainerInfo {
	return &runtime.ContainerInfo{
		ID:   "c0ffee",
		Name: "/exn-" + executionID + "-exec-1",
		Config: runtime.ContainerDetails{
			Labels: execLabels(executionID, attempt, nodeID),
		},
		State: runtime.ContainerState{
			Status:     status,
			Running:    running,
			ExitCode:   code,
			OOMKilled:  oom,
			Error:      stateErr,
			StartedAt:  "2026-12-22T01:00:00Z",
			FinishedAt: "2026-12-22T01:00:02Z",
		},
	}
}

func newTestCollector(t *testing.T, engine *fakeOutcomeEngine) *OutcomeCollector {
	t.Helper()
	collector, err := NewOutcomeCollector(engine, "node-a")
	if err != nil {
		t.Fatalf("NewOutcomeCollector: %v", err)
	}
	return collector
}

func TestObserveClassifiesTheContainerAsItIsNow(t *testing.T) {
	cases := []struct {
		name       string
		engine     *fakeOutcomeEngine
		wantFinal  bool
		wantStatus string
		wantReason string
		wantErr    error
	}{
		{
			name:      "running container is not final",
			engine:    &fakeOutcomeEngine{info: exitedInfo("exe_1", 1, "node-a", "running", true, 0, false, "")},
			wantFinal: false,
		},
		{
			name:      "never started container is not final",
			engine:    &fakeOutcomeEngine{info: exitedInfo("exe_1", 1, "node-a", "created", false, 0, false, "")},
			wantFinal: false,
		},
		{
			name:       "exited user failure is final",
			engine:     &fakeOutcomeEngine{info: exitedInfo("exe_1", 1, "node-a", "exited", false, 7, false, "")},
			wantFinal:  true,
			wantStatus: "failed", wantReason: "user_exit",
		},
		{
			name:       "oom killed is final platform error",
			engine:     &fakeOutcomeEngine{info: exitedInfo("exe_1", 1, "node-a", "exited", false, 137, true, "")},
			wantFinal:  true,
			wantStatus: "failed", wantReason: "platform_error",
		},
		{
			name:       "missing container is final result_unknown",
			engine:     &fakeOutcomeEngine{inspectErr: &runtime.APIError{Op: "inspect", StatusCode: http.StatusNotFound}},
			wantFinal:  true,
			wantStatus: "interrupted", wantReason: "result_unknown",
		},
		{
			name:      "engine transport failure is an error, not an outcome",
			engine:    &fakeOutcomeEngine{inspectErr: &runtime.APIError{Op: "inspect", StatusCode: http.StatusBadGateway}},
			wantFinal: false,
			wantErr:   &runtime.APIError{Op: "inspect", StatusCode: http.StatusBadGateway},
		},
		{
			name:    "foreign container is refused",
			engine:  &fakeOutcomeEngine{info: &runtime.ContainerInfo{ID: "x", Name: "/exn-exe_1-exec-1", State: runtime.ContainerState{Status: "exited", ExitCode: 0}}},
			wantErr: ErrForeignContainer,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			collector := newTestCollector(t, tc.engine)
			outcome, final, err := collector.Observe(context.Background(), "exe_1", 1, StopReasonNone, "")
			if tc.wantErr != nil {
				apiErr := new(runtime.APIError)
				if errors.As(tc.wantErr, &apiErr) {
					if !errors.As(err, &apiErr) {
						t.Fatalf("Observe error = %v, want %v", err, tc.wantErr)
					}
				} else if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Observe error = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if final != tc.wantFinal {
				t.Fatalf("final = %v, want %v", final, tc.wantFinal)
			}
			if !final {
				if outcome != (execution.Outcome{}) {
					t.Errorf("non-final observation returned outcome %+v", outcome)
				}
				return
			}
			if outcome.Status != tc.wantStatus || outcome.Reason != tc.wantReason {
				t.Errorf("outcome = %+v, want status=%q reason=%q", outcome, tc.wantStatus, tc.wantReason)
			}
		})
	}
}

func TestObserveSendsTheDeterministicContainerName(t *testing.T) {
	engine := &fakeOutcomeEngine{info: exitedInfo("exe_01hzy", 2, "node-a", "exited", false, 0, false, "")}
	collector := newTestCollector(t, engine)
	if _, _, err := collector.Observe(context.Background(), "exe_01hzy", 2, StopReasonNone, ""); err != nil {
		t.Fatalf("Observe: %v", err)
	}
	want := []string{"exn-exe_01hzy-exec-2"}
	if !reflect.DeepEqual(engine.inspected, want) {
		t.Errorf("inspected %v, want %v", engine.inspected, want)
	}
}

func TestWaitClassifiesTheConfirmedExit(t *testing.T) {
	engine := &fakeOutcomeEngine{obs: confirmedObs(7)}
	engine.obs.Name = "exn-exe_1-exec-1"
	collector := newTestCollector(t, engine)
	outcome, err := collector.Wait(context.Background(), "exe_1", 1, StopReasonNone, "")
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if outcome.Status != "failed" || outcome.Reason != "user_exit" || outcome.ExitCode == nil || *outcome.ExitCode != 7 {
		t.Fatalf("outcome = %+v, want failed/user_exit with code 7", outcome)
	}
	if !reflect.DeepEqual(engine.awaited, []string{"exn-exe_1-exec-1"}) {
		t.Errorf("awaited %v, want the deterministic container name", engine.awaited)
	}
}

func TestWaitMapsUnreconciledExitsToResultUnknown(t *testing.T) {
	cases := []struct {
		name       string
		engine     *fakeOutcomeEngine
		wantStatus string
		wantReason string
		wantErr    bool
	}{
		{
			name:       "conflicting wait and inspect codes",
			engine:     &fakeOutcomeEngine{awaitErr: runtime.ErrExitConflict},
			wantStatus: "interrupted", wantReason: "result_unknown",
		},
		{
			name:       "container gone before wait",
			engine:     &fakeOutcomeEngine{awaitErr: &runtime.APIError{Op: "wait", StatusCode: http.StatusNotFound}},
			wantStatus: "interrupted", wantReason: "result_unknown",
		},
		{
			name:       "unconfirmed running state after wait",
			engine:     &fakeOutcomeEngine{awaitErr: runtime.ErrExitUnconfirmed, obs: runtime.ExitObservation{Status: "running", Running: true}},
			wantStatus: "interrupted", wantReason: "result_unknown",
		},
		{
			name:       "dead state is a platform error",
			engine:     &fakeOutcomeEngine{awaitErr: runtime.ErrExitUnconfirmed, obs: runtime.ExitObservation{Status: "dead", ExitCode: 137}},
			wantStatus: "failed", wantReason: "platform_error",
		},
		{
			name:       "exited with state error is a platform error",
			engine:     &fakeOutcomeEngine{awaitErr: runtime.ErrExitUnconfirmed, obs: runtime.ExitObservation{Status: "exited", StateError: "OCI runtime error"}},
			wantStatus: "failed", wantReason: "platform_error",
		},
		{
			name:    "transport failure is an error",
			engine:  &fakeOutcomeEngine{awaitErr: &runtime.APIError{Op: "wait", StatusCode: http.StatusServiceUnavailable}},
			wantErr: true,
		},
		{
			name:    "engine reported another container name",
			engine:  &fakeOutcomeEngine{obs: func() runtime.ExitObservation { o := confirmedObs(0); o.Name = "someone-else"; return o }()},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			collector := newTestCollector(t, tc.engine)
			outcome, err := collector.Wait(context.Background(), "exe_1", 1, StopReasonNone, "")
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Wait returned outcome %+v, want an error", outcome)
				}
				return
			}
			if err != nil {
				t.Fatalf("Wait: %v", err)
			}
			if outcome.Status != tc.wantStatus || outcome.Reason != tc.wantReason {
				t.Fatalf("outcome = %+v, want status=%q reason=%q", outcome, tc.wantStatus, tc.wantReason)
			}
		})
	}
}

// fakeReporter records the settlement calls.
type fakeReporter struct {
	stopReason string
	stopErr    error
	finished   []execution.Outcome
	finishErr  error
	versions   []int64
}

func (f *fakeReporter) MarkStarted(context.Context, string, string, string, int64) error { return nil }

func (f *fakeReporter) StopReason(context.Context, string, string, string, int64) (string, error) {
	return f.stopReason, f.stopErr
}

func (f *fakeReporter) Finish(_ context.Context, _, _ string, _ string, version int64, outcome execution.Outcome) error {
	f.versions = append(f.versions, version)
	if f.finishErr != nil {
		return f.finishErr
	}
	f.finished = append(f.finished, outcome)
	return nil
}

func TestSettlementRecordsTheConfirmedOutcomeOnce(t *testing.T) {
	engine := &fakeOutcomeEngine{info: exitedInfo("exe_1", 1, "node-a", "exited", false, 5, false, "")}
	reporter := &fakeReporter{}
	settlement := &ExecutionSettlement{Collector: newTestCollector(t, engine), Reporter: reporter}

	outcome, final, err := settlement.Settle(context.Background(), "node-a", "proj_1", "exe_1", 1, 3, LogStatusComplete)
	if err != nil {
		t.Fatalf("Settle: %v", err)
	}
	if !final {
		t.Fatal("Settle did not finalise an exited container")
	}
	if outcome.Status != "failed" || outcome.Reason != "user_exit" {
		t.Errorf("outcome = %+v, want failed/user_exit", outcome)
	}
	if len(reporter.finished) != 1 || !reflect.DeepEqual(reporter.versions, []int64{3}) {
		t.Fatalf("reporter calls = %+v, want one Finish for version 3", reporter.finished)
	}
	if reporter.finished[0].LogStatus != LogStatusComplete {
		t.Errorf("recorded log status = %q, want complete", reporter.finished[0].LogStatus)
	}
}

func TestSettlementLeavesALiveContainerAlone(t *testing.T) {
	engine := &fakeOutcomeEngine{info: exitedInfo("exe_1", 1, "node-a", "running", true, 0, false, "")}
	reporter := &fakeReporter{stopReason: StopReasonCanceled}
	settlement := &ExecutionSettlement{Collector: newTestCollector(t, engine), Reporter: reporter}

	_, final, err := settlement.Settle(context.Background(), "node-a", "proj_1", "exe_1", 1, 1, "")
	if err != nil {
		t.Fatalf("Settle: %v", err)
	}
	if final || len(reporter.finished) != 0 {
		t.Fatalf("Settle finalised a running container: final=%v finished=%+v", final, reporter.finished)
	}
}

func TestSettlementIgnoresAnAttemptAlreadySettledElsewhere(t *testing.T) {
	engine := &fakeOutcomeEngine{info: exitedInfo("exe_1", 1, "node-a", "exited", false, 0, false, "")}
	reporter := &fakeReporter{stopErr: postgres.ErrOperationLeaseConflict}
	settlement := &ExecutionSettlement{Collector: newTestCollector(t, engine), Reporter: reporter}

	_, final, err := settlement.Settle(context.Background(), "node-a", "proj_1", "exe_1", 1, 1, "")
	if err != nil {
		t.Fatalf("Settle returned error for a lost lease: %v", err)
	}
	if final || len(reporter.finished) != 0 {
		t.Fatalf("Settle recorded for an attempt whose lease was lost: %+v", reporter.finished)
	}
	if len(engine.inspected) != 0 {
		t.Error("Settle inspected the container despite the lost lease")
	}
}

func TestSettlementPropagatesRecordFailure(t *testing.T) {
	engine := &fakeOutcomeEngine{info: exitedInfo("exe_1", 1, "node-a", "exited", false, 0, false, "")}
	reporter := &fakeReporter{finishErr: errors.New("database down")}
	settlement := &ExecutionSettlement{Collector: newTestCollector(t, engine), Reporter: reporter}

	_, final, err := settlement.Settle(context.Background(), "node-a", "proj_1", "exe_1", 1, 1, "")
	if err == nil {
		t.Fatal("Settle hid the record failure")
	}
	if final {
		t.Error("Settle reported a recorded outcome after the record failed")
	}
}

func TestSettlementValidatesItsInputs(t *testing.T) {
	collector := newTestCollector(t, &fakeOutcomeEngine{})
	reporter := &fakeReporter{}
	if _, _, err := (&ExecutionSettlement{Collector: collector}).Settle(context.Background(), "node-a", "p", "e", 1, 1, ""); err == nil {
		t.Error("Settle accepted a nil reporter")
	}
	if _, _, err := (&ExecutionSettlement{Reporter: reporter}).Settle(context.Background(), "node-a", "p", "e", 1, 1, ""); err == nil {
		t.Error("Settle accepted a nil collector")
	}
	if _, _, err := (&ExecutionSettlement{Collector: collector, Reporter: reporter}).Settle(context.Background(), "node-a", "p", "e", 1, 0, ""); err == nil {
		t.Error("Settle accepted a zero attempt version")
	}
}

func TestNewOutcomeCollectorValidatesDependencies(t *testing.T) {
	if _, err := NewOutcomeCollector(nil, "node-a"); err == nil {
		t.Error("NewOutcomeCollector accepted a nil engine")
	}
	if _, err := NewOutcomeCollector(&fakeOutcomeEngine{}, ""); err == nil {
		t.Error("NewOutcomeCollector accepted an empty node id")
	}
}

func TestPostgresExecutionReporterRequiresADatabase(t *testing.T) {
	reporter := &PostgresExecutionReporter{}
	if err := reporter.MarkStarted(context.Background(), "p", "e", "w", 1); !errors.Is(err, ErrOutcomeInput) {
		t.Errorf("MarkStarted error = %v, want ErrOutcomeInput", err)
	}
	if _, err := reporter.StopReason(context.Background(), "p", "e", "w", 1); !errors.Is(err, ErrOutcomeInput) {
		t.Errorf("StopReason error = %v, want ErrOutcomeInput", err)
	}
	if err := reporter.Finish(context.Background(), "p", "e", "w", 1, execution.Outcome{}); !errors.Is(err, ErrOutcomeInput) {
		t.Errorf("Finish error = %v, want ErrOutcomeInput", err)
	}
}
