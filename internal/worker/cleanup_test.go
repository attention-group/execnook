package worker

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

type cleanupCompletion struct {
	job     CleanupJob
	outcome CleanupOutcome
	reason  string
}

type fakeCleanupSource struct {
	jobs        []CleanupJob
	claimErr    error
	completeErr error
	claims      []string
	completions []cleanupCompletion
}

func (s *fakeCleanupSource) ClaimCleanup(_ context.Context, workerID string, lease time.Duration) (CleanupJob, error) {
	s.claims = append(s.claims, workerID)
	if s.claimErr != nil {
		return CleanupJob{}, s.claimErr
	}
	if len(s.jobs) == 0 {
		return CleanupJob{}, ErrNoCleanupJob
	}
	job := s.jobs[0]
	s.jobs = s.jobs[1:]
	return job, nil
}

func (s *fakeCleanupSource) CompleteCleanup(_ context.Context, job CleanupJob, outcome CleanupOutcome, reason string) error {
	s.completions = append(s.completions, cleanupCompletion{job: job, outcome: outcome, reason: reason})
	return s.completeErr
}

type fakeReclaimer struct {
	calls  int
	ids    []string
	result workspace.ReclaimResult
	err    error
	events *[]string
}

func (f *fakeReclaimer) Reclaim(_ context.Context, sandboxID string) (workspace.ReclaimResult, error) {
	f.calls++
	f.ids = append(f.ids, sandboxID)
	if f.events != nil {
		*f.events = append(*f.events, "reclaim:"+sandboxID)
	}
	return f.result, f.err
}

func healthyCleanupJob() CleanupJob {
	return CleanupJob{
		WorkerID:       "worker-01",
		ProjectID:      "proj-1",
		SandboxID:      "sbx-clean-1",
		OperationID:    "sbx-clean-1-cleanup",
		AttemptVersion: 1,
	}
}

// cleanupNode wires a real CleanupRunner, a real SandboxTerminator over a
// scripted engine and deadline store, and a recording reclaimer.
type cleanupNode struct {
	runner    *CleanupRunner
	source    *fakeCleanupSource
	engine    *cleanupEngine
	store     *DeadlineStore
	reclaimer *fakeReclaimer
	root      string
	events    *[]string
}

func newCleanupNode(t *testing.T, jobs ...CleanupJob) *cleanupNode {
	t.Helper()
	events := make([]string, 0)
	engine := newCleanupEngine(&events)
	store := newTestStore(t)
	root := t.TempDir()
	reclaimer := &fakeReclaimer{events: &events}
	source := &fakeCleanupSource{jobs: jobs}
	term, err := NewSandboxTerminator(store, engine, "node-a", root, time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	runner, err := NewCleanupRunner(CleanupRunnerOptions{
		Source:        source,
		Terminator:    term,
		Workspace:     reclaimer,
		WorkerID:      "worker-01",
		LeaseDuration: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewCleanupRunner: %v", err)
	}
	return &cleanupNode{runner: runner, source: source, engine: engine, store: store, reclaimer: reclaimer, root: root, events: &events}
}

// TestCleanupRunnerStopsContainersBeforeReclaimingWorkspace is the acceptance
// case for D10.1: termination (stop, confirm, remove) happens for every
// container of the sandbox before the workspace reclaim is reached.
func TestCleanupRunnerStopsContainersBeforeReclaimingWorkspace(t *testing.T) {
	job := healthyCleanupJob()
	node := newCleanupNode(t, job)
	workspacePath := filepath.Join(node.root, job.SandboxID)
	runningName := node.engine.add(t, "exe-1", runtime.KindExec, 1, "node-a", true, 0)
	cleanupWorkspaceRecord(t, node.store, "exe-1", runtime.KindExec, 1, "node-a", workspacePath)
	exitedName := node.engine.add(t, "exe-2", runtime.KindExec, 1, "node-a", false, 0)
	cleanupWorkspaceRecord(t, node.store, "exe-2", runtime.KindExec, 1, "node-a", workspacePath)
	// A container of another sandbox must not be touched.
	otherName := node.engine.add(t, "exe-other", runtime.KindExec, 1, "node-a", true, 0)
	cleanupWorkspaceRecord(t, node.store, "exe-other", runtime.KindExec, 1, "node-a", filepath.Join(node.root, "sbx-other"))
	node.reclaimer.result = workspace.ReclaimResult{SandboxID: job.SandboxID, DirectoryRemoved: true, LimitsCleared: true, RecordRemoved: true}

	result, executed, err := node.runner.RunOnce(context.Background())
	if err != nil || !executed {
		t.Fatalf("RunOnce: executed=%v err=%v", executed, err)
	}
	if !result.Succeeded() || !result.Reported || result.Outcome != CleanupSucceeded {
		t.Fatalf("result = %+v, want a reported success", result)
	}
	if !result.WorkspaceAttempted || node.reclaimer.calls != 1 || node.reclaimer.ids[0] != job.SandboxID {
		t.Fatalf("reclaim calls = %d %v, want one for %s", node.reclaimer.calls, node.reclaimer.ids, job.SandboxID)
	}
	if len(result.Termination.Containers) != 2 {
		t.Fatalf("termination = %+v, want two containers", result.Termination)
	}
	// Everything the engine saw happens before the reclaim call.
	reclaimAt := -1
	for i, ev := range *node.events {
		if ev == "reclaim:"+job.SandboxID {
			reclaimAt = i
		}
	}
	if reclaimAt != len(*node.events)-1 {
		t.Fatalf("events = %v, want reclaim last", *node.events)
	}
	for _, call := range node.engine.calls {
		if strings.Contains(call, otherName) {
			t.Fatalf("unrelated container was touched: %v", node.engine.calls)
		}
	}
	if _, ok := node.engine.containers[otherName]; !ok {
		t.Fatalf("container of another sandbox was removed")
	}
	for _, name := range []string{runningName, exitedName} {
		if _, ok := node.engine.containers[name]; ok {
			t.Fatalf("container %s still present", name)
		}
		if _, err := node.store.Load(name); !errors.Is(err, ErrNoDeadline) {
			t.Fatalf("deadline record %s not retired: %v", name, err)
		}
	}
	if len(node.source.completions) != 1 {
		t.Fatalf("completions = %+v, want one", node.source.completions)
	}
	got := node.source.completions[0]
	if got.job != job || got.outcome != CleanupSucceeded || got.reason != "" {
		t.Fatalf("completion = %+v", got)
	}
}

func TestCleanupRunnerDoesNotTouchTheWorkspaceWhenStopFails(t *testing.T) {
	job := healthyCleanupJob()
	node := newCleanupNode(t, job)
	workspacePath := filepath.Join(node.root, job.SandboxID)
	name := node.engine.add(t, "exe-stop", runtime.KindExec, 1, "node-a", true, 0)
	cleanupWorkspaceRecord(t, node.store, "exe-stop", runtime.KindExec, 1, "node-a", workspacePath)
	node.engine.stopFail = errors.New("engine refused stop")

	result, executed, err := node.runner.RunOnce(context.Background())
	if err == nil || !executed {
		t.Fatalf("RunOnce: executed=%v err=%v, want the stop failure", executed, err)
	}
	if result.Succeeded() || result.Outcome != CleanupFailed || !result.Reported {
		t.Fatalf("result = %+v, want a reported failure", result)
	}
	if result.WorkspaceAttempted || node.reclaimer.calls != 0 {
		t.Fatalf("workspace step ran after failed termination (attempted=%v calls=%d)", result.WorkspaceAttempted, node.reclaimer.calls)
	}
	if _, ok := node.engine.containers[name]; !ok {
		t.Fatalf("container disappeared despite stop failure")
	}
	if _, err := node.store.Load(name); err != nil {
		t.Fatalf("deadline record retired despite stop failure: %v", err)
	}
	if len(node.source.completions) != 1 || node.source.completions[0].outcome != CleanupFailed || node.source.completions[0].reason == "" {
		t.Fatalf("completions = %+v, want one failed completion with a reason", node.source.completions)
	}
}

func TestCleanupRunnerFailsWhenAContainerSurvivesStop(t *testing.T) {
	job := healthyCleanupJob()
	node := newCleanupNode(t, job)
	workspacePath := filepath.Join(node.root, job.SandboxID)
	name := node.engine.add(t, "exe-alive", runtime.KindExec, 1, "node-a", true, 0)
	cleanupWorkspaceRecord(t, node.store, "exe-alive", runtime.KindExec, 1, "node-a", workspacePath)
	node.engine.onStop = func(string, *cleanupEngine) {}

	_, _, err := node.runner.RunOnce(context.Background())
	if !errors.Is(err, ErrContainerStillRunning) {
		t.Fatalf("RunOnce error = %v, want ErrContainerStillRunning", err)
	}
	if node.reclaimer.calls != 0 {
		t.Fatalf("workspace step ran while the container still runs")
	}
	if _, ok := node.engine.containers[name]; !ok {
		t.Fatalf("container that survived stop was removed")
	}
	if len(node.source.completions) != 1 || node.source.completions[0].outcome != CleanupFailed {
		t.Fatalf("completions = %+v, want one failed completion", node.source.completions)
	}
}

func TestCleanupRunnerReportsFailureWhenTheWorkspaceIsStillMounted(t *testing.T) {
	job := healthyCleanupJob()
	node := newCleanupNode(t, job)
	workspacePath := filepath.Join(node.root, job.SandboxID)
	name := node.engine.add(t, "exe-m", runtime.KindExec, 1, "node-a", false, 0)
	cleanupWorkspaceRecord(t, node.store, "exe-m", runtime.KindExec, 1, "node-a", workspacePath)
	node.reclaimer.err = workspace.ErrStillMounted

	result, _, err := node.runner.RunOnce(context.Background())
	if !errors.Is(err, workspace.ErrStillMounted) {
		t.Fatalf("RunOnce error = %v, want ErrStillMounted", err)
	}
	if result.Succeeded() || result.Outcome != CleanupFailed || !result.Reported || !result.WorkspaceAttempted {
		t.Fatalf("result = %+v, want a reported failure after the workspace step", result)
	}
	if _, ok := node.engine.containers[name]; ok {
		t.Fatalf("container not removed before the refused reclaim")
	}
	if len(node.source.completions) != 1 || node.source.completions[0].outcome != CleanupFailed || !strings.Contains(node.source.completions[0].reason, "mounted") {
		t.Fatalf("completions = %+v, want failed with the mount reason", node.source.completions)
	}
}

// A workspace with no ledger record is either one initialization never created
// or one an earlier cleanup already reclaimed: both let a repeated cleanup
// report success instead of failing forever.
func TestCleanupRunnerTreatsAnUnprovisionedWorkspaceAsReclaimed(t *testing.T) {
	node := newCleanupNode(t, healthyCleanupJob())
	node.reclaimer.err = workspace.ErrUnprovisioned

	result, executed, err := node.runner.RunOnce(context.Background())
	if err != nil || !executed {
		t.Fatalf("RunOnce: executed=%v err=%v", executed, err)
	}
	if !result.Succeeded() || result.Outcome != CleanupSucceeded {
		t.Fatalf("result = %+v, want success", result)
	}
	if len(node.source.completions) != 1 || node.source.completions[0].outcome != CleanupSucceeded {
		t.Fatalf("completions = %+v, want succeeded", node.source.completions)
	}
}

// Running the cleanup twice for the same sandbox is safe: the second pass finds
// no containers and an already-forgotten workspace, and reports success again.
func TestCleanupRunnerIsRepeatable(t *testing.T) {
	job := healthyCleanupJob()
	node := newCleanupNode(t, job, job)
	workspacePath := filepath.Join(node.root, job.SandboxID)
	name := node.engine.add(t, "exe-r", runtime.KindExec, 1, "node-a", true, 0)
	cleanupWorkspaceRecord(t, node.store, "exe-r", runtime.KindExec, 1, "node-a", workspacePath)

	first, _, err := node.runner.RunOnce(context.Background())
	if err != nil || !first.Succeeded() {
		t.Fatalf("first RunOnce: %+v err=%v", first, err)
	}
	if _, ok := node.engine.containers[name]; ok {
		t.Fatalf("container present after first cleanup")
	}

	// The first pass reclaimed the workspace; a second pass sees no record.
	node.reclaimer.err = workspace.ErrUnprovisioned
	before := len(node.engine.calls)
	second, executed, err := node.runner.RunOnce(context.Background())
	if err != nil || !executed {
		t.Fatalf("second RunOnce: executed=%v err=%v", executed, err)
	}
	if !second.Succeeded() || second.Outcome != CleanupSucceeded {
		t.Fatalf("second result = %+v, want success", second)
	}
	if len(second.Termination.Containers) != 0 {
		t.Fatalf("second termination = %+v, want nothing left", second.Termination)
	}
	for _, call := range node.engine.calls[before:] {
		if strings.HasPrefix(call, "stop:") || strings.HasPrefix(call, "inspect:") || strings.HasPrefix(call, "remove:") {
			t.Fatalf("second cleanup touched the engine: %v", node.engine.calls[before:])
		}
	}
	if len(node.source.completions) != 2 {
		t.Fatalf("completions = %+v, want two", node.source.completions)
	}
}

func TestCleanupRunnerReturnsNoJobWhenQueueIsEmpty(t *testing.T) {
	node := newCleanupNode(t)
	result, executed, err := node.runner.RunOnce(context.Background())
	if err != nil || executed {
		t.Fatalf("RunOnce: executed=%v err=%v, want no job and no error", executed, err)
	}
	if result.Outcome != "" || node.reclaimer.calls != 0 || len(node.engine.calls) != 0 || len(node.source.completions) != 0 {
		t.Fatalf("no-job run had side effects: result=%+v engine=%v reclaim=%d completions=%v", result, node.engine.calls, node.reclaimer.calls, node.source.completions)
	}
}

func TestCleanupRunnerPropagatesClaimFailure(t *testing.T) {
	node := newCleanupNode(t)
	sentinel := errors.New("database unavailable")
	node.source.claimErr = sentinel
	_, executed, err := node.runner.RunOnce(context.Background())
	if executed || !errors.Is(err, sentinel) {
		t.Fatalf("RunOnce: executed=%v err=%v, want claim failure", executed, err)
	}
	if len(node.source.completions) != 0 || node.reclaimer.calls != 0 {
		t.Fatalf("claim failure had side effects")
	}
}

func TestCleanupRunnerRejectsInvalidJobs(t *testing.T) {
	base := healthyCleanupJob()
	cases := map[string]CleanupJob{
		"other worker":    func() CleanupJob { j := base; j.WorkerID = "worker-02"; return j }(),
		"zero attempt":    func() CleanupJob { j := base; j.AttemptVersion = 0; return j }(),
		"empty project":   func() CleanupJob { j := base; j.ProjectID = ""; return j }(),
		"empty operation": func() CleanupJob { j := base; j.OperationID = ""; return j }(),
		"empty sandbox":   func() CleanupJob { j := base; j.SandboxID = ""; return j }(),
		"escaping id":     func() CleanupJob { j := base; j.SandboxID = "../escape"; return j }(),
		"spaced id":       func() CleanupJob { j := base; j.SandboxID = "sbx 1"; return j }(),
	}
	for name, job := range cases {
		t.Run(name, func(t *testing.T) {
			node := newCleanupNode(t, job)
			result, executed, err := node.runner.RunOnce(context.Background())
			if !executed || !errors.Is(err, ErrInvalidCleanupJob) {
				t.Fatalf("RunOnce: executed=%v err=%v, want ErrInvalidCleanupJob", executed, err)
			}
			if result.Reported || len(node.source.completions) != 0 {
				t.Fatalf("invalid job was reported: %+v", node.source.completions)
			}
			if len(node.engine.calls) != 0 || node.reclaimer.calls != 0 {
				t.Fatalf("invalid job reached the engine or volume: %v reclaim=%d", node.engine.calls, node.reclaimer.calls)
			}
		})
	}
}

func TestCleanupRunnerShutdownDoesNotFailAHealthySandbox(t *testing.T) {
	job := healthyCleanupJob()
	node := newCleanupNode(t, job)
	workspacePath := filepath.Join(node.root, job.SandboxID)
	node.engine.add(t, "exe-shut", runtime.KindExec, 1, "node-a", true, 0)
	cleanupWorkspaceRecord(t, node.store, "exe-shut", runtime.KindExec, 1, "node-a", workspacePath)
	ctx, cancel := context.WithCancel(context.Background())
	node.engine.onStop = func(name string, e *cleanupEngine) {
		e.containers[name].State.Running = false
		cancel()
	}

	result, executed, err := node.runner.RunOnce(ctx)
	if !executed || !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce: executed=%v err=%v, want context.Canceled", executed, err)
	}
	if result.Reported || len(node.source.completions) != 0 {
		t.Fatalf("shutdown reported a result: %+v", node.source.completions)
	}
	if node.reclaimer.calls != 0 {
		t.Fatalf("workspace step ran on a cancelled run")
	}
}

func TestCleanupRunnerReportsFailureWhenCompletionIsRejected(t *testing.T) {
	node := newCleanupNode(t, healthyCleanupJob())
	node.reclaimer.err = workspace.ErrUnprovisioned
	sentinel := errors.New("lease expired")
	node.source.completeErr = sentinel
	result, executed, err := node.runner.RunOnce(context.Background())
	if !executed || !errors.Is(err, sentinel) {
		t.Fatalf("RunOnce: executed=%v err=%v, want completion rejection", executed, err)
	}
	if result.Reported || !errors.Is(result.ReportErr, sentinel) || result.Succeeded() {
		t.Fatalf("result = %+v, want unreported with ReportErr", result)
	}
}

func TestNewCleanupRunnerValidatesOptions(t *testing.T) {
	source := &fakeCleanupSource{}
	reclaimer := &fakeReclaimer{}
	term, err := NewSandboxTerminator(newTestStore(t), newCleanupEngine(nil), "node-a", "", time.Second)
	if err != nil {
		t.Fatalf("NewSandboxTerminator: %v", err)
	}
	cases := map[string]CleanupRunnerOptions{
		"no source":      {Terminator: term, Workspace: reclaimer, WorkerID: "worker-01"},
		"no terminator":  {Source: source, Workspace: reclaimer, WorkerID: "worker-01"},
		"no workspace":   {Source: source, Terminator: term, WorkerID: "worker-01"},
		"bad worker":     {Source: source, Terminator: term, Workspace: reclaimer, WorkerID: "bad worker"},
		"negative lease": {Source: source, Terminator: term, Workspace: reclaimer, WorkerID: "worker-01", LeaseDuration: -time.Second},
	}
	for name, opts := range cases {
		if _, err := NewCleanupRunner(opts); err == nil {
			t.Fatalf("%s: accepted invalid options", name)
		}
	}
	runner, err := NewCleanupRunner(CleanupRunnerOptions{Source: source, Terminator: term, Workspace: reclaimer, WorkerID: "worker-01"})
	if err != nil {
		t.Fatalf("NewCleanupRunner: %v", err)
	}
	if runner.leaseDuration != time.Minute {
		t.Fatalf("default lease = %s, want 1m", runner.leaseDuration)
	}
}
