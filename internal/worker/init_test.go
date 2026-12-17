package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/workspace"
)

// fakeInitQuotaRunner is the xfs_quota substitute for unit tests: it records
// the calls the provisioner makes and can fail or run a hook on a chosen step.
type fakeInitQuotaRunner struct {
	calls      []string
	assignErr  error
	limitsErr  error
	assignHook func(ctx context.Context, path string, projectID uint32) error
	limitsHook func(ctx context.Context, projectID uint32, quota workspace.Quota) error
}

func (f *fakeInitQuotaRunner) AssignProject(ctx context.Context, path string, projectID uint32) error {
	f.calls = append(f.calls, fmt.Sprintf("assign:%s:%d", path, projectID))
	if f.assignHook != nil {
		if err := f.assignHook(ctx, path, projectID); err != nil {
			return err
		}
	}
	return f.assignErr
}

func (f *fakeInitQuotaRunner) SetHardLimits(ctx context.Context, projectID uint32, quota workspace.Quota) error {
	f.calls = append(f.calls, fmt.Sprintf("limits:%d:%d/%d", projectID, quota.Bytes, quota.Inodes))
	if f.limitsHook != nil {
		if err := f.limitsHook(ctx, projectID, quota); err != nil {
			return err
		}
	}
	return f.limitsErr
}

type initCompletion struct {
	job     InitJob
	outcome InitOutcome
	reason  string
}

// recordingInitSource stands in for the control plane's job queue.
type recordingInitSource struct {
	jobs        []InitJob
	claimErr    error
	completeErr error
	claimCalls  int
	leases      []time.Duration
	completions []initCompletion
}

func (s *recordingInitSource) ClaimInitialization(_ context.Context, _ string, lease time.Duration) (InitJob, error) {
	s.claimCalls++
	s.leases = append(s.leases, lease)
	if s.claimErr != nil {
		return InitJob{}, s.claimErr
	}
	if len(s.jobs) == 0 {
		return InitJob{}, ErrNoInitJob
	}
	job := s.jobs[0]
	s.jobs = s.jobs[1:]
	return job, nil
}

func (s *recordingInitSource) CompleteInitialization(_ context.Context, job InitJob, outcome InitOutcome, reason string) error {
	if s.completeErr != nil {
		return s.completeErr
	}
	s.completions = append(s.completions, initCompletion{job: job, outcome: outcome, reason: reason})
	return nil
}

type recordingQuotaReports struct {
	reports []workspace.ProjectReport
	err     error
	calls   int
}

func (r *recordingQuotaReports) Projects(context.Context) ([]workspace.ProjectReport, error) {
	r.calls++
	return r.reports, r.err
}

func healthyInitJob() InitJob {
	return InitJob{
		WorkerID:       "worker-01",
		ProjectID:      "proj-01",
		SandboxID:      "sbx-0001",
		OperationID:    "sbx-0001-init",
		AttemptVersion: 1,
		WorkspaceBytes: 8 << 20,
	}
}

// healthyInitReport is the volume's report for the first project a fresh
// ledger hands out.
func healthyInitReport(projectID uint32, quota workspace.Quota) workspace.ProjectReport {
	return workspace.ProjectReport{
		ID:             projectID,
		Blocks:         0,
		HardBlocks:     quota.Bytes / 1024,
		Inodes:         1,
		HardInodes:     quota.Inodes,
		InodesReported: true,
	}
}

type initTestNode struct {
	runner  *InitRunner
	source  *recordingInitSource
	quota   *fakeInitQuotaRunner
	reports *recordingQuotaReports
	root    string
}

// newInitTestNode wires a real workspace.Provisioner on two temporary
// directories to a recording job source and a scripted quota report. The
// workspace is owned by the current user because only root can give a
// directory to the container identity; the identity check itself is covered
// with a stub workspace in TestInitRunnerVerifiesDirectoryIdentity.
func newInitTestNode(t *testing.T, jobs ...InitJob) *initTestNode {
	t.Helper()
	source := &recordingInitSource{jobs: jobs}
	quota := &fakeInitQuotaRunner{}
	reports := &recordingQuotaReports{reports: []workspace.ProjectReport{healthyInitReport(10000, workspace.Quota{Bytes: 8 << 20, Inodes: workspace.DefaultInodes})}}
	root, state := t.TempDir(), t.TempDir()
	provisioner, err := workspace.NewProvisioner(root, state, quota)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	runner, err := NewInitRunner(InitRunnerOptions{
		Source:        source,
		Workspace:     provisioner,
		Quota:         reports,
		WorkerID:      "worker-01",
		LeaseDuration: 30 * time.Second,
		Owner:         os.Getuid(),
		Group:         os.Getgid(),
	})
	if err != nil {
		t.Fatalf("NewInitRunner: %v", err)
	}
	return &initTestNode{runner: runner, source: source, quota: quota, reports: reports, root: root}
}

// TestInitRunnerReportsReadyOnlyAfterWorkspaceAndQuotaAreVerified is the
// acceptance case: the directory is created, the project is attached and
// limited, the report confirms the limits, and only then is success reported.
func TestInitRunnerReportsReadyOnlyAfterWorkspaceAndQuotaAreVerified(t *testing.T) {
	job := healthyInitJob()
	node := newInitTestNode(t, job)

	result, executed, err := node.runner.RunOnce(context.Background())
	if err != nil || !executed {
		t.Fatalf("RunOnce: executed=%v err=%v", executed, err)
	}
	if !result.Succeeded() || !result.Reported || result.Outcome != InitSucceeded {
		t.Fatalf("result = %+v, want a reported success", result)
	}
	if result.Allocation.SandboxID != job.SandboxID || result.Allocation.ProjectID != 10000 {
		t.Fatalf("allocation = %+v", result.Allocation)
	}
	wantQuota := workspace.Quota{Bytes: 8 << 20, Inodes: workspace.DefaultInodes}
	if result.Allocation.Quota != wantQuota {
		t.Fatalf("allocation quota = %s, want %s", result.Allocation.Quota, wantQuota)
	}

	wantPath := filepath.Join(node.root, job.SandboxID)
	wantCalls := []string{
		fmt.Sprintf("assign:%s:10000", wantPath),
		fmt.Sprintf("limits:10000:%d/%d", wantQuota.Bytes, wantQuota.Inodes),
	}
	if got := strings.Join(node.quota.calls, " | "); got != strings.Join(wantCalls, " | ") {
		t.Fatalf("volume calls = %q, want %q", got, strings.Join(wantCalls, " | "))
	}
	info, err := os.Lstat(wantPath)
	if err != nil {
		t.Fatalf("workspace directory: %v", err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Fatalf("workspace directory mode = %v", info.Mode())
	}
	if node.reports.calls != 1 {
		t.Fatalf("quota report read %d times, want once", node.reports.calls)
	}
	if len(node.source.completions) != 1 {
		t.Fatalf("completions = %d, want 1", len(node.source.completions))
	}
	completion := node.source.completions[0]
	if completion.outcome != InitSucceeded || completion.job != job || completion.reason != "" {
		t.Fatalf("completion = %+v", completion)
	}
	if got := node.source.leases; len(got) != 1 || got[0] != 30*time.Second {
		t.Fatalf("claim leases = %v, want [30s]", got)
	}
}

// TestInitRunnerDoesNotReportReadyWhenQuotaIsNotInForce covers every way the
// volume's own report can disagree with the requested quota. In all of them
// the job must be reported failed, never ready, and the workspace directory
// is kept for reconciliation instead of being destroyed.
func TestInitRunnerDoesNotReportReadyWhenQuotaIsNotInForce(t *testing.T) {
	quota := workspace.Quota{Bytes: 8 << 20, Inodes: workspace.DefaultInodes}
	cases := []struct {
		name    string
		reports []workspace.ProjectReport
		readErr error
		want    string
	}{
		{
			name:    "project missing",
			reports: []workspace.ProjectReport{healthyInitReport(10001, quota)},
			want:    "absent",
		},
		{
			name: "no hard byte limit",
			reports: []workspace.ProjectReport{{
				ID: 10000, Inodes: 1, HardInodes: quota.Inodes, InodesReported: true,
			}},
			want: "no hard byte limit",
		},
		{
			name: "inode limit differs",
			reports: []workspace.ProjectReport{{
				ID: 10000, HardBlocks: quota.Bytes / 1024, Inodes: 1, HardInodes: 10, InodesReported: true,
			}},
			want: "enforces 10 inodes",
		},
		{
			name: "inode columns missing",
			reports: []workspace.ProjectReport{{
				ID: 10000, HardBlocks: quota.Bytes / 1024,
			}},
			want: "without inode columns",
		},
		{
			name:    "report unreadable",
			readErr: errors.New("xfs_quota report failed"),
			want:    "volume report",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node := newInitTestNode(t, healthyInitJob())
			node.reports.reports, node.reports.err = tc.reports, tc.readErr

			result, executed, err := node.runner.RunOnce(context.Background())
			if err == nil || !errors.Is(err, ErrQuotaUnverified) {
				t.Fatalf("RunOnce error = %v, want ErrQuotaUnverified", err)
			}
			if !executed || result.Outcome != InitFailed || !result.Reported || result.Succeeded() {
				t.Fatalf("result = %+v, want reported failure", result)
			}
			if len(node.source.completions) != 1 || node.source.completions[0].outcome != InitFailed {
				t.Fatalf("completions = %+v, want one failed", node.source.completions)
			}
			if !strings.Contains(node.source.completions[0].reason, tc.want) {
				t.Fatalf("reason %q does not mention %q", node.source.completions[0].reason, tc.want)
			}
			if _, statErr := os.Lstat(filepath.Join(node.root, healthyInitJob().SandboxID)); statErr != nil {
				t.Fatalf("workspace directory was removed after verification failure: %v", statErr)
			}
		})
	}
}

func TestInitRunnerReportsFailedWhenProvisionFails(t *testing.T) {
	node := newInitTestNode(t, healthyInitJob())
	node.quota.limitsErr = errors.New("xfs_quota limit failed")

	result, executed, err := node.runner.RunOnce(context.Background())
	if err == nil || !strings.Contains(err.Error(), "xfs_quota limit failed") {
		t.Fatalf("RunOnce error = %v", err)
	}
	if !executed || result.Outcome != InitFailed || !result.Reported || result.Err == nil {
		t.Fatalf("result = %+v, want reported failure", result)
	}
	if len(node.source.completions) != 1 || node.source.completions[0].outcome != InitFailed {
		t.Fatalf("completions = %+v", node.source.completions)
	}
	if !strings.Contains(node.source.completions[0].reason, "xfs_quota limit failed") {
		t.Fatalf("reason = %q", node.source.completions[0].reason)
	}
	// A provision that failed before the ledger commit leaves no directory.
	if _, statErr := os.Lstat(filepath.Join(node.root, healthyInitJob().SandboxID)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("partial workspace left behind: %v", statErr)
	}
	// It also must not have reached the verification step.
	if node.reports.calls != 0 {
		t.Fatalf("quota report read %d times after failed provision", node.reports.calls)
	}
}

// TestInitRunnerReportsFailedWhenUsageExceedsQuota fills the workspace past a
// tiny limit during provisioning; the node's own accounting then shows more
// than the quota allows and the job fails even though xfs_quota returned 0.
func TestInitRunnerReportsFailedWhenUsageExceedsQuota(t *testing.T) {
	job := healthyInitJob()
	job.WorkspaceBytes = 4096
	node := newInitTestNode(t, job)
	// The report is irrelevant here: the accounting check fails first.
	node.quota.assignHook = func(_ context.Context, path string, _ uint32) error {
		return os.WriteFile(filepath.Join(path, "over.bin"), make([]byte, 16<<10), 0o600)
	}

	result, executed, err := node.runner.RunOnce(context.Background())
	if !errors.Is(err, ErrQuotaUnverified) {
		t.Fatalf("RunOnce error = %v, want ErrQuotaUnverified", err)
	}
	if !executed || result.Outcome != InitFailed || !result.Reported {
		t.Fatalf("result = %+v, want reported failure", result)
	}
	if !strings.Contains(result.Reason, "exceed the 4096 byte limit") {
		t.Fatalf("reason = %q", result.Reason)
	}
	if node.reports.calls != 0 {
		t.Fatalf("quota report read %d times after failed accounting check", node.reports.calls)
	}
}

// stubInitWorkspace returns a prepared allocation and usage, so tests can
// present directory shapes (symlinks, wrong owner) the real provisioner never
// creates.
type stubInitWorkspace struct {
	alloc          workspace.Allocation
	provisionErr   error
	usage          workspace.Usage
	usageErr       error
	provisionCalls int
}

func (s *stubInitWorkspace) Provision(context.Context, workspace.Spec) (workspace.Allocation, error) {
	s.provisionCalls++
	if s.provisionErr != nil {
		return workspace.Allocation{}, s.provisionErr
	}
	return s.alloc, nil
}

func (s *stubInitWorkspace) Usage(string) (workspace.Usage, error) {
	if s.usageErr != nil {
		return workspace.Usage{}, s.usageErr
	}
	return s.usage, nil
}

func newStubInitNode(t *testing.T, ws *stubInitWorkspace, reports []workspace.ProjectReport, owner, group int) (*InitRunner, *recordingInitSource) {
	t.Helper()
	source := &recordingInitSource{jobs: []InitJob{healthyInitJob()}}
	runner, err := NewInitRunner(InitRunnerOptions{
		Source:    source,
		Workspace: ws,
		Quota:     &recordingQuotaReports{reports: reports},
		WorkerID:  "worker-01",
		Owner:     owner,
		Group:     group,
	})
	if err != nil {
		t.Fatalf("NewInitRunner: %v", err)
	}
	return runner, source
}

func TestInitRunnerVerifiesDirectoryIdentity(t *testing.T) {
	quota := workspace.Quota{Bytes: healthyInitJob().WorkspaceBytes, Inodes: workspace.DefaultInodes}
	reports := []workspace.ProjectReport{healthyInitReport(10000, quota)}

	prepare := map[string]func(t *testing.T, path string){
		"missing": func(*testing.T, string) {},
		"symbolic link": func(t *testing.T, path string) {
			target := t.TempDir()
			if err := os.Symlink(target, path); err != nil {
				t.Fatalf("symlink: %v", err)
			}
		},
		"regular file": func(t *testing.T, path string) {
			if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
				t.Fatalf("write file: %v", err)
			}
		},
		"too permissive mode": func(t *testing.T, path string) {
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			if err := os.Chmod(path, 0o755); err != nil {
				t.Fatalf("chmod: %v", err)
			}
		},
	}
	for name, create := range prepare {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			path := filepath.Join(base, healthyInitJob().SandboxID)
			create(t, path)
			ws := &stubInitWorkspace{
				alloc: workspace.Allocation{SandboxID: healthyInitJob().SandboxID, Path: path, ProjectID: 10000, Quota: quota},
				usage: workspace.Usage{SandboxID: healthyInitJob().SandboxID, Inodes: 1, Quota: quota},
			}
			runner, source := newStubInitNode(t, ws, reports, os.Getuid(), os.Getgid())

			result, _, err := runner.RunOnce(context.Background())
			if !errors.Is(err, ErrWorkspaceUnverified) {
				t.Fatalf("RunOnce error = %v, want ErrWorkspaceUnverified", err)
			}
			if result.Succeeded() || result.Outcome != InitFailed || len(source.completions) != 1 || source.completions[0].outcome != InitFailed {
				t.Fatalf("result = %+v completions = %+v", result, source.completions)
			}
		})
	}

	t.Run("wrong owner", func(t *testing.T) {
		base := t.TempDir()
		path := filepath.Join(base, healthyInitJob().SandboxID)
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		ws := &stubInitWorkspace{
			alloc: workspace.Allocation{SandboxID: healthyInitJob().SandboxID, Path: path, ProjectID: 10000, Quota: quota},
			usage: workspace.Usage{SandboxID: healthyInitJob().SandboxID, Inodes: 1, Quota: quota},
		}
		runner, source := newStubInitNode(t, ws, reports, os.Getuid()+1, os.Getgid())

		result, _, err := runner.RunOnce(context.Background())
		if !errors.Is(err, ErrWorkspaceUnverified) || !strings.Contains(err.Error(), "is owned by") {
			t.Fatalf("RunOnce error = %v, want ownership mismatch", err)
		}
		if result.Succeeded() || len(source.completions) != 1 || source.completions[0].outcome != InitFailed {
			t.Fatalf("result = %+v completions = %+v", result, source.completions)
		}
	})
}

func TestInitRunnerVerifiesAccounting(t *testing.T) {
	quota := workspace.Quota{Bytes: healthyInitJob().WorkspaceBytes, Inodes: workspace.DefaultInodes}
	reports := []workspace.ProjectReport{healthyInitReport(10000, quota)}
	cases := []struct {
		name    string
		mutate  func(*stubInitWorkspace)
		wantErr error
		want    string
	}{
		{
			name: "usage unreadable",
			mutate: func(ws *stubInitWorkspace) {
				ws.usageErr = errors.New("disk gone")
			},
			wantErr: ErrQuotaUnverified,
			want:    "disk gone",
		},
		{
			name: "usage quota differs",
			mutate: func(ws *stubInitWorkspace) {
				ws.usage.Quota = workspace.Quota{Bytes: quota.Bytes * 2, Inodes: quota.Inodes}
			},
			wantErr: ErrQuotaUnverified,
			want:    "accounting reports quota",
		},
		{
			name: "bytes past limit",
			mutate: func(ws *stubInitWorkspace) {
				ws.usage.Bytes = quota.Bytes + 1
			},
			wantErr: ErrQuotaUnverified,
			want:    "exceed the",
		},
		{
			name: "inodes past limit",
			mutate: func(ws *stubInitWorkspace) {
				ws.usage.Inodes = quota.Inodes + 1
			},
			wantErr: ErrQuotaUnverified,
			want:    "inodes",
		},
		{
			name: "allocation quota differs",
			mutate: func(ws *stubInitWorkspace) {
				ws.alloc.Quota = workspace.Quota{Bytes: quota.Bytes * 2, Inodes: quota.Inodes}
			},
			wantErr: ErrQuotaUnverified,
			want:    "allocation carries quota",
		},
		{
			name: "allocation for another sandbox",
			mutate: func(ws *stubInitWorkspace) {
				ws.alloc.SandboxID = "sbx-other"
			},
			wantErr: ErrQuotaUnverified,
			want:    "allocation belongs to",
		},
		{
			name: "provision error",
			mutate: func(ws *stubInitWorkspace) {
				ws.provisionErr = errors.New("volume read-only")
			},
			wantErr: nil,
			want:    "volume read-only",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			path := filepath.Join(base, healthyInitJob().SandboxID)
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			ws := &stubInitWorkspace{
				alloc: workspace.Allocation{SandboxID: healthyInitJob().SandboxID, Path: path, ProjectID: 10000, Quota: quota},
				usage: workspace.Usage{SandboxID: healthyInitJob().SandboxID, Inodes: 1, Quota: quota},
			}
			tc.mutate(ws)
			runner, source := newStubInitNode(t, ws, reports, os.Getuid(), os.Getgid())

			result, _, err := runner.RunOnce(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("RunOnce error = %v, want mention of %q", err, tc.want)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("RunOnce error = %v, want %v", err, tc.wantErr)
			}
			if result.Succeeded() || result.Outcome != InitFailed || !result.Reported {
				t.Fatalf("result = %+v, want reported failure", result)
			}
			if len(source.completions) != 1 || source.completions[0].outcome != InitFailed {
				t.Fatalf("completions = %+v", source.completions)
			}
		})
	}
}

func TestInitRunnerRejectsInvalidJobs(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*InitJob)
	}{
		{"worker mismatch", func(j *InitJob) { j.WorkerID = "worker-02" }},
		{"missing worker", func(j *InitJob) { j.WorkerID = "" }},
		{"missing project", func(j *InitJob) { j.ProjectID = "" }},
		{"missing sandbox", func(j *InitJob) { j.SandboxID = "" }},
		{"missing operation", func(j *InitJob) { j.OperationID = "" }},
		{"whitespace in identifier", func(j *InitJob) { j.ProjectID = "proj 01" }},
		{"unclaimed attempt", func(j *InitJob) { j.AttemptVersion = 0 }},
		{"negative attempt", func(j *InitJob) { j.AttemptVersion = -1 }},
		{"zero byte limit", func(j *InitJob) { j.WorkspaceBytes = 0 }},
		{"negative byte limit", func(j *InitJob) { j.WorkspaceBytes = -1 }},
		{"negative inode limit", func(j *InitJob) { j.WorkspaceInodes = -1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job := healthyInitJob()
			tc.mutate(&job)
			node := newInitTestNode(t, job)

			result, executed, err := node.runner.RunOnce(context.Background())
			if !errors.Is(err, ErrInvalidInitJob) {
				t.Fatalf("RunOnce error = %v, want ErrInvalidInitJob", err)
			}
			if !executed || result.Err == nil || result.Reported || result.Outcome != "" {
				t.Fatalf("result = %+v, want an unreported invalid job", result)
			}
			if len(node.quota.calls) != 0 || len(node.source.completions) != 0 || node.reports.calls != 0 {
				t.Fatalf("invalid job reached the volume or the control plane: calls=%v completions=%v reports=%d",
					node.quota.calls, node.source.completions, node.reports.calls)
			}
		})
	}
}

func TestInitRunnerReturnsNoJobWhenQueueIsEmpty(t *testing.T) {
	node := newInitTestNode(t)
	result, executed, err := node.runner.RunOnce(context.Background())
	if err != nil || executed || result != (InitResult{}) {
		t.Fatalf("RunOnce = %+v executed=%v err=%v, want nothing to do", result, executed, err)
	}
	if node.source.claimCalls != 1 || len(node.quota.calls) != 0 || len(node.source.completions) != 0 {
		t.Fatalf("empty queue touched work: claims=%d calls=%v completions=%v", node.source.claimCalls, node.quota.calls, node.source.completions)
	}
}

func TestInitRunnerPropagatesClaimFailure(t *testing.T) {
	node := newInitTestNode(t)
	claimErr := errors.New("database unreachable")
	node.source.claimErr = claimErr
	result, executed, err := node.runner.RunOnce(context.Background())
	if !errors.Is(err, claimErr) || executed || result.Outcome != "" {
		t.Fatalf("RunOnce = %+v executed=%v err=%v", result, executed, err)
	}
}

// TestInitRunnerRetriesSameSandboxReusingTheProject covers a job executed
// again: the workspace package treats re-provisioning as the resume path, so
// the directory, project ID and limits stay the same and the job succeeds.
func TestInitRunnerRetriesSameSandboxReusingTheProject(t *testing.T) {
	first := healthyInitJob()
	second := healthyInitJob()
	second.AttemptVersion = 2
	node := newInitTestNode(t, first, second)

	firstResult, executed, err := node.runner.RunOnce(context.Background())
	if err != nil || !executed || !firstResult.Succeeded() {
		t.Fatalf("first RunOnce: %+v executed=%v err=%v", firstResult, executed, err)
	}
	secondResult, executed, err := node.runner.RunOnce(context.Background())
	if err != nil || !executed || !secondResult.Succeeded() {
		t.Fatalf("second RunOnce: %+v executed=%v err=%v", secondResult, executed, err)
	}
	if secondResult.Allocation.ProjectID != firstResult.Allocation.ProjectID {
		t.Fatalf("retry used project %d, first used %d", secondResult.Allocation.ProjectID, firstResult.Allocation.ProjectID)
	}
	if len(node.quota.calls) != 4 {
		t.Fatalf("volume calls = %v, want two provision calls", node.quota.calls)
	}
	if len(node.source.completions) != 2 || node.source.completions[1].job.AttemptVersion != 2 {
		t.Fatalf("completions = %+v", node.source.completions)
	}
}

// TestInitRunnerDoesNotFailTheSandboxWhenShuttingDown: a cancellation during
// provisioning is not proof the workspace is unusable. The runner leaves the
// attempt unreported so the control plane's lease rules decide, instead of
// marking a healthy sandbox failed.
func TestInitRunnerDoesNotFailTheSandboxWhenShuttingDown(t *testing.T) {
	node := newInitTestNode(t, healthyInitJob())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	node.quota.assignHook = func(context.Context, string, uint32) error {
		cancel()
		return context.Canceled
	}

	result, executed, err := node.runner.RunOnce(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce error = %v, want context.Canceled", err)
	}
	if !executed || result.Reported || result.Outcome != "" || len(node.source.completions) != 0 {
		t.Fatalf("result = %+v completions = %+v, want nothing reported", result, node.source.completions)
	}
}

func TestInitRunnerReportsFailureWhenCompletionIsRejected(t *testing.T) {
	node := newInitTestNode(t, healthyInitJob())
	rejected := errors.New("operation lease conflict")
	node.source.completeErr = rejected

	result, executed, err := node.runner.RunOnce(context.Background())
	if !errors.Is(err, rejected) {
		t.Fatalf("RunOnce error = %v, want the rejection", err)
	}
	if !executed || result.Reported || !errors.Is(result.ReportErr, rejected) {
		t.Fatalf("result = %+v, want unreported result with ReportErr", result)
	}
	if result.Succeeded() {
		t.Fatalf("a rejected report must not count as success")
	}
}

func TestNewInitRunnerValidatesOptions(t *testing.T) {
	source := &recordingInitSource{}
	ws := &stubInitWorkspace{}
	reports := &recordingQuotaReports{}
	valid := InitRunnerOptions{Source: source, Workspace: ws, Quota: reports, WorkerID: "worker-01"}

	if _, err := NewInitRunner(valid); err != nil {
		t.Fatalf("valid options rejected: %v", err)
	}
	runner, err := NewInitRunner(valid)
	if err != nil {
		t.Fatal(err)
	}
	if runner.leaseDuration != time.Minute || runner.owner != workspace.DefaultOwner || runner.group != workspace.DefaultGroup {
		t.Fatalf("defaults = lease %s owner %d group %d", runner.leaseDuration, runner.owner, runner.group)
	}

	cases := []struct {
		name   string
		mutate func(*InitRunnerOptions)
	}{
		{"nil source", func(o *InitRunnerOptions) { o.Source = nil }},
		{"nil workspace", func(o *InitRunnerOptions) { o.Workspace = nil }},
		{"nil report reader", func(o *InitRunnerOptions) { o.Quota = nil }},
		{"empty worker id", func(o *InitRunnerOptions) { o.WorkerID = "" }},
		{"invalid worker id", func(o *InitRunnerOptions) { o.WorkerID = "worker/01" }},
		{"negative lease", func(o *InitRunnerOptions) { o.LeaseDuration = -time.Second }},
		{"negative owner", func(o *InitRunnerOptions) { o.Owner = -1 }},
		{"negative group", func(o *InitRunnerOptions) { o.Group = -1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := valid
			tc.mutate(&opts)
			if _, err := NewInitRunner(opts); err == nil {
				t.Fatalf("NewInitRunner accepted %s", tc.name)
			}
		})
	}
}
