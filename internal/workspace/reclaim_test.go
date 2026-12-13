package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeContainers answers the exit question from scripted state. The real probe
// is the worker's, because only it knows which containers belong to a sandbox.
type fakeContainers struct {
	running bool
	err     error
	asked   []string
}

func (f *fakeContainers) Running(_ context.Context, sandboxID string) (bool, error) {
	f.asked = append(f.asked, sandboxID)
	return f.running, f.err
}

// fakeMounts answers the mount question from scripted state.
type fakeMounts struct {
	refs  []MountRef
	err   error
	asked []string
}

func (f *fakeMounts) References(path string) ([]MountRef, error) {
	f.asked = append(f.asked, path)
	return f.refs, f.err
}

// fakeReleaser records the projects whose limits were cleared.
type fakeReleaser struct {
	calls        []uint32
	err          error
	afterFailure error
}

func (f *fakeReleaser) ClearLimits(_ context.Context, projectID uint32) error {
	f.calls = append(f.calls, projectID)
	if f.err != nil {
		err := f.err
		f.err = f.afterFailure
		return err
	}
	return nil
}

// reclaimFixture is a provisioned sandbox with its probes.
type reclaimFixture struct {
	provisioner *Provisioner
	reclaimer   *Reclaimer
	containers  *fakeContainers
	mounts      *fakeMounts
	releaser    *fakeReleaser
	allocation  Allocation
}

func newReclaimFixture(t *testing.T) reclaimFixture {
	t.Helper()
	p, _ := testProvisioner(t, &fakeRunner{})
	alloc, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	containers := &fakeContainers{}
	mounts := &fakeMounts{}
	releaser := &fakeReleaser{}
	r, err := NewReclaimer(p, containers, mounts, releaser)
	if err != nil {
		t.Fatalf("NewReclaimer: %v", err)
	}
	return reclaimFixture{
		provisioner: p,
		reclaimer:   r,
		containers:  containers,
		mounts:      mounts,
		releaser:    releaser,
		allocation:  alloc,
	}
}

// requireIntact asserts that a refused reclaim changed nothing.
func (f reclaimFixture) requireIntact(t *testing.T) {
	t.Helper()
	info, err := os.Stat(f.allocation.Path)
	if err != nil {
		t.Fatalf("the refused reclaim removed the workspace: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("the workspace is no longer a directory")
	}
	if _, err := f.provisioner.Lookup(f.allocation.SandboxID); err != nil {
		t.Fatalf("the refused reclaim dropped the allocation: %v", err)
	}
	if len(f.releaser.calls) != 0 {
		t.Fatalf("the refused reclaim released project %v", f.releaser.calls)
	}
}

func TestReclaimWaitsForAConfirmedContainerExit(t *testing.T) {
	f := newReclaimFixture(t)
	f.containers.running = true

	_, err := f.reclaimer.Reclaim(context.Background(), "sbx-1")
	if !errors.Is(err, ErrContainerRunning) {
		t.Fatalf("Reclaim with a live container = %v, want ErrContainerRunning", err)
	}
	f.requireIntact(t)
	// The exit is the first question, and a live container stops the sequence
	// before the mount table is even consulted.
	if len(f.mounts.asked) != 0 {
		t.Fatalf("the reclaim read the mount table after refusing on the container: %v", f.mounts.asked)
	}
}

func TestReclaimWaitsForTheMountToBeReleased(t *testing.T) {
	f := newReclaimFixture(t)
	f.mounts.refs = []MountRef{{MountPoint: "/tmp/staging", Root: f.allocation.Path}}

	_, err := f.reclaimer.Reclaim(context.Background(), "sbx-1")
	if !errors.Is(err, ErrStillMounted) {
		t.Fatalf("Reclaim of a mounted workspace = %v, want ErrStillMounted", err)
	}
	if !strings.Contains(err.Error(), "/tmp/staging") {
		t.Fatalf("the refusal does not name the mount that blocks it: %v", err)
	}
	f.requireIntact(t)
}

func TestReclaimRefusesWhenAProbeCannotAnswer(t *testing.T) {
	f := newReclaimFixture(t)
	f.containers.err = errors.New("docker is unreachable")
	if _, err := f.reclaimer.Reclaim(context.Background(), "sbx-1"); err == nil {
		t.Fatal("Reclaim proceeded without knowing whether a container was running")
	} else if !strings.Contains(err.Error(), "cannot confirm") {
		t.Fatalf("the refusal reads %v", err)
	}
	f.requireIntact(t)

	other := newReclaimFixture(t)
	other.mounts.err = errors.New("cannot read /proc/self/mountinfo")
	if _, err := other.reclaimer.Reclaim(context.Background(), "sbx-1"); err == nil {
		t.Fatal("Reclaim proceeded without reading the mount table")
	}
	other.requireIntact(t)
}

func TestReclaimRemovesTheDirectoryThenReleasesTheQuota(t *testing.T) {
	f := newReclaimFixture(t)
	payload := filepath.Join(f.allocation.Path, "out.bin")
	if err := os.WriteFile(payload, make([]byte, 64<<10), 0o600); err != nil {
		t.Fatalf("cannot write into the workspace: %v", err)
	}

	result, err := f.reclaimer.Reclaim(context.Background(), "sbx-1")
	if err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	if !result.DirectoryRemoved || !result.LimitsCleared || !result.RecordRemoved {
		t.Fatalf("the reclaim reported %+v, want every step done", result)
	}
	if result.Freed.Bytes <= 0 || result.Freed.Inodes < 2 {
		t.Fatalf("the reclaim measured %v of a workspace holding a file", result.Freed)
	}
	if _, err := os.Stat(f.allocation.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the workspace directory still exists: %v", err)
	}
	if len(f.releaser.calls) != 1 || f.releaser.calls[0] != f.allocation.ProjectID {
		t.Fatalf("the reclaim released %v, want project %d", f.releaser.calls, f.allocation.ProjectID)
	}
	if _, err := f.provisioner.Lookup("sbx-1"); !errors.Is(err, ErrUnprovisioned) {
		t.Fatalf("the allocation survived the reclaim: %v", err)
	}
	// The limit is released only after the files are gone: clearing it first
	// would let a write into a directory that is about to vanish run unbounded.
	if _, err := f.provisioner.Usage("sbx-1"); !errors.Is(err, ErrUnprovisioned) {
		t.Fatalf("Usage after the reclaim = %v, want ErrUnprovisioned", err)
	}
}

func TestReclaimKeepsTheAllocationWhenTheQuotaCannotBeReleased(t *testing.T) {
	f := newReclaimFixture(t)
	f.releaser.err = errors.New("xfs_quota: device timed out")
	f.releaser.afterFailure = nil

	result, err := f.reclaimer.Reclaim(context.Background(), "sbx-1")
	if err == nil {
		t.Fatal("Reclaim ignored a failed quota release")
	}
	if !strings.Contains(err.Error(), "still holds its limits") {
		t.Fatalf("the failure reads %v", err)
	}
	if result.LimitsCleared || result.RecordRemoved {
		t.Fatalf("the failed reclaim reported %+v, want the quota step as not done", result)
	}
	if _, lookupErr := f.provisioner.Lookup("sbx-1"); lookupErr != nil {
		t.Fatalf("the failed reclaim dropped the record, leaving nothing to retry from: %v", lookupErr)
	}

	// The retry resumes from the state the failure left: the directory is
	// already gone, which is not an error, and the remaining steps run.
	again, err := f.reclaimer.Reclaim(context.Background(), "sbx-1")
	if err != nil {
		t.Fatalf("Reclaim retry: %v", err)
	}
	if again.DirectoryRemoved {
		t.Fatal("the retry claims it removed a directory that was already gone")
	}
	if !again.LimitsCleared || !again.RecordRemoved {
		t.Fatalf("the retry reported %+v, want the remaining steps done", again)
	}
}

func TestReclaimResumesWhenTheDirectoryIsAlreadyGone(t *testing.T) {
	f := newReclaimFixture(t)
	if err := os.RemoveAll(f.allocation.Path); err != nil {
		t.Fatalf("cannot remove the workspace: %v", err)
	}

	result, err := f.reclaimer.Reclaim(context.Background(), "sbx-1")
	if err != nil {
		t.Fatalf("Reclaim of a missing directory: %v", err)
	}
	if result.DirectoryRemoved {
		t.Fatal("the reclaim claims it removed a missing directory")
	}
	if !result.LimitsCleared || !result.RecordRemoved {
		t.Fatalf("the reclaim reported %+v, want the quota and the record released", result)
	}
}

func TestReclaimRefusesAnAllocationItCannotTrust(t *testing.T) {
	f := newReclaimFixture(t)

	// A ledger entry that points outside the volume must never be used as the
	// path to delete.
	f.provisioner.mu.Lock()
	entry := f.provisioner.ledger.doc.Projects["sbx-1"]
	entry.Path = "/tmp/not-a-workspace"
	f.provisioner.ledger.doc.Projects["sbx-1"] = entry
	f.provisioner.mu.Unlock()

	if _, err := f.reclaimer.Reclaim(context.Background(), "sbx-1"); err == nil {
		t.Fatal("the reclaim acted on a recorded path outside the volume")
	} else if !strings.Contains(err.Error(), "this node holds") {
		t.Fatalf("the refusal reads %v", err)
	}
	if _, err := os.Stat(f.allocation.Path); err != nil {
		t.Fatalf("the refused reclaim removed the real workspace: %v", err)
	}

	other := newReclaimFixture(t)
	if _, err := other.reclaimer.Reclaim(context.Background(), "never-asked"); !errors.Is(err, ErrUnprovisioned) {
		t.Fatalf("Reclaim of an unknown sandbox = %v, want ErrUnprovisioned", err)
	}
	if _, err := other.reclaimer.Reclaim(context.Background(), "a/b"); err == nil {
		t.Fatal("Reclaim accepted a path separator in the sandbox id")
	}
}

func TestNewReclaimerRequiresItsProbes(t *testing.T) {
	p, _ := testProvisioner(t, &fakeRunner{})
	cases := []struct {
		name        string
		provisioner *Provisioner
		containers  ContainerProbe
		mounts      MountProbe
		releaser    QuotaReleaser
		want        string
	}{
		{name: "no provisioner", containers: &fakeContainers{}, mounts: &fakeMounts{}, releaser: &fakeReleaser{}, want: "a provisioner is required"},
		{name: "no container probe", provisioner: p, mounts: &fakeMounts{}, releaser: &fakeReleaser{}, want: "a container probe is required"},
		{name: "no mount probe", provisioner: p, containers: &fakeContainers{}, releaser: &fakeReleaser{}, want: "a mount probe is required"},
		{name: "no releaser", provisioner: p, containers: &fakeContainers{}, mounts: &fakeMounts{}, want: "a quota releaser is required"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewReclaimer(tc.provisioner, tc.containers, tc.mounts, tc.releaser)
			if err == nil {
				t.Fatal("the reclaimer was built without one of its probes")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}
