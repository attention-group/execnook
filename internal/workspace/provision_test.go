package workspace

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// runnerCall is one call the provisioner made on the volume.
type runnerCall struct {
	kind      string // "assign" or "limits"
	path      string
	projectID uint32
	quota     Quota
}

// fakeRunner records what the provisioner asked the volume to do, and can fail
// a chosen step. It is the substitute for xfs_quota in the unit tests: it proves
// the order and the arguments, and the node tests prove the enforcement.
type fakeRunner struct {
	calls     []runnerCall
	assignErr error
	limitsErr error
}

func (f *fakeRunner) AssignProject(_ context.Context, path string, projectID uint32) error {
	f.calls = append(f.calls, runnerCall{kind: "assign", path: path, projectID: projectID})
	return f.assignErr
}

func (f *fakeRunner) SetHardLimits(_ context.Context, projectID uint32, quota Quota) error {
	f.calls = append(f.calls, runnerCall{kind: "limits", projectID: projectID, quota: quota})
	return f.limitsErr
}

// kinds renders the call sequence for a log line.
func (f *fakeRunner) kinds() string {
	parts := make([]string, 0, len(f.calls))
	for _, call := range f.calls {
		parts = append(parts, call.kind)
	}
	return strings.Join(parts, ",")
}

// testProvisioner returns a provisioner on two fresh directories, the volume and
// the state, and the volume path.
func testProvisioner(t *testing.T, runner QuotaRunner) (*Provisioner, string) {
	t.Helper()
	root := t.TempDir()
	state := t.TempDir()
	p, err := NewProvisioner(root, state, runner)
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	return p, root
}

// testSpec is a workspace the current user can own, which is what the unit
// tests need: only root can give a directory to the container identity.
func testSpec(sandboxID string) Spec {
	return Spec{
		SandboxID: sandboxID,
		Quota:     Quota{Bytes: 1 << 20, Inodes: 100},
		Owner:     os.Getuid(),
		Group:     os.Getgid(),
	}
}

func TestProvisionAttachesProjectThenSetsLimits(t *testing.T) {
	runner := &fakeRunner{}
	p, root := testProvisioner(t, runner)

	alloc, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}

	// The order matters: limits set on a project that is not yet attached to the
	// directory would enforce nothing, and the workspace would fill the node's
	// disk while reporting a limit.
	if got := runner.kinds(); got != "assign,limits" {
		t.Fatalf("volume calls = %s, want assign,limits", got)
	}
	wantPath := filepath.Join(root, "sbx-1")
	if runner.calls[0].path != wantPath {
		t.Fatalf("project attached to %q, want %q", runner.calls[0].path, wantPath)
	}
	if alloc.ProjectID != runner.calls[0].projectID {
		t.Fatalf("allocation uses project %d, the volume was told %d",
			alloc.ProjectID, runner.calls[0].projectID)
	}
	if alloc.ProjectID < firstProjectID {
		t.Fatalf("project id %d is below the managed range %d", alloc.ProjectID, firstProjectID)
	}
	if runner.calls[1].quota != (Quota{Bytes: 1 << 20, Inodes: 100}) {
		t.Fatalf("limits set to %v, want the requested 1 MiB / 100 inodes", runner.calls[1].quota)
	}
	if alloc.Path != wantPath {
		t.Fatalf("allocation path %q, want %q", alloc.Path, wantPath)
	}
	if alloc.CreatedAt.IsZero() {
		t.Fatal("allocation has no creation time")
	}

	info, err := os.Stat(wantPath)
	if err != nil {
		t.Fatalf("the workspace directory does not exist: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", wantPath)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		t.Fatalf("workspace mode = %#o, want 0700 (only the container identity may enter)", perm)
	}
}

func TestProvisionUsesTheTemplateQuotaWhenNoneIsStated(t *testing.T) {
	runner := &fakeRunner{}
	p, _ := testProvisioner(t, runner)

	spec := testSpec("sbx-template")
	spec.Quota = Quota{}
	alloc, err := p.Provision(context.Background(), spec)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if alloc.Quota.Bytes != DefaultBytes || alloc.Quota.Inodes != DefaultInodes {
		t.Fatalf("allocation quota = %v, want the template's limits", alloc.Quota)
	}
	if got := runner.calls[1].quota; got != (Quota{Bytes: DefaultBytes, Inodes: DefaultInodes}) {
		t.Fatalf("volume was told %v, want the template's limits", got)
	}
}

func TestProvisionIsIdempotentForTheSameSandbox(t *testing.T) {
	runner := &fakeRunner{}
	p, root := testProvisioner(t, runner)

	first, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("first Provision: %v", err)
	}
	second, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("second Provision: %v", err)
	}

	if first.ProjectID != second.ProjectID {
		t.Fatalf("re-provision moved the sandbox from project %d to %d", first.ProjectID, second.ProjectID)
	}
	if !first.CreatedAt.Equal(second.CreatedAt) {
		t.Fatalf("re-provision changed the creation time from %s to %s", first.CreatedAt, second.CreatedAt)
	}
	// The retry re-applies both steps: a create that died between attaching the
	// project and setting the limits must end up with the limits it was promised.
	if got := runner.kinds(); got != "assign,limits,assign,limits" {
		t.Fatalf("volume calls = %s, want both steps twice", got)
	}
	if runner.calls[2].path != runner.calls[0].path || runner.calls[2].projectID != runner.calls[0].projectID {
		t.Fatalf("re-provision re-attached %+v, want the original %+v", runner.calls[2], runner.calls[0])
	}

	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("volume holds %d entries after two provisions of one sandbox, want 1", len(entries))
	}
}

func TestProvisionKeepsTheProjectAcrossARestart(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()

	first, err := NewProvisioner(root, state, &fakeRunner{})
	if err != nil {
		t.Fatalf("NewProvisioner: %v", err)
	}
	alloc, err := first.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}

	// A new worker process opens the same volume and state directory.
	restarted := &fakeRunner{}
	second, err := NewProvisioner(root, state, restarted)
	if err != nil {
		t.Fatalf("NewProvisioner after restart: %v", err)
	}
	again, err := second.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision after restart: %v", err)
	}
	if again.ProjectID != alloc.ProjectID {
		t.Fatalf("restart gave the sandbox project %d instead of %d", again.ProjectID, alloc.ProjectID)
	}
	if !again.CreatedAt.Equal(alloc.CreatedAt) {
		t.Fatalf("restart changed the creation time from %s to %s", alloc.CreatedAt, again.CreatedAt)
	}

	// A different sandbox must not land on the same project, which is what a
	// counter that was not made durable would do.
	other, err := second.Provision(context.Background(), testSpec("sbx-2"))
	if err != nil {
		t.Fatalf("Provision of a second sandbox: %v", err)
	}
	if other.ProjectID == again.ProjectID {
		t.Fatalf("two sandboxes share project %d", other.ProjectID)
	}
	if other.ProjectID != again.ProjectID+1 {
		t.Fatalf("project ids %d and %d are not consecutive", again.ProjectID, other.ProjectID)
	}
}

func TestProvisionAppliesAndRecordsAChangedQuota(t *testing.T) {
	runner := &fakeRunner{}
	p, _ := testProvisioner(t, runner)

	if _, err := p.Provision(context.Background(), testSpec("sbx-1")); err != nil {
		t.Fatalf("Provision: %v", err)
	}

	bigger := testSpec("sbx-1")
	bigger.Quota = Quota{Bytes: 64 << 20, Inodes: 8192}
	alloc, err := p.Provision(context.Background(), bigger)
	if err != nil {
		t.Fatalf("Provision with a larger quota: %v", err)
	}
	if alloc.Quota != bigger.Quota {
		t.Fatalf("allocation quota = %v, want the new %v", alloc.Quota, bigger.Quota)
	}
	if got := runner.calls[len(runner.calls)-1].quota; got != bigger.Quota {
		t.Fatalf("volume was told %v on the last call, want the new quota", got)
	}
	looked, err := p.Lookup("sbx-1")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if looked.Quota != bigger.Quota {
		t.Fatalf("the recorded quota is %v, want the new %v", looked.Quota, bigger.Quota)
	}
}

func TestProvisionRemovesItsOwnDirectoryWhenTheProjectCannotBeAttached(t *testing.T) {
	runner := &fakeRunner{assignErr: errors.New("volume refused the project")}
	p, root := testProvisioner(t, runner)

	_, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err == nil {
		t.Fatal("Provision reported success although the project could not be attached")
	}
	if !strings.Contains(err.Error(), "volume refused the project") {
		t.Fatalf("error %q does not carry the volume's failure", err)
	}

	entries, readErr := os.ReadDir(root)
	if readErr != nil {
		t.Fatalf("ReadDir: %v", readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("a failed provision left %d entries on the volume, want none", len(entries))
	}
	if _, lookupErr := p.Lookup("sbx-1"); !errors.Is(lookupErr, ErrUnprovisioned) {
		t.Fatalf("a failed provision was recorded: %v", lookupErr)
	}

	// The retry must work and must not reuse the burned project ID.
	runner.assignErr = nil
	retried, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("retry after a failed provision: %v", err)
	}
	if retried.ProjectID != firstProjectID+1 {
		t.Fatalf("retry used project %d, want the next unused id %d", retried.ProjectID, firstProjectID+1)
	}
}

func TestProvisionRemovesItsOwnDirectoryWhenLimitsCannotBeSet(t *testing.T) {
	runner := &fakeRunner{limitsErr: errors.New("volume refused the limit")}
	p, root := testProvisioner(t, runner)

	_, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err == nil {
		t.Fatal("Provision reported success although the limits were not set")
	}
	entries, readErr := os.ReadDir(root)
	if readErr != nil {
		t.Fatalf("ReadDir: %v", readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("a failed provision left %d entries on the volume, want none", len(entries))
	}
}

func TestProvisionNeverDeletesAnExistingWorkspaceOnFailure(t *testing.T) {
	runner := &fakeRunner{}
	p, root := testProvisioner(t, runner)

	// A workspace that already holds a previous attempt's data.
	path := filepath.Join(root, "sbx-existing")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	payload := filepath.Join(path, "keep.txt")
	if err := os.WriteFile(payload, []byte("previous attempt"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	runner.assignErr = errors.New("volume refused the project")
	if _, err := p.Provision(context.Background(), testSpec("sbx-existing")); err == nil {
		t.Fatal("Provision reported success although the project could not be attached")
	}

	content, err := os.ReadFile(payload)
	if err != nil {
		t.Fatalf("a failed provision destroyed the existing workspace: %v", err)
	}
	if string(content) != "previous attempt" {
		t.Fatalf("the existing file now holds %q", content)
	}
}

func TestProvisionRejectsAnUnusableSpecBeforeTouchingTheVolume(t *testing.T) {
	runner := &fakeRunner{}
	p, _ := testProvisioner(t, runner)

	spec := testSpec("../escape")
	if _, err := p.Provision(context.Background(), spec); err == nil {
		t.Fatal("Provision accepted a sandbox id that escapes the volume")
	}
	if len(runner.calls) != 0 {
		t.Fatalf("the volume was called %d times for an invalid spec", len(runner.calls))
	}
}

func TestUsageReportsAllocatedSpaceAndEntries(t *testing.T) {
	runner := &fakeRunner{}
	p, _ := testProvisioner(t, runner)
	alloc, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}

	chunk := make([]byte, 64<<10)
	for i, name := range []string{"a.bin", "b.bin", "c.bin"} {
		if err := os.WriteFile(filepath.Join(alloc.Path, name), chunk[:1024*(i+1)], 0o644); err != nil {
			t.Fatalf("WriteFile %s: %v", name, err)
		}
	}
	if err := os.Mkdir(filepath.Join(alloc.Path, "sub"), 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	usage, err := p.Usage("sbx-1")
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	// Five entries: the directory, three files and a subdirectory.
	if usage.Inodes != 5 {
		t.Fatalf("Usage.Inodes = %d, want 5", usage.Inodes)
	}
	if want := int64(1024 + 2048 + 3072); usage.Bytes < want {
		t.Fatalf("Usage.Bytes = %d, want at least the %d bytes written", usage.Bytes, want)
	}
	if usage.Quota != alloc.Quota {
		t.Fatalf("Usage.Quota = %v, want the allocation's %v", usage.Quota, alloc.Quota)
	}
	if usage.BytesRemaining() != alloc.Quota.Bytes-usage.Bytes {
		t.Fatalf("headroom = %d, want %d", usage.BytesRemaining(), alloc.Quota.Bytes-usage.Bytes)
	}
}

func TestUsageDistinguishesUnprovisionedFromGone(t *testing.T) {
	runner := &fakeRunner{}
	p, _ := testProvisioner(t, runner)

	if _, err := p.Usage("never-asked"); !errors.Is(err, ErrUnprovisioned) {
		t.Fatalf("Usage of an unknown sandbox = %v, want ErrUnprovisioned", err)
	}

	alloc, err := p.Provision(context.Background(), testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if err := os.RemoveAll(alloc.Path); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	_, err = p.Usage("sbx-1")
	if err == nil {
		t.Fatal("Usage reported a workspace whose directory is gone")
	}
	if errors.Is(err, ErrUnprovisioned) {
		t.Fatalf("a deleted directory was reported as never provisioned: %v", err)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("error %q does not carry the missing directory", err)
	}
}

func TestNewProvisionerRequiresSeparateVolumeAndState(t *testing.T) {
	root := t.TempDir()
	runner := &fakeRunner{}

	// State on the volume would be lost exactly when it is needed: after the
	// volume is wiped or remounted.
	_, err := NewProvisioner(root, filepath.Join(root, "state"), runner)
	if err == nil {
		t.Fatal("a state directory on the workspace volume was accepted")
	}
	if !strings.Contains(err.Error(), "must not be on the workspace volume") {
		t.Fatalf("error %q does not explain the refusal", err)
	}

	_, err = NewProvisioner(root, root, runner)
	if err == nil {
		t.Fatal("the volume was accepted as its own state directory")
	}
}

func TestNewProvisionerRejectsUnusableConfiguration(t *testing.T) {
	cases := []struct {
		name   string
		root   string
		state  string
		runner QuotaRunner
		want   string
	}{
		{name: "no runner", root: t.TempDir(), state: t.TempDir(), want: "quota runner is required"},
		{name: "relative volume", root: "relative/vol", state: t.TempDir(), runner: &fakeRunner{}, want: "must be absolute"},
		{name: "filesystem root", root: "/", state: t.TempDir(), runner: &fakeRunner{}, want: "must not be the filesystem root"},
		{name: "empty state", root: t.TempDir(), state: "", runner: &fakeRunner{}, want: "state directory is required"},
		{name: "missing volume", root: filepath.Join(t.TempDir(), "absent"), state: t.TempDir(), runner: &fakeRunner{}, want: "cannot use the volume"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewProvisioner(tc.root, tc.state, tc.runner)
			if err == nil {
				t.Fatal("the configuration was accepted")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

func TestLookupRejectsAnUnusableSandboxID(t *testing.T) {
	p, _ := testProvisioner(t, &fakeRunner{})
	if _, err := p.Lookup("a/b"); err == nil {
		t.Fatal("Lookup accepted a path separator")
	}
	if _, err := p.Usage(".."); err == nil {
		t.Fatal("Usage accepted a parent directory")
	}
}
