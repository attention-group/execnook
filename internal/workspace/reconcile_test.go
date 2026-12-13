package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The small filesystem helpers keep the tests readable: each one is a single
// call whose failure message already says which fixture step broke.
func mkdir(root, name string) error {
	return os.Mkdir(filepath.Join(root, name), 0o700)
}

func removeDir(root, name string) error {
	return os.RemoveAll(filepath.Join(root, name))
}

func writeFile(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o600)
}

func statPath(path string) (os.FileInfo, error) {
	return os.Lstat(path)
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// sampleReport is the shape xfs_quota prints for `report -p -b -i`: the volume's
// own project, two managed projects, an operator's named probe, and a row with a
// grace period so the warning columns are exercised.
const sampleReport = `Project quota on /srv/execnook-workspaces (xfs)
                        Blocks                            Inodes
Project ID       Used   Soft   Hard Warn/Grace     Used   Soft   Hard Warn/Grace
---------- --------------------------------- ------------------------------
#0                 512      0      0 00 [------]      3      0      0 00 [------]
#10000               0      0 2097152 00 [------]      1      0  20000 00 [------]
exn-t1              10      0  51200 00 [------]     99      0      0 00 [------]
#10001              4      0      0 00 [7 days]      2      0      0 00 [------]
`

func TestParseProjectReportReadsBothHalvesOfTheTable(t *testing.T) {
	reports, err := parseProjectReport(sampleReport)
	if err != nil {
		t.Fatalf("parseProjectReport: %v", err)
	}
	if len(reports) != 4 {
		t.Fatalf("parsed %d rows, want 4: %+v", len(reports), reports)
	}

	volume := reports[0]
	if volume.ID != 0 || volume.Blocks != 512 || volume.Inodes != 3 || volume.HasLimits() {
		t.Fatalf("volume project parsed as %+v, want id 0 with 512 blocks and no limits", volume)
	}
	if volume.Managed() {
		t.Fatal("the volume's own project was read as a managed one")
	}

	managed := reports[1]
	if managed.ID != 10000 {
		t.Fatalf("managed project parsed with id %d, want 10000", managed.ID)
	}
	// The block and inode halves have to be read separately: they are separated
	// by the warning and grace columns, and reading the first six numbers in a
	// row would put the grace count ("00") where the inode usage belongs.
	if managed.Blocks != 0 || managed.Inodes != 1 {
		t.Fatalf("managed project usage = %d blocks / %d inodes, want 0 / 1", managed.Blocks, managed.Inodes)
	}
	if managed.HardBlocks != 2097152 || managed.HardInodes != 20000 {
		t.Fatalf("managed project limits = %d / %d, want 2097152 / 20000", managed.HardBlocks, managed.HardInodes)
	}
	if !managed.InodesReported {
		t.Fatal("the inode columns were not marked as reported")
	}

	probe := reports[2]
	if probe.Name != "exn-t1" || probe.ID != 0 {
		t.Fatalf("named project parsed as %+v, want a name and no id", probe)
	}
	if probe.Blocks != 10 || probe.Inodes != 99 || probe.HardBlocks != 51200 {
		t.Fatalf("named project parsed as %+v, want 10 blocks, 99 inodes and a 51200 block limit", probe)
	}

	graced := reports[3]
	if graced.ID != 10001 || graced.Blocks != 4 || graced.Inodes != 2 {
		t.Fatalf("row with a grace period parsed as %+v, want id 10001 with 4 blocks / 2 inodes", graced)
	}
	if graced.HasLimits() {
		t.Fatal("a row with no hard limits was read as limited")
	}
}

func TestParseProjectReportRejectsAnUnreadableRow(t *testing.T) {
	// A project the parser cannot read must not be dropped: dropping it would
	// hide the very limit the reconciler is looking for.
	broken := `Project quota on /srv (xfs)
---------- --------- ---------
#10000              x       0       0 00 [------]      1      0  20000 00 [------]
`
	if _, err := parseProjectReport(broken); err == nil {
		t.Fatal("an unreadable row parsed without an error")
	}
}

func TestParseProjectReportAcceptsAnEmptyVolume(t *testing.T) {
	reports, err := parseProjectReport("")
	if err != nil {
		t.Fatalf("parseProjectReport of empty output: %v", err)
	}
	if len(reports) != 0 {
		t.Fatalf("empty output produced %d rows", len(reports))
	}
}

func TestParseProjectReportRequiresATable(t *testing.T) {
	// Output that is neither a table nor empty is a broken command, and reading
	// it as "no projects" would report a clean volume for a failed call.
	if _, err := parseProjectReport("xfs_quota: cannot stat /srv/missing\n"); err == nil {
		t.Fatal("output without a table parsed without an error")
	}
}

// fakeProjects answers the report question from scripted rows.
type fakeProjects struct {
	reports []ProjectReport
	err     error
	calls   int
}

func (f *fakeProjects) Projects(_ context.Context) ([]ProjectReport, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return f.reports, nil
}

// reconcileFixture is a node with a ledger, a volume and a scripted report.
type reconcileFixture struct {
	provisioner *Provisioner
	reclaimer   *Reclaimer
	containers  *fakeContainers
	mounts      *fakeMounts
	releaser    *fakeReleaser
	projects    *fakeProjects
	reconciler  *Reconciler
	root        string
}

func newReconcileFixture(t *testing.T) reconcileFixture {
	t.Helper()
	p, root := testProvisioner(t, &fakeRunner{})
	containers := &fakeContainers{}
	mounts := &fakeMounts{}
	releaser := &fakeReleaser{}
	reclaimer, err := NewReclaimer(p, containers, mounts, releaser)
	if err != nil {
		t.Fatalf("NewReclaimer: %v", err)
	}
	projects := &fakeProjects{}
	reconciler, err := NewReconciler(p, reclaimer, projects)
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	return reconcileFixture{
		provisioner: p,
		reclaimer:   reclaimer,
		containers:  containers,
		mounts:      mounts,
		releaser:    releaser,
		projects:    projects,
		reconciler:  reconciler,
		root:        root,
	}
}

// kindsOf renders the plan as "kind:name" lines for assertions.
func kindsOf(plan Plan) []string {
	lines := make([]string, 0, len(plan.Findings))
	for _, finding := range plan.Findings {
		name := finding.SandboxID
		if name == "" {
			name = "#" + itoa(finding.ProjectID)
		}
		if finding.Report.Name != "" {
			name = finding.Report.Name
		}
		lines = append(lines, string(finding.Kind)+":"+name)
	}
	return lines
}

// itoa keeps the assertion helper free of a second formatting dependency.
func itoa(value uint32) string {
	if value == 0 {
		return "0"
	}
	digits := make([]byte, 0, 10)
	for value > 0 {
		digits = append([]byte{byte('0' + value%10)}, digits...)
		value /= 10
	}
	return string(digits)
}

func TestInspectClassifiesTheFourDisagreements(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()

	healthy, err := f.provisioner.Provision(ctx, testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision sbx-1: %v", err)
	}
	orphaned, err := f.provisioner.Provision(ctx, testSpec("sbx-2"))
	if err != nil {
		t.Fatalf("Provision sbx-2: %v", err)
	}
	if err := removeDir(f.root, "sbx-2"); err != nil {
		t.Fatalf("remove the directory of sbx-2: %v", err)
	}
	if err := mkdir(f.root, "sbx-3"); err != nil {
		t.Fatalf("create the untracked directory: %v", err)
	}

	f.projects.reports = []ProjectReport{
		// The volume's own project, always present and never a workspace.
		{ID: 0, Blocks: 512, Inodes: 3, InodesReported: true},
		// The healthy allocation: claimed by the ledger, so not a finding.
		{ID: healthy.ProjectID, HardBlocks: 2048, HardInodes: 100, InodesReported: true},
		// A managed project nothing accounts to: phantom limits.
		{ID: 10005, HardBlocks: 4096, HardInodes: 200, InodesReported: true},
		// A managed project that still holds files: something uses it.
		{ID: 10006, Blocks: 8, Inodes: 2, HardBlocks: 4096, HardInodes: 200, InodesReported: true},
		// An operator's manual probe.
		{Name: "exn-t1", Blocks: 10, Inodes: 99, HardBlocks: 51200, InodesReported: true},
	}

	plan, err := f.reconciler.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	want := []string{
		"foreign-project:exn-t1",
		"orphaned-record:sbx-2",
		"stale-limits:#10005",
		"unowned-usage:#10006",
		"untracked-directory:sbx-3",
	}
	got := kindsOf(plan)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("plan = %v, want %v", got, want)
	}
	if plan.Healthy != 1 {
		t.Fatalf("healthy allocations = %d, want 1", plan.Healthy)
	}
	// The orphaned record still names the project whose limits the teardown has
	// to release, and the volume's report says what it held.
	orphan := plan.Findings[1]
	if orphan.ProjectID != orphaned.ProjectID {
		t.Fatalf("orphaned record is attributed to project %d, want %d", orphan.ProjectID, orphaned.ProjectID)
	}
	if orphan.Path != filepath.Join(f.root, "sbx-2") {
		t.Fatalf("orphaned record points at %q, want the path rebuilt from the volume", orphan.Path)
	}
}

func TestRecoverFinishesAnOrphanedRecord(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()

	allocation, err := f.provisioner.Provision(ctx, testSpec("sbx-2"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if err := removeDir(f.root, "sbx-2"); err != nil {
		t.Fatalf("remove the workspace directory: %v", err)
	}
	f.projects.reports = []ProjectReport{
		{ID: allocation.ProjectID, HardBlocks: 2048, HardInodes: 100, Blocks: 0, Inodes: 0, InodesReported: true},
	}

	result, err := f.reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if !result.Complete() {
		t.Fatalf("pass left failures: %+v", result.Outcomes)
	}
	if result.Reclaimed() != 1 {
		t.Fatalf("reclaimed %d workspaces, want 1: %+v", result.Reclaimed(), result.Outcomes)
	}
	// The project's limits are released even though the directory was already
	// gone, which is the whole point: without it the ID keeps a limit forever.
	if len(f.releaser.calls) != 1 || f.releaser.calls[0] != allocation.ProjectID {
		t.Fatalf("cleared limits of %v, want just project %d", f.releaser.calls, allocation.ProjectID)
	}
	if _, err := f.provisioner.Lookup("sbx-2"); !errors.Is(err, ErrUnprovisioned) {
		t.Fatalf("the record survived the pass: %v", err)
	}

	// A second pass has nothing left to do, which is what makes a restart safe.
	// XFS drops the entry of a project with no files and no limits, so the
	// volume's report no longer lists the reclaimed project.
	f.projects.reports = nil
	again, err := f.reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("second Recover: %v", err)
	}
	if len(again.Plan.Actionable()) != 0 {
		t.Fatalf("second pass still has work: %v", kindsOf(again.Plan))
	}
	if len(f.releaser.calls) != 1 {
		t.Fatalf("second pass cleared more limits: %v", f.releaser.calls)
	}
}

func TestRecoverClearsOnlyUnownedLimits(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()

	allocation, err := f.provisioner.Provision(ctx, testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	f.projects.reports = []ProjectReport{
		{ID: allocation.ProjectID, HardBlocks: 2048, HardInodes: 100, InodesReported: true},
		{ID: 10005, HardBlocks: 4096, HardInodes: 200, InodesReported: true},
		{ID: 10006, Blocks: 8, Inodes: 2, HardBlocks: 4096, HardInodes: 200, InodesReported: true},
		{Name: "exn-t1", Blocks: 10, Inodes: 99, HardBlocks: 51200, InodesReported: true},
	}

	result, err := f.reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	// A claimed project keeps its limits, a project with files keeps its limits,
	// and an operator's probe is never touched. Only the phantom is released.
	if len(f.releaser.calls) != 1 || f.releaser.calls[0] != 10005 {
		t.Fatalf("cleared limits of %v, want just project 10005", f.releaser.calls)
	}
	if result.LimitsCleared() != 1 {
		t.Fatalf("cleared %d limit sets, want 1", result.LimitsCleared())
	}
	for _, outcome := range result.Outcomes {
		switch outcome.Finding.Kind {
		case FindingForeignProject, FindingUnownedUsage:
			if !outcome.Skipped || outcome.Done {
				t.Fatalf("%s was acted on: %+v", outcome.Finding.Kind, outcome)
			}
		}
	}
}

func TestRecoverQuarantinesAnUntrackedDirectory(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()

	if err := mkdir(f.root, "sbx-3"); err != nil {
		t.Fatalf("create the untracked directory: %v", err)
	}
	original := f.root + "/sbx-3"

	result, err := f.reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Quarantined() != 1 {
		t.Fatalf("quarantined %d directories, want 1: %+v", result.Quarantined(), result.Outcomes)
	}
	if _, err := statPath(original); err == nil {
		t.Fatal("the untracked directory is still a workspace name")
	}
	moved := result.Outcomes[0].MovedTo
	if !strings.HasPrefix(moved, f.root+"/"+quarantineDirName+"/sbx-3-") {
		t.Fatalf("directory moved to %q, want a stamped name under the quarantine", moved)
	}
	if _, err := statPath(moved); err != nil {
		t.Fatalf("the quarantined directory is not there: %v", err)
	}

	// The quarantine itself must never be read as a workspace on the next pass.
	next, err := f.reconciler.Inspect(ctx)
	if err != nil {
		t.Fatalf("second Inspect: %v", err)
	}
	if len(next.Actionable()) != 0 {
		t.Fatalf("second pass still has work: %v", kindsOf(next))
	}
	if !contains(next.Ignored, quarantineDirName) {
		t.Fatalf("the quarantine is not ignored by the next pass: %v", next.Ignored)
	}
}

func TestRecoverRefusesToQuarantineALiveDirectory(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()

	if err := mkdir(f.root, "sbx-3"); err != nil {
		t.Fatalf("create the untracked directory: %v", err)
	}

	// A container that may still write: moving the directory would hide it from
	// its own container and leave the writes in a directory nothing tracks.
	f.containers.running = true
	result, err := f.reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Failed() != 1 || !errors.Is(result.Outcomes[0].Err, ErrContainerRunning) {
		t.Fatalf("pass = %+v, want a refusal for a running container", result.Outcomes)
	}
	if _, err := statPath(f.root + "/sbx-3"); err != nil {
		t.Fatalf("the directory was moved under a live container: %v", err)
	}

	// A mount that still references it is the same refusal.
	f.containers.running = false
	f.mounts.refs = []MountRef{{MountPoint: f.root + "/sbx-3", Root: "/"}}
	result, err = f.reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Failed() != 1 || !errors.Is(result.Outcomes[0].Err, ErrStillMounted) {
		t.Fatalf("pass = %+v, want a refusal for a mount", result.Outcomes)
	}

	// Once both are gone the same pass completes, so the refusal is retryable
	// and not a dead end.
	f.mounts.refs = nil
	result, err = f.reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover after the refusals: %v", err)
	}
	if result.Quarantined() != 1 {
		t.Fatalf("retry quarantined %d directories, want 1: %+v", result.Quarantined(), result.Outcomes)
	}
}

func TestInspectRefusesToReclaimADuplicatedProject(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()

	first, err := f.provisioner.Provision(ctx, testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision sbx-1: %v", err)
	}
	if _, err := f.provisioner.Provision(ctx, testSpec("sbx-2")); err != nil {
		t.Fatalf("Provision sbx-2: %v", err)
	}
	// A rewritten ledger that gives two sandboxes one project: clearing the
	// project for either would release the other's limits too.
	entry, ok := f.provisioner.ledger.lookup("sbx-2")
	if !ok {
		t.Fatal("sbx-2 has no record")
	}
	entry.ProjectID = first.ProjectID
	if err := f.provisioner.ledger.commit("sbx-2", entry); err != nil {
		t.Fatalf("rewrite the record: %v", err)
	}
	if err := removeDir(f.root, "sbx-2"); err != nil {
		t.Fatalf("remove the directory of sbx-2: %v", err)
	}

	result, err := f.reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(f.releaser.calls) != 0 {
		t.Fatalf("cleared limits of %v for a duplicated project", f.releaser.calls)
	}
	duplicates := 0
	for _, outcome := range result.Outcomes {
		if outcome.Finding.Kind == FindingDuplicateProject {
			duplicates++
			if !outcome.Skipped {
				t.Fatalf("a duplicated project was acted on: %+v", outcome)
			}
		}
	}
	if duplicates != 2 {
		t.Fatalf("reported %d duplicated projects, want 2: %v", duplicates, kindsOf(result.Plan))
	}
}

func TestInspectReportsAPathThatIsNotADirectory(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()

	allocation, err := f.provisioner.Provision(ctx, testSpec("sbx-1"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if err := removeDir(f.root, "sbx-1"); err != nil {
		t.Fatalf("remove the workspace directory: %v", err)
	}
	if err := writeFile(f.root+"/sbx-1", "not a workspace\n"); err != nil {
		t.Fatalf("create the conflicting path: %v", err)
	}

	result, err := f.reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(result.Plan.Findings) != 1 || result.Plan.Findings[0].Kind != FindingConflictingPath {
		t.Fatalf("plan = %v, want one conflicting path", kindsOf(result.Plan))
	}
	if len(f.releaser.calls) != 0 {
		t.Fatalf("cleared limits of %v while the path was occupied", f.releaser.calls)
	}
	if _, err := f.provisioner.Lookup("sbx-1"); err != nil {
		t.Fatalf("the record of the conflicting path was dropped: %v", err)
	}
	if allocation.ProjectID == 0 {
		t.Fatal("the allocation has no project")
	}
}

func TestInspectFailsWhenTheReportIsUnreadable(t *testing.T) {
	f := newReconcileFixture(t)
	f.projects.err = errors.New("xfs_quota: no such volume")
	if _, err := f.reconciler.Inspect(context.Background()); err == nil {
		t.Fatal("a failed report was read as a clean volume")
	}
}

func TestNewReconcilerRejectsIncompleteWiring(t *testing.T) {
	p, _ := testProvisioner(t, &fakeRunner{})
	reclaimer, err := NewReclaimer(p, &fakeContainers{}, &fakeMounts{}, &fakeReleaser{})
	if err != nil {
		t.Fatalf("NewReclaimer: %v", err)
	}
	if _, err := NewReconciler(nil, reclaimer, &fakeProjects{}); err == nil {
		t.Fatal("a reconciler without a provisioner was accepted")
	}
	if _, err := NewReconciler(p, nil, &fakeProjects{}); err == nil {
		t.Fatal("a reconciler without a reclaimer was accepted")
	}
	if _, err := NewReconciler(p, reclaimer, nil); err == nil {
		t.Fatal("a reconciler without a reporter was accepted")
	}
	other, _ := testProvisioner(t, &fakeRunner{})
	otherReclaimer, err := NewReclaimer(other, &fakeContainers{}, &fakeMounts{}, &fakeReleaser{})
	if err != nil {
		t.Fatalf("NewReclaimer for the second provisioner: %v", err)
	}
	if _, err := NewReconciler(p, otherReclaimer, &fakeProjects{}); err == nil {
		t.Fatal("a reconciler that would read one ledger and write another was accepted")
	}
}
