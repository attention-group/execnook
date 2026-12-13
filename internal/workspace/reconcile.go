package workspace

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// The node can be interrupted between any two steps of a workspace's life, so
// the volume and the ledger drift apart: a directory whose record never landed,
// a record whose directory was removed while the process was killed, a project
// whose limits outlived the files. Each of those is harmless on its own and
// dangerous in aggregate — a phantom project keeps a limit that nothing enforces
// and a leftover directory keeps a name the next sandbox of that ID would want.
//
// Reconciliation is therefore a read of all three sources the node has (the
// ledger, the volume's directory listing, and the volume's own project report)
// followed by the smallest action that puts each disagreement back into a state
// a retry can finish: an orphaned record is reclaimed through the ordinary
// teardown, a project with no owner and no files gives its limits back, and a
// directory without a record is moved aside instead of deleted.
//
// Nothing here guesses. A project ID below the managed range belongs to an
// operator's manual measurement, a project that still holds files belongs to a
// directory this pass cannot attribute, and two records sharing an ID mean the
// ledger is not describing the volume any more. All three are reported and left
// untouched, because the wrong destructive answer here is permanent.

// quarantineDirName is where directories without a record are moved. It starts
// with a dot, so it can never be mistaken for a sandbox: the sandbox ID pattern
// requires an alphanumeric first character, and the provisioner therefore never
// looks at it.
const quarantineDirName = ".execnook-quarantine"

// FindingKind is what a reconciliation pass found.
type FindingKind string

const (
	// FindingOrphanedRecord is a recorded allocation whose directory is gone.
	// The teardown can finish from here: the missing directory is not an error.
	FindingOrphanedRecord FindingKind = "orphaned-record"
	// FindingUntrackedDirectory is a directory on the volume with no record.
	// It is moved to the quarantine, never deleted: its contents are unknown.
	FindingUntrackedDirectory FindingKind = "untracked-directory"
	// FindingStaleLimits is a managed project that holds limits while nothing is
	// accounted to it.
	FindingStaleLimits FindingKind = "stale-limits"
	// FindingUnownedUsage is a managed project that still holds files without a
	// record. Something on the volume is using it, so its limits stay.
	FindingUnownedUsage FindingKind = "unowned-usage"
	// FindingForeignProject is a project outside the managed ID range (a manual
	// probe). The node did not create it and never touches it.
	FindingForeignProject FindingKind = "foreign-project"
	// FindingDuplicateProject means two records claim one project ID. Reclaiming
	// either would clear limits the other still relies on.
	FindingDuplicateProject FindingKind = "duplicate-project"
	// FindingConflictingPath is a recorded path occupied by something that is not
	// a directory (a file, a symlink), so the teardown's path invariants do not
	// apply and an operator has to look.
	FindingConflictingPath FindingKind = "conflicting-path"
)

// Actionable reports whether Recover does something about this finding.
func (k FindingKind) Actionable() bool {
	switch k {
	case FindingOrphanedRecord, FindingUntrackedDirectory, FindingStaleLimits:
		return true
	}
	return false
}

// Finding is one disagreement between the ledger, the volume and the report.
type Finding struct {
	Kind FindingKind
	// SandboxID is the record's key, empty for a finding the report produced.
	SandboxID string
	// ProjectID is the XFS project the finding is about, zero when unknown.
	ProjectID uint32
	// Path is the directory the finding is about, empty when there is none.
	Path string
	// Report is the volume's row for the project, when it had one.
	Report ProjectReport
	// Reason explains, in one line, why the finding was classified this way.
	Reason string
}

// Plan is one reconciliation pass.
type Plan struct {
	// Findings are the disagreements, ordered by kind and then by name so two
	// passes over the same state produce the same plan.
	Findings []Finding
	// Healthy counts recorded allocations whose directory and project agree.
	Healthy int
	// Ignored lists volume entries that are not workspace names (lost+found, the
	// quarantine itself) and were therefore not classified.
	Ignored []string
}

// Actionable returns the findings Recover acts on.
func (p Plan) Actionable() []Finding {
	out := make([]Finding, 0, len(p.Findings))
	for _, finding := range p.Findings {
		if finding.Kind.Actionable() {
			out = append(out, finding)
		}
	}
	return out
}

// Outcome is what Recover did about one finding.
type Outcome struct {
	Finding Finding
	// Done reports whether the action completed. A refused or failed action
	// leaves the state as it was, so the next pass reaches the same finding.
	Done bool
	// Skipped marks a finding that is reported only.
	Skipped bool
	// MovedTo is where a quarantined directory went.
	MovedTo string
	// Detail is the evidence line: what was freed, cleared or moved.
	Detail string
	// Err is why the action did not complete.
	Err error
}

// Result is one reconciliation, plan included, so a caller can log what it
// decided and what it managed to do in the same record.
type Result struct {
	Plan     Plan
	Outcomes []Outcome
}

// Reclaimed counts the workspaces torn down.
func (r Result) Reclaimed() int {
	return r.count(func(o Outcome) bool { return o.Finding.Kind == FindingOrphanedRecord && o.Done })
}

// Quarantined counts the directories moved aside.
func (r Result) Quarantined() int {
	return r.count(func(o Outcome) bool { return o.Finding.Kind == FindingUntrackedDirectory && o.Done })
}

// LimitsCleared counts the projects that gave their limits back.
func (r Result) LimitsCleared() int {
	return r.count(func(o Outcome) bool { return o.Finding.Kind == FindingStaleLimits && o.Done })
}

// Failed counts the actions that did not complete and can be retried.
func (r Result) Failed() int { return r.count(func(o Outcome) bool { return o.Err != nil }) }

// Complete reports whether every actionable finding was handled.
func (r Result) Complete() bool { return r.Failed() == 0 }

func (r Result) count(match func(Outcome) bool) int {
	total := 0
	for _, outcome := range r.Outcomes {
		if match(outcome) {
			total++
		}
	}
	return total
}

// Reconciler compares a node's workspace state with its volume.
//
// It is not the node's writer: a pass reads, then hands each disagreement to the
// existing teardown or quota release, which keep their own locking and ordering.
// That is deliberate, because a reconciler with a second copy of the teardown
// order would be a second place to get it wrong.
type Reconciler struct {
	provisioner *Provisioner
	reclaimer   *Reclaimer
	projects    ProjectReporter
	now         func() time.Time
}

// NewReconciler binds a pass to one node's volume, its teardown and its report.
func NewReconciler(p *Provisioner, reclaimer *Reclaimer, projects ProjectReporter) (*Reconciler, error) {
	if p == nil {
		return nil, errors.New("workspace: a provisioner is required")
	}
	if reclaimer == nil {
		return nil, errors.New("workspace: a reclaimer is required, or a leftover record could never be finished")
	}
	if projects == nil {
		return nil, errors.New("workspace: a project reporter is required, or phantom limits stay invisible")
	}
	if reclaimer.provisioner != p {
		return nil, errors.New("workspace: the reclaimer belongs to another provisioner, so the pass would read one ledger and write another")
	}
	return &Reconciler{provisioner: p, reclaimer: reclaimer, projects: projects, now: time.Now}, nil
}

// Inspect reads the node's state without changing anything.
func (r *Reconciler) Inspect(ctx context.Context) (Plan, error) {
	if err := ctx.Err(); err != nil {
		return Plan{}, err
	}
	entries := r.provisioner.snapshot()
	dirs, ignored, err := listWorkspaceDirs(r.provisioner.root)
	if err != nil {
		return Plan{}, err
	}
	reports, err := r.projects.Projects(ctx)
	if err != nil {
		return Plan{}, fmt.Errorf("workspace: cannot read the volume's project report: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return Plan{}, err
	}

	plan := Plan{Ignored: ignored}
	claims := projectClaims(entries)

	for _, sandboxID := range sortedKeys(entries) {
		entry := entries[sandboxID]
		if owners := claims[entry.ProjectID]; len(owners) > 1 {
			plan.Findings = append(plan.Findings, Finding{
				Kind:      FindingDuplicateProject,
				SandboxID: sandboxID,
				ProjectID: entry.ProjectID,
				Path:      entry.Path,
				Reason: fmt.Sprintf("project %d is also recorded for %s, so clearing it would release another workspace's limits",
					entry.ProjectID, strings.Join(otherOwners(owners, sandboxID), ", ")),
			})
			continue
		}
		// The path is rebuilt from the volume and the ID, exactly as the
		// teardown does, so a rewritten ledger cannot point this pass elsewhere.
		path := filepath.Join(r.provisioner.root, sandboxID)
		info, statErr := os.Lstat(path)
		switch {
		case errors.Is(statErr, fs.ErrNotExist):
			plan.Findings = append(plan.Findings, Finding{
				Kind:      FindingOrphanedRecord,
				SandboxID: sandboxID,
				ProjectID: entry.ProjectID,
				Path:      path,
				Report:    reportOf(reports, entry.ProjectID),
				Reason:    "the directory is gone, so the teardown can finish from step 3",
			})
		case statErr != nil:
			return Plan{}, fmt.Errorf("workspace: cannot inspect the workspace %s: %w", path, statErr)
		case !info.IsDir():
			plan.Findings = append(plan.Findings, Finding{
				Kind:      FindingConflictingPath,
				SandboxID: sandboxID,
				ProjectID: entry.ProjectID,
				Path:      path,
				Reason:    "the path is occupied by something that is not a directory",
			})
		default:
			plan.Healthy++
		}
	}

	for _, name := range dirs {
		if _, recorded := entries[name]; recorded {
			continue
		}
		plan.Findings = append(plan.Findings, Finding{
			Kind:      FindingUntrackedDirectory,
			SandboxID: name,
			Path:      filepath.Join(r.provisioner.root, name),
			Reason:    "the directory has no allocation, so its project cannot be attributed",
		})
	}

	for _, report := range reports {
		if report.ID == 0 && report.Name == "" {
			// The volume's own project, which is always present and never a
			// workspace.
			continue
		}
		if report.Name != "" || !report.Managed() {
			plan.Findings = append(plan.Findings, Finding{
				Kind:      FindingForeignProject,
				ProjectID: report.ID,
				Report:    report,
				Reason:    "the project is outside the managed ID range and belongs to an operator",
			})
			continue
		}
		if len(claims[report.ID]) > 0 {
			continue
		}
		switch {
		case report.Empty() && report.HasLimits():
			plan.Findings = append(plan.Findings, Finding{
				Kind:      FindingStaleLimits,
				ProjectID: report.ID,
				Report:    report,
				Reason:    "nothing is accounted to the project, so its limits enforce nothing",
			})
		case !report.Empty():
			plan.Findings = append(plan.Findings, Finding{
				Kind:      FindingUnownedUsage,
				ProjectID: report.ID,
				Report:    report,
				Reason:    "the project still holds files, so something on the volume is using it",
			})
		}
	}

	sortFindings(plan.Findings)
	return plan, nil
}

// Recover reads the state and finishes every disagreement it can finish.
//
// A pass is resumable by construction: each action either completes or leaves
// its state unchanged, and the next pass recomputes the same plan. One failed
// action does not stop the others, because they are independent sandboxes.
func (r *Reconciler) Recover(ctx context.Context) (Result, error) {
	plan, err := r.Inspect(ctx)
	if err != nil {
		return Result{}, err
	}
	result := Result{Plan: plan}
	for _, finding := range plan.Findings {
		outcome := Outcome{Finding: finding}
		switch finding.Kind {
		case FindingOrphanedRecord:
			reclaimed, err := r.reclaimer.Reclaim(ctx, finding.SandboxID)
			if err != nil {
				outcome.Err = err
				break
			}
			outcome.Done = true
			outcome.Detail = fmt.Sprintf("removed %v with %d bytes / %d inodes, cleared project %d, dropped the record",
				reclaimed.DirectoryRemoved, reclaimed.Freed.Bytes, reclaimed.Freed.Inodes, reclaimed.ProjectID)
		case FindingStaleLimits:
			if err := r.clearStaleLimits(ctx, finding.ProjectID); err != nil {
				outcome.Err = err
				break
			}
			outcome.Done = true
			outcome.Detail = fmt.Sprintf("cleared the limits of project %d", finding.ProjectID)
		case FindingUntrackedDirectory:
			movedTo, err := r.quarantine(ctx, finding)
			if err != nil {
				outcome.Err = err
				break
			}
			outcome.Done = true
			outcome.MovedTo = movedTo
			outcome.Detail = fmt.Sprintf("moved the untracked directory to %s", movedTo)
		default:
			outcome.Skipped = true
			outcome.Detail = "reported only: " + finding.Reason
		}
		result.Outcomes = append(result.Outcomes, outcome)
	}
	return result, nil
}

// clearStaleLimits releases a project's limits only after re-checking, under the
// provisioner's lock, that no record claimed it. The report the finding came
// from was read before the lock, so a sandbox provisioned in between would
// otherwise have its fresh limits cleared.
func (r *Reconciler) clearStaleLimits(ctx context.Context, projectID uint32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateProjectID(projectID); err != nil {
		return err
	}
	r.provisioner.mu.Lock()
	claimed := false
	for _, entry := range r.provisioner.ledger.doc.Projects {
		if entry.ProjectID == projectID {
			claimed = true
			break
		}
	}
	r.provisioner.mu.Unlock()
	if claimed {
		return fmt.Errorf("workspace: project %d was allocated to a sandbox before its limits could be released", projectID)
	}
	return r.reclaimer.releaser.ClearLimits(ctx, projectID)
}

// quarantine moves a directory with no allocation aside.
//
// It refuses while a container of that name may still write or a mount still
// references the directory, for the same reason the teardown does: moving it
// would hide a live workspace from its own container and leave the writes
// landing in a directory nothing tracks. Deletion is not an option here — the
// contents belong to a record that does not exist, so an operator decides.
func (r *Reconciler) quarantine(ctx context.Context, finding Finding) (string, error) {
	sandboxID := finding.SandboxID
	if !sandboxIDPattern.MatchString(sandboxID) {
		return "", fmt.Errorf("workspace: %q is not a usable sandbox id", sandboxID)
	}
	running, err := r.reclaimer.containers.Running(ctx, sandboxID)
	if err != nil {
		return "", fmt.Errorf("workspace: cannot confirm that the containers of %s have exited: %w", sandboxID, err)
	}
	if running {
		return "", fmt.Errorf("%w: %s", ErrContainerRunning, sandboxID)
	}
	refs, err := r.reclaimer.mounts.References(finding.Path)
	if err != nil {
		return "", err
	}
	if len(refs) > 0 {
		return "", fmt.Errorf("%w: %s (%s)", ErrStillMounted, sandboxID, joinMountRefs(refs))
	}
	if err := os.MkdirAll(r.quarantineDir(), 0o700); err != nil {
		return "", fmt.Errorf("workspace: cannot create the quarantine directory: %w", err)
	}
	target, err := r.quarantinePath(sandboxID)
	if err != nil {
		return "", err
	}
	if err := os.Rename(finding.Path, target); err != nil {
		return "", fmt.Errorf("workspace: cannot move the untracked directory %s: %w", finding.Path, err)
	}
	if _, err := os.Lstat(finding.Path); err == nil {
		return target, fmt.Errorf("workspace: %s still exists after it was moved", finding.Path)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return target, fmt.Errorf("workspace: cannot confirm the move of %s: %w", finding.Path, err)
	}
	return target, nil
}

// quarantinePath stamps a name with the pass's time, because the same ID can be
// quarantined more than once and a second move must not overwrite the first.
func (r *Reconciler) quarantinePath(sandboxID string) (string, error) {
	dir := r.quarantineDir()
	stamp := r.now().UTC().Format("20060102T150405.000000000")
	for attempt := 0; attempt < 100; attempt++ {
		name := sandboxID + "-" + stamp
		if attempt > 0 {
			name = fmt.Sprintf("%s-%d", name, attempt)
		}
		target := filepath.Join(dir, name)
		if _, err := os.Lstat(target); errors.Is(err, fs.ErrNotExist) {
			return target, nil
		} else if err != nil {
			return "", fmt.Errorf("workspace: cannot inspect the quarantine target %s: %w", target, err)
		}
	}
	return "", fmt.Errorf("workspace: cannot find a free quarantine name for %s", sandboxID)
}

// quarantineDir is the volume's holding area for directories without a record.
// It lives on the same volume so the move is a rename, not a copy of unknown
// size.
func (r *Reconciler) quarantineDir() string {
	return filepath.Join(r.provisioner.root, quarantineDirName)
}

// snapshot copies the ledger's allocations under the provisioner's lock.
func (p *Provisioner) snapshot() map[string]ledgerProject {
	p.mu.Lock()
	defer p.mu.Unlock()
	entries := make(map[string]ledgerProject, len(p.ledger.doc.Projects))
	for id, entry := range p.ledger.doc.Projects {
		entries[id] = entry
	}
	return entries
}

// listWorkspaceDirs returns the volume's entries that look like a workspace and
// the ones that do not, sorted, so a plan is stable between passes.
func listWorkspaceDirs(root string) (dirs, ignored []string, err error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, nil, fmt.Errorf("workspace: cannot list the volume %s: %w", root, err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !sandboxIDPattern.MatchString(name) {
			ignored = append(ignored, name)
			continue
		}
		// A symlink whose name looks like a sandbox is reported by the record
		// loop if a record exists; without one it is not a workspace and moving
		// it aside would only hide the fact that something else wrote it.
		if !entry.IsDir() {
			ignored = append(ignored, name)
			continue
		}
		dirs = append(dirs, name)
	}
	sort.Strings(dirs)
	sort.Strings(ignored)
	return dirs, ignored, nil
}

// projectClaims groups records by the project they claim.
func projectClaims(entries map[string]ledgerProject) map[uint32][]string {
	claims := make(map[uint32][]string, len(entries))
	for id, entry := range entries {
		claims[entry.ProjectID] = append(claims[entry.ProjectID], id)
	}
	for _, owners := range claims {
		sort.Strings(owners)
	}
	return claims
}

// otherOwners renders the records that share a project with one sandbox.
func otherOwners(owners []string, except string) []string {
	others := make([]string, 0, len(owners))
	for _, owner := range owners {
		if owner != except {
			others = append(others, owner)
		}
	}
	return others
}

// reportOf finds the volume's row for a project, if it had one.
func reportOf(reports []ProjectReport, projectID uint32) ProjectReport {
	for _, report := range reports {
		if report.ID == projectID && report.Name == "" {
			return report
		}
	}
	return ProjectReport{}
}

// sortedKeys returns the ledger's sandbox IDs in a stable order.
func sortedKeys(entries map[string]ledgerProject) []string {
	ids := make([]string, 0, len(entries))
	for id := range entries {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// sortFindings orders a plan by kind and then by name, so two passes over the
// same state act in the same order.
func sortFindings(findings []Finding) {
	sort.SliceStable(findings, func(i, j int) bool {
		if findings[i].Kind != findings[j].Kind {
			return findings[i].Kind < findings[j].Kind
		}
		if findings[i].SandboxID != findings[j].SandboxID {
			return findings[i].SandboxID < findings[j].SandboxID
		}
		return findings[i].ProjectID < findings[j].ProjectID
	})
}
