package workspace

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// The volume's own report is the only place that says what a project is still
// accounted for, and the ledger alone cannot answer the reconciliation
// question: a project whose directory was removed behind the node's back keeps
// its limits and disappears from the ledger only if the teardown reached step 5.
// A reconciler that trusted the ledger would therefore leave exactly the phantom
// quota it exists to find.
//
// Reading the report is also how a limit that no sandbox owns is told apart from
// one that is merely quiet: XFS drops the entry of a project with no files and
// no limits, so an entry with limits and zero usage is an allocation nothing
// uses, and an entry with usage is a directory the node still holds.

// ProjectReport is one row of the volume's project quota report.
//
// Blocks are filesystem blocks, not bytes, and are kept that way on purpose: the
// report is compared against zero and against limits it printed itself, and
// converting to bytes would need the volume's block size, which differs between
// the node's XFS volume and the machine that runs the unit tests.
type ProjectReport struct {
	// ID is the project ID. It is zero when the row is a project the volume
	// knows by name only (a manual probe registered in /etc/projects), because
	// a name cannot be mapped to an ID without that file.
	ID uint32
	// Name is the name the volume printed instead of a number, if any.
	Name string
	// Blocks is the space the project is accounted for.
	Blocks int64
	// SoftBlocks and HardBlocks are the limits in force; zero means "none".
	SoftBlocks int64
	HardBlocks int64
	// Inodes is the number of entries the project is accounted for.
	Inodes int64
	// SoftInodes and HardInodes are the inode limits in force.
	SoftInodes int64
	HardInodes int64
	// InodesReported is false for a row that carried no inode columns, so a
	// missing column is never read as "zero inodes".
	InodesReported bool
}

// HasLimits reports whether the volume still enforces a limit on the project.
func (r ProjectReport) HasLimits() bool { return r.HardBlocks != 0 || r.HardInodes != 0 }

// Empty reports whether nothing is accounted to the project.
func (r ProjectReport) Empty() bool { return r.Blocks == 0 && r.Inodes == 0 }

// Managed reports whether the ID is one this node hands out. IDs below the
// managed range belong to manual measurements on the node and are never touched
// by a reconciliation: a probe's limits are an operator's, not the node's.
func (r ProjectReport) Managed() bool { return r.ID >= firstProjectID && r.ID <= maxProjectID }

// String renders a row for logs and evidence.
func (r ProjectReport) String() string {
	label := fmt.Sprintf("#%d", r.ID)
	if r.Name != "" {
		label = r.Name
	}
	return fmt.Sprintf("%s: %d blocks / %d inodes (hard %d blocks / %d inodes)",
		label, r.Blocks, r.Inodes, r.HardBlocks, r.HardInodes)
}

// ProjectReporter lists what the volume accounts to every project. On a node it
// is XFSQuota; tests substitute a scripted report.
type ProjectReporter interface {
	// Projects returns one row per project the volume reports. A row the
	// parser cannot read is an error, never a silently dropped project.
	Projects(ctx context.Context) ([]ProjectReport, error)
}

// Projects reads the volume's project report.
func (x *XFSQuota) Projects(ctx context.Context) ([]ProjectReport, error) {
	if x.Mount == "" {
		return nil, errors.New("workspace: the quota runner has no volume")
	}
	// The report is asked for both columns at once, so a project cannot be seen
	// with blocks in one call and without inodes in another.
	out, err := x.runOutput(ctx, "report -p -b -i")
	if err != nil {
		return nil, err
	}
	return parseProjectReport(out)
}

// parseProjectReport reads the table xfs_quota prints for `report -p -b -i`.
//
// The layout is fixed but the columns around it are not: the warning and grace
// columns print as a pair ("00 [------]" and, with a grace period, "[7 days]"),
// so numbers are read positionally and the grace bracket is used as the
// separator between the block columns and the inode columns.
func parseProjectReport(out string) ([]ProjectReport, error) {
	lines := strings.Split(out, "\n")
	// The table starts after a separator row of dashes; the banner above it
	// ("Project quota on /srv (xfs)") carries no data.
	start := -1
	for i, line := range lines {
		if isReportSeparator(line) {
			start = i + 1
			break
		}
	}
	if start < 0 {
		// An empty volume prints no table at all, which is not an error.
		if strings.TrimSpace(out) == "" || strings.Contains(out, "no project") {
			return nil, nil
		}
		return nil, fmt.Errorf("workspace: the project report has no table: %q", firstLine(out))
	}
	reports := make([]ProjectReport, 0, 8)
	for _, line := range lines[start:] {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		report, err := parseProjectRow(trimmed)
		if err != nil {
			return nil, err
		}
		reports = append(reports, report)
	}
	return reports, nil
}

// parseProjectRow reads one row: an ID or a name, three block numbers, a
// warning/grace pair, and three inode numbers.
func parseProjectRow(line string) (ProjectReport, error) {
	fields := strings.Fields(line)
	if len(fields) < 4 {
		return ProjectReport{}, fmt.Errorf("workspace: the project report row %q has no numbers", line)
	}
	report, err := parseProjectLabel(fields[0])
	if err != nil {
		return ProjectReport{}, err
	}
	rest := fields[1:]
	blocks, rest, err := takeInts(rest, 3)
	if err != nil {
		return report, fmt.Errorf("workspace: the project report row %q: %w", line, err)
	}
	report.Blocks, report.SoftBlocks, report.HardBlocks = blocks[0], blocks[1], blocks[2]
	// Everything up to the closing bracket of the grace column belongs to the
	// block half of the table.
	for len(rest) > 0 && !strings.Contains(rest[0], "]") {
		rest = rest[1:]
	}
	if len(rest) == 0 {
		return report, nil
	}
	rest = rest[1:]
	inodes, _, err := takeInts(rest, 3)
	if err != nil {
		// The inode columns are optional: a report asked for blocks only must
		// not fail, and must not be read as an inode count of zero.
		return report, nil
	}
	report.Inodes, report.SoftInodes, report.HardInodes = inodes[0], inodes[1], inodes[2]
	report.InodesReported = true
	return report, nil
}

// parseProjectLabel reads the first column: "#10000", "10000", or a name.
func parseProjectLabel(label string) (ProjectReport, error) {
	trimmed := strings.TrimPrefix(label, "#")
	if id, err := strconv.ParseUint(trimmed, 10, 32); err == nil {
		return ProjectReport{ID: uint32(id)}, nil
	}
	if label == "" || strings.ContainsAny(label, " \t") {
		return ProjectReport{}, fmt.Errorf("workspace: the project report label %q is unusable", label)
	}
	// A named project is reported as-is; a name this package did not assign
	// belongs to an operator's probe, which the reconciler must not touch.
	return ProjectReport{Name: label}, nil
}

// takeInts reads exactly n integers from the front of fields.
func takeInts(fields []string, n int) ([]int64, []string, error) {
	values := make([]int64, 0, n)
	for len(values) < n {
		if len(fields) == 0 {
			return nil, fields, fmt.Errorf("wanted %d numbers, found %d", n, len(values))
		}
		value, err := strconv.ParseInt(strings.TrimSuffix(fields[0], "*"), 10, 64)
		if err != nil {
			return nil, fields, fmt.Errorf("%q is not a number", fields[0])
		}
		values = append(values, value)
		fields = fields[1:]
	}
	return values, fields, nil
}

// isReportSeparator reports whether a line is the dashed rule under the header.
func isReportSeparator(line string) bool {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "-") {
		return false
	}
	for _, r := range trimmed {
		if r != '-' && r != ' ' && r != '\t' {
			return false
		}
	}
	return true
}

// firstLine is the part of the output worth quoting in an error.
func firstLine(out string) string {
	if line, _, found := strings.Cut(out, "\n"); found {
		return line
	}
	return out
}
