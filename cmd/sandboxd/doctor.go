package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

const (
	checkWorkspace = "workspace"
	checkState     = "state"

	remedyWorkspace = "mount the workspace XFS volume with prjquota and install xfsprogs so xfs_quota can report it"
	remedyState     = "create the node state directory for the service account (for example install -d -m 0755 /srv/execnook-node-state)"
)

// runDoctor performs the read-only node platform preflight and prints one line
// per requirement. It exits non-zero when the node must not accept work.
//
// The Docker Engine checks always run. When -workspace-root or -state-dir is
// given the same report also proves the node's own directories: that
// xfs_quota can read the project quota report of the workspace volume, and
// that the state directory can be written. Without those flags the output is
// exactly the runtime preflight.
func runDoctor(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("sandboxd doctor", flag.ContinueOnError)
	flags.SetOutput(stderr)
	socket := flags.String("socket", "", "Docker unix socket (default "+runtime.DefaultSocketPath+" or DOCKER_HOST)")
	timeout := flags.Duration("timeout", 5*time.Second, "timeout for each Docker Engine request")
	workspaceRoot := flags.String("workspace-root", "", "XFS workspace volume to check with xfs_quota (optional)")
	stateDir := flags.String("state-dir", "", "node state directory to check for writability (optional)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "sandboxd doctor does not accept positional arguments")
		return 2
	}

	report, preflightErr := runtime.Preflight(ctx, runtime.Options{SocketPath: *socket, Timeout: *timeout})
	report.Checks = append(report.Checks, nodeChecks(ctx, *workspaceRoot, *stateDir)...)
	fmt.Fprint(stdout, report.String())

	if preflightErr != nil {
		fmt.Fprintf(stderr, "doctor: %v\n", preflightErr)
		return 1
	}
	if failed := report.Unsatisfied(); len(failed) > 0 {
		names := make([]string, 0, len(failed))
		for _, check := range failed {
			names = append(names, check.Name+" "+check.Status)
		}
		fmt.Fprintf(stderr, "doctor: node diagnostics failed: %v\n", names)
		return 1
	}
	fmt.Fprintln(stdout, "node platform satisfies the sandbox runtime baseline")
	return 0
}

// nodeChecks evaluates the optional node directory requirements in a stable
// order. It returns no checks when neither path was requested.
func nodeChecks(ctx context.Context, workspaceRoot, stateDir string) []runtime.Check {
	var checks []runtime.Check
	if workspaceRoot != "" {
		checks = append(checks, workspaceCheck(ctx, workspaceRoot))
	}
	if stateDir != "" {
		checks = append(checks, stateCheck(stateDir))
	}
	return checks
}

// workspaceCheck asks the volume itself: xfs_quota must answer the project
// quota report. Reading the report changes nothing on the volume.
func workspaceCheck(ctx context.Context, root string) runtime.Check {
	check := runtime.Check{Name: checkWorkspace, Status: runtime.StatusOK}
	quota, err := workspace.NewXFSQuota(root)
	if err != nil {
		check.Status = runtime.StatusFailed
		check.Remedy = remedyWorkspace
		check.Detail = err.Error()
		return check
	}
	projects, err := quota.Projects(ctx)
	if err != nil {
		check.Status = runtime.StatusFailed
		check.Remedy = remedyWorkspace
		check.Detail = err.Error()
		return check
	}
	check.Detail = fmt.Sprintf("%s answers xfs_quota (%d projects)", quota.Mount, len(projects))
	return check
}

// stateCheck proves the state directory exists, is a directory and can be
// written. The probe file is removed before returning.
func stateCheck(dir string) runtime.Check {
	check := runtime.Check{Name: checkState, Status: runtime.StatusOK}
	info, err := os.Stat(dir)
	if err != nil {
		check.Status = runtime.StatusFailed
		check.Remedy = remedyState
		check.Detail = err.Error()
		return check
	}
	if !info.IsDir() {
		check.Status = runtime.StatusFailed
		check.Remedy = remedyState
		check.Detail = fmt.Sprintf("%s is not a directory", dir)
		return check
	}
	probe, err := os.CreateTemp(dir, ".doctor-probe-*")
	if err != nil {
		check.Status = runtime.StatusFailed
		check.Remedy = remedyState
		check.Detail = err.Error()
		return check
	}
	name := probe.Name()
	_, writeErr := probe.Write([]byte("ok"))
	closeErr := probe.Close()
	removeErr := os.Remove(name)
	if err := errors.Join(writeErr, closeErr, removeErr); err != nil {
		check.Status = runtime.StatusFailed
		check.Remedy = remedyState
		check.Detail = fmt.Sprintf("cannot complete the write probe in %s: %v", dir, err)
		return check
	}
	check.Detail = dir + " is a writable directory"
	return check
}
