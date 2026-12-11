package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/worker"
)

// runReaper ends containers whose deadline has passed while their worker is
// gone. It is a separate process from the worker on purpose: the worker cannot
// clean up after its own crash, so the deadline it recorded is only useful if
// another process reads it.
//
// A single pass is the default; -interval turns it into the loop a systemd unit
// runs. The exit code reflects the last pass: non-zero means at least one
// container could not be confirmed ended, so it needs another look.
func runReaper(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("sandboxd reaper", flag.ContinueOnError)
	flags.SetOutput(stderr)
	stateDir := flags.String("state-dir", "", "directory of persisted deadline records (required)")
	nodeID := flags.String("node", "", "this node's id, as written into container labels (required)")
	socket := flags.String("socket", "", "Docker unix socket (default "+runtime.DefaultSocketPath+" or DOCKER_HOST)")
	grace := flags.Duration("grace", 5*time.Second, "grace period a container gets after stop")
	timeout := flags.Duration("timeout", 30*time.Second, "timeout for each Docker Engine call")
	interval := flags.Duration("interval", 0, "run a pass every interval; 0 runs one pass and exits")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "sandboxd reaper does not accept positional arguments")
		return 2
	}
	if *stateDir == "" || *nodeID == "" {
		fmt.Fprintln(stderr, "sandboxd reaper requires -state-dir and -node")
		return 2
	}
	if *interval < 0 {
		fmt.Fprintln(stderr, "sandboxd reaper requires a non-negative -interval")
		return 2
	}

	store, err := worker.NewDeadlineStore(*stateDir)
	if err != nil {
		fmt.Fprintf(stderr, "reaper: %v\n", err)
		return 1
	}
	engine, err := runtime.NewLifecycleForNode(runtime.Options{SocketPath: *socket, Timeout: *timeout})
	if err != nil {
		fmt.Fprintf(stderr, "reaper: %v\n", err)
		return 1
	}
	reaper, err := worker.NewReaper(store, engine, *nodeID, *grace)
	if err != nil {
		fmt.Fprintf(stderr, "reaper: %v\n", err)
		return 1
	}

	for {
		report, err := reaper.Reap(ctx)
		fmt.Fprintln(stdout, report.Summary())
		for _, entry := range report.Entries {
			if entry.Status == worker.ReapNotDue || entry.Status == worker.ReapForeign {
				continue
			}
			line := fmt.Sprintf("  %s %s task=%s attempt=%d", entry.Container, entry.Status, entry.TaskID, entry.Attempt)
			if entry.Status == worker.ReapStopped || entry.Status == worker.ReapCollected {
				line += fmt.Sprintf(" exit=%d", entry.ExitCode)
			}
			if entry.Reason != "" {
				line += " reason=" + entry.Reason
			}
			fmt.Fprintln(stdout, line)
		}
		if err != nil {
			fmt.Fprintf(stderr, "reaper: %v\n", err)
			return 1
		}
		if report.Failed() > 0 {
			fmt.Fprintf(stderr, "reaper: %d container(s) could not be confirmed ended\n", report.Failed())
			return 1
		}
		if *interval <= 0 {
			return 0
		}
		select {
		case <-ctx.Done():
			return 0
		case <-time.After(*interval):
		}
	}
}
